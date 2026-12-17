// Riptide's addition to libtorrent4j: ask particular peers for particular blocks, now
// (requestBlocks, requestRange, requestSpan, requestSpanFast), stop waiting on peers that don't answer uTP (raceTcp),
// and mark pieces as fetched only by those requests (setExactOnly, with libtorrent-exact-only.patch).
//
// libtorrent only lets an app prioritise whole pieces. While a video waits on the middle of a
// 16 MB piece, libtorrent asks for that piece's blocks from its start, so the player waits for
// most of the piece. This asks the fastest peers that have the piece for exactly the blocks the
// player needs next, at the front of their request queues (time-critical), even if another peer
// already has them on order (whichever answers first wins).
//
// It uses libtorrent internals (aux::torrent, aux::peer_connection) and so must run on
// libtorrent's network thread: the work is posted to the session's io_context.

#include <jni.h>
#include <algorithm>
#include <vector>
#include <map>
#include <set>

#include "libtorrent/session_handle.hpp"
#include "libtorrent/torrent_handle.hpp"
#include "libtorrent/aux_/session_impl.hpp"
#include "libtorrent/aux_/torrent.hpp"
#include "libtorrent/aux_/peer_connection.hpp"
#include "libtorrent/aux_/piece_picker.hpp"
#include "libtorrent/piece_block.hpp"
#include "libtorrent/aux_/socket_type.hpp"
#include "libtorrent/aux_/torrent_peer.hpp"
#include "libtorrent/aux_/time.hpp"
#include "libtorrent/error_code.hpp"
#include "libtorrent/settings_pack.hpp"
#include "libtorrent/aux_/session_settings.hpp"
#include "libtorrent/aux_/peer_list.hpp"
#include <boost/asio/post.hpp>

namespace lt = libtorrent;

// Defined in libtorrent's request_blocks.cpp (patch/libtorrent-exact-only.patch).
namespace libtorrent::aux {
    extern std::map<info_hash_t, std::set<piece_index_t>> riptide_exact_only;
}

namespace {

void request_blocks(lt::session_handle const& ses, lt::torrent_handle const& th,
                    int piece, int first, int count, int peers)
{
    auto impl = ses.native_handle();
    if (!impl) return;
    boost::asio::post(impl->get_context(), [th, piece, first, count, peers]() {
        auto t = th.native_handle();
        if (!t || !t->has_picker() || !t->valid_metadata()) return;
        // An index outside the torrent would be undefined behaviour in the picker, not an error.
        if (piece < 0 || piece >= t->torrent_file().num_pieces()) return;
        lt::piece_index_t const pi(piece);
        auto& picker = t->picker();
        int const blocks = picker.blocks_in_piece(pi);
        int const last = std::min(blocks, first + count);
        if (first < 0 || first >= last) return;

        std::vector<lt::aux::peer_connection*> cands;
        for (auto* p : *t) {
            if (p->is_disconnecting() || p->has_peer_choked() || !p->has_piece(pi)) continue;
            cands.push_back(p);
        }
        std::sort(cands.begin(), cands.end(), [](lt::aux::peer_connection* a, lt::aux::peer_connection* b) {
            return a->statistics().download_payload_rate() > b->statistics().download_payload_rate();
        });
        if (int(cands.size()) > peers) cands.resize(std::size_t(peers));

        for (auto* p : cands) {
            // Blocks this peer already has on order (asked for, or queued to ask): asking again
            // would only make it send the same block twice, and Riptide asks once a second
            // while it waits.
            auto const queued = [p](lt::piece_block const& pb) {
                auto const has = [&pb](lt::aux::pending_block const& q) { return q.block == pb; };
                auto const& dq = p->download_queue();
                auto const& rq = p->request_queue();
                return std::any_of(dq.begin(), dq.end(), has) || std::any_of(rq.begin(), rq.end(), has);
            };
            bool added = false;
            for (int b = first; b < last; ++b) {
                lt::piece_block const pb(pi, b);
                if (picker.is_finished(pb) || picker.is_downloaded(pb) || queued(pb)) continue;
                if (p->add_request(pb, lt::aux::peer_connection::time_critical | lt::aux::peer_connection::busy))
                    added = true;
            }
            if (added) p->send_block_requests();
        }
    });
}

// Like request_blocks, for a longer range (a video's index: a few hundred KB to a few MB):
// the blocks are dealt out between the fastest peers instead of each peer being asked for all
// of them, so the range costs about its own size in traffic. Only the last [overlap] blocks go
// to every peer, so the range isn't left waiting on one slow peer at its end.
void request_range(lt::session_handle const& ses, lt::torrent_handle const& th,
                   int piece, int first, int count, int peers, int overlap)
{
    auto impl = ses.native_handle();
    if (!impl) return;
    boost::asio::post(impl->get_context(), [th, piece, first, count, peers, overlap]() {
        auto t = th.native_handle();
        if (!t || !t->has_picker() || !t->valid_metadata()) return;
        if (piece < 0 || piece >= t->torrent_file().num_pieces()) return;
        lt::piece_index_t const pi(piece);
        auto& picker = t->picker();
        int const blocks = picker.blocks_in_piece(pi);
        int const last = std::min(blocks, first + count);
        if (first < 0 || first >= last) return;

        std::vector<lt::aux::peer_connection*> cands;
        for (auto* p : *t) {
            if (p->is_disconnecting() || p->has_peer_choked() || !p->has_piece(pi)) continue;
            cands.push_back(p);
        }
        if (cands.empty()) return;
        std::sort(cands.begin(), cands.end(), [](lt::aux::peer_connection* a, lt::aux::peer_connection* b) {
            return a->statistics().download_payload_rate() > b->statistics().download_payload_rate();
        });
        if (int(cands.size()) > peers) cands.resize(std::size_t(peers));

        auto const queued = [](lt::aux::peer_connection* p, lt::piece_block const& pb) {
            auto const has = [&pb](lt::aux::pending_block const& q) { return q.block == pb; };
            auto const& dq = p->download_queue();
            auto const& rq = p->request_queue();
            return std::any_of(dq.begin(), dq.end(), has) || std::any_of(rq.begin(), rq.end(), has);
        };
        std::vector<bool> added(cands.size(), false);
        int const shared_from = std::max(first, last - std::max(0, overlap));
        int turn = 0;
        for (int b = first; b < last; ++b) {
            lt::piece_block const pb(pi, b);
            if (picker.is_finished(pb) || picker.is_downloaded(pb)) continue;
            for (std::size_t i = 0; i < cands.size(); ++i) {
                bool const mine = b >= shared_from || int(i) == turn % int(cands.size());
                if (!mine || queued(cands[i], pb)) continue;
                if (cands[i]->add_request(pb, lt::aux::peer_connection::time_critical | lt::aux::peer_connection::busy))
                    added[i] = true;
            }
            ++turn;
        }
        for (std::size_t i = 0; i < cands.size(); ++i) if (added[i]) cands[i]->send_block_requests();
    });
}

// The next [count] blocks the player will read, from block [first] of [piece] on, across piece
// boundaries: each goes to the peer expected to deliver it soonest (blocks ahead of it in that
// peer's queues over its speed), so a fast peer gets many and a slow one few.
//
// riptide.8 (startup speed, Riptide P48):
// - The first [dup] blocks (where the player is stuck) are on order from [copies] peers in all,
//   one more while no peer has shown real speed yet (right after a start or resume every peer
//   looks the same). Before, each call added two more, so repeated calls piled them on.
// - Of the first [rescue] blocks, one already on order but not expected for more than [slow_ms]
//   (its peer is slow, snubbed or its request timed out) is also asked from a peer that should
//   deliver it in under half that time. Before, a block on order was never asked again, so the
//   start of playback waited on whichever slow peer had it (owner log 12-17 06:31: 0.8 MB in 4 s
//   at the play position while the torrent did 2.2 MB/s).
// - Peers libtorrent has cut to one request at a time (snubbed: a request timed out) get no new
//   blocks while others can take them.
// Whichever copy arrives first wins; libtorrent cancels the others.
constexpr int kEarlyCap = 32;

void request_span(lt::session_handle const& ses, lt::torrent_handle const& th,
                  int piece, int first, int count, int peers, int dup,
                  int copies, int rescue, int slow_ms)
{
    auto impl = ses.native_handle();
    if (!impl) return;
    boost::asio::post(impl->get_context(), [th, piece, first, count, peers, dup, copies, rescue, slow_ms]() {
        auto t = th.native_handle();
        if (!t || !t->has_picker() || !t->valid_metadata()) return;
        int const num_pieces = t->torrent_file().num_pieces();
        if (piece < 0 || piece >= num_pieces || first < 0 || count <= 0) return;
        auto& picker = t->picker();
        double const block = 16.0 * 1024;

        auto const usable = [](lt::aux::peer_connection* p) {
            return !p->is_disconnecting() && !p->is_connecting() && !p->has_peer_choked();
        };
        std::vector<lt::aux::peer_connection*> cands;
        bool any_open = false;
        for (auto* p : *t) {
            if (!usable(p)) continue;
            cands.push_back(p);
            if (p->desired_queue_size() > 1) any_open = true;
        }
        if (cands.empty()) return;
        if (any_open) cands.erase(std::remove_if(cands.begin(), cands.end(),
            [](lt::aux::peer_connection* p) { return p->desired_queue_size() <= 1; }), cands.end());
        // riptide.9: nor peers that sent nothing for 3x [slow_ms] with requests out, while others remain.
        if (slow_ms > 0) {
            auto const quiet = [slow_ms](lt::aux::peer_connection* p) {
                return !p->download_queue().empty() && lt::aux::time_now() - p->last_received() > lt::milliseconds(3 * slow_ms);
            };
            if (std::any_of(cands.begin(), cands.end(), [&quiet](lt::aux::peer_connection* p) { return !quiet(p); }))
                cands.erase(std::remove_if(cands.begin(), cands.end(), quiet), cands.end());
        }
        std::sort(cands.begin(), cands.end(), [](lt::aux::peer_connection* a, lt::aux::peer_connection* b) {
            return a->statistics().download_payload_rate() > b->statistics().download_payload_rate();
        });
        if (int(cands.size()) > peers) cands.resize(std::size_t(peers));

        // Blocks a second, at least 2 (32 KB/s) for a peer with no speed yet.
        auto const rate_of = [block](lt::aux::peer_connection* p) {
            return std::max(2.0, double(p->statistics().download_payload_rate()) / block);
        };
        // Seconds until [p] delivers [pb], or -1 if it doesn't have it on order. A timed-out
        // request or a snubbed peer counts as never.
        // riptide.9: a peer with requests out that has sent nothing for [slow_ms] holds them stuck,
        // whatever its average speed says (that fades slowly: owner log 12-17 09:00, one peer held
        // 175 blocks of the first piece for 8 s while still looking fast).
        auto const now = lt::aux::time_now();
        auto const silent = [now](lt::aux::peer_connection* p, int ms) {
            return ms > 0 && !p->download_queue().empty() && now - p->last_received() > lt::milliseconds(ms);
        };
        auto const eta_of = [&rate_of, &silent, slow_ms](lt::aux::peer_connection* p, lt::piece_block const& pb) {
            auto const& dq = p->download_queue();
            for (std::size_t k = 0; k < dq.size(); ++k) if (dq[k].block == pb) {
                if (dq[k].timed_out || p->desired_queue_size() <= 1 || silent(p, slow_ms)) return 1e9;
                return double(k + 1) / rate_of(p);
            }
            auto const& rq = p->request_queue();
            for (std::size_t k = 0; k < rq.size(); ++k) if (rq[k].block == pb) {
                if (p->desired_queue_size() <= 1 || silent(p, slow_ms)) return 1e9;
                return double(dq.size() + k + 1) / rate_of(p);
            }
            return -1.0;
        };

        std::vector<int> load(cands.size());
        std::vector<double> rate(cands.size());
        bool cold = true;
        for (std::size_t i = 0; i < cands.size(); ++i) {
            load[i] = int(cands[i]->download_queue().size() + cands[i]->request_queue().size());
            rate[i] = rate_of(cands[i]);
            if (cands[i]->statistics().download_payload_rate() >= 128 * 1024) cold = false;
        }
        int const head_copies = std::max(1, copies) + (cold ? 1 : 0);
        std::vector<bool> added(cands.size(), false);
        // riptide.9: of the first [early_range] blocks, at most [kEarlyCap] (512 KB) with one peer,
        // so one peer going quiet can't take a big part of the start with it.
        int const early_range = std::max(dup, rescue);
        std::vector<int> early(cands.size(), 0);
        std::map<lt::aux::peer_connection*, std::size_t> index_of;
        for (std::size_t i = 0; i < cands.size(); ++i) index_of[cands[i]] = i;

        // Gives [pb] (the [at]th block) to the soonest candidate not already holding it; false if none can take it.
        auto const give = [&](lt::piece_block const& pb, lt::piece_index_t pi, double must_beat, int at) {
            int best = -1;
            double soonest = 0;
            for (std::size_t i = 0; i < cands.size(); ++i) {
                if (!cands[i]->has_piece(pi) || eta_of(cands[i], pb) >= 0) continue;
                if (at < early_range && early[i] >= kEarlyCap) continue;
                double const eta = (load[i] + 1) / rate[i];
                if (best < 0 || eta < soonest) { best = int(i); soonest = eta; }
            }
            if (best < 0 || (must_beat > 0 && soonest * 2 > must_beat)) return false;
            if (!cands[std::size_t(best)]->add_request(pb, lt::aux::peer_connection::time_critical | lt::aux::peer_connection::busy))
                return false;
            added[std::size_t(best)] = true;
            ++load[std::size_t(best)];
            if (at < early_range) ++early[std::size_t(best)];
            return true;
        };

        int pi_int = piece;
        int b = first;
        int seen = 0;
        while (seen < count && pi_int < num_pieces) {
            lt::piece_index_t const pi(pi_int);
            int const blocks = picker.blocks_in_piece(pi);
            if (b >= blocks || picker.have_piece(pi)) { ++pi_int; b = 0; continue; }
            lt::piece_block const pb(pi, b);
            int const at = seen;
            ++seen; ++b;
            if (picker.is_finished(pb) || picker.is_downloaded(pb)) continue;
            if (!picker.is_requested(pb)) {
                int const n = at < dup ? head_copies : 1;
                for (int k = 0; k < n; ++k) if (!give(pb, pi, 0, at)) break;
                continue;
            }
            if (at >= early_range) continue;
            // On order already: who has it, and how soon the first of them should deliver.
            int holders = 0;
            double soonest = 1e18;
            for (auto* p : *t) {
                if (p->is_disconnecting()) continue;
                double const e = eta_of(p, pb);
                if (e < 0) continue;
                ++holders;
                soonest = std::min(soonest, e);
                auto const it = index_of.find(p);
                if (it != index_of.end()) ++early[it->second];
            }
            if (at < dup) {
                for (int n = holders; n < head_copies; ++n) if (!give(pb, pi, 0, at)) break;
            } else if (at < rescue && holders < 3 && slow_ms > 0 && soonest * 1000 > slow_ms) {
                give(pb, pi, soonest, at);
            }
        }
        for (std::size_t i = 0; i < cands.size(); ++i) if (added[i]) cands[i]->send_block_requests();
    });
}

// libtorrent tries uTP first with every new peer and only falls back to TCP when that attempt
// times out (3 s with no answer). Peers that can't take uTP (UDP blocked, some NATs) therefore
// cost 3 s each before their TCP attempt even starts. This ends this torrent's uTP attempts that
// have had no answer for [after_ms] the same way a timeout would: libtorrent marks the peer as
// TCP-only and reconnects over TCP at once. Riptide calls it while a stream is starting.
//
// riptide.7: both ways. libtorrent keeps one connection per peer and never tries uTP again once a
// peer is marked TCP-only, so a peer that only answers uTP (slow or far, or TCP blocked) was lost
// for good: whole swarms ended at 0 peers (Riptide P39). Now each peer is raced at most once; if
// its TCP attempt fails too, it's marked as taking uTP again and libtorrent retries it straight
// away over uTP, this time with the full timeout.
namespace {
    struct raced_peer { int failcount; bool done; };
    // Per torrent, the peers raced so far. Only touched on libtorrent's network thread.
    std::map<lt::sha1_hash, std::map<lt::tcp::endpoint, raced_peer>> g_raced;
}

void race_tcp(lt::session_handle const& ses, lt::torrent_handle const& th, int after_ms)
{
    auto impl = ses.native_handle();
    if (!impl) return;
    boost::asio::post(impl->get_context(), [th, after_ms]() {
        auto t = th.native_handle();
        if (!t) return;
        auto const now = lt::aux::time_now();
        auto& raced = g_raced[t->info_hash().get_best()];
        if (g_raced.size() > 64) { g_raced.clear(); return; }
        if (raced.size() > 4000) raced.clear();
        int const max_fail = t->settings().get_int(lt::settings_pack::max_failcount);

        // riptide.9 (P54): racing given up (after_ms < 0). Every raced peer not connected goes back
        // to uTP now, whatever its TCP attempt did: some swarms answer only over uTP, and raced
        // peers stayed TCP-only for the rest of the wait (Arcane: 257 TCP attempts, all timed out,
        // the first new uTP peer 23 s later; owner log 12-17 09:14).
        if (after_ms < 0) {
            for (auto& [ep, r] : raced) {
                if (r.done) continue;
                auto range = t->find_peers(ep.address());
                for (auto it = range.first; it != range.second; ++it) {
                    lt::aux::torrent_peer* pe = *it;
                    if (pe->port != ep.port()) continue;
                    if (!pe->connection && !pe->supports_utp && int(pe->failcount) < max_fail) {
                        pe->supports_utp = true;
                        pe->last_connected = 0;
                    }
                    break;
                }
            }
            g_raced.erase(t->info_hash().get_best());
            return;
        }

        // Raced peers whose TCP attempt failed as well: back to uTP, retried now.
        for (auto& [ep, r] : raced) {
            if (r.done) continue;
            auto range = t->find_peers(ep.address());
            for (auto it = range.first; it != range.second; ++it) {
                lt::aux::torrent_peer* pe = *it;
                if (pe->port != ep.port()) continue;
                if (pe->connection) {
                    // Connected over TCP: the race worked, nothing more to do.
                    auto* c = static_cast<lt::aux::peer_connection*>(pe->connection);
                    if (!c->is_connecting() && !lt::aux::is_utp(c->get_socket())) r.done = true;
                    break;
                }
                // uTP cut (+1) and TCP failed (+1). Only while it's still a connect candidate:
                // the peer list counts those, and changing that here would upset its count.
                if (!pe->supports_utp && int(pe->failcount) >= r.failcount + 2) {
                    r.done = true;
                    if (int(pe->failcount) < max_fail) {
                        pe->supports_utp = true;
                        pe->last_connected = 0;
                    }
                }
                break;
            }
        }

        // Collected first: giving up on a connection changes the torrent's list of them.
        std::vector<std::shared_ptr<lt::aux::peer_connection>> slow;
        for (auto* p : *t) {
            if (p->is_disconnecting() || !p->is_connecting()) continue;
            if (!lt::aux::is_utp(p->get_socket())) continue;
            if (!p->m_settings.get_bool(lt::settings_pack::enable_outgoing_tcp)) continue;
            lt::aux::torrent_peer const* pi = p->peer_info_struct();
            if (!pi || !pi->supports_utp || pi->confirmed_supports_utp) continue;
            if (now - p->connected_time() < lt::milliseconds(after_ms)) continue;
            // Raced once already: this uTP attempt gets libtorrent's full timeout.
            if (raced.count(pi->ip())) continue;
            raced[pi->ip()] = raced_peer{ int(pi->failcount), false };
            slow.push_back(p->self());
        }
        for (auto& p : slow)
            if (!p->is_disconnecting() && p->is_connecting())
                p->connect_failed(lt::errors::make_error_code(lt::errors::timed_out));
    });
}

// Pieces of this torrent that libtorrent's own picker leaves alone: they stay wanted (peers keep
// unchoking us, the torrent isn't "finished"), but only blocks asked for above are downloaded.
// Riptide uses it while it fetches a video's header and index, so only those exact bytes come in.
// An empty list clears it.
void set_exact_only(lt::session_handle const& ses, lt::torrent_handle const& th, std::vector<int> pieces)
{
    auto impl = ses.native_handle();
    if (!impl) return;
    boost::asio::post(impl->get_context(), [th, pieces = std::move(pieces)]() {
        auto t = th.native_handle();
        if (!t || !t->valid_metadata()) return;
        auto& all = lt::aux::riptide_exact_only;
        if (pieces.empty()) { all.erase(t->info_hash()); return; }
        int const n = t->torrent_file().num_pieces();
        std::set<lt::piece_index_t> set;
        for (int p : pieces) if (p >= 0 && p < n) set.insert(lt::piece_index_t(p));
        if (set.empty()) all.erase(t->info_hash());
        else all[t->info_hash()] = std::move(set);
    });
}

} // namespace

extern "C" JNIEXPORT void JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_setExactOnly(JNIEnv* env, jclass,
    jlong ses, jlong th, jintArray pieces)
{
    auto* s = reinterpret_cast<lt::session_handle*>(ses);
    auto* h = reinterpret_cast<lt::torrent_handle*>(th);
    if (!s || !h) return;
    std::vector<int> v;
    if (pieces) {
        jsize const len = env->GetArrayLength(pieces);
        v.resize(std::size_t(len));
        if (len > 0) env->GetIntArrayRegion(pieces, 0, len, reinterpret_cast<jint*>(v.data()));
    }
    set_exact_only(*s, *h, std::move(v));
}

extern "C" JNIEXPORT void JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_requestRange(JNIEnv*, jclass,
    jlong ses, jlong th, jint piece, jint first, jint count, jint peers, jint overlap)
{
    auto* s = reinterpret_cast<lt::session_handle*>(ses);
    auto* h = reinterpret_cast<lt::torrent_handle*>(th);
    if (!s || !h) return;
    request_range(*s, *h, piece, first, count, peers, overlap);
}

extern "C" JNIEXPORT void JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_requestBlocks(JNIEnv*, jclass,
    jlong ses, jlong th, jint piece, jint first, jint count, jint peers)
{
    auto* s = reinterpret_cast<lt::session_handle*>(ses);
    auto* h = reinterpret_cast<lt::torrent_handle*>(th);
    if (!s || !h) return;
    request_blocks(*s, *h, piece, first, count, peers);
}

extern "C" JNIEXPORT void JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_requestSpan(JNIEnv*, jclass,
    jlong ses, jlong th, jint piece, jint first, jint count, jint peers, jint dup)
{
    auto* s = reinterpret_cast<lt::session_handle*>(ses);
    auto* h = reinterpret_cast<lt::torrent_handle*>(th);
    if (!s || !h) return;
    request_span(*s, *h, piece, first, count, peers, dup, 2, 0, 0);
}

extern "C" JNIEXPORT void JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_requestSpanFast(JNIEnv*, jclass,
    jlong ses, jlong th, jint piece, jint first, jint count, jint peers, jint dup,
    jint copies, jint rescue, jint slowMs)
{
    auto* s = reinterpret_cast<lt::session_handle*>(ses);
    auto* h = reinterpret_cast<lt::torrent_handle*>(th);
    if (!s || !h) return;
    request_span(*s, *h, piece, first, count, peers, dup, copies, rescue, slowMs);
}

extern "C" JNIEXPORT void JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_raceTcp(JNIEnv*, jclass,
    jlong ses, jlong th, jint afterMs)
{
    auto* s = reinterpret_cast<lt::session_handle*>(ses);
    auto* h = reinterpret_cast<lt::torrent_handle*>(th);
    if (!s || !h) return;
    race_tcp(*s, *h, afterMs);
}

// riptide.9 (Riptide P52, storage limit smaller than the video): forget [pieces] this torrent has,
// so their space can be given back while it plays (the file stays, with holes). The same calls
// libtorrent makes when a piece it had turns out bad: the picker marks it missing (wanted again
// later by a seek there), the counters follow, and a finished torrent is downloading again. Peers
// were told we had these pieces; their requests for them are now rejected (libtorrent checks
// have_piece before reading), never answered with the holes' zeros.
void forget_pieces(lt::session_handle const& ses, lt::torrent_handle const& th, std::vector<int> pieces)
{
    auto impl = ses.native_handle();
    if (!impl) return;
    boost::asio::post(impl->get_context(), [th, pieces = std::move(pieces)]() {
        auto t = th.native_handle();
        if (!t || !t->valid_metadata()) return;
        int const num_pieces = t->torrent_file().num_pieces();
        t->need_picker();
        auto& picker = t->picker();
        int n = 0;
        for (int p : pieces) {
            if (p < 0 || p >= num_pieces) continue;
            lt::piece_index_t const pi(p);
            if (!picker.have_piece(pi)) continue;
            picker.we_dont_have(pi);
            ++n;
        }
        if (n == 0) return;
        t->update_gauge();
        t->update_want_peers();
        if (!t->is_finished() && (t->state() == lt::torrent_status::finished || t->state() == lt::torrent_status::seeding))
            t->set_state(lt::torrent_status::downloading);
        t->state_updated();
        t->set_need_save_resume(lt::torrent_handle::if_download_progress);
    });
}

extern "C" JNIEXPORT void JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_forgetPieces(JNIEnv* env, jclass,
    jlong ses, jlong th, jintArray pieces)
{
    auto* s = reinterpret_cast<lt::session_handle*>(ses);
    auto* h = reinterpret_cast<lt::torrent_handle*>(th);
    if (!s || !h || !pieces) return;
    jsize const len = env->GetArrayLength(pieces);
    std::vector<int> v(static_cast<std::size_t>(len));
    if (len > 0) env->GetIntArrayRegion(pieces, 0, len, reinterpret_cast<jint*>(v.data()));
    forget_pieces(*s, *h, std::move(v));
}

// riptide.9: give [length] bytes of [path] from [offset] back to the file system, leaving the file
// its size (reads there give zeros). Linux/Android: fallocate PUNCH_HOLE; Windows: the file made
// sparse, then FSCTL_SET_ZERO_DATA. False where the file system can't (the bytes stay).
#ifdef _WIN32
#include <windows.h>
#include <winioctl.h>
#else
#include <fcntl.h>
#include <unistd.h>
#include <linux/falloc.h>
#endif

extern "C" JNIEXPORT jboolean JNICALL
Java_org_libtorrent4j_swig_RiptideExtra_punchHole(JNIEnv* env, jclass, jstring path, jlong offset, jlong length)
{
    if (!path || offset < 0 || length <= 0) return JNI_FALSE;
    bool ok = false;
#ifdef _WIN32
    jchar const* w = env->GetStringChars(path, nullptr);
    if (!w) return JNI_FALSE;
    std::wstring wp(reinterpret_cast<wchar_t const*>(w), std::size_t(env->GetStringLength(path)));
    env->ReleaseStringChars(path, w);
    HANDLE f = CreateFileW(wp.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (f != INVALID_HANDLE_VALUE) {
        DWORD bytes = 0;
        FILE_SET_SPARSE_BUFFER sparse{TRUE};
        DeviceIoControl(f, FSCTL_SET_SPARSE, &sparse, sizeof(sparse), nullptr, 0, &bytes, nullptr);
        FILE_ZERO_DATA_INFORMATION z;
        z.FileOffset.QuadPart = offset;
        z.BeyondFinalZero.QuadPart = offset + length;
        ok = DeviceIoControl(f, FSCTL_SET_ZERO_DATA, &z, sizeof(z), nullptr, 0, &bytes, nullptr) != 0;
        CloseHandle(f);
    }
#else
    char const* p = env->GetStringUTFChars(path, nullptr);
    if (!p) return JNI_FALSE;
    int const fd = open(p, O_RDWR);
    env->ReleaseStringUTFChars(path, p);
    if (fd >= 0) {
        ok = fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, off_t(offset), off_t(length)) == 0;
        close(fd);
    }
#endif
    return ok ? JNI_TRUE : JNI_FALSE;
}
