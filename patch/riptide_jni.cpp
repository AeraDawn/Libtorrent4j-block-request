// Riptide's addition to libtorrent4j: ask particular peers for particular blocks, now.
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

#include "libtorrent/session_handle.hpp"
#include "libtorrent/torrent_handle.hpp"
#include "libtorrent/aux_/session_impl.hpp"
#include "libtorrent/aux_/torrent.hpp"
#include "libtorrent/aux_/peer_connection.hpp"
#include "libtorrent/aux_/piece_picker.hpp"
#include "libtorrent/piece_block.hpp"
#include <boost/asio/post.hpp>

namespace lt = libtorrent;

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

} // namespace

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
