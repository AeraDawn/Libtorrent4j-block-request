package org.libtorrent4j.swig;

/** Riptide's addition: ask the fastest peers for exactly these blocks, now (see riptide_jni.cpp). */
public final class RiptideExtra {
    private RiptideExtra() {}

    private static native void requestBlocks(long session, long handle, int piece, int first, int count, int peers);

    /** Blocks [first, first + count) of [piece], from up to [peers] of the fastest peers that have it. */
    public static void requestBlocks(session_handle session, torrent_handle handle, int piece, int first, int count, int peers) {
        requestBlocks(session_handle.getCPtr(session), torrent_handle.getCPtr(handle), piece, first, count, peers);
    }

    private static native void requestRange(long session, long handle, int piece, int first, int count, int peers, int overlap);

    /**
     * Blocks [first, first + count) of [piece], dealt out between up to [peers] of the fastest
     * peers that have it (each block from one of them; the last [overlap] from all).
     */
    public static void requestRange(session_handle session, torrent_handle handle, int piece, int first, int count, int peers, int overlap) {
        requestRange(session_handle.getCPtr(session), torrent_handle.getCPtr(handle), piece, first, count, peers, overlap);
    }

    private static native void requestSpan(long session, long handle, int piece, int first, int count, int peers, int dup);

    /**
     * The next [count] blocks from block [first] of [piece] on, across pieces: each from the peer
     * expected to deliver it soonest (of up to [peers] fastest unchoked peers). Blocks already on
     * order elsewhere are skipped, except the first [dup], which go to the two soonest peers.
     */
    public static void requestSpan(session_handle session, torrent_handle handle, int piece, int first, int count, int peers, int dup) {
        requestSpan(session_handle.getCPtr(session), torrent_handle.getCPtr(handle), piece, first, count, peers, dup);
    }

    private static native void requestSpanFast(long session, long handle, int piece, int first, int count, int peers, int dup, int copies, int rescue, int slowMs);

    /**
     * riptide.8: requestSpan, plus: the first [dup] blocks on order from [copies] peers in all (one
     * more while no peer is fast yet), and of the first [rescue] blocks, one not expected for
     * [slowMs] is also asked from a peer that should deliver it in under half that time.
     */
    public static void requestSpanFast(session_handle session, torrent_handle handle, int piece, int first, int count, int peers, int dup, int copies, int rescue, int slowMs) {
        requestSpanFast(session_handle.getCPtr(session), torrent_handle.getCPtr(handle), piece, first, count, peers, dup, copies, rescue, slowMs);
    }

    private static native void forgetPieces(long session, long handle, int[] pieces);

    /**
     * riptide.9: the torrent no longer has these pieces (wanted again if asked for later); peers'
     * requests for them are rejected. For giving their space back while a stream plays.
     */
    public static void forgetPieces(session_handle session, torrent_handle handle, int[] pieces) {
        forgetPieces(session_handle.getCPtr(session), torrent_handle.getCPtr(handle), pieces);
    }

    /** riptide.9: frees [length] bytes of [path] from [offset] (a hole; the file keeps its size). False if the file system can't. */
    public static native boolean punchHole(String path, long offset, long length);

    private static native void raceTcp(long session, long handle, int afterMs);

    /**
     * Ends this torrent's uTP connection attempts that have had no answer for [afterMs]: the peer is
     * marked TCP-only and reconnected over TCP at once (libtorrent's own fallback, without its 3 s wait).
     * riptide.9: a negative [afterMs] ends racing for this torrent: raced peers not connected go back to uTP.
     */
    public static void raceTcp(session_handle session, torrent_handle handle, int afterMs) {
        raceTcp(session_handle.getCPtr(session), torrent_handle.getCPtr(handle), afterMs);
    }

    private static native void setExactOnly(long session, long handle, int[] pieces);

    /**
     * Pieces libtorrent's own picker leaves alone: still wanted (peers stay, the torrent isn't
     * finished), but only blocks asked for with the calls above are downloaded. Empty clears it.
     */
    public static void setExactOnly(session_handle session, torrent_handle handle, int[] pieces) {
        setExactOnly(session_handle.getCPtr(session), torrent_handle.getCPtr(handle), pieces);
    }
}
