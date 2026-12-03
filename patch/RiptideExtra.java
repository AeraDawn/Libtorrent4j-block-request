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
}
