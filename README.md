# Libtorrent4j-block-request

[libtorrent4j](https://github.com/aldenml/libtorrent4j) 2.1.0-39, built from source with one
addition for [Riptide](https://github.com/AeraDawn/Riptide-TorrentStreaming):

```java
org.libtorrent4j.swig.RiptideExtra.requestBlocks(session, handle, piece, first, count, peers)
```

It asks the fastest peers that have `piece` for blocks `[first, first + count)` straight away,
marked time-critical. Riptide uses it when it starts playing or seeks, so the blocks the player
is waiting on are the first ones to arrive.

Also in `RiptideExtra` (from 2.1.0-39-riptide.4 and .5):
- `requestRange(..., peers, overlap)`: a longer range dealt out between peers (the video's index).
- `requestSpan(session, handle, piece, first, count, peers, dup)`: the next `count` blocks across
  pieces, each from the peer expected to deliver it soonest (queued blocks over speed); the first
  `dup` go to the two soonest peers. For the start of playback and after a seek.
- `requestSpanFast(..., peers, dup, copies, rescue, slowMs)` (riptide.8): `requestSpan` for the
  fastest start. The first `dup` blocks are on order from `copies` peers in all (one more while no
  peer is fast yet); of the first `rescue` blocks, one not expected within `slowMs` (slow or snubbed
  peer, timed-out request) is also asked from a peer that should bring it in under half that time.
  Snubbed peers get no new blocks while others can take them.
- `forgetPieces(session, handle, pieces)` (riptide.9): the torrent no longer has these pieces
  (as when a stored piece fails its check); peers' requests for them are rejected. With
  `punchHole(path, offset, length)` (fallocate PUNCH_HOLE on Linux/Android, sparse zero-data on
  Windows), lets an app stream a file bigger than its storage limit. riptide.9 also makes
  `requestSpanFast` treat a peer that has sent nothing for `slowMs` as stuck, and caps the first
  blocks one peer may hold at 32 (512 KB).
- `raceTcp(session, handle, afterMs)`: ends the torrent's uTP connection attempts with no answer
  after `afterMs` the way a timeout would, so libtorrent reconnects over TCP at once instead of
  after its 3 s uTP timeout.
- `setExactOnly(session, handle, int[] pieces)` (riptide.6): pieces libtorrent's own picker skips.
  They stay wanted (peers stay unchoked, the torrent isn't finished), but only blocks asked for
  with the calls above come in. Used while a video's header and index are fetched. Empty clears.

The changes inside libtorrent are `patch/libtorrent-exact-only.patch` (request_blocks.cpp: skip
those pieces when picking blocks for a peer) and, from riptide.10, `patch/libtorrent-try-again.patch`
(torrent.cpp: a momentary disk error, "Try again" or "Interrupted", no longer stops the torrent and
drops its peers; the failed block is downloaded again). Nothing else in libtorrent or libtorrent4j is changed.

- `patch/riptide_jni.cpp`: the native side, compiled into `libtorrent4j.so` / `libtorrent4j.dll`.
- `patch/RiptideExtra.java`: the Java side, added to the libtorrent4j jar.

## Builds

Every push builds Android (armeabi-v7a, arm64-v8a, x86, x86_64), Windows x86_64 and Linux
x86_64 (for Riptide's CI tests), and checks
that the new function is exported, then publishes the version in `VERSION` (with the same
artifact names as upstream) to the `maven` branch, unless it's already there:

```kotlin
// settings.gradle.kts
maven("https://raw.githubusercontent.com/AeraDawn/libtorrent4j-block-request/maven") {
    content { includeGroup("org.libtorrent4j") }
}
// build.gradle.kts
implementation("org.libtorrent4j:libtorrent4j:2.1.0-39-riptide.1")
implementation("org.libtorrent4j:libtorrent4j-android-arm:2.1.0-39-riptide.1")
```

## License

libtorrent4j is MIT licensed (LICENSE-libtorrent4j.md) and libtorrent is BSD licensed. The
patch is released under the same MIT terms.
