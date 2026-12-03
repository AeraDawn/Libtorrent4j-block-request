# Libtorrent4j-block-request

[libtorrent4j](https://github.com/aldenml/libtorrent4j) 2.1.0-39, built from source with one
addition for [Riptide](https://github.com/AeraDawn/Riptide-TorrentStreaming):

```java
org.libtorrent4j.swig.RiptideExtra.requestBlocks(session, handle, piece, first, count, peers)
```

It asks the fastest peers that have `piece` for blocks `[first, first + count)` straight away,
marked time-critical. Riptide uses it when it starts playing or seeks, so the blocks the player
is waiting on are the first ones to arrive. Nothing else in libtorrent or libtorrent4j is changed.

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
