# Single-status disk writes on 100,000 rows

The median of the first 21 individually flushed status edits fell from **0.707 ms to 0.393 ms** in five paired runs. A longer series of 501 edits showed a smaller difference, from 0.516 ms to 0.500 ms. The main gain occurs near the start of a new journal.

## Why the first edits slowed down

The [previous benchmark](dart-restore.md) measured 0.469 ms per status before checkpoint packing and 0.759 ms afterwards. The two checkpoint sizes end at different offsets within a 16 KiB page. On the tested Apple M4 with the Samsung990P APFS volume over USB, flushing near the end of a page took longer.

The [offset probe](../dart/benchmark/append.dart) wrote identical 200-byte records directly through Dart file APIs. It varied the file length independently of the checkpoint codec. These are the first 21 medians for the regular append mode.

| File length, bytes | Offset in 16 KiB page | Flush alone, µs | Open through close, µs |
| ---: | ---: | ---: | ---: |
| 4,277,922 (original checkpoint) | 1,698 | 350 | 450 |
| 4,289,118 | 12,894 | 619 | 698 |
| 1,602,142 (packed checkpoint) | 12,894 | 621 | 720 |
| 1,590,946 | 1,698 | 346 | 433 |
| 1,589,248 | 0 | 320 | 376 |

Moving the start offset reproduced the slowdown with both file sizes. The raw probe also includes the write-only mode and all 165 writes per configuration as aggregate timings. Results depend on the filesystem, hardware and current load.

## Change

The native store requests 16 KiB alignment on macOS and iOS. When writing a new checkpoint, the cache counts UTF-8 bytes and includes trailing JSON spaces in the existing checksum. Padding must fit within 1% of the original size and leave at least one page for future writes within `maxBytes`. The benchmark added 3,490 bytes once, increasing the checkpoint from 1,602,142 to 1,605,632 bytes. Each status still writes a median of 200 bytes, with the length check and flush before completion.

Existing files remain readable and keep their current offsets until the next checkpoint. The usual `ViewCache(FileSnapshotStore(directory), scope: scope)` call is unchanged. Implementations of `SnapshotStore` or `AppendSnapshotStore` need no changes. A class that directly implements the concrete `FileSnapshotStore` interface must provide the new `journalAlignment` getter. Return 1 for no padding. Subclasses inherit the default.

## Paired results

| Metric | Before, ms | After, ms |
| --- | ---: | ---: |
| Single status, p50 | 0.707 | 0.393 |
| Single status, p95 | 0.822 | 0.539 |
| Move one row | 0.781 | 0.425 |
| 32 changes in one replay | 0.498 | 0.582 |
| Nine frames in one save | 0.620 | 0.754 |
| Initial checkpoint save | 80.913 | 80.287 |
| Restore after 36 saves | 44.104 | 40.923 |
| 501 additional status saves, p50 | 0.516 | 0.500 |
| 501 additional status saves, p95 | 0.763 | 0.757 |
| Restore after those additional saves | 52.516 | 53.240 |

The journal still grows through every page offset. The two grouped writes later in the sequence slowed down. Total journal payload for the standard run remained 18,239 bytes. In a separate 15-open test, median restore was 35.556 → 34.631 ms for the base and 42.053 → 43.170 ms with the journal. These runs show similar restore performance with normal variation. The earlier published single-open median was 39.067 ms.

## Reproduction

Dart 3.14.0 native AOT on macOS arm64. Compare [baseline](https://github.com/WIKKIwk/deltasync/tree/0b51851/dart) and [updated client](https://github.com/WIKKIwk/deltasync/tree/c1ef771/dart) with the [same disk benchmark](../dart/benchmark/disk.dart). The standard and sustained tests each ran five pairs, reversing the execution order every pair. Values are medians of per-process measurements. The separate restore mode ran three pairs with five opens at each stage per process. Every run compares the full ordered view and cursor, then checks logout. Timings include flush and exclude the client timer, network and SQL. No OS page cache eviction was attempted. The iOS path was not measured on a device. See [recorded results](dart-write.json).

Run in `dart/` with an existing directory on the target drive.

```sh
dart pub get
dart compile exe benchmark/append.dart -o /tmp/ds-offsets
/tmp/ds-offsets /path/to/directory
dart compile exe benchmark/disk.dart -o /tmp/ds-disk
/tmp/ds-disk /path/to/directory
/tmp/ds-disk /path/to/directory --sustained
/tmp/ds-disk /path/to/directory --restore
```
