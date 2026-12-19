# Dart disk restore on 100,000 rows

With 36 journal batches, median restore time went from **124.063 ms to 39.067 ms** in the original disk workload. The [previous report](dart-disk.md) recorded 123.955 ms on the same workload. Each load returned the full ordered view at revision 231, ready for replay and marked offline.

## Same workload, freshly measured

| Metric | Previous client | New client |
| --- | ---: | ---: |
| Restore after 36 saves | 124.063 ms | 39.067 ms |
| Initial checkpoint save | 176.585 ms | 77.901 ms |
| Initial checkpoint size | 4,277,922 B | 1,602,142 B |
| File size including journal | 4,296,161 B | 1,620,381 B |
| Journal bytes written | 18,239 B | 18,239 B |
| Process peak RSS | 215.4 MiB | 204.4 MiB |
| Save one status | 0.469 ms | 0.759 ms |
| Save one 32-change replay | 0.761 ms | 0.505 ms |
| Save nine frames together | 0.863 ms | 0.628 ms |
| Save one move | 0.386 ms | 0.776 ms |

Restore was 3.18× faster and the file used 62.3% less space. Single status and move saves took longer in these runs. The appended byte counts stayed the same. Each save includes a file flush. These short runs do not isolate the cause of timing differences. RSS covers the full process including fixture generation and correctness checks.

## Repeated opens

A separate run mode opens a new store and cache five times per stage, per process. Across three processes the medians of 15 observations per stage were as follows.

| Operation | Previous client | New client |
| --- | ---: | ---: |
| Checkpoint alone | 108.136 ms | 34.043 ms |
| Checkpoint plus 36 batches | 117.752 ms | 45.065 ms |
| First in-memory edit after checkpoint | 15 µs | 17 µs |
| First in-memory edit after journal | 5 µs | 4 µs |

The first edit targets ID 1 after each load, before verification walks the list. The benchmark checks the update, then compares all ordered rows and the cursor with the original view outside the timer. It also checks that logout removes the file. A fresh cache instance still benefits from the operating system's file cache. No physical cold boot was simulated.

## Compatibility and implementation

Keep using `ViewCache(FileSnapshotStore(directory), scope: scope)`. No new dependency or manual migration is needed. Existing object checkpoints and their journals remain readable. The new layout takes effect at the next full save. An older client can treat a new checkpoint as a cache miss.

- Adjacent rows with identical ordered keys share one set of names per block of up to 128 rows. Isolated layouts keep their own fields. Savings depend on how often the field names repeat.
- Immutable row maps use offsets into each block. Nested data remains read-only. The in-memory index allocates dense slots, routes IDs directly to buckets and assembles parent pages before publication. Live snapshots use the same index builder.
- Checksums, cursor and ID validation, scope, expiry and recovery from a partial journal remain in place. The wire protocol stays at v1. The existing replay path still validates order changes.

## Reproduction

The [benchmark](../dart/benchmark/disk.dart) is identical at the [baseline](https://github.com/WIKKIwk/deltasync/tree/532f5db/dart) and [new revision](https://github.com/WIKKIwk/deltasync/tree/adf1ea1/dart). Dart 3.14.0 native AOT ran on Apple M4, macOS arm64, using the Samsung990P volume. Each mode ran three alternating pairs. The first table uses medians of the per-process values, including per-process medians for repeated saves. [Raw measurements](dart-restore.json) include all load samples and first edits.

Run from `dart/` at each linked revision. Supply an existing directory on the target volume. Each invocation creates and removes its own temporary directory.

```sh
dart pub get
dart compile exe benchmark/disk.dart -o /tmp/deltasync-restore
/usr/bin/time -l /tmp/deltasync-restore /path/to/benchmark-directory
/tmp/deltasync-restore /path/to/benchmark-directory --restore
```
