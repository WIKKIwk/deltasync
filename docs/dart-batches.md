# Grouped and sustained writes on 100,000 rows

In the extended workloads, median save time fell by 42% for a replay of 32 changes, 43% for nine messages saved together and 46% for individually flushed status edits. A single status in the original workload took 0.373 ms. Standard restore stayed near 40 ms.

## Results

| Workload per process | Before p50, ms | After p50, ms | Before p95, ms | After p95, ms |
| --- | ---: | ---: | ---: | ---: |
| 61 groups of 32 changes | 0.628 | 0.366 | 0.963 | 0.427 |
| 61 groups of nine messages | 0.611 | 0.348 | 0.963 | 0.410 |
| 501 separate status saves | 0.513 | 0.277 | 0.771 | 0.341 |
| First 21 single status saves | 0.375 | 0.373 | 0.452 | 0.450 |
| First five 32-change saves | 0.560 | 0.365 | 0.769 | 0.428 |
| First five nine-message saves | 0.773 | 0.376 | 0.985 | 0.421 |
| First five moves | 0.387 | 0.401 | 0.483 | 0.480 |

The [previous report](dart-write.md) recorded 0.393 ms for a single status, 0.582 ms for the first 32-change groups, 0.754 ms for nine-message groups, 0.500 ms for sustained saves and 40.923 ms for standard restore. The tables use a fresh baseline paired with the updated client.

| Run | Before restore, ms | After restore, ms | Before logout, ms | After logout, ms | New file count | Content bytes, both versions |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 40.298 | 39.918 | 0.222 | 0.415 | 6 | 1,623,871 |
| Extended groups | 52.822 | 53.764 | 0.220 | 1.495 | 46 | 1,777,603 |
| Sustained | 52.478 | 53.658 | 0.244 | 1.284 | 37 | 1,725,941 |

The baseline used one file. Reading longer journals added about 1 ms and deleting more files took longer. Filesystem metadata and allocation rounding may increase disk usage even when content bytes match. A separate 15-open check measured 34.698 → 33.704 ms for the checkpoint alone and 43.272 → 42.155 ms after the standard journal.

## Implementation and limits

Use the existing `ViewCache(FileSnapshotStore(directory), scope: scope)` setup. The store still checks UTF-8 byte offsets, appends complete records and awaits a flush for each save. The standard workload writes the same 18,239 journal bytes. No extra timer, dependency or migration is needed.

The earlier alignment optimization spaced the first write at a page boundary. As the journal grew, partial-page flushes became slower on the measured APFS volume. On macOS and iOS the store now starts the next segment once the used part of the page reaches 3 KiB on a base file of at least one page. Each later segment rolls over after reaching 3 KiB. A large record stays intact. At 128 segments, the final file continues growing until the next checkpoint. The speedup can diminish past this cap. Other platforms continue writing one file by default.

The optional `.snapshot.parts` directory belongs to its matching checkpoint. Segment names are logical byte offsets. Restore reads segments in groups of up to 16 and replays only the verified prefix. An offset gap or damaged record forces a fresh checkpoint on the next save. Full replacement and logout remove the old segments. Keep one writer per scope. Older clients only see the main file and may need a server replay after a downgrade.

## Method

The [same benchmark](../dart/benchmark/disk.dart) ran with the [previous client](https://github.com/WIKKIwk/deltasync/tree/7cb2ca3/dart) and [segmented client](https://github.com/WIKKIwk/deltasync/tree/56486af/dart). The host was an Apple M4 running macOS arm64 with Dart 3.14.0 native AOT and the Samsung990P APFS volume over USB. iOS device performance was not measured.

The first three modes each ran five pairs with alternating execution order. Tables show medians of per-process results. The p95 estimates for five operations are their maxima. The repeated restore mode ran three pairs with five fresh readers per stage. OS page caches remained enabled. [Recorded timings](dart-batches.json) include file counts and byte totals.

The standard mode performs 36 saves after the initial checkpoint. Each extended mode starts with that workload and adds either the two groups of 61 saves or 501 status saves. Timers include serialization, checksum and file flush after RAM replay. Every run checks the resulting byte count, all rows, order and cursor after reopening, then verifies that logout leaves the directory empty.

Run these commands from `dart/` at each revision with an existing directory on the target drive.

```sh
dart pub get
dart compile exe benchmark/disk.dart -o /tmp/ds-disk
/tmp/ds-disk /path/to/directory
/tmp/ds-disk /path/to/directory --grouped
/tmp/ds-disk /path/to/directory --sustained
/tmp/ds-disk /path/to/directory --restore
```
