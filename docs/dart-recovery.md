# Long journal recovery and logout on 100,000 rows

With 2,037 individually flushed batches, median restore time fell from **63.027 ms to 47.856 ms** and logout from **3.812 ms to 2.390 ms**. The 2,001 additional status saves took 0.273 ms each at the median. Logout still waits for deletion to finish.

## Paired results

| Workload | Batches | Restore before, ms | Restore after, ms | Logout before, ms | Logout after, ms | Files before → after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | 36 | 41.628 | 34.369 | 0.444 | 0.351 | 6 → 3 |
| Grouped | 158 | 57.145 | 40.766 | 1.578 | 0.640 | 46 → 14 |
| Sustained | 537 | 57.677 | 41.302 | 1.493 | 0.881 | 37 → 21 |
| Long | 2,037 | 63.027 | 47.856 | 3.812 | 2.390 | 129 → 78 |

The [previous report](dart-batches.md) measured 53.764 ms restore and 1.495 ms logout for grouped writes, and 53.658 ms and 1.284 ms for sustained writes. This report reruns the baseline on the same drive alongside the updated client. The 2,037-batch workload is new.

| Save operation | Before p50, ms | After p50, ms | Before p95, ms | After p95, ms |
| --- | ---: | ---: | ---: | ---: |
| One status, first 21 | 0.383 | 0.373 | 0.478 | 0.423 |
| 32 changes, first five | 0.384 | 0.368 | 0.422 | 0.472 |
| Nine frames, first five | 0.367 | 0.341 | 0.441 | 0.346 |
| Move, first five | 0.413 | 0.391 | 0.474 | 0.464 |
| 61 groups of 32 changes | 0.381 | 0.340 | 0.445 | 0.399 |
| 61 groups of nine frames | 0.356 | 0.293 | 0.413 | 0.352 |
| 501 separate status saves | 0.275 | 0.275 | 0.354 | 0.356 |
| 2,001 separate status saves | 0.276 | 0.273 | 0.359 | 0.327 |

Median edit times held steady or improved. The p95 for the first five 32-change saves rose by 0.050 ms. With five samples this statistic is the maximum. A separate 15-open check measured 32.992 → 34.817 ms for a bare checkpoint and 42.143 → 41.166 ms with the standard journal.

## How to use it

Keep the same `ViewCache(FileSnapshotStore(directory), scope: scope)` setup. No migration, new dependency or extra cleanup call is needed. Continue to await `close(clearCache: true)` on logout and handle deletion errors.

- When each revision sets one scalar on one row and the field name stays the same, the entire batch stores a single base revision, final cursor and field name, followed by ordered ID/value pairs. Restore validates the epoch, revision range, IDs and values before publishing. Repeated IDs retain their edit order. Other changes use the existing frame list.
- The full SHA-256 journal checksum uses 44 Base64 characters instead of 64 hex characters. Checkpoints and storage keys keep their existing format. The reader accepts old, new and mixed journals. On downgrade the earlier reader may stop at its last recognized batch and request a replay.
- Restore reuses an immutable order subtree's fingerprint for either of its two most recent distinct incoming states. Repeated moves in the benchmark benefit from this. Previously unseen order prefixes still require validation.
- Long-run content size including the checkpoint fell from 2,035,257 to 1,847,716 bytes. Fewer files reduce deletion work. Existing files stay intact until a normal checkpoint replacement or logout. Older files do not shrink just by opening them. Savings vary with the share of scalar edits. Segment counts and delete times here apply to the tested macOS store.

## Reproduction

The [same benchmark](../dart/benchmark/disk.dart) ran at the [baseline](https://github.com/WIKKIwk/deltasync/tree/f676e65/dart) and [updated client](https://github.com/WIKKIwk/deltasync/tree/042ba35/dart). The host was an Apple M4 running macOS arm64 with Dart 3.14.0 native AOT and a Samsung990P APFS volume over USB. No iOS device was measured.

Each workload ran five alternating pairs. Tables report medians of per-process measurements. The repeated-open mode ran three pairs with five opens per stage. The OS file cache remained enabled. A new store and cache loaded all rows in order and verified the full cursor. The benchmark checks the saved byte count and an empty directory after logout. Save timings include flush and exclude RAM replay, the save timer and network I/O. [Recorded measurements](dart-recovery.json) include individual load and logout times.

Run from `dart/` at each revision with an existing directory on the target drive.

```sh
dart pub get
dart compile exe benchmark/disk.dart -o /tmp/ds-recovery
/tmp/ds-recovery /path/to/directory
/tmp/ds-recovery /path/to/directory --grouped
/tmp/ds-recovery /path/to/directory --sustained
/tmp/ds-recovery /path/to/directory --long
/tmp/ds-recovery /path/to/directory --restore
```
