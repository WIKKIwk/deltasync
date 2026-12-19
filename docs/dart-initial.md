# Restoring 100,000 rows before the first journal entry

The median journal-free restore fell from **33.556 ms to 19.102 ms** in the existing repeated-open benchmark, a 43% reduction. With a fresh process for each read, the median fell from **33.036 ms to 19.596 ms**. Both versions read the same 1,605,632-byte file in the fresh-process test.

## Restore and first edit

| Measurement | Before | After |
| --- | ---: | ---: |
| Checkpoint only, 15 fresh processes | 33.036 ms | 19.596 ms |
| First RAM edit, fresh process | 40 µs | 43 µs |
| Checkpoint only, 15 repeated opens | 33.556 ms | 19.102 ms |
| First RAM edit, repeated opens | 16 µs | 15 µs |
| With 36 journal batches, 15 repeated opens | 39.191 ms | 21.679 ms |
| First RAM edit with journal, repeated opens | 4 µs | 4 µs |

The [previous report](dart-recovery.md) recorded 34.817 ms for a checkpoint alone and 41.166 ms with the standard journal. The tables use freshly paired measurements against the preceding client. Each reader validates the full ordered view and cursor. A timed edit runs before verification to expose work deferred until the first update.

## Other operations

| Workload | Restore before, ms | Restore after, ms | Logout before, ms | Logout after, ms |
| --- | ---: | ---: | ---: | ---: |
| Standard, 36 batches | 35.773 | 25.395 | 0.335 | 0.333 |
| Grouped, 158 batches | 39.999 | 20.980 | 0.616 | 0.600 |
| Sustained, 537 batches | 40.477 | 23.999 | 0.832 | 0.838 |
| Long, 2,037 batches | 47.779 | 31.527 | 2.358 | 2.370 |

| Save operation | Before, ms | After, ms |
| --- | ---: | ---: |
| Initial checkpoint | 79.537 | 71.858 |
| One status, first 21 | 0.375 | 0.376 |
| 32 changes, first five | 0.352 | 0.363 |
| Nine frames, first five | 0.336 | 0.343 |
| Move, first five | 0.410 | 0.395 |
| 61 groups of 32 changes | 0.336 | 0.340 |
| 61 groups of nine frames | 0.280 | 0.281 |
| 501 separate updates | 0.273 | 0.273 |
| 2,001 separate updates | 0.271 | 0.272 |

File counts and stored bytes matched in every paired workload. Some medians increased slightly. The largest increase in the save table was 0.011 ms, and long logout increased by 0.012 ms. The separate RAM benchmark measured 56.767 → 44.165 ms to decode a live snapshot, 2.083 → 2.208 µs for one field edit and 21.583 → 22.167 µs for 32 edits. These short tests describe this machine and workload. [Measurements](dart-initial.json) include per-run disk percentiles and individual initial-load samples.

## Implementation

Keep the same `ViewCache(FileSnapshotStore(directory), scope: scope)` setup. Existing cache files, byte limits and wire frames are unchanged. No new dependency or migration is needed.

- Restore counts the UTF-8 checkpoint bytes already prepared for verification. The scoped key and the stored hex digest occupy the same number of bytes. Only the journal suffix needs a separate byte count.
- On macOS and iOS with the CommonCrypto symbol available, the library uses the system SHA-256 function for checkpoint inputs from 64 KiB through 4 MiB. Other sizes and platforms use the existing Dart implementation. Tests compare digests at both boundaries, including offset buffers and multibyte data. The benchmark was run on macOS. iOS device performance remains unmeasured.
- The snapshot builder fills each private 32-slot page in order. It builds short immutable lists for index buckets of up to eight IDs. Larger buckets use maps, as do buckets after their first membership change. Updates retain copy-on-write isolation. These index changes apply to both native and web clients.

## Reproduction

Dart 3.14.0 native AOT on macOS arm64, Apple M4, Samsung990P APFS volume over USB. The [baseline](https://github.com/WIKKIwk/deltasync/tree/32e73e5/dart) and [updated client](https://github.com/WIKKIwk/deltasync/tree/111661e/dart) use the same [first-load](../dart/benchmark/initial.dart), [disk](../dart/benchmark/disk.dart) and [RAM](../dart/benchmark/ram.dart) programs.

The baseline wrote the initial file once. Fifteen alternating pairs of new reader processes timed only the load, excluding process launch, fixture generation and subsequent verification. The OS file cache remained enabled. A reverse compatibility check also read an updated client's file with the old client. Repeated opens use three pairs with five opens per stage. The standard, grouped, sustained and long modes use five pairs each. RAM uses three pairs. Summary figures are medians of process results, except the repeated-open table which pools the 15 observations.

From `dart/` at each revision, compile the readers with distinct output paths. Prepare an empty scratch directory once with the baseline executable and reuse it across reader invocations.

```sh
dart pub get
dart compile exe benchmark/initial.dart -o /tmp/ds-initial
dart compile exe benchmark/disk.dart -o /tmp/ds-disk
dart compile exe benchmark/ram.dart -o /tmp/ds-ram
/tmp/ds-initial --prepare /path/to/empty-directory
/tmp/ds-initial /path/to/empty-directory
/tmp/ds-disk /path/to/volume --restore
/tmp/ds-disk /path/to/volume
/tmp/ds-disk /path/to/volume --grouped
/tmp/ds-disk /path/to/volume --sustained
/tmp/ds-disk /path/to/volume --long
/tmp/ds-ram
```
