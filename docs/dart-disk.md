# Incremental Dart disk cache

These results cover the initial journal implementation. The [subsequent restore benchmark](dart-restore.md) measures the new checkpoint layout against this revision.

A single field update on 100,000 rows took 0.453 ms to persist, down from 180.147 ms. The client wrote 200 bytes instead of 4,277,925 bytes for the median edit. Reopening the cache took 6.794 ms longer after 36 saves.

## Native AOT on Apple M4 with the Samsung990P volume

| Operation | Before, ms | After, ms | Before, bytes written | After, bytes written |
| --- | ---: | ---: | ---: | ---: |
| Initial checkpoint | 176.868 | 176.250 | 4,277,922 | 4,277,922 |
| One status | 180.147 | 0.453 | 4,277,925 | 200 |
| 32 changes in one replay | 179.714 | 0.814 | 4,278,032 | 1,339 |
| Nine frames in one save | 179.682 | 0.868 | 4,278,032 | 1,161 |
| Move first to last or back | 180.470 | 0.382 | 4,278,032 | 312 |
| Restore from a fresh cache instance | 117.161 | 123.955 | 0 | 0 |
| Logout and delete | 0.300 | 0.359 | 0 | 0 |

After the initial checkpoint, 36 saves wrote 154,006,930 bytes before and 18,239 bytes after, a 99.988% reduction in application writes. The file grew to 4,296,161 bytes compared with 4,278,032 bytes previously. A larger file and the cost of replay at startup are the trade-offs. Median whole-process CPU time went from 3.73 to 0.49 seconds and peak RSS from 214.8 to 215.4 MiB. Those figures include generation, decoding, verification and the runtime.

## How it works

- The existing `ViewCache(FileSnapshotStore(directory), scope: scope)` API enables incremental storage. Share one instance per authorized view. Keep one writer per file. The base uses the previous three-line format.
- Each native save appends one flushed batch chained to the preceding checksum. Unchanged rows are never serialized on this path. Incoming changes during the client's 300 ms save window share a batch. Waiting saves can coalesce behind an active write. An unchanged confirmation records a small timestamped batch.
- On restore the client verifies the snapshot and applies contiguous batches using the same reducer as live traffic. A damaged tail stops replay at the last verified batch. The next save replaces the damaged file. Age is measured from the latest verified record. Cached data remains display-only until server confirmation. Checksums detect accidental corruption. Files are plaintext.
- The first save, a replacement snapshot, an unrelated branch or a missing replay path needs a full checkpoint. The transient path holds at most 256 messages and 524,288 UTF-16 code units. Native files compact on the next save after 4,096 batches or when another append would exceed the byte budget. A checkpoint that cannot fit clears the cache. Defaults are 16 MiB per view and seven days.
- Custom stores with just `read`, `write` and `remove` keep up to 128 batches under separate scoped keys. Clear removes all slots, including orphans. Implement `AppendSnapshotStore` to use a single appendable record. The measurements above cover native files only.
- Explicit logout propagates deletion errors. If deletion fails, the cache attempts to overwrite the checkpoint with an empty value. A failed cleanup blocks reads on that instance until a successful retry. An unwritable device can retain the old file across restarts.

## Method

The [same benchmark](../dart/benchmark/disk.dart) ran at [the full-save revision](https://github.com/WIKKIwk/deltasync/tree/2bce1c8/dart) and [the incremental revision](https://github.com/WIKKIwk/deltasync/tree/38600cf/dart). Three alternating pairs ran on macOS arm64 with Dart 3.14.0. The table shows medians of per-run medians. [Raw results](dart-disk.json) include p95 timings, sample counts and process measurements. Small samples limit tail estimates.

Each run uses the [RAM benchmark](dart-ram.md) row shape with string IDs, priority and status. It times the first save, 21 single updates, five 32-change replays, five nine-frame bursts and five moves. Timing starts after the in-memory update and includes serialization, hashing, file operations and flush. Bytes count ASCII payloads sent to the file API. Filesystem metadata and physical SSD writes are outside the measurement. The test excludes the client timer, network, SQL and Flutter rendering. No compaction occurred in these short runs.

The benchmark reloads a fresh instance from the same directory without evicting the OS page cache, compares all ordered rows and the cursor at revision 231, then verifies that logout leaves the directory empty. To repeat it, run the following from `dart/` at each revision using an existing directory on the target drive.

```sh
dart pub get
dart compile exe benchmark/disk.dart -o /tmp/deltasync-disk
/usr/bin/time -l /tmp/deltasync-disk /path/to/benchmark-directory
```
