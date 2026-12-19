# Dart RAM cache benchmark

The same [benchmark](../dart/benchmark/ram.dart) ran against the [previous reducer](https://github.com/WIKKIwk/deltasync/tree/6d1f6ba/dart) and the [incremental reducer](https://github.com/WIKKIwk/deltasync/tree/c10298d/dart). The public API, v1 frames and snapshot format are unchanged.

## 100,000 rows on Apple M4

| Operation | Before, ms | After, ms | Change |
| --- | ---: | ---: | ---: |
| One status | 16.89042 | 0.00275 | 6,142.0× faster |
| 32 status changes in one replay | 181.19571 | 0.02567 | 7,059.5× faster |
| Move last to first and back | 32.34954 | 2.84771 | 11.4× faster |
| Replace the last row | 31.63958 | 0.00425 | 7,444.6× faster |
| Decode full snapshot | 68.26858 | 78.21200 | 14.6% slower |
| Encode full snapshot | 27.65854 | 34.32296 | 24.1% slower |

Each time is the median of three per-process medians. [Raw measurements](dart-ram.json) include the p95 of each run and the sample counts. The short runs give limited information about tail latency. Median peak process RSS over the full benchmark went from 267.6 to 207.8 MiB, including the Dart runtime, inputs, retained views and garbage collection. The retained size of the cache alone was not measured.

## What changed

- An ID index maps each row to a stable slot. On a field edit the client copies only the changed row and the path to its page. A replay shares those writable pages until the whole batch passes validation. Previously published views keep their own pages.
- Range edits reuse unchanged order blocks. Fingerprint verification reuses a block's result when its incoming hash matches. A move near the front can still require checking IDs through the entire suffix. The first range edit also verifies the base order. Replacing the last row shows the favorable case with a long unchanged prefix.
- Full snapshots and explicit full orders still require a linear pass. Building the index and reading through the new pages cost time during initial load and full serialization. The version measured here still serialized a complete snapshot on each disk save. See the [subsequent disk benchmark](dart-disk.md) for incremental persistence.

## Method

Dart 3.14.0 native AOT, macOS arm64. Each executable ran three times in alternating pairs. The input contains integer priority and status plus a string ID per row. The initial JSON is 4,277,843 bytes. Each run warms up with five field edits and measures 31 single edits, nine 32-change batches, ten moves, ten replacements, five full decodes and five full encodes. Frames are generated before timing. Each decode includes JSON parsing and publication of the immutable view. Row checks follow the timed section. Flutter layout, network, storage and disk hashing are outside this test.

To reproduce, run these commands in the dart directory at each linked revision. Use separate executable names when keeping both builds.

```sh
dart pub get
dart compile exe benchmark/ram.dart -o /tmp/deltasync-ram
/usr/bin/time -l /tmp/deltasync-ram
```

The executable prints JSON with microsecond timings. The time command reports peak RSS in bytes on macOS.
