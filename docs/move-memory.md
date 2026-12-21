# Memory during rank changes and WebSocket delivery

The server used **108.25 MiB** after ten moves, down from 121.44 MiB
in the paired control. Delivery p95 fell from 17.20 to 11.98 ms for
a single rank move. Ordinary status RSS reached 107.36 MiB. Both
results include the loaded 100,000-row feed and 2,000 resumed clients.

## Where the memory went

The [preceding benchmark](incremental-snapshot.md) saw RSS after moves
rise from 119.94 to 121.38 MiB. A diagnostic run paused a separate
server at specific points in the first move. The macOS heap tool counted
live allocations at each point with 100,000 orders and 2,000 clients.

| Checkpoint | Original live heap, MiB | Optimized live heap, MiB |
|---|---:|---:|
| After 65 status writes | 98.021 | 92.354 |
| New ID vector assembled | 101.844 | Skipped |
| Copy runs ready | 108.985 | 92.355 |
| First move published | 98.020 | 92.354 |
| Ten moves published | 98.450 | 92.783 |

The old merge allocated another 2,352 KiB vector and exactly 100,000
additional 16-byte allocations for short ID strings (1.526 MiB).
Two temporary hash tables for computing the order edit occupied 5,120
and 2,192 KiB. In all, live allocations grew by 10.964 MiB at the
measured point. The first publication released these temporaries.
After ten moves both builds showed the same 0.429 MiB live growth.
The original 1.5 MiB RSS gap is consistent with allocator reuse and
resident pages left behind by temporary allocations. The measurements
cannot attribute individual resident pages or establish a leak.

The new keyed path locates the old and new positions using the same
rank and ID comparison, rotates one interval and emits up to four copy
runs. At the matching checkpoint the live heap grew by 400 bytes.
This is a sampled difference, not a peak. The implementation still
computes both order fingerprints and falls back to a full order when
that is smaller. Inserts, removals, window refills and multi-row moves
continue through the general merge.

Aligned snapshots use the view's existing dense positions. This removes
a redundant index and another 100,000 key copies, saving about 5.67 MiB
of live heap before the first move. If row storage is about to be
renumbered, the snapshot preserves its original positions. A layout
already out of order at render time builds its own index. The mounted
PostgreSQL route also shares its handle across upgrades. Each socket
retains an independent status receiver and closes on a listener gap.

## Ordinary stream

| Measurement | Before | After |
|---|---:|---:|
| First snapshot receipt, ms | 12.956 | 11.046 |
| All clients resumed, ms | 77.042 | 75.628 |
| Upgrade p95, ms | 1.332 | 1.327 |
| Resume p95, ms | 0.717 | 0.673 |
| Status delivery p95, ms | 10.004 | 9.833 |
| Status RSS, MiB | 113.00 | 107.36 |
| Last to first delivery p95, ms | 17.195 | 11.985 |
| Last to first RSS, MiB | 121.44 | 108.25 |
| 96 statuses delivery p95, ms | 33.693 | 34.277 |
| 96 statuses RSS, MiB | 133.66 | 120.42 |

## Incremental snapshot verification

| Measurement | Before | After |
|---|---:|---:|
| Status preparation p50, ms | 0.00821 | 0.00846 |
| Status preparation p95, ms | 0.56171 | 0.37658 |
| Status RSS, MiB | 117.86 | 111.44 |
| Last to first preparation p50, ms | 0.27104 | 0.26233 |
| Last to first preparation p95, ms | 0.33504 | 0.32550 |
| Last to first RSS, MiB | 126.27 | 112.33 |
| 96 statuses preparation p50, ms | 0.04196 | 0.03950 |
| 96 statuses preparation p95, ms | 0.33292 | 0.26646 |
| 96 statuses RSS, MiB | 130.56 | 116.56 |

Preparation times measure server construction after the delivery
barrier, excluding transmission and client decoding. Seven of the ten
status edits fit in place. Three grow the JSON. With ten samples p95
is the slowest. Each snapshot is decoded and checked for order,
field values and revision. A further projection run checked all
100,000 initial rows and 497 changed rows including warm-up.

Status snapshot p50 increased by 0.25 microseconds and p95 decreased
by 0.185 ms. The ordinary 96-key delivery p95 increased by 0.58 ms
(1.7%). The status and batch delivery samples vary between runs.
The [earlier report](incremental-snapshot.md) measured status delivery
at 8.42 ms and the batch at 32.53 ms on the control build. Both were
slower on this host during the new comparison, so use the paired
numbers above to assess the code changes. No constant-time guarantee
is implied for moving rows or preparing a complete image.

## Reproduction and scope

Use the [isolated benchmark setup](postgres-transactions.md#repeat)
with 90b417b and c2e4c79. Tests used Apple M4, macOS, Rust 1.98.1
release and PostgreSQL 18.4 on loopback. Each run starts a fresh
server and database. One cold client reads the full image and 2,000
clients resume with 48 parallel handshakes. Alternate which build
goes first in each pair. Tables show medians of run-level measurements.
Short local timings vary with scheduling. RSS is sampled at phase end.

- Five ordinary pairs used 60 status edits, ten moves and twelve
  transactions changing 96 rows each. Each run verified 82 projection
  reads returning 1,222 rows after warm-up.
- Three pairs with BENCH_SNAPSHOT=1 used ten status edits, five moves
  and five 96-row transactions. These verified 120 full probe snapshots.
  Across both scenarios the driver checked 1,880,000 timed deliveries.
- One extra run used BENCH_SNAPSHOT=project. The diagnostic builds
  used 90b417b and 4e02108 with temporary heap checkpoints before
  the route change. Their timings and RSS are excluded because heap
  sampling perturbs both. Capture the server with heap -q --showSizes
  before merging, after building the old ID vector, before packing
  the edit, and just after publishing moves one and ten.

[Recorded results](move-memory.json) include the paired runs, projection
check and heap counts. No changes to the v1 protocol or client are needed.
