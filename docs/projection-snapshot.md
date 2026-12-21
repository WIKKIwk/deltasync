# Incremental projections and snapshots on 100,000 rows

The server prepared a fresh full snapshot after a status edit in 0.399 ms
at the median, down from 43.041 ms. This measures server construction only.
A separate warm delivery test measured 15.187 ms p95 for a single status
and 22.911 ms for moving the last row to the front.

## Matched snapshot workload

Each of 2,000 resumed WebSockets applied a delivery barrier before the
driver requested the new full snapshot through a separate probe. The
server timed `feed.sync(None)` and checked that a second call returned
the same shared allocation. The driver decoded all 100,000 rows and
checked IDs, positions, ranks, statuses and the cursor after every edit.
The snapshot timer excludes transmission and decoding. The delivery
timer starts before SQL and ends at the warm client's frame receipt.

The following are medians of three run-level percentiles. The control
used 7afac4b with the previous library from 42eb22d. The incremental
runs used 0a2bde6. Both used the same harness and keyed query. Each run
started with two warm-up edits, followed by ten status transactions,
five moves and five 96-key transactions.

| Workload | Snapshot p50 before / after, ms | Snapshot p95 before / after, ms | Warm delivery p95 before / after, ms |
|---|---:|---:|---:|
| One status | 43.041 / 0.399 | 45.558 / 0.607 | 14.363 / 14.908 |
| Move last to front | 42.541 / 11.849 | 43.440 / 12.639 | 36.954 / 22.275 |
| 96 statuses | 43.124 / 0.393 | 43.564 / 0.576 | 43.361 / 45.938 |

The initial cold WebSocket response took 53.531 / 21.506 ms. Initial
listener and SQL load took 100.666 / 102.090 ms. Server RSS at the end of
the mixed phase was 538.19 / 395.22 MiB and server CPU time for that phase
was 0.37 / 0.17 seconds. RSS includes allocator retention and the runtime.
CPU estimates use macOS ps counters. These are short samples, especially
the five-edit p95 values. Changes in status and mixed delivery times vary
across workloads.

The full image still spans about 4.28 MB. The speedup comes from retaining
row boundaries and splicing previously serialized JSON. A reorder still
visits the sequence and rebuilds the snapshot index. Replay-only consumers
do not trigger full frame construction. SQL returned one row per status
or move and 96 per mixed transaction, in one projection read per update.

## Comparison to the previous flat and history runs

These delivery tests ran without the extra snapshot probe, using the
[previous workloads](postgres-history.md) on the same machine. The previous
numbers come from that report's flat and incremental runs. Each cell is
the median of three per-run p95s.

| Delivery p95, ms | Previous | Current |
|---|---:|---:|
| Status | 15.301 | 15.187 |
| Reorder | 39.690 | 22.911 |
| Mixed publishers | 42.570 | 43.502 |
| One owner's history | 17.141 | 17.632 |

Reorder p95 fell 42.3%. Mixed and history p95 rose 0.932 and 0.491 ms.
With only three runs per mode these small changes do not establish trends.

## Projection checks and reproduction

A separate run at 4ba730e added an `active` field and counted calls to
the optional projection function. It verified all derived values across
the same 100,000 rows and 2,000 subscribers. Initialization projected
100,000 rows. The next 22 transactions including warm-up projected exactly
497 rows in total (12 + 5 + 5 × 96). This instrumented run is excluded
from timing comparisons.

[Run data](projection-snapshot.json) covers 13 successful runs, 832,000
measured deliveries and 140 full probe snapshots excluding warm-up.
One history attempt exhausted local TCP source ports during connection
setup. It issued no measured writes and was repeated after ports cleared.
The probe counts exclude cold initial snapshots. All tests used an Apple
M4 Mac, PostgreSQL 18.4, Rust 1.98.1 release and a single loopback feed.
This does not measure WAN, mobile rendering or concurrent cold downloads.

Use the [private benchmark setup](postgres-transactions.md#repeat) with
a fresh database per run. Set the same variables for both server and
clients. Use `BENCH_SNAPSHOT=1` for the matched snapshot test or
`BENCH_SNAPSHOT=project` for projection counting. Leave it unset for
the original flat benchmark. Set only `BENCH_HISTORY=incremental` for
grouped histories. The probe route is local to the benchmark executable.
