# Incremental PostgreSQL histories on 2,000 WebSockets

The new history feed returned one owner's history per edit instead of
returning all 10,000 histories. Local p95 from starting the SQL update
through receiving the WebSocket frame fell from 284.391 to 17.141 ms
(94.0%). This comparison covers grouped histories. The original flat
status feed already fetched one row per edit.

## Matched history comparison

Each release run used 100,000 event rows, 10 events per owner and one
indexed table. All 2,000 connections resumed from a verified snapshot
of the same feed. Two warm-up transactions preceded ten measured
transactions. Each changed a single event. The driver checked the base
and target revisions, owner, event order, changed value and all nine
siblings for every client before issuing the next write.

| Median of three runs | Full projection | Incremental |
|---|---:|---:|
| Delivery p50, ms | 275.817 | 9.515 |
| Delivery p95, ms | 284.391 | 17.141 |
| Delivery p99, ms | 286.759 | 18.813 |
| Initial listener and cache load, ms | 241.027 | 238.526 |
| Projection SELECT calls, ten edits | 10 | 10 |
| History groups returned, ten edits | 100,000 | 10 |
| Projection SQL execution, ms, ten edits | 2,303.516 | 0.507 |
| Shared block hits for projection reads | 11,480 | 71 |
| Server CPU seconds, ten edits | 0.93 | 0.27 |
| Server RSS at end, MiB | 451.95 | 456.44 |
| WebSocket JSON bytes, ten edits | 14,816,000 | 14,816,000 |
| Verified deliveries per run | 20,000 | 20,000 |

The old release used a hand-written ordered JSON aggregate with
`PgSource::new` and a statement trigger. The new release used
`PgSource::history` and a trigger on the owner key. Both emitted the same
grouped data. The old listener also incurred the legacy 10 ms batching
window. The figures include that difference and the work of computing
deltas. SQL counts represent result groups, not physical rows scanned.
The initial load still reads every visible group. A history replacement
still transmits all events in that group. The benchmark does not measure
the cost of a single exceptionally large group or reconnect storms.

## Previous flat workloads

The [previous transaction benchmark](postgres-transactions.md) used the
same single-row, reorder and duplicate-publisher workloads as the three
flat reruns below. Each number is the median of three run-level p95s.
The incremental history option was off for these controls.

| Delivery p95, ms | Previous 0.2 | Current 0.2 |
|---|---:|---:|
| One status | 14.739 | 15.301 |
| Last to first | 39.674 | 39.690 |
| Mixed publishers, 96 IDs | 45.987 | 42.570 |

Single-status p95 rose 0.562 ms. These short samples do not establish a
persistent change. The three flat runs verified 492,000 deliveries and
the six history runs verified 120,000, for 612,000 measured deliveries.
The earlier published runs are excluded from this count.

## Reproduction

[Run data](postgres-history.json) includes all nine runs. The control
used commit 72a58ec and the new runs used 2a033cd. They ran on one
Apple M4 Mac using Rust 1.98.1 release and PostgreSQL 18.4. Three full runs
preceded three incremental runs, then three flat runs. Server and driver
used separate processes and one writer on loopback. The timer ends before
client parsing. CPU time uses macOS ps counters with limited precision.
PostgreSQL cgroup usage and peak RSS are unavailable. Differences in
cursor epoch length can change payload sizes by a few bytes per frame.

Follow the [isolated benchmark procedure](postgres-transactions.md#repeat).
Use a fresh disposable database on each run. Set `BENCH_HISTORY=full` or
`BENCH_HISTORY=incremental` for **both** serve and clients. The current
benchmark supports both. Unset the variable for the original flat workloads.
Each invocation checks SQL counts and result sizes as well as deliveries.
