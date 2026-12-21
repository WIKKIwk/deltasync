# Cold snapshots, resumed sockets and status delivery

The [previous study](status-batch.md) showed slower startup and status
numbers. Its batch writer runs **after** those phases. In that study
both builds used the same startup and status paths. Those samples alone
cannot attribute the difference to the writer.

## Matched release runs

Each entry is the median of five independent runs per build. Lower times
are better. The first snapshot includes transfer to a single client.
The 2,000 clients then resume the same cursor, up to 48 connecting
concurrently. The join clock includes client-side ACK validation and
reader setup. RSS is sampled after each phase and does not measure
transient peak allocations.

| Measurement | Before | After | Change |
|---|---:|---:|---:|
| Database load, ms | 87.023 | 88.408 | +1.6% |
| First snapshot, ms | 10.241 | 7.291 | -28.8% |
| 2,000 resumes, ms | 79.710 | 79.775 | +0.1% |
| Upgrade p50, ms | 0.880 | 0.855 | -2.8% |
| Hello to ACK p50, ms | 0.436 | 0.433 | -0.7% |
| Hello to ACK p95, ms | 0.850 | 0.807 | -5.0% |
| Status statement p50, ms | 0.366 | 0.374 | +2.1% |
| Status first receipt p50, ms | 0.839 | 0.649 | -22.7% |
| Status first to last p50, ms | 7.611 | 7.667 | +0.7% |
| Status delivery p50, ms | 4.929 | 4.794 | -2.7% |
| Status delivery p95, ms | 8.450 | 8.402 | -0.6% |
| Rank move delivery p95, ms | 10.792 | 11.105 | +2.9% |
| 96-key delivery p95, ms | 30.978 | 31.155 | +0.6% |
| Server RSS after status, MiB | 107.359 | 107.281 | -0.1% |
| Server RSS after move, MiB | 108.234 | 108.188 | <0.1% lower |
| Server RSS after batch, MiB | 120.375 | 120.203 | -0.1% |
| Server CPU during status, % | 139.906 | 139.678 | -0.2% |

Before and after ranges in ms were 9.29–12.86 and 6.23–7.56
for cold delivery, 68.65–92.25 and 70.97–91.95 for joins
and 8.06–10.70 and 8.25–11.56 for status p95.
The generator decodes on two worker threads alongside socket reads.
First receipt and spread include client scheduling. Percentiles and
phase medians cannot be added to reconstruct end-to-end p95.

The clearest change is cold delivery, where the ranges do not overlap.
A faster first receipt did not remove the larger delay while the other
clients drained their frames. Total join time was essentially unchanged.
The small p95 increases for moves and groups reverse direction in the
snapshot controls (14.98 to 13.50 ms and 32.39 to 31.79 ms respectively).
These samples do not establish a consistent speedup or slowdown there.

## Server clocks

Separate instrumented runs on each build located the cold cost in
frame construction and UTF-8 wrapping (9.237 to 5.687 ms), with
0.543 to 0.734 ms in the first transport write. For an already
upgraded socket the mean interval from receipt of hello to completion
of a warm reply was only 2.64 to 3.29 µs. Much of the measured join
time falls outside that handler, including HTTP upgrade and scheduling.

The old publication held the feed mutex during the entire wake-up
(median 0.206 ms). The new publication releases it before waking
readers. The notification call itself took 0.334 ms in the new probe.
Summed frame access across 2,000 sockets went from 0.799 to 0.639 ms
per status update. Summed send time went from 8.052 to 9.541 ms.
These sums include concurrent tasks and are not wall times.
Only the uninstrumented releases contribute to the comparison above.

In the raw probes, cold_ns holds setup, frame and send durations.
sockets_ns holds revision and the three sums in the same order, with
setup measured only for revision zero. notify_ns pairs each revision
with its publication duration. Status samples cover revisions 6–65.

## Incremental controls

Three additional pairs requested and validated a complete snapshot
after each measured delivery barrier. Times here cover server rendering.

| Measurement | Before | After | Change |
|---|---:|---:|---:|
| Status snapshot p50, µs | 3.542 | 3.334 | -5.9% |
| Rank move snapshot p50, µs | 221.833 | 224.667 | +1.3% |
| 96-key snapshot p50, µs | 35.458 | 36.583 | +3.2% |
| Status RSS, MiB | 111.469 | 111.422 | <0.1% lower |
| Rank move RSS, MiB | 112.359 | 112.312 | <0.1% lower |
| 96-key RSS, MiB | 116.562 | 116.516 | <0.1% lower |

The projection control counted 100,497 projected rows including
warm-up. Each measured update retained one keyed read and one write.
All 1,880,000 measured deliveries across the paired runs were checked,
plus 120 full snapshots. The separate projection and clock probes
are excluded from the paired comparison.

## Implementation

* For a first image with at least 32,768 rows and multiple available
  CPUs, the caller and one scoped worker serialize adjacent chunks.
  The worker uses one reusable scratch vector. The shared offsets are
  disjoint during serialization. Failure to start a worker leaves the
  remaining rows on the caller. Cached splices keep their existing path.
* The publisher takes the watch write lock before releasing feed state.
  Readers can fetch the new frame as soon as notifications begin.
  Concurrent commits cannot move the watch cursor backwards.
* A socket starts with 160 bytes for a typical hello or control frame,
  growing up to the existing 4 KiB inbound limit. Heartbeat setup follows
  the first send with its original deadline. A ready write avoids creating
  a timer. Backpressure keeps the same pending write and 15-second deadline.
  These changes apply automatically with no protocol or SQL changes.

## Reproduction

Use the [isolated setup](postgres-transactions.md#repeat), rebuilding
the release benchmark with PostgreSQL support at `6bbbd4b` and
`e691985`. Use the identical client from `a8135c3` for both,
with `BENCH_BATCH=1`, a fresh database per run and both processes on
loopback. Reverse build order on even pairs. Leave `BENCH_SNAPSHOT`
unset for ordinary delivery, set it to `1` for incremental controls and
`project` for the separate projection check. See [raw results](cold-delivery.json).
