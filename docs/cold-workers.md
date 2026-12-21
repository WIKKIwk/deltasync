# First snapshot with bounded parallel encoding

## Did the 10.4% increase reproduce?

The [earlier three pairs](grouped-moves.md) measured 6.274 to 6.929 ms.
The individual runs went 6.274 → 6.929, 6.875 → 6.079 and 5.845 → 7.319 ms.
The snapshot implementation was unchanged. Both clients request the
cold frame with the same cursorless hello. The optional snapshot verifier
connects after the initial image and 2,000 resumes. The rank cache and
shared batch encoding have no deltas to process at that point.

We repeated the original comparison alongside the optimized build using
all six server orders. Cold medians and full ranges for 100,000 rows were

* Before the group update, `de8a17a`, 7.483 ms (5.855–8.291).
* Current baseline, `a38bd00`, 7.663 ms (5.725–8.509).
* Reused workers, `06cf4ed`, 4.933 ms (4.027–7.112).

The earlier 10.4% increase shrank to 2.4%. The group update baseline
was slower in four of six rounds. The optimized build beat the current
baseline in all six. The earlier three pairs cannot isolate a cause
for that exact percentage. Load and scheduling vary on this shared Mac.

## Server stages

Separate instrumented builds timed the same snapshot workload twice,
reversing build order. The first three rows are parts of the entire
frame time. Send completion is a local transport measurement. The
release comparisons below exclude all probes.

| Server stage, ms | Before | After |
|---|---:|---:|
| Header and offsets | 0.024 / 0.010 | 0.017 / 0.010 |
| Encode rows and join chunks | 5.220 / 4.517 | 2.766 / 2.571 |
| Finalize shared image | 0.516 / 0.439 | 0.442 / 0.465 |
| Entire frame including WebSocket wrapping | 5.900 / 5.087 | 3.330 / 3.155 |
| Transport write | 1.399 / 0.631 | 0.493 / 0.508 |

Row encoding included eight sequential thread launches and joins on the
100,000-row workload, plus serialization and merging. The new path starts
up to three scoped helpers once per cold render. The caller also encodes
rows. Each helper has one job in flight, its own disjoint offset slice
and one reusable byte buffer. Replies are appended in logical order.
The initial buffer budget is divided among helpers. Unusually large rows
can still grow a buffer. No workers survive the render.

The serial path remains available below 32,768 rows, on one core and if
thread creation fails. Fewer successful launches simply reduce the group
width. Tests compare bytes and offsets with one through four lanes after
an early move, a wide UTF-8 row and an uneven final group. Existing cached
edits, public API, SQL, client and wire format are unchanged.

## Snapshot controls, six runs per build

All numbers are medians of per-run metrics. Feed startup completes
before the cold clock. Cold latency includes the HTTP upgrade through
receipt of the first text frame, before client JSON decoding. Render
times cover incremental snapshot construction after delivery barriers.

| Measurement | Before | After | Change |
|---|---:|---:|---:|
| Feed startup, ms | 88.107 | 91.599 | +3.96% |
| First snapshot, ms | 7.663 | 4.933 | -35.63% |
| Cold WebSocket upgrade, ms | 0.236 | 0.211 | -10.68% |
| After upgrade to first frame, ms | 7.350 | 4.726 | -35.70% |
| 2,000 resumes, ms | 77.475 | 69.407 | -10.41% |
| Resume ACK p95, ms | 0.815 | 0.609 | -25.33% |
| Status p95, ms | 8.977 | 8.518 | -5.11% |
| Rank move p95, ms | 11.732 | 11.284 | -3.82% |
| 96-row group p95, ms | 13.971 | 12.391 | -11.31% |
| Status render p50, µs | 3.562 | 4.167 | +16.95% |
| Rank move render p50, µs | 248.542 | 255.625 | +2.85% |
| Group render p50, µs | 43.938 | 36.584 | -16.74% |
| Status RSS, MiB | 111.461 | 111.477 | +0.01% |
| Rank move RSS, MiB | 112.336 | 112.359 | +0.02% |
| Group RSS, MiB | 114.477 | 114.398 | -0.07% |

## Ordinary delivery, four runs per build

| Measurement | Before | After | Change |
|---|---:|---:|---:|
| Feed startup, ms | 94.774 | 90.392 | -4.62% |
| First snapshot, ms | 7.751 | 5.088 | -34.35% |
| Cold WebSocket upgrade, ms | 0.327 | 0.292 | -10.87% |
| After upgrade to first frame, ms | 7.424 | 4.829 | -34.95% |
| 2,000 resumes, ms | 98.430 | 74.084 | -24.74% |
| Resume ACK p95, ms | 0.988 | 0.772 | -21.92% |
| Status p95, ms | 10.359 | 9.761 | -5.77% |
| Rank move p95, ms | 12.081 | 11.175 | -7.50% |
| 96-row group p95, ms | 15.272 | 13.964 | -8.56% |
| Status RSS, MiB | 107.297 | 107.352 | +0.05% |
| Rank move RSS, MiB | 108.188 | 108.234 | +0.04% |
| Group RSS, MiB | 110.367 | 110.367 | +0.00% |

RSS is sampled at each phase boundary. One optimized snapshot run
reported just 31.22 MiB after status delivery. It remains in the data.
The other five samples were above 111 MiB. The median is more useful
than the minimum here. It is not a peak allocation
measurement. Small shifts in unrelated paths should be interpreted
against the individual runs in the [raw data](cold-workers.json).
The two current builds delivered 1,792,000 measured updates to clients
across both modes. Every measured update retained one keyed read and
one write. All 240 incremental images were verified, and the separate
projection check counted 100,497 projected rows including warm-up.

## Additional incremental check

The short snapshot controls showed a 0.604 µs increase in median
status render time and a 7.083 µs increase for rank moves. We checked
again in two longer pairs, running the optimized build first, then
last. This time both measures moved in the other direction. There is
no consistent slowdown in these samples. The cold workers have exited
before any incremental update.

| Render p50, µs | Before | After |
|---|---:|---:|
| Status | 3.229 | 2.938 |
| Reorder | 241.188 | 236.708 |
| Mixed | 37.854 | 40.354 |

The extra runs used the same release servers and a temporary copy of
the client with 60 status updates, 20 moves and five groups. Each status
target was unique and the value was 1 + (step % 9) to keep its width
constant. These runs checked 340 complete snapshots and 680,000 deliveries.
They are recorded separately in the extended array and excluded from the
primary comparison, including cold timings.

## Repeat

Use the [disposable PostgreSQL setup](postgres-transactions.md#repeat)
and one frozen release client built from `a38bd00`. Set `BENCH_BATCH=1`
and `BENCH_SET_MANY=1` throughout. Run with `BENCH_SNAPSHOT=1` for the
three-build comparison. Each round in the JSON lists servers in execution
order. Leave the snapshot flag unset for the two-build ordinary controls,
alternating the order. Set it to `project` for the standalone projection
check. Start each server with a fresh database on loopback.
