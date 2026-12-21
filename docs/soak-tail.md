# Profiling slow WebSocket deliveries

The soak generator spent CPU time clearing oversized WebSocket input
buffers. Reducing the read chunk cut generator startup RSS by 241.50 MiB
and improved delivery p95 in both orders of a same-build comparison.
The original 357 ms event did not recur, even in the short control runs.
Its exact cause remains unresolved.

## 30-minute repeat

The profiled release run at `b03be12` lasted 1,800.048 seconds starting
2026-12-21 at 12:49:26 UTC. The [original workload](soak.md) ran on the
same Mac with two updates per second and 2,000 persistent WebSockets.
All 7,200,000 deliveries passed identity, revision and payload checks.
All 100,000 rows matched PostgreSQL in the final snapshot. The database
served 3,600 keyed reads and 3,600 writes of 37,800 rows each in aggregate.
The original run had 30-second samples only. This run also recorded every
revision. The host load and instrumentation differed.

| Metric | Original | Profiled repeat |
|---|---:|---:|
| Join 2,000 clients, ms | 96.57 | 65.68 |
| Client delivery p50, ms | 7.307 | 7.593 |
| Client delivery p95, ms | 20.568 | 16.272 |
| Client delivery p99, ms | 26.374 | 23.088 |
| Client delivery maximum, ms | 357.180 | 49.803 |
| Last recipient p50, ms | 12.044 | 14.119 |
| Last recipient p95, ms | 25.900 | 23.052 |
| SQL write round trip p95, ms | 1.892 | 2.678 |
| Server CPU, % of one core | 3.69 | 4.17 |
| Generator CPU, % of one core | 5.56 | 5.36 |
| PostgreSQL sampled mean CPU, % of one core | 0.195 | 0.267 |
| Server RSS at start / end, MiB | 106.95 / 40.02 | 107.05 / 57.08 |
| Generator RSS at start / end, MiB | 347.22 / 257.23 | 105.83 / 30.44 |

The [60 measured windows](soak-tail.csv) show all deliveries below 50 ms.
The slowest round was status change 1,377. SQL returned at 0.468 ms,
the first server write completed at 0.843 ms and the last at 47.064 ms.
The first client read arrived at 1.554 ms and the last at 49.803 ms.
This places 46.221 ms between the first and last server writes. The last
read followed 2.739 ms later. No heartbeat was recorded in that round.
The 72 rounds with heartbeats peaked at 35.403 ms. Neither process's
sampled page-in count rose, though host swap activity continued.

Across all rounds the p95 time to first server write was 4.113 ms, the
p95 span between server writes was 13.568 ms and the p95 interval from
last write to last receipt was 6.077 ms. Peak sampled RSS at half-second
resolution was 110.81 MiB for the server and 109.06 MiB for the generator.
The lower tail latencies came with higher medians, SQL latency and server
CPU in this cross-run comparison. Use the same-build controls below to
assess the buffer change.

## What the old measurements establish

The [original run](soak.md) recorded a 357.180 ms maximum in revisions
901–960. Its p99 of 318.280 ms across 120,000 receipts means at least
1,200 receipts in that interval were slow. Its longest write round trip
was 7.490 ms, leaving at least 349.690 ms after the driver observed the
write return for the slowest delivery. The 377.467 ms scheduling delay
was in the preceding window and was outside the delivery timer.

The host kernel logged a swap file allocation at 11:53:38.616 UTC during
that interval. Both benchmark processes had experienced large RSS changes.
The old trace lacks per-revision send times and process fault counters.
Neither a specific page-in nor a particular SQL read, heartbeat or server
stall can be attributed to that historical maximum.

## Reproduced work and fix

A three-minute exploratory run with 2,000 warm connections and the old
buffer captured 360 rounds. At revision 79, SQL returned at 4.192 ms,
the last server write finished at 17.575 ms and the last client read
completed at 63.059 ms. That leaves 45.484 ms after the final write.
Sampling can perturb scheduling, so this run is separate from the comparison.

In a 12-second macOS stack sample of the generator, 188 samples had
`FrameCodec::read_frame → BytesMut::resize → __bzero` on the stack. A
separate 12-second sample with the smaller chunk found zero on that path.
Both used a 1 ms sampling interval. These are sample counts, not call
counts or timings. Tungstenite 0.29.0 grows the input slice with
zeroes before a read attempt, up to the configured chunk size and
available capacity. Pending reads can do this work too. On the server
the dominant active leaf was `__sendto`. The built-in server already
requests small input buffers.

Only the soak generator's warm clients changed. They now request a 1 KiB
read chunk instead of 128 KiB. The aggregate requested starting capacity
falls from 250 MiB to 1.95 MiB. Actual RSS includes other allocations.
This keeps the cold snapshot path, payload checks, message limits, server
code and transport protocol unchanged. A regression test reads an 8 KiB
message with the smaller chunk size.

## Same-build controls

Four 60-second runs on the same host, in execution order, used the release
binary at `b03be12`, with identical profiling and no stack sampling.
Each verified 120 transactions, 240,000 deliveries, 4,000 heartbeat pings
and the final 100,000 ordered rows.

| Client chunk | Initial generator RSS MiB | Generator CPU | Join ms | Delivery p95 ms | p99 ms | Max ms | After last send p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 128 KiB | 347.19 | 8.61% | 94.072 | 24.078 | 29.818 | 35.273 | 10.078 |
| 1 KiB | 105.73 | 6.41% | 63.671 | 18.696 | 24.168 | 26.488 | 7.404 |
| 1 KiB | 105.78 | 5.85% | 64.503 | 16.995 | 22.542 | 26.677 | 6.910 |
| 128 KiB | 347.33 | 8.15% | 85.473 | 23.494 | 27.704 | 35.680 | 8.543 |

Across the two runs per setting, mean startup RSS fell by 241.50 MiB.
Mean run p95 fell 25.0%, and mean generator CPU fell 26.8%. Server
startup RSS stayed between 107.06 and 107.19 MiB. The interval after
the last send compares two maxima and can include kernel transport and
task scheduling. The last writer and last reader can be different peers.

A final pair without the profiler also ran for 60 seconds each. Both
verified all 240,000 deliveries and the final SQL comparison.

| Client chunk | p50 ms | p95 ms | p99 ms | Max ms | End server RSS MiB |
|---|---:|---:|---:|---:|---:|
| 128 KiB | 13.443 | 25.254 | 29.679 | 37.026 | 110.78 |
| 1 KiB | 9.117 | 17.828 | 22.132 | 25.582 | 110.83 |

## Reproduce

Use the [soak prerequisites](soak.md#reproduction) and run from the repo root.

```sh
python3 examples/benchmark/soak.py --profile --seconds 60 --legacy-buffer > a1.jsonl
python3 examples/benchmark/soak.py --profile --seconds 60 > b1.jsonl
python3 examples/benchmark/soak.py --profile --seconds 60 > b2.jsonl
python3 examples/benchmark/soak.py --profile --seconds 60 --legacy-buffer > a2.jsonl
python3 examples/benchmark/soak.py --profile > long.jsonl
python3 examples/benchmark/soak.py --seconds 60 --legacy-buffer > plain-a.jsonl
python3 examples/benchmark/soak.py --seconds 60 > plain-b.jsonl
```

The [optional listener](../examples/benchmark/profile.rs) observes completed
writes to local TCP sockets for the fixture's individually flushed,
unfragmented text frames. It skips the initial reply per connection.
After 2,000 writes, the driver pairs the first and last server timestamps
with that round. This assumes the closed-loop workload of one outstanding
revision. The stage offsets use the shared host wall clock for cross-process
alignment and can be affected by clock corrections. SQL and client elapsed
times use monotonic clocks. The write round trip can overlap listener
processing. Do not add stage percentiles.

Each `trace` event includes microsecond offsets from SQL submission and
the ping count since the previous wave. On macOS the runner samples RSS
and page-in counters for its two processes after each round, plus host-wide
VM counters. Host counters include unrelated work. The optional probes
add overhead and are disabled by default.
