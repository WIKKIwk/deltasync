# Short PostgreSQL benchmark

[Interactive comparison](https://wikkiwk.github.io/deltasync/) · [Three loads and three rotated trials](scale.md)

[Compare DeltaSync, ElectricSQL and Supabase Realtime](peers.md) on one Linux runner with 100,000 rows and 2,000 live connections.

See the [DeltaSync 0.2 results](results.md) for the 30-minute run, current 60-second check and ordered JSON comparison. The original short run below used a different workload.

[Measured run](https://github.com/WIKKIwk/deltasync/actions/runs/50480231577) · [Raw measurements](benchmark.json) · [Harness](../examples/benchmark/main.rs)

One shared feed contained **100,000 rows** with integer ID, priority and status. **2,000 simultaneous WebSockets** resumed from a verified snapshot. Each received all 70 measured changes. The harness checked every revision, row ID and new value, including the copy ranges for reordering.

## Delivery

| Measurement | Change one status | Move last row to front |
| --- | ---: | ---: |
| Updates | 60 | 10 |
| Verified deliveries | 120000 | 20000 |
| Phase duration, s | 4.790 | 1.139 |
| Deliveries/s | 25050 | 17553 |
| p50, ms | 52.63 | 89.32 |
| p95, ms | 77.80 | 112.35 |
| p99, ms | 90.49 | 115.59 |
| Maximum, ms | 101.83 | 116.85 |
| Median time to last client, ms | 78.78 | 113.00 |
| Downstream JSON, MiB | 15.07 | 5.02 |
| Bytes per client per edit | 131.7 | 263.2 |

Latency starts immediately before the SQL UPDATE and ends when the load generator receives the WebSocket message, before JSON decoding. It includes database work, notification batching, cache updates and fan-out. Percentiles use nearest ranks across deliveries. The generator waits for all clients before each subsequent write. This measures closed-loop delivery, without estimating maximum sustainable throughput.

## Resource usage

| Measurement | Change one status | Move last row to front |
| --- | ---: | ---: |
| Server CPU, % of one core | 78.3 | 84.3 |
| Server RSS at end, MiB | 359.0 | 389.0 |
| Server RSS high-water mark to date, MiB | 359.0 | 389.0 |
| PostgreSQL CPU, % of one core | 1.0 | 0.7 |
| PostgreSQL cgroup at end, MiB | 127.9 | 127.9 |
| Generator CPU, % of one core | 89.8 | 64.9 |
| Generator RSS at end, MiB | 268.8 | 268.8 |

CPU is the difference in process ticks or container CPU microseconds divided by phase duration. One busy logical CPU counts as 100%. Short phases have limited sampling precision. Server and client RSS come from Linux /proc. PostgreSQL memory includes the container's page cache.

## SQL load

| Measurement | Change one status | Move last row to front |
| --- | ---: | ---: |
| UPDATE calls | 60 | 10 |
| Incremental SELECT calls | 60 | 10 |
| Rows returned by SELECTs | 60 | 10 |
| SELECT calls/s | 12.52 | 8.78 |
| Mean SELECT execution, ms | 0.042 | 0.036 |
| Mean UPDATE execution, ms | 0.152 | 0.114 |
| Shared block hits, reads + writes | 1290 | 180 |
| Shared blocks read, reads + writes | 1 | 0 |
| WAL bytes, reads + writes | 20160 | 2390 |

PostgreSQL pg_stat_statements counters were reset before each phase and filtered to the top-level feed reads and benchmark updates. The row count measures SQL results. Physical rows visited were outside this measurement. Reordering also processes the 100,000 cached IDs locally.

## Setup and limits

- GitHub Actions Linux runner, 2 logical CPUs, Intel(R) Xeon(R) 6975P-C, 7.6 GiB host memory, Rust 1.100.1 release build, PostgreSQL 18.7.
- Initial listener setup and query took 204.89 ms. One cold WebSocket received 4277876 JSON bytes in 103.22 ms including connection setup. The 2,000 warm clients joined in 0.276 s with up to 48 concurrent handshakes, sending 154000 and receiving 198000 JSON bytes.
- Five status changes warmed the system before measurement. Traffic counts actual application payloads, excluding headers, handshakes, TCP and PostgreSQL traffic.
- The client generator and server ran as separate processes on the same host. This run does not measure 2,000 concurrent full downloads, WAN latency, TLS, mobile rendering, independent views or sustained production capacity.

## Reproduce

Dispatch the [manual workflow](../.github/workflows/benchmark.yml) with `gh workflow run benchmark.yml --ref main`. The workflow creates a disposable PostgreSQL container, builds the release example and caps the client run at 60 seconds. Inspect BENCH_HOST, BENCH_READY and BENCH_RESULT in the log. The run fails on missing deliveries, mismatched revisions or unexpected SQL counts.
