# DeltaSync, ElectricSQL and Supabase Realtime

[Interactive comparison](https://wikkiwk.github.io/deltasync/) · [Three loads and three rotated trials](scale.md)

[Measured run](https://github.com/WIKKIwk/deltasync/actions/runs/50825661002) · [Harness revision](https://github.com/WIKKIwk/deltasync/tree/b8305c4/benchmarks/peers) · [Raw samples](peers.json.gz) · [Other benchmarks](results.md)

**All three systems delivered 30 measured transactions to 2,000 persistent readers on a 100,000-row table.** Each passed 60,000 client checks and a final 100,000-row SQL comparison. DeltaSync had the lowest p95 in each workload. ElectricSQL sent the smallest priority update, and recorded the fewest SQL statement calls.

## Test setup

On 21 December 2026 one Ubuntu 24.04 GitHub Actions runner provided four vCPUs on AMD EPYC 9V45 and 15.6 GiB RAM. Supabase Realtime v2.177.1, ElectricSQL 1.8.1 and DeltaSync 0.2 preview at `b8305c4` ran sequentially in that order. Each had a fresh instance of `supabase/postgres:17.6.1.136` (PostgreSQL 17.6, logical WAL). The same Go 1.26.4 client and SQL writer ran on the same host. The workflow log records the container digests.

This is one short run per engine. The 2,000 readers share each write, so the sample contains only 30 measured transactions per engine. The runner also handles JSON decoding and may become a bottleneck. The results describe end-to-end receipt under that shared CPU budget. They do not isolate server capacity. The [previous Mac soak](soak-tail.md) used a different client, host and workload.

## Results

| Delivery | Rounds | p50, ms | p95, ms | p99, ms | Max, ms | Data JSON, MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| DeltaSync | 30 | 10.845 | 25.649 | 32.216 | 41.143 | 13.52 |
| ElectricSQL | 30 | 80.104 | 5,477.802 | 5,638.451 | 5,663.657 | 191.07 |
| Supabase Realtime | 30 | 544.423 | 5,186.772 | 5,223.917 | 5,234.021 | 396.75 |

| Change | Engine | p50, ms | p95, ms | Last client p95, ms | Mean JSON B/client |
| --- | --- | ---: | ---: | ---: | ---: |
| status | DeltaSync | 9.715 | 19.111 | 22.572 | 133.1 |
| status | ElectricSQL | 67.323 | 118.750 | 138.470 | 213.2 |
| status | Supabase Realtime | 541.148 | 557.692 | 560.025 | 419.7 |
| move | DeltaSync | 11.156 | 17.640 | 19.876 | 265.6 |
| move | ElectricSQL | 68.039 | 137.381 | 177.244 | 216.6 |
| move | Supabase Realtime | 540.481 | 552.629 | 553.807 | 417.2 |
| batch | DeltaSync | 20.844 | 32.505 | 41.143 | 619.4 |
| batch | ElectricSQL | 5,404.148 | 5,641.929 | 5,663.657 | 18,966.2 |
| batch | Supabase Realtime | 5,106.439 | 5,225.520 | 5,234.021 | 39,505.8 |

| Engine | Wall, s | Server CPU, % | Server MiB | PG CPU, % | PG MiB | SQL calls | SQL rows | Write p95, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| DeltaSync | 15.27 | 5.31 | 112.5 | 1.41 | 161.3 | 60 | 1,010 | 1.889 |
| ElectricSQL | 40.59 | 209.54 | 723.6 | 1.73 | 177.3 | 30 | 505 | 1.395 |
| Supabase Realtime | 39.38 | 52.50 | 598.7 | 41.38 | 184.0 | 92 | 1,042 | 1.432 |

### Where the gap appears

A single status reached 95% of readers in 19.111 ms for DeltaSync, 118.750 ms for ElectricSQL and 557.692 ms for Supabase Realtime. For priority moves, ElectricSQL averaged 216.6 bytes per reader versus 265.6 for DeltaSync. The latter includes instructions for reordering the cached list.

The five batches dominate the mixed p95. Each batch required 96 changed rows at each reader. DeltaSync sent one grouped update per connection. Both other configurations delivered individual row events, totaling 192,000 row events per batch. Their readers therefore had much more JSON to receive and parse before completing the same work. The measurements do not establish how much of the roughly five seconds came from the server, database, scheduling or client decoding. A workload with mostly single-row changes should use the status and move rows above.

## What each client received

All clients followed one shared table. The workload compares the time to receive enough data to reproduce a committed change on an already synchronized reader.

- **DeltaSync** used the [Rust benchmark server](../examples/benchmark/main.rs), its keyed PostgreSQL trigger, one shared cursor and WebSocket v1 with `set_many`. The driver checked the epoch, base, revision, IDs, field values and copy ranges for moves.
- **ElectricSQL** used one unfiltered [shape with live SSE](https://electric-sql.com/docs/api/http). The driver paged through one initial shape, checked all 100,000 rows and gave each reader the same handle and offset. Each reader opened its own streaming HTTP connection.
- **Supabase Realtime** used [Postgres Changes](https://supabase.com/docs/guides/realtime/postgres-changes) over [WebSocket](https://supabase.com/docs/guides/realtime/protocol) with an anonymous JWT, SELECT permission and no row-level policies. Each reader waited for the PostgreSQL subscription acknowledgement. The initial list was assumed cached. Tenant limits were raised to admit the workload. The self-hosted seed specifies a [100 ms poll interval](https://github.com/supabase/realtime/blob/v2.177.1/priv/repo/seeds.exs).

The two row streams carry priority updates. A consumer can sort by priority and ID to reproduce the move. DeltaSync also sends explicit order instructions. Authorization, replication, envelopes and the number of messages differ. These results apply to the configurations above. They do not rank managed services or measure client-side sorting, rendering or reconnects.

## How to read the measurements

One Go process opened 2,000 connections, up to 48 handshakes at once. The driver checked one warm-up status on every connection before starting the clock. There were 20 individual status changes, five last-to-first priority changes and five updates of 96 statuses, all issued in the same order. Each engine processed 505 changed rows in 30 transactions. The driver scheduled the next write at least 500 ms after the previous start and waited for all readers. Slow batches extend the run.

A delivery starts immediately before the SQL update. It ends when the client reads the last required data message, before decoding that message. The checks require each expected ID and new value exactly once per reader per round. In a batch, parsing earlier messages can affect the time to read the final one. The final SQL scan checks every ID, priority and status against an independently updated model. No retry is allowed.

Percentiles use nearest rank. Overall p95 pools all 60,000 per-client times. The last-client column takes the maximum for each round before computing p95. With only five moves and five batches, those last-client p95 values are maxima. Data volume sums uncompressed update JSON including native envelopes. It excludes connection setup, SSE controls, heartbeats, network and framing overhead.

CPU is container CPU time divided by wall time, with 100% equal to one core. Server and database run in different containers. Memory is the largest of 32 cgroup v2 `memory.current` readings, including cache, at the start, after each round and at the end. The resource window includes a 250 ms settling delay and the final pacing interval. The Go driver shares the host but its usage is excluded from both columns. SQL counters cover top-level statements in the test database after the warm-up reset, excluding statistics queries. They include server and background work, so SQL rows can differ from changed rows. Logical replication work is only partly visible in these counters.

## Reproduce

To reproduce this earlier run, use the workflow at `b8305c4`. Run [Ordered feed comparison](../.github/workflows/peers.yml) with workflow dispatch. The [runner](../benchmarks/peers/run.sh) creates a fresh PostgreSQL container per case, uses only its loopback network, and tears it down before the next case. The database is named `deltasync_bench` for DeltaSync's test guard and `postgres` for the peers. The schema, 100,000 initial rows, priority index and SQL update sequence are identical. The [client](../benchmarks/peers/main.go), [protocol adapters](../benchmarks/peers/feeds.go) and [resource collector](../benchmarks/peers/collect.py) run outside the shipped libraries.

Download the `delivery` artifact into an empty directory. From the repository root, run `python3 benchmarks/peers/report.py DIRECTORY` to check all three files and print the tables. To verify the published [compressed measurements](peers.json.gz) directly, run the following.

```sh
python3 benchmarks/peers/report.py docs/peers.json.gz
```
