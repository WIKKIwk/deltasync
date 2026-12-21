# Delivery latency for ordered PostgreSQL views

[Technical report](https://wikkiwk.github.io/deltasync/) · [PDF](https://wikkiwk.github.io/deltasync/deltasync.pdf) · [Trial estimates](../site/trials.csv) · [Raw timings](scale.json.gz) · [Measured run](https://github.com/WIKKIwk/deltasync/actions/runs/50829500207) · [Source revision](https://github.com/WIKKIwk/deltasync/tree/e8272b0/benchmarks/peers)

## Experimental design

We compared three delivery protocols at 100, 1,000 and 2,000 subscribers. Each of three jobs ran all nine configurations. Across 810 measured SQL transactions, the driver verified 837,000 deliveries. Each of the 27 final database scans matched the expected 100,000 rows.

![Single-status p95 latency by subscriber count](../site/cover.svg)

*Figure 1. Median and observed range of three p95 estimates for one status update. The vertical axis uses a logarithmic scale. The lines connect measured loads.*

## Delivery latency in milliseconds

Each of the first three measurements is p95 for a single workload. The last column includes all 30 transactions per trial. Lower values mean earlier receipt.

| Readers | Engine | One status | Priority move | 96 statuses | Mixed p99 |
|---:|---|---:|---:|---:|---:|
| 100 | DeltaSync | 2.057 | 3.817 | 4.305 | 5.165 |
| 100 | ElectricSQL | 5.980 | 6.540 | 156.532 | 156.500 |
| 100 | Supabase Realtime | 504.387 | 438.271 | 596.927 | 596.239 |
| 1,000 | DeltaSync | 8.747 | 8.659 | 16.712 | 16.543 |
| 1,000 | ElectricSQL | 47.194 | 49.814 | 1,750.426 | 1,750.057 |
| 1,000 | Supabase Realtime | 527.135 | 529.166 | 2,188.421 | 2,188.145 |
| 2,000 | DeltaSync | 17.779 | 19.013 | 28.650 | 28.225 |
| 2,000 | ElectricSQL | 109.296 | 109.444 | 3,878.186 | 3,873.719 |
| 2,000 | Supabase Realtime | 554.586 | 555.249 | 4,752.133 | 4,751.703 |

The largest gap came from batches. A single DeltaSync message per reader covered all 96 changes. Both other configurations delivered 192,000 individual row events to 2,000 readers per batch. Client decoding and scheduling compete for the same CPU as the server. These measurements cannot attribute the entire difference to server speed.

## Resource use at 2,000 readers

| Engine | Server CPU | Server CPU time | Server memory | PG CPU | Client CPU | SQL calls | Update JSON |
|---|---:|---:|---:|---:|---:|---:|---:|
| DeltaSync | 3.88% | 0.59 s | 112.3 MiB | 1.32% | 7.19% | 60 | 13.52 MiB |
| ElectricSQL | 199.20% | 63.45 s | 684.5 MiB | 1.64% | 71.95% | 30 | 190.88 MiB |
| Supabase Realtime | 36.18% | 13.03 s | 562.2 MiB | 46.82% | 30.61% | 90 | 396.75 MiB |

ElectricSQL recorded fewer SQL calls and used the smallest payload for a priority move. Its median per-trial average was 216.4 bytes per reader, compared with 265.6 for DeltaSync and 417.2 for Supabase. DeltaSync used the least total update JSON for this mix.

Each job used four vCPUs on Ubuntu 24.04. Jobs 1 and 3 ran on Intel Xeon 6975P-C hosts. Job 2 ran on an AMD EPYC 9V74 host. At 2,000 readers DeltaSync's three single-status p95s were 15.047, 23.366 and 17.779 ms. The [trial data](../site/trials.csv) shows the same variation for every measured metric.

## How to interpret the results

Each cell shows the **median of three trial statistics**. The status, move and batch columns use the nearest-rank 95th percentile across individual readers within one trial. The last column takes p99 across the full mix. We keep the three trials separate so a slow trial stays visible in the [CSV](../site/trials.csv). The [supplementary table](https://wikkiwk.github.io/deltasync/#observations) lists the three values for any selected combination of workload, metric and subscriber count.

### Same work, different protocols

- **DeltaSync 0.2 preview** used a PostgreSQL keyed trigger and a shared, resumable WebSocket feed. We checked cursors, revisions, field edits and order instructions. Identical status updates use one negotiated `set_many` group.
- **ElectricSQL 1.8.1** used a shared unfiltered [shape and live SSE](https://electric-sql.com/docs/api/http). Each reader used its own persistent HTTP connection with a verified shape handle and offset.
- **Supabase Realtime v2.177.1** used [Postgres Changes](https://supabase.com/docs/guides/realtime/postgres-changes) over WebSocket with an anonymous JWT, table read access, no row-level policies and increased tenant limits. The [self-hosted seed](https://github.com/supabase/realtime/blob/v2.177.1/priv/repo/seeds.exs) sets a 100 ms poll interval.

At every load each reader subscribed to the same 100,000 rows. The writer made one warm-up edit followed by 30 measured SQL transactions, covering 20 single statuses, five priority moves and five batches of 96 statuses. The two row streams provide enough information to reconstruct a move by sorting locally. DeltaSync also sends an explicit order edit.

We timed SQL submission to receipt of the last required data message for each reader, before decoding that final message. A 96-row batch can involve decoding 95 earlier messages. We checked every expected ID and new value and finally scanned all 100,000 SQL rows against a separate model. That final scan verifies the database. We did not maintain 2,000 full list replicas or measure rendering.

### Experimental controls

Each of three Linux jobs ran all three engines sequentially at all three connection counts. Each case used a new PostgreSQL 17.6 instance (`supabase/postgres:17.6.1.136`), logical WAL, the same schema and index and loopback networking. Each trial rotated the engine order and the load order. See the [runner](../benchmarks/peers/run.sh), [Go load generator](../benchmarks/peers/main.go) and [protocol clients](../benchmarks/peers/feeds.go).

| Trial | Engine order | Connection order |
|---|---|---|
| 1 | DeltaSync, ElectricSQL, Supabase | 100 → 1,000 → 2,000 |
| 2 | ElectricSQL, Supabase, DeltaSync | 1,000 → 2,000 → 100 |
| 3 | Supabase, DeltaSync, ElectricSQL | 2,000 → 100 → 1,000 |

The next transaction waited for all readers, with a minimum of 500 ms between starts. Slow batches extend the run. Readers on one transaction share a writer, so there are 810 measured writes across the matrix. The 837,000 deliveries are correlated observations. The results cover warm subscriptions and a shared host CPU budget. They cannot predict throughput under open-loop writes, WAN performance, managed services, reconnect time, cold downloads or per-user filters.

CPU percent uses one core as 100%. CPU time is total work across cores for the same number of transactions. Memory is the highest of 32 cgroup `memory.current` samples, including file cache. SQL calls count top-level statements in the test database after the warm-up reset, excluding statistics queries. WAL processing is only partly visible. JSON totals exclude connection setup, control events and framing. Join duration covers the subscription handshake phase at up to 48 concurrent handshakes. The three protocols acknowledge readiness differently.

## Reproduce or challenge the result

1. Fork the repository. In Actions, run **Ordered feed comparison** on the default branch. The workflow provisions disposable services without an external database or credentials.
2. Download the three `delivery-*` artifacts from that single workflow run into an empty directory. With Python 3.9 or later, run `python3 benchmarks/peers/scale.py DIRECTORY output`. This checks all 27 files and produces the CSV and interactive chart data.
3. To audit this publication without running servers, execute the commands below from the repository root. Share a link to your workflow run and any changes in [the benchmark discussion](https://github.com/WIKKIwk/deltasync/issues).

```sh
python3 -B -m unittest discover -s benchmarks/peers
python3 -B benchmarks/peers/scale.py docs/scale.json.gz output
diff -u site/trials.csv output/trials.csv
```

The [earlier single-run report](peers.md) and [30-minute DeltaSync soak](soak-tail.md) use separate samples and remain available.
