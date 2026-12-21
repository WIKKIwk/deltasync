# DeltaSync 0.2 stability test

**Passed for 1,800.064 seconds** with 100,000 rows and the same 2,000
WebSockets. All 7,200,000 expected deliveries passed verification. No
connection needed a retry. At revision 3,600, the final snapshot matched
PostgreSQL for every ID, priority, status and position.

Measured on 2026-12-21 from 11:46:06 to 12:16:06 UTC at commit `68c6555`.
The release server, Rust load generator and PostgreSQL 18.4 ran on one
Apple M4 with 16 GiB RAM, macOS 27.4 and rustc 1.98.1. Setup, the initial
feed load (75.68 ms), client joins (96.57 ms) and the final comparison
are outside the timed workload.

See the [follow-up profile](soak-tail.md) for the 357 ms outlier, the
client read-buffer comparison and the new 30-minute measurements.

## Latency in milliseconds

| Measurement | Samples | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|
| SQL submission to client receipt | 7,200,000 | 7.307 | 20.568 | 26.374 | 357.180 |
| SQL submission to last recipient | 3,600 | 12.044 | 25.900 | 31.519 | 357.180 |
| SQL write round trip | 3,600 | 0.706 | 1.892 | 3.293 | 37.726 |

Two of 60 windows included deliveries above 100 ms. The windows ending
at 8 and 17 minutes reached 357.180 and 157.764 ms. Their slowest SQL
write round trips were 7.490 and 1.301 ms. The largest scheduling lag
was 377.467 ms in a separate window ending at 7.5 minutes. These samples
do not isolate the cause of the spikes. Mean 30-second delivery p95 rose
from 16.723 ms in the first five minutes to 18.885 ms in the last five.

## Resources

| Process | Start RSS MiB | End RSS MiB | Highest sampled RSS MiB | Mean CPU | Highest 30 s CPU |
|---|---:|---:|---:|---:|---:|
| DeltaSync | 106.95 | 40.02 | 106.95 | 3.69% | 6.27% |
| Rust load generator | 347.22 | 257.23 | 347.22 | 5.56% | 9.70% |
| PostgreSQL processes | 114.61 | 62.67 | 114.61 | 0.195% | 0.43% |

Server RSS dropped early and fluctuated afterward. Its five-minute mean
was 64.15 MiB at the start and 42.84 MiB at the end. This observation
alone cannot rule out a leak.

## PostgreSQL work

The driver issued 2,880 individual status changes, 360 moves and 360
batches of 96 changes. Each transaction produced one keyed read across
all subscribers. Each 30-second window had 60 writes and 60 keyed reads
with 630 rows affected and 630 rows returned.

| Top-level statement | Calls | Rows | Total execution ms | Mean ms |
|---|---:|---:|---:|---:|
| UPDATE | 3,600 | 37,800 | 633.217 | 0.176 |
| Keyed SELECT | 3,600 | 37,800 | 183.241 | 0.051 |

These `pg_stat_statements` counters cover the measured table updates and
keyed reads only. They exclude monitoring queries, initial loading and final
validation. Clients received 1,437,748,000 bytes of delta JSON, excluding
WebSocket framing and transport overhead.

## Reproduction

From the repository root, run the following on a dedicated macOS host with
Python 3.9+, Rust, PostgreSQL tools including `pg_stat_statements`, `ps`,
`pgrep` and a file descriptor limit of at least 8,192.

```sh
python3 examples/benchmark/soak.py --seconds 10 > smoke.jsonl
python3 examples/benchmark/soak.py > soak.jsonl
```

The [runner](../examples/benchmark/soak.py) initializes a temporary PostgreSQL
cluster with a private Unix socket and TCP disabled. It binds the Rust server
to an OS-assigned port on 127.0.0.1. It stops both benchmark processes and
the cluster on exit. Require a successful exit and a final `complete` event.

One client checks the cold snapshot. The next 2,000 Rust clients resume from
its cursor with `set_many` enabled and up to 48 concurrent handshakes. The
clock starts after all acknowledgements. Every five seconds the
[driver](../examples/benchmark/soak.rs) changes eight individual statuses,
moves one row from last to first and updates 96 statuses in one transaction.
It schedules writes 500 ms apart and waits for all deliveries before the next
write. The same clients stay connected with no automatic retries. Each round
checks client identity, epoch, base revision, new revision and expected
payload. After timing, a new client fetches a snapshot for comparison with
an independent SQL query ordered by priority and ID.

The [30-second samples](soak.csv) include per-window latency and cumulative
SQL counters. Delivery starts immediately before the driver submits the SQL
update and ends when the Rust client reads a text frame, before parsing it.
Last delivery is the maximum across the 2,000 recipients of one transaction.
Write time is the client-side SQL round trip. Global percentiles use nearest
ranks over microsecond histograms. Scheduling lag measures the delay before
the driver starts the write and is excluded from delivery latency.

Server and generator CPU use process CPU time divided by wall time. 100%
represents one logical core. PostgreSQL CPU uses sampled process time deltas
and can miss short-lived processes. PostgreSQL RSS sums the postmaster and
its children, so shared pages can count more than once. RSS is sampled at
startup and 30-second boundaries. It can change with macOS memory pressure
and does not measure live allocations or capture every transient peak.

This run covers steady local traffic on one feed. It does not measure mobile
rendering, WAN latency, concurrent cold downloads or maximum throughput.
