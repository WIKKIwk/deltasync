# PostgreSQL transaction grouping at 2,000 connections

A single 100,000-row projection served 2,000 simultaneous WebSockets. Three
runs of the 0.1 adapter (f08337b) preceded three of 0.2 (c965c85). The
[raw samples](postgres-transactions.json) include each run. The table
gives medians of the three per-run percentiles, in milliseconds.

| Workload | Before p50 | After p50 | Before p95 | After p95 |
|---|---:|---:|---:|---:|
| One status, 60 transactions | 21.581 | 8.206 | 28.981 | 14.739 |
| Move last to first, 10 transactions | 46.823 | 32.350 | 55.598 | 39.674 |
| 96 statuses, two publishers, 12 transactions | 28.397 | 27.523 | 49.047 | 45.987 |

## Duplicate signal workload

Each transaction updated the same 96 integer IDs with a new value. The
row trigger and the driver each signaled every key in the same transaction.
The driver deliberately made 96 notify_id calls even with the trigger
installed. Applications normally need only one publisher.

| Count per mixed phase, identical in all three runs per version | Before | After |
|---|---:|---:|
| Committed PostgreSQL notifications observed | 2,304 | 1,152 |
| Incremental projection SELECT calls | 24 | 12 |
| Rows returned by projection SELECTs | 1,920 | 1,152 |
| WebSocket deliveries verified | 24,000 | 24,000 |

The earlier trigger sent a JSON number and the manual publisher a JSON
string. PostgreSQL delivered both. The old listener read each batch of 128
hints and then the remaining 64. Matching payloads now fold at commit.
The tagged listener uses a PostgreSQL protocol Sync to collect pending
messages, then refreshes the distinct keys. The SELECT counts exclude
manual notification calls and protocol messages. The 300-ID integration
test separately checks one publication beyond the original 128-hint limit.

The SQL reduction held across runs. Mixed p95 varied from 45.469 to
58.478 ms before and 33.170 to 46.830 ms after. The ranges overlap.
Single-key edits had one projection SELECT both before and after. They
also bypass the previous 10 ms batching timer, so their latency improvement
cannot be attributed to fewer notifications.

## Measurement boundaries

- Apple M4, macOS, Rust 1.98.1 release, PostgreSQL 18.4, isolated loopback.
  Separate server and generator processes, one feed, one writer and one
  verified cold snapshot followed by 2,000 resumed sockets.
- Five warm-up writes were excluded. Each run checked 164,000 deliveries,
  including revisions, every expected status and order moves. The six runs
  total 984,000 measured deliveries. The driver waited for every socket
  before the next write. Timing starts before the update or mixed transaction
  and ends at WebSocket receipt, before parsing. The earlier and later builds
  used the same workload with stricter SQL and signal assertions in 0.2.
- The observer counted PostgreSQL notifications independently of the feed.
  pg_stat_statements counted projection reads and top-level writes. The
  mixed phase allowed 75 ms after delivery for redundant reads to finish.
- Median server RSS at the end of the mixed phase was 453.6 MiB for both
  versions. Server CPU time for that phase was about 0.38 and 0.39 seconds
  respectively. macOS ps samples have limited precision. Peak RSS and
  PostgreSQL cgroup data are unavailable on this host and recorded as null.
  Payload byte differences correspond to the random decimal cursor epoch.
- This is a short local benchmark. It does not measure mobile rendering,
  WAN latency, simultaneous full downloads or sustained overload.

## Repeat

Run the [benchmark workflow](../.github/workflows/benchmark.yml) on a
disposable Linux runner for each revision, or use the same release example
on macOS with a fresh database named deltasync_bench and pg_stat_statements
enabled. Build with `cargo build --locked --release --features postgres --example benchmark`.
Set DELTASYNC_BENCH_URL to that disposable database only. Run the example
in serve mode and wait for BENCH_READY. Pass its PID in BENCH_SERVER_PID
when running the same executable in clients mode. The server binds to
127.0.0.1 port 18099. Use a file descriptor limit above 2,000 per process.
Stop the temporary server and discard the test database after each run.
