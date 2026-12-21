# Resuming two cached windows

With 2,000 connections, median time from starting the handshakes
through validating all 4,000 replies fell from 72.221 to 65.335 ms.
All eight paired comparisons improved. This is group completion time,
not the latency of a single device or Dart's randomized retry delay.

## What the previous 7% included

The [previous test](windows-load.md) timed the TCP connection, HTTP
upgrade, two opens and both acknowledgments. PostgreSQL startup and
reading the two initial snapshots finished before that timer started.

In four alternating diagnostic pairs, a temporary client split each
connection into four intervals. Each value below is the median of the
four per-run means, in microseconds per connection.

| Stage | Earlier server 797528f | Previous server 2c1b0e7 |
|---|---:|---:|
| Connect and upgrade | 749.9 | 928.2 |
| Send two commands | 9.4 | 8.8 |
| Wait for first reply | 344.0 | 411.6 |
| First reply to validated second reply | 68.2 | 164.4 |

The largest shift occurred during the handshake. The second reply also
often required another scheduling turn. These intervals overlap across
48 concurrent opens and include generator scheduling. They cannot be
summed to explain a fixed percentage of wall time.

In two separate instrumented runs the server found the second open
immediately on only 988 and 964 of 2,000 sockets. A wider buffer alone
did not increase that count. Yielding before checking increased the
count but delayed the first response. A diagnostic client flushing both
ordinary opens together cut the last interval to about 1.3 µs. This
isolated a transport cost without changing any database work. The
earlier 7% varied between runs and cannot be assigned entirely to it.

## How resumption works

The built-in Windows route accepts the optional WebSocket subprotocol
`deltasync.resume.v1`. The default Dart client offers it on warm connection
attempts with more than one known view. If selected and the first two
pending views have cursors, the first text frame contains two tuples
with subscription ID, name, epoch, revision and set_many flag in order.

```json
[[3,"left",[1,2,3,4],7,true],[4,"right",[5,6,7,8],9,true]]
```

Both IDs must be positive and strictly increasing. The server validates
the pair before subscribing. Each view still goes through its own
allowlist, limit, listener-health and replay checks. Replies remain
individual tagged v1 frames, including denials. The server accepts only
two items in this format, only on the first frame and only after selection.
No client waits for another view to become ready. Later commands use
ordinary opens or closes. Single opens, missing cursors, absent protocol
selection and a pair exceeding 4 KiB retain the ordinary path. An upgrade
failure before readiness disables the offer on normal retries. Custom
transports continue to control their own handshakes.

The server borrows registered names, starts the heartbeat on the original
schedule and keeps the 160-byte initial read buffer. Longer frames can
still grow up to the 4 KiB limit. For custom authorization handlers use
`websocket_upgrade(upgrade).protocols(["deltasync.resume.v1"])` before
`on_upgrade` to opt in. The authorized registry is still mandatory.

## Matched release benchmark

Follow the [isolated setup](windows.md#repeat) with 100,000 rows split
across two keyed feeds, two database listeners and 2,000 shared sockets.
Use fresh databases with pg_stat_statements and 48 concurrent handshakes.
The same release generator from `62e79c3` used 100 rounds per phase in
a temporary copy. Run `BENCH_WINDOWS=shared` against `2c1b0e7` and
`BENCH_WINDOWS=resume` against `62e79c3`. The latter checks protocol
selection. Both clients verify the same initial rows, per-view replies
and subsequent deltas. Only the initial open encoding changes.

Each column gives the median across eight runs. Server order alternated
by pair. The last column is the median percentage difference calculated
within each pair. Delivery includes the transaction through text receipt
on loopback. RSS was sampled at phase boundaries.

| Metric | Before | After | Change | Median paired change |
|---|---:|---:|---:|---:|
| Load both feeds, ms | 52.878 | 52.242 | -1.2% | +0.7% |
| Resume all views, ms | 72.221 | 65.335 | -9.5% | -10.7% |
| One active p50, ms | 2.906 | 2.871 | -1.2% | -1.3% |
| One active p95, ms | 4.800 | 4.799 | -0.0% | +0.1% |
| One active p99, ms | 5.301 | 5.129 | -3.2% | -4.3% |
| Both active p50, ms | 4.909 | 4.964 | +1.1% | +1.0% |
| Both active p95, ms | 7.976 | 7.987 | +0.1% | +0.1% |
| Both active p99, ms | 8.323 | 8.309 | -0.2% | +0.3% |
| One active server CPU, ms | 805.000 | 810.000 | +0.6% | -0.6% |
| Both active server CPU, ms | 1320.000 | 1310.000 | -0.8% | +0.4% |
| Server RSS after resume, MiB | 106.055 | 106.586 | +0.5% | +0.4% |
| Server RSS after one, MiB | 106.438 | 106.750 | +0.3% | +0.3% |
| Server RSS after both, MiB | 106.469 | 106.812 | +0.3% | +0.3% |
| Generator RSS after both, MiB | 70.969 | 70.578 | -0.6% | -0.1% |

The final 16 runs verified 9.6 million measured deliveries. Each run
required 100 keyed reads and 100 writes with one active view and 200
of each with both active. The final revisions were 202 and 102.
Server RSS after both phases increased by 0.344 MiB. This is a small
residual cost, so the measurements do not show exact memory parity.

An intermediate encoding of two complete commands took 67.845 ms
and increased RSS after both phases by 0.906 MiB. An experimental
write timer change reduced the compact version's memory difference
slightly, but both-active p99 rose from 8.405 to 9.575 ms in that
comparison. The change was discarded. See the [raw results](windows-resume.json)
for the final comparison, exploratory builds and diagnostic probes.
The default Dart client also verified both 50,000-row baselines and
two warm reconnects against both the previous and updated Rust servers.
