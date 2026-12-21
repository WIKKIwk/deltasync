# DeltaSync 0.2 recovery under load

**Historical baseline.** These measurements precede the [direct write
fix and follow-up runs](restart-memory.md). On a 16 GiB Apple M4 the Axum process used about 108 MiB RSS with
2,000 warm connections. After a restart invalidated every cursor, RSS reached
4.98 GiB and remained there through the next small edit. Allow for this case
when sizing a deployment. The warm benchmark alone understates that demand.

## Run locally

From the repository root on a non-root Unix account with Rust, Python 3.9+,
Dart, `ps`, `initdb` and `pg_ctl` on PATH, run

```sh
python3 examples/chaos/run.py
```

Use a test machine with ample free RAM and a file descriptor limit that can
reach 8,192. The [runner](../examples/chaos/run.py) builds the release example,
resolves the locked Dart dependencies and runs one round. It creates a private
cluster under `/tmp`, disables PostgreSQL TCP listeners and uses only that
directory's Unix socket. The driver verifies the database directory before
writing. The WebSocket service binds to a new loopback port. No database URL,
credentials or changes to a host app are required. The runner stops its own
children and cluster on exit. A failed assertion or timeout fails the command.
The 120-second watchdog starts after the build and dependency setup.
Use `--repeat 6` for six consecutive rounds with fresh clusters and one build.
With `netstat` installed, add `--tcp-stats` to count loopback TIME_WAIT entries
for the test listener in each direction. See [TCP admission and port reuse](chaos-tcp.md).

## What the checks cover

* The [Rust driver](../examples/chaos/main.rs) validates an ordered snapshot of
  100,000 integer IDs and statuses against a separate SQL read. It holds 2,000
  real WebSockets. Clients with identical cursors must receive byte-identical
  frames. The driver applies one verified copy to shared state, checks epoch
  and revision continuity, and compares every resulting ID and status with SQL
  at recovery checkpoints. Additional probes run alongside the load clients.
* 100 readers pause during three commits. The other 1,900 must keep receiving
  changes. A separate client requests an 8 KiB TCP receive buffer and leaves
  its large initial snapshot unread. It must later receive the original image
  and every edit in order. Both separate and coalesced replays are valid.
* After checking delivery, the driver injects an abrupt network loss on
  2,000 load transports. An observer confirms a change committed during
  the gap. The driver queues all 2,000 warm requests together and allows
  up to 96 concurrent opens through the hello write. All clients must
  replay that change and receive the next live edit.
* PostgreSQL stops in immediate mode with one transaction open. Every socket
  must disconnect, and the route must reject upgrades with HTTP 503. After WAL
  recovery, the committed row must survive and the uncommitted value must be
  absent. All 2,000 cursors resume and receive a new edit.
* The runner kills the server process, changes a row while it is down and
  restarts it on the original port. Every old cursor must receive a snapshot
  with a new epoch. Up to 32 cold transfers run at once. Completed sockets stay
  open for a final live edit. The driver releases its own large decoder buffers
  between the full frame and the next write on the same TCP connection.
* A separate [Dart client](../dart/tool/chaos.dart) corrupts a valid checkpoint
  digest, rejects the cache, verifies a fresh image and uses default retries
  through both outages. It checks all 100,000 rows and the cursor at each
  checkpoint and verifies that logout removes its files.

## Three consecutive local runs

The runs used macOS arm64, PostgreSQL 18.4, Rust 1.98.1 and Dart 3.14.0.
Each finished with all 2,000 load clients receiving the expected data.

| Measurement | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| Warm join, ms | 68 | 71 | 73 |
| Reconnect and replay, ms | 58 | 54 | 50 |
| PostgreSQL restart to route ready, ms | 147 | 158 | 150 |
| PostgreSQL restart through all resumes, ms | 209 | 222 | 219 |
| Server restart to route ready, ms | 55 | 56 | 56 |
| Server restart through all snapshots, ms | 1,281 | 1,289 | 1,312 |
| Warm server RSS, KiB | 110,496 | 109,696 | 110,128 |
| Server RSS after next edit, KiB | 5,224,816 | 5,224,448 | 5,224,816 |

Times cover the Rust client group on loopback. Restart timers begin with
the start request and exclude time spent offline, subsequent SQL checks and
the independent Dart retry delay. Server restart totals include RSS sampling.
This test simulates abrupt transport loss. It does not measure packet loss,
mobile network delays, prolonged stalls or memory after clients disconnect.

One early development run reported a WebSocket reset during the restart
scenario. The exact cause is unresolved. Subsequent diagnostic runs and the
three final runs passed. The high RSS was reproducible. In run 1 the server
grew from 1,415,232 KiB after 500 cold responses to 5,224,800 KiB after 2,000.
The growth per connection is close to the 2.59 MB snapshot size. Tungstenite
0.29.0 reserves a per-socket output buffer and drains it after writes.
The [allocation profile](restart-memory.md) confirms that the per-socket
buffers account for the increase.
