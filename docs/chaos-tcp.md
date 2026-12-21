# TCP admission and port reuse in the chaos driver

The [chaos test](chaos.md) opens 2,000 real WebSockets on one loopback host,
reconnects them after an injected outage and checks recovery from two server
failures. One round creates more than 8,000 TCP connections. The changes
are confined to this test setup. Production socket policy, PostgreSQL,
the Dart client and machine-wide network settings are unchanged.

## Opening failures

The original driver attempted every warm TCP connection and WebSocket
upgrade concurrently. The Mac reported a listen queue limit of 128. A
separate Axum loopback experiment held back accepts for 75 ms with a
backlog of 128. One of five 2,000-open bursts reset 98 connections at TCP
connect, before sending a WebSocket hello. The other four bursts succeeded.
With 96 opens in flight both delayed trials completed all 2,000 opens.
Reducing the backlog to eight also reproduced resets during HTTP upgrade.
These experiments demonstrate queue pressure as a failure mechanism. There
was no packet trace of the original incidents to attribute each one.

The driver now queues the entire warm wave and allows 96 concurrent
handshakes through the hello write. It releases each slot before waiting
for the first reply. Cold snapshot transfers retain their original limit
of 32. Every successful socket stays open for verification. A failed
connection fails the run. No retry or skipped client can count as success.

## Port exhaustion

The Mac allocated ephemeral ports from 49152 through 65535. The old driver
initiated two large waves of ordinary closes. Each put thousands of client
source ports into TIME_WAIT. Earlier rapid runs eventually failed to obtain
a source address. Counting all loopback TIME_WAIT entries together overstates
the client port demand because many entries share one server port.

* At the deliberate network fault only, after checking the received data,
  the driver sets zero linger on the 2,000 load sockets and drops them.
  This deliberately sends TCP resets to simulate a cut. It discards any
  unsent data and must stay out of normal shutdown and application code.
* At the end of a successful round the driver waits for the live edit,
  SQL comparison and Dart logout. It then stops the test server first and
  drains the client sockets. The listener side holds the final TIME_WAIT
  entries on its one port. No system timeout or port range is changed.

## Comparison

Three completed pairs on Apple M4, macOS arm64, PostgreSQL 18.4. The old
driver was built from `294334c` and the new one from `7c5c85a`. Run order
was old/new, new/old, old/new. The [raw results](chaos-tcp.json) include
all paired timings and a separate consecutive-run check. The clocks
include admission delays. TIME_WAIT was sampled after each round.

| Median, 100,000 rows and 2,000 clients | Old | New |
|---|---:|---:|
| Client-side TIME_WAIT entries | 3,679 | 5 |
| Listener-side TIME_WAIT entries | 4,002 | 6,002 |
| Warm join, ms | 77 | 82 |
| Reconnect and replay, ms | 52 | 50 |
| PostgreSQL restart through all resumes, ms | 233 | 219 |
| Server restart through all snapshots, ms | 1,099 | 1,082 |
| First live edit after restart, µs | 11,362 | 11,488 |
| Warm server RSS, KiB | 110,800 | 105,344 |
| Post-restart server RSS after live edit, KiB | 105,472 | 105,440 |

Warm admission took 5 ms longer and the first live edit took 126 µs
longer in these samples. Timings vary with the host load. All paired
rounds passed the full data checks. Run from the repository root with
`netstat` available to repeat the test and sample both ends of each socket.

```sh
python3 examples/chaos/run.py --repeat 6 --tcp-stats --max-server-mib 192
```

Six consecutive isolated rounds passed with the 192 MiB sample ceiling.
All 2,000 sockets recovered in each phase without an unexpected reset,
address allocation failure or skipped client. The loopback client counts
were 5, 5, 5, 6, 6 and 7. The listener counts were 6,002 each. Median
post-restart server RSS was 105,440 KiB. These observations apply to the
local driver. Other workloads can still exhaust host ports independently.
