# Initial snapshot and WebSocket connection time

A full 100,000-row snapshot reached the first client in **12.73 ms**.
The next **2,000** clients resumed in **78.28 ms**. Both changes apply
automatically to Feed and PgFeed. The v1 protocol, Dart client, SQL and
512-byte initial read buffer stay unchanged.

## Where the time went

The [previous RAM study](websocket-memory.md) recorded a cold increase
from 18.37 to 22.52 ms and a group join increase from 114.66 to 131.20 ms.
Repeating that comparison in alternating pairs with identical instrumentation
gave 20.41 → 20.86 ms cold and 119.91 → 125.99 ms for the group including
process sampling. Individual pairs changed direction. The earlier magnitude
did not reproduce. These short runs cannot assign the entire difference to
the buffer change.

Separate server timing probes showed two costs present in both earlier
versions. Values below are medians of three runs per build. Per-client
numbers use the mean across the 2,000 warm clients in each run.

| Server work | Previous | Current |
|---|---:|---:|
| First hello parsed to first frame preparation | 1.139 ms | <0.001 ms |
| First snapshot construction | 15.493 ms | 10.503 ms |
| Wrap and validate shared UTF-8 | 0.069 ms | 0.068 ms |
| Send first frame into transport | 0.545 ms | 0.571 ms |
| Warm hello parsed to frame preparation, per client | 1.220 ms | 0.000154 ms |

The old handler awaited the first tick of a new Tokio interval before
sending anything. Scheduling the first ping for 25 seconds in the future
removes that wait. The server still subscribes before reading the feed.
A paused-clock test checks immediate initial and resumed replies, the
first ping, a valid pong and disconnection after a missed pong.

The first snapshot used to search a tree by ID for every ordered row.
The view now stores rows densely in insertion order with IndexMap.
The encoder reads by position when the ID matches. After an early move
or deletion, a mismatch uses the keyed lookup so logical order always
wins. Incremental span reuse still handles later field edits.

## Matched release results

Each column is the median of three independent runs on the same machine.
The control uses the library at f06c989. Both sides use the benchmark
timings added in ec8016b and the same Tokio test features. The current
library is bdd2392. Timed server probes ran separately.

| Measurement | Control | Current |
|---|---:|---:|
| Feed load before accepting connections | 97.52 ms | 93.38 ms |
| Cold receipt including upgrade | 21.05 ms | 12.73 ms |
| All 2,000 resumes, wall time | 126.81 ms | 78.28 ms |
| All resumes with legacy process sampling | 131.60 ms | 80.98 ms |
| Per-client upgrade p95 | 1.817 ms | 1.624 ms |
| Per-client hello to reply p95 | 2.472 ms | 0.777 ms |
| Status delivery p95 | 8.77 ms | 8.27 ms |
| Move delivery p95 | 15.29 ms | 15.14 ms |
| 96-key delivery p95 | 37.05 ms | 31.78 ms |
| Server RSS after status | 115.70 MiB | 113.00 MiB |
| Server RSS after moves | 124.13 MiB | 119.92 MiB |
| Server RSS after 96-key updates | 136.16 MiB | 132.03 MiB |

The three-wave reconnect check measured 112.83, 113.81 and 110.59 MiB
after each live delivery. Every socket in the last two waves recovered a
missed update first. Each update read one row. RSS includes retained
allocator pages and the loaded view.

Six additional runs validated all rows and their order after each edit.
Server-only incremental snapshot medians were 0.269 → 0.299 ms after one
status, 7.739 → 8.141 ms after a move and 0.340 → 0.324 ms after 96 edits.
The first two increased slightly in this separate workload.

## Reproduction

Use the [isolated benchmark setup](postgres-transactions.md#repeat) on
loopback with a fresh database for each run. The host was an Apple M4
running macOS, Rust 1.98.1 release and PostgreSQL 18.4. Each flat comparison
used pairs in control/current, current/control, control/current order.
The older RAM comparison used 6e23e3f and f06c989 with the same driver.
Leave scenario variables unset for flat runs. Use only BENCH_RECONNECT=1
for three waves or BENCH_SNAPSHOT=1 for incremental verification.

One cold client receives the full image, then the driver verifies every
row before opening warm WebSockets with 48 concurrent handshakes.
The group timer ends once all acknowledgments are validated. Its legacy
counter also includes the initial resource sampling. The flat comparison
verified 984,000 timed deliveries across six runs after warm-up. Each run
checked 82 projection reads returning 1,222 rows. No mobile rendering,
WAN traffic or simultaneous cold downloads were measured.

[Run data](startup.json) includes the two comparisons, three-wave check,
snapshot checks and separate temporary server timings. To reproduce the
latter, time the code after hello parsing through heartbeat setup,
State::frame on the first cache miss, wrapping the text and awaiting send.
The warm timers aggregate setup, frame retrieval and send across the
2,000 initial acknowledgments. Server and client timing windows overlap.
