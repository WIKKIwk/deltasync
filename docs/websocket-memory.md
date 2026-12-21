# WebSocket memory with 100,000 rows and 2,000 clients

Median server RSS after 60 status updates fell from **369.14 to 115.72 MiB**
(68.7%). On the third wave of 2,000 connections to one server it fell
from 388.92 to 116.53 MiB after delivery. These are process RSS samples.
They include the loaded feed, runtime, and allocator retention.

## What changed

Both built-in Axum routes start with 512 bytes of read capacity per socket.
The previous 128 KiB default accounts for 250 MiB across 2,000 sockets.
A larger hello still works up to the existing 4 KiB incoming limit.
The same limit on incoming frames rejects an oversized frame before
reserving its payload. The server releases the hello after decoding.

Each feed shares one encoded WebSocket message for a matching base and
current revision. The snapshot uses the same backing string as `Feed::sync`.
Publishing or trimming history clears the entry. The server checks the
cursor against retained history before reuse and falls back to the current
snapshot for an unavailable base. Write buffers and network transmission
remain per socket. Large outbound snapshots can increase those buffers.

## Repeated connections

Each build ran three waves in a single server process. After one verified
cold snapshot, all 2,000 clients resumed, received one new status and
disconnected. Waves two and three deliberately resumed one revision
behind. All 4,000 missing changes and 6,000 live deliveries were checked
per build. The server read three rows for three updates per build.

| Build | Cold RSS | After wave 1 delivery | After wave 2 delivery | After wave 3 delivery | 250 ms after final close |
|---|---:|---:|---:|---:|---:|
| Previous library, 6e23e3f | 111.23 | 369.05 | 384.03 | 388.92 | 380.73 |
| Smaller buffers, edffcec | 110.98 | 120.20 | 121.14 | 121.14 | 121.14 |
| Shared frames too, 7014295 | 106.97 | 115.58 | 116.52 | 116.53 | 116.53 |

All values are MiB. Each line is one short run. Most savings came from
the smaller read buffers. Cold RSS also changed between builds, so the
last two lines cannot isolate the memory cost of frame sharing alone.
A post-close sample includes memory the allocator can reuse.

## Matched delivery comparison

The controls reran the previous library with the new benchmark harness
(6e23e3f). The final build was 7014295. Each cell below is the median of
three runs. P95 measures the interval from before the SQL write to receipt
of a complete WebSocket message, before client decoding. RSS was sampled
at phase end. The archived values come from the [previous report](projection-snapshot.md).

| Workload | Archived RSS, MiB | Control → final RSS, MiB | Saved | Archived p95, ms | Control → final p95, ms | Control → final server CPU, s |
|---|---:|---:|---:|---:|---:|---:|
| Status | 369.05 | 369.14 → 115.72 | 68.7% | 15.187 | 10.615 → 8.441 | 1.16 → 0.78 |
| Last row to front | 375.80 | 375.88 → 124.16 | 67.0% | 22.911 | 17.370 → 15.283 | 0.27 → 0.19 |
| 96 statuses | 391.81 | 391.91 → 136.20 | 65.2% | 43.502 | 31.639 → 31.450 | 0.34 → 0.22 |
| Grouped history | 375.53 | 375.66 → 119.41 | 68.2% | 17.632 | 13.324 → 11.509 | 0.22 → 0.11 |

Flat runs used five warm-ups, 60 status edits, ten moves and twelve
96-key transactions. History runs used two warm-ups and ten edits.
Together the twelve runs checked 1,104,000 measured deliveries.
Each flat run recorded 82 projection reads returning 1,222 rows and
each history run recorded ten reads returning ten owner rows, excluding
warm-ups. JSON payload sizes varied with the random decimal cursor epoch.
Protocol v1 and the Dart client are unchanged.

Flat cold delivery rose from 18.371 to 22.524 ms. The full group joined in
114.656 → 131.199 ms. For history the corresponding values were
17.179 → 15.158 ms and 121.661 → 129.833 ms. The flat control runs
preceded the final runs, and history builds alternated. Short timings
vary with host load. The mixed p95 difference was under 1%.

## Scope and reproduction

Apple M4, macOS, Rust 1.98.1 release, PostgreSQL 18.4, separate server and
generator processes on loopback. Each run used a fresh disposable database.
The generator waited for every client before the next write. Only the first
client downloaded the full snapshot. These results cover warm clients and
exclude mobile rendering, WAN traffic and simultaneous cold downloads.
macOS ps provides sampled RSS and coarse CPU time. Peak RSS is unavailable.

Follow the [isolated setup](postgres-transactions.md#repeat) for each build.
Leave the scenario variables unset for flat runs. Set only
`BENCH_HISTORY=incremental` for history, or only `BENCH_RECONNECT=1`
for the three-wave test, in both processes. Allow local TCP source ports
to recover between runs. See [all 15 run records](websocket-memory.json).
