# Restart memory with 2,000 live sockets

After a server restart, the standard routes now keep one shared feed image
and send large text frames directly. The [original chaos run](chaos.md)
recorded 4.98 GiB of server RSS after the next edit. The new median was
103.0 MiB for the same 100,000 rows and 2,000 clients. This is a local
fixture result. The size of a real feed and its history still matters.

## Allocation profile

A separate macOS heap capture after the first post-restart edit showed
2,001 live blocks of 2,605,056 bytes each. One came from snapshot rendering.
The allocation stacks for the per-socket buffers reached
`FrameCodec::buffer_frame` in Tungstenite 0.29 through the DeltaSync send
path. The codec reserves space for the whole frame in a vector. Draining
the written bytes leaves its capacity allocated for the connection lifetime.
Those 2,000 extra blocks alone accounted for 5,210,112,000 bytes.

| Server heap with 2,000 sockets | Before | After |
|---|---:|---:|
| Warm allocated bytes | 93,059,376 | 93,059,504 |
| Allocated bytes after restart and live edit | 5,307,904,160 | 94,926,496 |
| Snapshot-sized blocks after the edit | 2,001 | 1 |

The [writer](../src/transport.rs) flushes queued acknowledgments and control
frames, formats a standard server text header with Tungstenite and writes
the header and borrowed UTF-8 payload through the upgraded stream. Partial
writes retain the current payload until completion or the existing 15-second
deadline. Messages below 8 KiB use the buffered path. Inbound validation,
mask handling, negotiation and the 4 KiB inbound limit still apply. Large
tagged window messages can still allocate a temporary prefixed payload.

Use `Feed::route()`, `PgFeed::route()` or `Windows::route()` as before.
Custom handlers can accept `deltasync::DeltaUpgrade` and return
`authorized_feed.upgrade(upgrade)` after authorization. The older
`serve(axum_socket)` entry points cannot access the underlying stream
and still use Axum's buffered writer.

## Timings and RSS

[Measurements](restart-memory.json) from three completed pairs on a 16 GiB
Apple M4 with PostgreSQL 18.4 and Dart 3.14.0. Each build used the same release
driver and a fresh disposable database. Run order was old/new, new/old,
old/new. Profiling was disabled for timing. Each warm burst started 2,000
opens together. Cold transfers were limited to 32 in flight, keeping all
completed connections open for the next live edit.

| Median across successful pairs | Before | After |
|---|---:|---:|
| Warm join, ms | 80 | 77 |
| Warm server RSS, KiB | 110,704 | 110,768 |
| Reconnect and replay, ms | 55 | 55 |
| PostgreSQL restart to route ready, ms | 162 | 178 |
| PostgreSQL restart through all resumes, ms | 226 | 244 |
| Server restart to route ready, ms | 62 | 59 |
| Server restart through all snapshots, ms | 1,706 | 1,121 |
| First live edit through all deliveries, µs | 34,512 | 11,216 |
| Server RSS after that edit, KiB | 1,613,696 | 105,488 |

PostgreSQL recovery took 18 ms longer in these runs. The readiness check
accounts for 16 ms of the median difference and polls every 20 ms. These
runs do not isolate a cause. RSS varies under memory pressure, including
compression and swapping. The old build's RSS in this comparison was lower
than in the original report even though the heap profile reproduced the
per-connection allocations.

One additional pair failed to get local TCP addresses on both builds during
rapid repetitions. There were over 21,000 loopback sockets in TIME_WAIT.
Separate runs also saw a connection reset during opening on each build.
These failures are excluded from timing. Subsequent [TCP experiments](chaos-tcp.md)
reproduced the opening failure and changed how the driver handles bursts and teardown.
All completed pairs passed the data, recovery and Dart checks.

## Reproduce

Follow the [chaos prerequisites](chaos.md). A normal test needs no profiler.
The optional ceiling checks the server RSS samples taken during the run.
It is a test budget and does not limit production memory.

```sh
python3 examples/chaos/run.py --max-server-mib 192
```

On macOS, capture the two server heaps and cold allocation stacks in a new
private directory. Run this separately from timing tests. Leave time between
repeated bursts for local TCP ports to become available.

```sh
python3 examples/chaos/run.py --profile-dir /tmp/deltasync-profile
```

The reports are local diagnostic files. Keep them private as they can include
machine paths and process metadata.
