# Updating one of two windows

The [first comparison](windows.md) measured a 13.2% higher one-active
delivery p95 for shared sockets (8.418 ms versus 7.438 ms). It compared
two transports. Timing that experiment alone cannot attribute the whole
difference to one function.

See the [follow-up measurements](windows-wake.md) for the health wait
and wake order changes.

## Costs removed

* Each pass allocated a vector and a boxed wait for every open view.
  A change to one view dropped its neighbor's pending data and health
  waits. With two views per socket this meant at least 6,000 allocations
  to rearm 2,000 sockets. Each subscription now owns a pinned stream.
  Pending neighbors keep their registrations through sends and controls.
  The rotation order and database failure checks remain in place.
* Even a shared small delta used to be copied into a new tagged string
  per recipient. The existing per-feed replay entry now holds at most
  one tagged copy for a body up to 4 KiB. A hit requires the same base
  and subscription ID. Publication and history eviction clear the entry.
  Other IDs, snapshots, oversized bodies and compact negotiated patches
  get their own prefix outside the feed lock. Authorization, cursors,
  the wire format and the public API are unchanged.

Two isolated release measurements used ten blocks of 20,000 operations
after one warm-up block. The median block mean for rearming, signaling
and polling two PostgreSQL-backed subscriptions with only the second
ready fell from 393 to 218.5 ns. The probe used a no-op waker, direct
watch updates and no network, runtime scheduling or SQL in the timed loop.
For a fixed one-row status delta the old formatting expression on the
ordinary frame took 97 ns versus 34.5 ns for the tagged cache hit. This
second probe alternated the two paths on the same build. These local
costs cannot be added directly to predict concurrent delivery latency.

## Matched runs

The old server and all clients used `b95ff30`. The updated server used
`49294f1`. Follow the [same setup](windows.md#repeat) with a fresh
disposable PostgreSQL database for each run. For each series use the six
permutations in the [raw results](windows-solo.json), once each.

All modes verified the same 100,000 rows split across two feeds, with
2,000 readers and 4,000 active subscriptions. Separate used 4,000 sockets
on the original server. Shared used 2,000 sockets. The generator resumed
both cursors after verifying the two initial snapshots. In this workload
readers opened the views with matching IDs. Different IDs can reduce
reuse. Local delivery includes the transaction through text receipt
before decoding. Each cell is a median across six runs, including outliers.
RSS samples are phase boundaries and CPU times have coarse resolution.

### Extended series

The generator used 100 transactions per phase by changing only
`ROUNDS` in `examples/benchmark/windows.rs` from 20 to 100 in a temporary
copy. The server binaries were unchanged between series.

| Metric | Separate | Shared before | Shared after | vs shared before | vs separate |
|---|---:|---:|---:|---:|---:|
| Load both feeds, ms | 92.961 | 92.412 | 96.626 | +4.6% | +3.9% |
| Resume all views, ms | 113.765 | 73.030 | 63.706 | -12.8% | -44.0% |
| One active p50, ms | 3.498 | 3.620 | 3.499 | -3.3% | +0.0% |
| One active p95, ms | 6.190 | 7.157 | 6.477 | -9.5% | +4.6% |
| One active p99, ms | 7.467 | 9.258 | 7.682 | -17.0% | +2.9% |
| Both active p50, ms | 6.616 | 6.059 | 5.925 | -2.2% | -10.4% |
| Both active p95, ms | 11.689 | 11.086 | 10.268 | -7.4% | -12.2% |
| Both active p99, ms | 13.393 | 13.523 | 11.899 | -12.0% | -11.2% |
| One active server CPU, ms | 1020.000 | 1130.000 | 1075.000 | -4.9% | +5.4% |
| Both active server CPU, ms | 2080.000 | 1675.000 | 1635.000 | -2.4% | -21.4% |
| Server RSS after one, MiB | 113.984 | 107.133 | 106.336 | -0.7% | -6.7% |
| Server RSS after both, MiB | 113.984 | 113.867 | 106.375 | -6.6% | -6.7% |
| Generator RSS after both, MiB | 91.586 | 70.531 | 70.984 | +0.6% | -22.5% |

The shared one-active p95 improved in four of six extended pairs. It
remained 0.287 ms above the separate control. The two-active p95 improved
in five of six pairs. The measured server RSS advantage over separate
sockets persisted in both series.

### Standard series

| Metric | Separate | Shared before | Shared after | vs shared before | vs separate |
|---|---:|---:|---:|---:|---:|
| Load both feeds, ms | 92.979 | 96.458 | 98.587 | +2.2% | +6.0% |
| Resume all views, ms | 116.941 | 71.420 | 76.912 | +7.7% | -34.2% |
| One active p50, ms | 3.115 | 3.270 | 3.750 | +14.7% | +20.4% |
| One active p95, ms | 5.383 | 7.519 | 7.418 | -1.3% | +37.8% |
| One active p99, ms | 5.928 | 12.970 | 8.461 | -34.8% | +42.7% |
| Both active p50, ms | 6.337 | 6.973 | 7.120 | +2.1% | +12.3% |
| Both active p95, ms | 12.601 | 11.892 | 12.534 | +5.4% | -0.5% |
| Both active p99, ms | 14.888 | 13.298 | 16.998 | +27.8% | +14.2% |
| One active server CPU, ms | 175.000 | 200.000 | 235.000 | +17.5% | +34.3% |
| Both active server CPU, ms | 410.000 | 380.000 | 370.000 | -2.6% | -9.8% |
| Server RSS after one, MiB | 114.008 | 107.031 | 106.422 | -0.6% | -6.7% |
| Server RSS after both, MiB | 114.008 | 107.148 | 106.422 | -0.7% | -6.7% |
| Generator RSS after both, MiB | 88.172 | 67.039 | 67.570 | +0.8% | -23.4% |

The short series improved one-active p95 in five of six pairs. Its
median improvement was only 1.3%. Resume and both-active p95 went up
7.7% and 5.4% respectively. The direction reversed on the extended
series. The spread does not support a uniform speedup claim.

Feed startup precedes any socket activity. In 12 additional startup-only
pairs with alternating order and fresh databases, median load was 89.814
versus 90.858 ms (+1.2%). Each build was faster in six pairs.

All 36 full runs checked recipient, subscription, epoch, base, revision
and changed fields for 12,960,000 deliveries in total. With one active
view each transaction needed one keyed read and one write. With both
active it needed two of each. Final revisions were 42 and 22 in the
standard series and 202 and 102 in the extended series. The payload
format is unchanged. Random epoch lengths slightly affect byte counts.
