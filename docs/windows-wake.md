# Single active window after an idle interval

The [previous extended series](windows-solo.md) put the shared one-active
p95 at 6.477 ms and the separate control at 6.190 ms (+4.6%). The gap was
0.287 ms across two configurations, with variability between runs.

## Isolated costs

On the server, each data wake won a select that dropped the pending
PostgreSQL status wait and started it again. The ordinary PostgreSQL
route already kept that wait alive. In addition, the fair rotation left
the active view behind the idle one for the next wake.

* `6c2954e` keeps one health wait registered until a status change or
  closure. A separate guard checks for any change since admission before
  yielding the cursor, including a complete outage and recovery between
  polls. A successful send rotates the served suffix in place.
* `b2a7b3f` starts in round-robin order. After all views have returned
  pending, it polls the last slot first on wake. After delivery, queued
  views again get the first turn. Controls, authorization and the wire
  format are unchanged.

Median nanoseconds per server wait cycle in isolated release probes:

| Path | Before | Persistent health wait | With wake order |
|---|---:|---:|---:|
| Ordinary watch and persistent health wait | 109 | 111 | 111 |
| One named subscription | 157 | 129 | 125.5 |
| Two subscriptions, first slot signaled | 178 | 148.5 | 171.5 |
| Two subscriptions, last slot signaled | 200 | 177 | 147 |

The last row represents repeated updates to the same view. When activity
switches to the front slot, the hint can cost an extra poll. It applies
only after a fully idle pass. The probes used a no-op waker, two live
PostgreSQL-backed feeds and direct watch notifications. Each cycle polled
to pending, signaled one feed, polled again and checked the cursor. The
ordinary reference polled the status and data futures directly. Twelve
blocks of 20,000 cycles followed a warm-up block, rotating the path order.
SQL, network writes and task scheduling were outside the probe.

The generator timestamps receipt before routing and decoding. A separate
probe of its `unpack` function took 1.49 ns for an ordinary frame versus
5.71 ns with the subscription tag (12 blocks of 200,000 iterations). That
work can affect subsequent receives. These component measurements cannot
explain an exact fraction of concurrent end-to-end p95.

## 100,000 rows and 2,000 readers

Repeat the [isolated window benchmark](windows.md#repeat) with two 50,000-row
feeds. The generator was built from `33217b9` with only `ROUNDS` set to
100 in a temporary copy. The same generator ran against all servers.
Separate and shared before used `33217b9`. Shared after used `b2a7b3f`.
All three served 4,000 views. Separate used 4,000 physical sockets and
each shared configuration used 2,000. Each run verified both baselines
before resuming the readers and used a fresh local PostgreSQL database.
Each order of the three modes ran once. Values are medians across six
runs per mode. [Per-run measurements and probes](windows-wake.json)
include every run. Timings include the transaction through local frame
receipt. RSS was sampled at phase boundaries.

| Metric | Separate | Shared before | Shared after | vs shared before | vs separate |
|---|---:|---:|---:|---:|---:|
| Load both feeds, ms | 99.745 | 90.980 | 93.441 | +2.7% | -6.3% |
| Resume all views, ms | 144.192 | 59.101 | 62.280 | +5.4% | -56.8% |
| One active p50, ms | 3.349 | 3.277 | 3.234 | -1.3% | -3.4% |
| One active p95, ms | 5.945 | 5.762 | 5.671 | -1.6% | -4.6% |
| One active p99, ms | 6.748 | 6.919 | 6.151 | -11.1% | -8.8% |
| Both active p50, ms | 6.433 | 5.531 | 5.675 | +2.6% | -11.8% |
| Both active p95, ms | 11.460 | 9.133 | 9.284 | +1.7% | -19.0% |
| Both active p99, ms | 13.419 | 10.094 | 10.032 | -0.6% | -25.2% |
| One active server CPU, ms | 965.000 | 985.000 | 955.000 | -3.0% | -1.0% |
| Both active server CPU, ms | 2045.000 | 1485.000 | 1460.000 | -1.7% | -28.6% |
| Server RSS after one, MiB | 114.031 | 106.531 | 106.531 | +0.0% | -6.6% |
| Server RSS after both, MiB | 114.062 | 106.578 | 106.562 | -0.0% | -6.6% |
| Generator RSS after both, MiB | 91.391 | 70.797 | 70.586 | -0.3% | -22.8% |

The previous 4.6% deficit did not reproduce as a stable transport cost.
Even the unchanged shared build measured below the separate control here.
The relevant code comparison is shared before versus shared after. The
single-active median p95 fell 1.6% in that comparison. Resume and
dual-active median p95 increased 5.4% and 1.7%, respectively.

## Paired check

To check the sensitivity to run order, eight more pairs used the same
generator and servers on 2,000 shared sockets, alternating which version
went first. Extra before and after show medians across those eight runs
per build. Each paired percentage is the median of
`100 * (after / before - 1)` within the indicated pairs. This statistic
compares neighboring runs and can differ from dividing two medians.

| Metric | Extra before | Extra after | Paired change, original 6 | Paired change, extra 8 | Paired change, all 14 |
|---|---:|---:|---:|---:|---:|
| Feed load, ms | 86.746 | 93.086 | -0.9% | +8.2% | +2.4% |
| Resume, ms | 57.783 | 58.547 | +0.8% | -1.6% | -0.2% |
| One p50, ms | 3.158 | 3.158 | -3.1% | -1.9% | -1.9% |
| One p95, ms | 5.458 | 5.480 | -4.8% | -2.9% | -3.9% |
| One p99, ms | 6.429 | 6.368 | -5.7% | -9.4% | -8.0% |
| Both p50, ms | 5.584 | 5.455 | +0.2% | +0.3% | +0.3% |
| Both p95, ms | 9.296 | 8.918 | -3.7% | -1.8% | -1.8% |
| Both p99, ms | 10.826 | 10.078 | +0.5% | -1.7% | -0.7% |
| One CPU, ms | 940.000 | 935.000 | -4.7% | -4.8% | -4.7% |
| Both CPU, ms | 1480.000 | 1440.000 | -3.9% | -2.8% | -3.9% |
| One RSS, MiB | 106.289 | 106.562 | +0.0% | +0.2% | +0.1% |
| Both RSS, MiB | 106.344 | 106.594 | +0.0% | +0.2% | +0.1% |

In 9 of 14 pairs, one-active p95 was lower after the change. The median
paired improvement was 3.9%. The additional series alone had nearly equal
one-active group medians (5.458 versus 5.480 ms). The underlying spread
is large compared with the estimated savings. Neither a fixed speedup
nor a permanent advantage over separate sockets follows from these runs.

Across the 14 pairs, resume and both-active p95 had median paired changes
of -0.2% and -1.8%. Feed initialization, timed before the window code
runs, rose 2.4% on this measure. Server RSS was within 0.1% on the same
measure after rounding. The six matched three-way runs retained a 6.6%
server RSS saving against separate sockets.

All 34 runs checked 20,400,000 deliveries in total for recipient, view,
epoch, base, revision and changed status. Each run finished at revisions
202 and 102 after two warm-up transactions and 100 transactions per phase.
One active view required 100 keyed reads and 100 writes. Both active
required 200 of each. No client code or protocol change is required.
