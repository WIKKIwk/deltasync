# Keyed PostgreSQL startup

The [previous 14 pairs](windows-wake.md) showed a 2.4% median paired
increase in initial load time. The original six pairs measured −0.9%
and the extra eight +8.2%. The earlier server change only affected
WebSocket dispatch. `windows-serve` stops the load timer after starting
both feeds, before constructing the routes or accepting clients. Those
runs do not isolate a code cause for the 2.4% variation.

## Where the time went

A release probe measured sequential startup of the same two keyed feeds on
an isolated PostgreSQL table. Each build ran once to warm up and twelve
more times to measure. Values are medians of the sum for both feeds.
The original and first optimized builds were measured separately, so the alternating uninstrumented
runs below are the primary comparison.

| Stage | Before, ms | After, ms |
|---|---:|---:|
| Connect, LISTEN and describe | 5.094 | 4.458 |
| Fetch and decode | 77.836 | 37.809 |
| Check keys and normalize IDs | 14.213 | 12.235 |
| Build ordered feeds | 14.587 | 12.585 |

Previously PostgreSQL constructed one JSONB object per row and SQLx
parsed that representation into Rust values. The listener already
described the key type. It now describes all projected columns in the
same step. For a projection consisting entirely of supported scalar
types it reads native binary columns directly. The same query ordering,
bound parameters, limits, nulls, validation and projection rules apply.
A projection that contains even one other type uses the original JSONB
path. This optimization applies to keyed start and listener recovery.
Standalone `load`, broad notifications and incremental reads keep their
existing paths. No migration or client changes are needed.

## Matched measurement

Follow the [isolated benchmark setup](windows.md#repeat). Use
`BENCH_WINDOWS=shared`, 100,000 rows split into two views, 2,000 physical
sockets and 4,000 logical subscriptions. Each run uses a fresh database.
The first comparison used `797528f` and the initial direct decoder in
`0d97e6a`. The same generator
from `797528f` used 100 rounds per phase in a temporary copy. The
generator verifies both full snapshots before timing resume. Load ends
before any subscriber connects. Delivery includes the write transaction
through local receipt. SQL execution times come from pg_stat_statements
and overlap client decoding. Server RSS is sampled at phase boundaries.
Other workloads were active on the host during testing.


The first 16 pairs included periods of concurrent compilation and tests.
The order alternated in the first eight pairs, then reversed for the
next eight. Loading was faster in all 16 pairs. The table also records
higher latency in several of the later phases. Median change divides
the two group medians. The last column takes the median percentage
change within pairs.

| Metric | Before | After | Median change | Median of paired changes |
|---|---:|---:|---:|---:|
| Load both feeds, ms | 99.021 | 64.076 | -35.3% | -35.2% |
| Two baseline reads, SQL ms | 71.821 | 27.576 | -61.6% | -64.8% |
| Resume all views, ms | 76.130 | 83.914 | +10.2% | +2.3% |
| One active p50, ms | 4.289 | 4.546 | +6.0% | +3.0% |
| One active p95, ms | 7.791 | 8.423 | +8.1% | +4.7% |
| One active p99, ms | 8.940 | 9.584 | +7.2% | +4.9% |
| Both active p50, ms | 6.921 | 7.508 | +8.5% | +1.0% |
| Both active p95, ms | 12.398 | 13.561 | +9.4% | +3.9% |
| Both active p99, ms | 13.783 | 15.271 | +10.8% | +4.5% |
| One active server CPU, ms | 1265.000 | 1330.000 | +5.1% | +1.7% |
| Both active server CPU, ms | 1775.000 | 1900.000 | +7.0% | +0.8% |
| Server RSS after resume, MiB | 106.141 | 106.031 | -0.1% | -0.0% |
| Server RSS after one, MiB | 106.445 | 106.578 | +0.1% | +0.2% |
| Server RSS after both, MiB | 106.461 | 106.555 | +0.1% | +0.2% |
| Generator RSS after both, MiB | 70.609 | 70.938 | +0.5% | +0.6% |

## Repeat after compilation

Eight further pairs used the same binaries, fixture, alternating order,
database setup, client checks and round counts after the builds and
tests completed. The [raw results](windows-load.json) retain all series. Entries under
`isolated` are the eight repeat pairs for the intermediate server.

| Metric | Before | After | Median change | Median of paired changes |
|---|---:|---:|---:|---:|
| Load both feeds, ms | 100.630 | 66.338 | -34.1% | -35.6% |
| Two baseline reads, SQL ms | 72.998 | 26.775 | -63.3% | -62.3% |
| Resume all views, ms | 75.445 | 96.674 | +28.1% | +28.0% |
| One active p50, ms | 4.779 | 5.040 | +5.5% | +13.2% |
| One active p95, ms | 8.821 | 8.801 | -0.2% | +2.8% |
| One active p99, ms | 9.660 | 10.236 | +6.0% | +1.1% |
| Both active p50, ms | 8.373 | 8.622 | +3.0% | +4.4% |
| Both active p95, ms | 14.488 | 15.149 | +4.6% | +5.4% |
| Both active p99, ms | 16.065 | 16.609 | +3.4% | +5.4% |
| One active server CPU, ms | 1410.000 | 1455.000 | +3.2% | +10.3% |
| Both active server CPU, ms | 2045.000 | 2090.000 | +2.2% | +3.4% |
| Server RSS after resume, MiB | 106.219 | 106.133 | -0.1% | -0.1% |
| Server RSS after one, MiB | 106.531 | 106.773 | +0.2% | +0.2% |
| Server RSS after both, MiB | 106.547 | 106.789 | +0.2% | +0.2% |
| Generator RSS after both, MiB | 70.891 | 71.016 | +0.2% | +0.2% |

## Isolating the startup query

The intermediate server had higher resume times in all eight repeat
pairs. Its generic loading future included both the binary and JSONB
paths even for ordinary full refreshes. The next build puts
the binary query only in the listener open path and allocates the
recovery future only on reconnection. This keeps the baseline operation
outside steady-state subscription handling. These measurements cannot
attribute all scheduling variation to future size.

The same frozen client compared `6cae590` with `797528f` for
eight more alternating pairs after testing. The results are under
`start_only` in the JSON file. All timings are local to this host.

| Metric | Before | After | Median change | Median of paired changes |
|---|---:|---:|---:|---:|
| Load both feeds, ms | 95.909 | 60.798 | -36.6% | -36.6% |
| Two baseline reads, SQL ms | 70.028 | 24.195 | -65.5% | -65.8% |
| Resume all views, ms | 69.519 | 82.667 | +18.9% | +17.4% |
| One active p50, ms | 4.350 | 4.383 | +0.8% | +0.4% |
| One active p95, ms | 7.517 | 7.558 | +0.5% | +0.1% |
| One active p99, ms | 8.027 | 8.119 | +1.1% | +1.1% |
| Both active p50, ms | 7.629 | 7.620 | -0.1% | -0.5% |
| Both active p95, ms | 12.624 | 12.658 | +0.3% | +0.0% |
| Both active p99, ms | 13.577 | 13.579 | +0.0% | +0.4% |
| One active server CPU, ms | 1280.000 | 1290.000 | +0.8% | +0.0% |
| Both active server CPU, ms | 1920.000 | 1915.000 | -0.3% | -0.3% |
| Server RSS after resume, MiB | 106.039 | 105.984 | -0.1% | +0.0% |
| Server RSS after one, MiB | 106.477 | 106.570 | +0.1% | +0.1% |
| Server RSS after both, MiB | 106.484 | 106.578 | +0.1% | +0.1% |
| Generator RSS after both, MiB | 70.758 | 70.828 | +0.1% | +0.3% |

A four-pair control delayed the generator by 500 ms after server
readiness. It still measured a longer resume (73.003 to 82.119 ms).
That delay is confined to the control labeled `delay_ms_500`.

## Pipelined resume

The two-window generator sends consecutive opens before reading the
acknowledgments. For a first open already at the current cursor, the
server can check once for another immediately available command. When
that command is a well-formed second resume with a higher ID, it queues
the first acknowledgment and flushes it with the second reply. The two
frames remain distinct. The second open still checks its own name,
authorization, database health and cursor. A denied or busy reply also
flushes the first acknowledgment. A single open never waits for a peer.
No change to the client protocol is required.

A four-pair exploratory build parsed the second command twice. Resume
medians were 70.794 and 71.870 ms, while single-view p95 rose from
5.455 to 6.403 ms. The final version (`68dbaed`) parses it once and limits read-ahead
to the first open. The raw groups are `ack_trial` and `final`. The latter
uses eight alternating pairs against the original release.

| Metric | Before | After | Median change | Median of paired changes |
|---|---:|---:|---:|---:|
| Load both feeds, ms | 92.157 | 56.494 | -38.7% | -37.6% |
| Two baseline reads, SQL ms | 70.442 | 25.098 | -64.4% | -64.1% |
| Resume all views, ms | 68.162 | 72.949 | +7.0% | +8.9% |
| One active p50, ms | 3.071 | 3.071 | -0.0% | +1.3% |
| One active p95, ms | 5.255 | 5.284 | +0.6% | +2.0% |
| One active p99, ms | 5.827 | 5.926 | +1.7% | +1.1% |
| Both active p50, ms | 5.615 | 5.452 | -2.9% | -2.4% |
| Both active p95, ms | 9.080 | 8.724 | -3.9% | -3.1% |
| Both active p99, ms | 9.775 | 9.338 | -4.5% | -4.0% |
| One active server CPU, ms | 900.000 | 895.000 | -0.6% | +1.7% |
| Both active server CPU, ms | 1425.000 | 1390.000 | -2.5% | -2.1% |
| Server RSS after resume, MiB | 105.961 | 106.164 | +0.2% | +0.2% |
| Server RSS after one, MiB | 106.500 | 106.453 | -0.0% | -0.1% |
| Server RSS after both, MiB | 106.562 | 106.484 | -0.1% | -0.1% |
| Generator RSS after both, MiB | 71.078 | 70.898 | -0.3% | +0.0% |

Loading was faster in all eight final pairs. The SQL baseline still used
two reads of 50,000 rows. Median execution time for those reads fell
64.4%. The full load timer fell 38.7%. The change applies to the tested
scalar projection. Other PostgreSQL types retain the JSONB path.

The final server retained essentially the same RSS after both phases.
One-active p95 increased by 0.029 ms. Both-active p95 decreased by
0.356 ms. A remaining cost is resume, which took 4.787 ms longer for
all 2,000 sockets and was slower in seven of eight pairs. Neither
the delayed control nor combining adjacent replies established the
exact cause of that difference. These measurements do not establish
a speedup in every phase.

The 96 runs including intermediate and diagnostic builds verified
57,600,000 deliveries. The final comparison alone covered 9,600,000.
All runs checked recipient, subscription, epoch, revision, base and
changed status. One active view required 100 keyed reads and 100 writes
per run, and both active required 200 of each. Final revisions were
202 and 102. Payload length varies slightly with random cursor epochs.
