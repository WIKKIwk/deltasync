# Status snapshots and grouped delivery

At 100,000 rows and 2,000 resumed WebSockets, median status snapshot
construction fell from **9.21 to 4.08 microseconds**. A grouped writer
using the new API reduced application publication time from **2.381 to
0.117 ms** for 96 IDs. Group delivery p95 fell from **31.543 to 30.772 ms**.
These measure different parts of the workload.

## Where the time went

The [earlier study](move-memory.md) showed a status snapshot change of
0.25 microseconds and a 96-key delivery change of 0.58 ms. Status p50
ranged from 6.92 to 16.21 microseconds across the older control runs and
8.00 to 12.00 across the newer ones. Group p95 ranged from 29.81 to
35.50 ms and 33.43 to 34.66 ms respectively. These differences lie inside
the run-to-run variation. The data does not identify a causal regression
from the previous memory optimization.

**Status.** The server used to serialize the entire cursor and allocate
a header, a row string and an edit vector for one small edit. Only the
revision changes within an epoch. The exclusive path now writes those
digits and stages a single row of up to 256 bytes on the stack. Aligned
rows use their dense position. A changed width, a revision rollover
into more digits or a shared image still takes the safe replacement
path. The frame remains unchanged until the new row and revision fit.

**Group.** The measured transaction updates 96 rows with a trigger,
then the application also publishes all 96 IDs. PostgreSQL folds equal
notifications on commit, but a loop still incurs 96 statement round
trips. The new `notify_ids` sends one bound array and preserves each ID's
transaction tag and JSON encoding. Duplicate, escaped, overlong and
rolled-back keys are tested. A trigger-only deployment needs no changes
and has no manual round trips to eliminate. Existing `notify_id` loops
must use the batch API to get the publisher improvement.

**Client scheduling.** A separate instrumented control run measured
7.60 ms from the first server send to completion of all 2,000 sends
and 29.22 ms between the first and last client receipts (medians).
The generator timestamps a frame before decoding, but all clients
share two worker threads. A second diagnostic on the same server
binary deferred decoding and validation until after every receipt.
The corresponding intervals were 6.86 and 7.62 ms. This points to
competition for client CPU. Server send completion includes buffering
and does not imply a remote receipt. All reported release comparisons
kept the original per-receipt decoding and verification.

## Ordinary stream

| Metric | Before | After |
|---|---:|---:|
| Application hints p50, ms | 2.381 | 0.117 |
| Transaction including hints p50, ms | 2.951 | 0.736 |
| First receipt p50, ms | 3.627 | 1.346 |
| First to last receipt p50, ms | 29.146 | 30.285 |
| Group delivery p50, ms | 18.548 | 17.022 |
| Group delivery p95, ms | 31.543 | 30.772 |
| Last recipient p95, ms | 35.100 | 37.175 |
| Application SQL calls per run | 1152 | 12 |
| Cold snapshot, ms | 10.289 | 11.006 |
| Group join, ms | 71.077 | 79.708 |
| Resume p95, ms | 0.670 | 0.843 |
| Status delivery p95, ms | 8.274 | 8.381 |
| Status RSS, MiB | 107.44 | 107.31 |
| Move delivery p95, ms | 10.911 | 10.553 |
| Move RSS, MiB | 108.36 | 108.20 |
| 96 statuses RSS, MiB | 120.45 | 120.34 |

## Incremental snapshot checks

| Metric | Before | After |
|---|---:|---:|
| Status construction p50, ms | 0.00921 | 0.00408 |
| Status construction p95, ms | 0.32921 | 0.30421 |
| Status RSS, MiB | 111.53 | 111.38 |
| Move construction p50, ms | 0.25754 | 0.26929 |
| Move construction p95, ms | 0.28267 | 0.38308 |
| Move RSS, MiB | 112.44 | 112.27 |
| 96 statuses construction p50, ms | 0.04396 | 0.04013 |
| 96 statuses construction p95, ms | 0.33671 | 0.32050 |
| 96 statuses RSS, MiB | 116.61 | 116.59 |

The probe waits for all resumed clients, then measures server-side
construction, excluding transmission and decoding. Each full result is
checked for IDs, ranks, status, row count and revision. Of ten timed
status edits, seven fit in place and three increase the byte count.
With ten samples p95 is the slowest edit.

## Same-build check and limits

Four further alternating pairs on 6a88f94 compared the original loop
with the batch method. Publisher p50 fell from 2.386 to 0.118 ms.
Group delivery p95 fell in all four pairs, with a median of 31.824 →
29.353 ms. Last-client p95 was 36.133 → 33.351 ms. Three extra
unpaired original-loop runs are included separately in the data.

In the primary comparison, last-client p95 rose 2.08 ms, move snapshot
p50 rose 0.012 ms and status delivery p95 rose 0.11 ms. Cold receipt
and group join rose 0.72 and 8.63 ms. These phases precede the grouped
writes. Even on the identical binary, median join time ranged from
70.70 to 77.98 ms between writer groups. The data cannot establish
exact speed parity. Memory stayed within 0.2 MiB of control in all
six phase comparisons.

## Repeat

Use the [isolated setup](postgres-transactions.md#repeat) with a fresh
database for every run. The control at a5c9167 adds phase clocks to
the c6d5f87 library. The candidate is 6a88f94. Both use the same driver
validation and wire format. Set BENCH_BATCH=1 on the candidate to use
one writer call per group. Leave it unset for the original 96 calls.
Set BENCH_SNAPSHOT=1 for the probe scenario in both processes.

Apple M4, macOS, PostgreSQL 18.4, Rust 1.98.1 release, separate server
and generator on loopback. One client downloads the initial image.
2,000 clients resume with 48 parallel upgrades. Five ordinary pairs
and three probe pairs alternate build order. Values are medians of
run-level measurements. Timers overlap, so percentiles cannot be added.
RSS is sampled at phase end. These are short local runs.

The paired scenarios checked 1,880,000 timed deliveries and 120 probe
images excluding warm-up. Each flat run verified 82 projection reads
returning 1,222 rows. Each flat 96-key phase had 1,152 observed notifications
and twelve reads for twelve transactions. Additional
runs checked the original writer on the candidate and the derived-field
projection with 100,497 projection calls including initial load.
[Raw data](status-batch.json) includes separate diagnostic runs.
