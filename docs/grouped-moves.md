# Rank changes and repeated field updates

The [previous comparison](cold-delivery.md) recorded increases of 2.9%
and 0.6% in ordinary move and batch p95. The direction reversed in the
snapshot runs. Those samples do not identify a new regression. This
comparison targets two costs present in both builds.

## Order changes

For each PostgreSQL single-row move the old path hashed every ID before
and after rotation, then scanned all lengths to compare edit size. The
next move can reuse the previous result as its base. Status updates keep
the cached fingerprint. A full replacement or merged sequence discards
it. The new checksum and both client checks stay intact. A length bound
of three bytes per ID suffices for sparse edits, with the original
exact comparison available for short lists.

A separate release test repeatedly moved the final ID to the front of
100,000 decimal string IDs. The median time in move_one fell from
1.326 to 0.700 ms across 100 timed moves after 11 warm-ups. The first
move still computes both fingerprints.

## Grouped delivery

An ordinary v1 update sends a field map for each affected ID. On the
same 96-row workload most time elapsed after the first client received
its frame. The SQL transaction and first receipt changed little. Sending
one field map alongside the full ID list cuts the bytes to parse and
the allocations in each reader. The two-worker generator timestamps
each receipt before decoding, but decoding competes with later reads.
These timings include that scheduling effect.

Both current Dart hello paths advertise `"set_many":true`. A server
may use this shape for an eligible change inside the v1 changes array.

```json
{"set_many":{"ids":["01","1","a","b"],"fields":{"status":2}}}
```

Only an exact one-revision gap with a retained base is eligible.
The change must contain only identical scalar sets for 4 to 4,096
rows. Floating point and nested values, mixed changes, input over
256 KiB or an encoding that would not shrink all use the original
format. A feed keeps at most one extra compact frame. History, public
sync, older clients and multi-step replay keep the canonical format.
New clients can still read old servers. Dart rejects missing or
duplicate IDs, identity edits and mixed operations before publishing.
The journal replays the same compact message, so a reader of that
journal needs support for this extension.

## Five ordinary pairs

Medians across five runs of each server with 100,000 rows and 2,000
resumed WebSockets. The same client executable offered the extension
to both servers. It checked every ID, status, revision and recipient.

| Measurement | Before | After | Change |
|---|---:|---:|---:|
| Database load, ms | 85.392 | 88.181 | +3.27% |
| First snapshot, ms | 7.250 | 6.729 | -7.18% |
| 2,000 resumes, ms | 80.727 | 75.526 | -6.44% |
| Hello to ACK p95, ms | 0.798 | 0.686 | -14.04% |
| Status delivery p95, ms | 10.237 | 9.056 | -11.54% |
| Rank move first receipt p50, ms | 1.885 | 1.136 | -39.74% |
| Rank move delivery p95, ms | 12.554 | 10.628 | -15.34% |
| 96-key transaction p50, ms | 0.747 | 0.756 | +1.14% |
| 96-key first receipt p50, ms | 1.175 | 1.156 | -1.56% |
| 96-key first to last p50, ms | 30.341 | 12.722 | -58.07% |
| 96-key delivery p95, ms | 30.349 | 13.688 | -54.90% |
| 96-key JSON bytes per delivery | 1951.000 | 619.250 | -68.26% |
| Server RSS after status, MiB | 107.297 | 107.344 | +0.04% |
| Server RSS after move, MiB | 108.203 | 108.266 | +0.06% |
| Server RSS after batch, MiB | 120.250 | 110.406 | -8.19% |
| Server CPU during batches, % | 47.065 | 102.679 | +118.16% |
| Server CPU time for 12 batches, ms | 220.000 | 180.000 | -18.18% |
| Generator CPU time for 12 batches, ms | 1080.000 | 420.000 | -61.11% |

The shorter closed-loop batch phase raises CPU utilization while total
CPU time falls. CPU time is derived per run from duration and utilization
with 10 ms process accounting resolution. RSS is a phase-end sample.
Status and move RSS differed by less than 0.07 MiB. Database load and
initial connection times vary independently of these delta changes.

## Three additional snapshot pairs

A separate connection requested a full image after each measured update.
All 120 images were checked. The cold timing moved in the opposite
direction to the ordinary comparison. These short runs cannot establish
a change in initial snapshot performance.

| Measurement | Before | After | Change |
|---|---:|---:|---:|
| First snapshot, ms | 6.274 | 6.929 | +10.44% |
| 2,000 resumes, ms | 72.342 | 71.762 | -0.80% |
| Status snapshot p50, µs | 4.167 | 3.333 | -20.01% |
| Rank move snapshot p50, µs | 263.042 | 252.084 | -4.17% |
| 96-key snapshot p50, µs | 43.209 | 37.333 | -13.60% |
| Status delivery p95, ms | 8.948 | 8.746 | -2.26% |
| Rank move delivery p95, ms | 12.564 | 11.238 | -10.55% |
| 96-key delivery p95, ms | 33.639 | 13.545 | -59.73% |
| Status RSS, MiB | 111.500 | 111.500 | +0.00% |
| Rank move RSS, MiB | 112.375 | 112.406 | +0.03% |
| 96-key RSS, MiB | 116.578 | 114.531 | -1.76% |

All 1,880,000 measured deliveries in the paired runs passed. Each update
retained one keyed read and one write. A separate projection run counted
100,497 projections including warm-up. A separate legacy run received
zero compact frames. A Dart VM check against a fresh Rust server verified
three moves, a 96-row batch and byte-identical re-encoded views after
replaying all four changes from the first cursor.

## Reproduce

Use the [isolated setup](postgres-transactions.md#repeat). Compare server
`de8a17a` with `86537aa` using client `961c162`
for both. Set `BENCH_BATCH=1` and `BENCH_SET_MANY=1`. Alternate build
order on successive pairs with a fresh database for each run. Leave
`BENCH_SNAPSHOT` unset for ordinary delivery, set it to `1` for snapshot
controls and `project` for projection checks. Unset `BENCH_SET_MANY`
for a legacy client. See [raw results](grouped-moves.json).
