# Incremental snapshots with 100,000 rows and 2,000 WebSockets

Snapshot construction is the time inside the server's `feed.sync(None)`.
It excludes download and parsing. One probe requests a full snapshot after
all 2,000 resumed clients have received the delta and verifies every row.
Ordinary subscribers keep receiving deltas.

## Diagnosis

The [previous startup study](startup.md) measured status p50 at 0.269 →
0.299 ms and move p50 at 7.739 → 8.141 ms. The host also showed a 142 ms
feed load in one run compared with 95–97 ms in the other two new runs.
Those measurements alone cannot attribute the small change to the new
row storage. Both versions performed the same expensive work for these
incremental updates.

A separate instrumented run on 8880598 timed assembly up to the full
JSON buffer, UTF-8 validation, and conversion to shared text. These
independent medians include allocator costs and are diagnostic only.

| Workload | Assembly, ms | UTF-8 check, ms | Shared string, ms |
|---|---:|---:|---:|
| One status | 0.181 | 0.095 | 0.116 |
| Last to first | 10.064 | 0.084 | 0.076 |

- A single status change still copied roughly 4.28 MB and adjusted
  100,000 offsets. If the cache exclusively owns the string and the
  serialized cursor and changed rows keep their widths, only those
  UTF-8 slices are overwritten. This uses one isolated unsafe copy on
  equal-length, valid string slices. A reader holding an old frame forces
  a separate image. Staging has a 256 KiB budget.
- A move used to look up each ID, clone it and build a new hash index.
  The server now copies contiguous spans in the requested order, encoding
  just dirty rows. An index of at most 32 ranges maps positions back to
  the original IDs. Multiple pending moves compose even after replay
  eviction. Membership changes, full replacements of the order and
  fragmented permutations fall back to rebuilding the index.
- Width changes and shared images use a new string assembled from valid
  UTF-8 spans. The cache drops its old reference before allocating the
  new shared string. Outstanding readers retain their own references.

## Matched results

| Snapshot workload | Construction p50, ms | p50 speedup | Construction p95, ms | Server RSS, MiB |
|---|---:|---:|---:|---:|
| One status | 0.29550 → 0.00804 | 36.7× | 0.721 → 0.245 | 117.08 → 117.08 |
| Last row to front | 7.90900 → 0.22729 | 34.8× | 8.411 → 0.229 | 131.34 → 125.48 |
| 96 statuses | 0.32058 → 0.03921 | 8.2× | 0.404 → 0.270 | 135.56 → 129.77 |

In the intermediate build a213c03, status RSS with the full snapshot
probe was 121.17 MiB. Releasing the old reference earlier removed the
need to keep three complete strings live in the exclusive case.

| Ordinary stream | Control | Current |
|---|---:|---:|
| Cold receipt, ms | 11.538 | 12.115 |
| All resumes, ms | 72.427 | 74.918 |
| Per-client resume p95, ms | 0.802 | 0.696 |
| One status delivery p95, ms | 8.220 | 8.416 |
| One status RSS, MiB | 113.000 | 112.953 |
| Last row to front delivery p95, ms | 14.971 | 15.202 |
| Last row to front RSS, MiB | 119.938 | 121.375 |
| 96 statuses delivery p95, ms | 32.992 | 32.529 |
| 96 statuses RSS, MiB | 132.078 | 133.578 |

The original startup report measured 12.73 ms for cold receipt and
78.28 ms to resume the group. Both current values are below those
archived times. Against the paired control, cold receipt rose 0.58 ms,
group join rose 2.49 ms, and ordinary status and move p95 rose 0.20 and
0.23 ms. Ordinary move and batch RSS increased about 1.5 MiB. The
sampled status RSS remains close to 113 MiB, compared with 369 MiB
[before WebSocket tuning](websocket-memory.md).

The extra-probe workload also saw status delivery p95 rise from 9.28 to
9.99 ms. The probe starts after delta receipt. Snapshot construction
speedups do not measure delivery latency. The short runs varied, so the
data cannot establish exact performance parity for these other metrics.

## Scope and reproduction

Apple M4, macOS, PostgreSQL 18.4, Rust 1.98.1 release. Follow the
[isolated setup](postgres-transactions.md#repeat) with a fresh disposable
database per run. Use 8880598 and 8ff1be1 with the same locked dependencies.
Alternate run order between pairs. Run three snapshot pairs and seven
ordinary stream pairs. The first three ordinary pairs had substantial
timing variation, so four more pairs were added and all retained.
Results are medians of run-level percentiles. RSS is sampled per process
at phase end and includes allocator retention. Short local samples can
vary with scheduling and machine load.

- Set `BENCH_SNAPSHOT=1` on both processes for two warm-up writes, ten
  status edits, five moves and five 96-key transactions. Seven timed
  status edits have equal widths. Three grow the JSON, including the
  revision crossing into two digits. With ten samples, status p95 is
  the slowest update. One 96-key update grows and four keep their widths.
- Leave scenario variables unset for the normal stream. One client
  downloads the cold image, then 2,000 clients resume with 48 concurrent
  handshakes. Each run checks 60 status writes, ten moves and twelve
  96-key transactions after warm-up. There are 82 projection reads
  returning 1,222 rows.
- Set `BENCH_SNAPSHOT=project` for the extra projection check. After the
  initial 100,000 rows the projection ran 497 times, once per changed row
  including warm-up. This uses derived fields and a separate workload.

The twenty comparison runs verified 2,536,000 timed deliveries and 120 full
probe snapshots excluding warm-up. [Run records](incremental-snapshot.json)
include the projection check, intermediate RSS samples and temporary
profiling counters in nanoseconds. The release builds omit those counters.
