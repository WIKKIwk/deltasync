# DeltaSync 0.2 preview · Benchmark report

[Interactive comparison](https://wikkiwk.github.io/deltasync/) · [Three loads and three rotated trials](scale.md)

[Compare DeltaSync, ElectricSQL and Supabase Realtime](peers.md) on one Linux runner with 100,000 rows and 2,000 live connections.

21 December 2026 · [Integration guide](../README.md) · [API compatibility](api-0.2.md)

**One PostgreSQL feed, 100,000 ordered rows, 2,000 connected readers.** In a 30-minute local run, the driver checked all 7.2 million expected deliveries. Half arrived within 7.593 ms of SQL submission and 95% within 16.272 ms. A separate 60-second check on the API preview verified another 240,000 deliveries.

## How the queue stays in sync

Imagine a dispatcher moving the last job to the front. Every screen needs the new priority and the same order, even if a screen briefly disconnected.

1. **Read once per shared view.** The application authorizes access. The keyed PostgreSQL adapter groups transaction signals, reads affected IDs and updates the shared ordered result. A listener gap can trigger a full reload.
2. **Send the change.** The feed can describe the new priority and copy ranges from the previous order. Each connected client receives the update. Multiple named views can share a socket.
3. **Resume from a known state.** The Dart client applies a batch atomically and can persist it locally. The server replays a contiguous history from the cached cursor when possible. A different epoch or missing history triggers a snapshot.

This suits queues and dashboards where readers need the latest state. Intermediate states may be skipped. Applications that must process every event need a durable event log. The benchmark shares one authorized view in one server process.

## Live PostgreSQL delivery

| Measurement | [30-minute profile](soak-tail.md) | [60-second check](results-live.jsonl) |
|---|---:|---:|
| Library revision | `b03be12` | `07fb85e` |
| Committed updates | 3,600 | 120 |
| Checked client deliveries | 7,200,000 | 240,000 |
| Delivery p50, ms | 7.593 | 8.555 |
| Delivery p95, ms | 16.272 | 16.602 |
| Delivery p99, ms | 23.088 | 20.481 |
| Slowest delivery, ms | 49.803 | 25.633 |
| Last recipient per update, p95, ms | 23.052 | 22.102 |
| SQL write round trip p95, ms | 2.678 | 2.792 |
| Server CPU, mean % of one core | 4.17 | 4.53 |
| Server RSS at end, MiB | 57.08 | 110.67 |
| Keyed read calls / rows returned | 3,600 / 37,800 | 120 / 1,260 |
| Rows checked against PostgreSQL at end | 100,000 | 100,000 |

![Delivery latency for 60 consecutive 30-second windows, with a maximum of 49.803 ms](soak-latency.svg)

Each point covers 120,000 deliveries in one [30-second window](soak-tail.csv) of the longer run. The table uses percentiles across all deliveries. The [original soak](soak.md) recorded a 357.180 ms outlier whose cause remains unresolved. The repeat's maximum is no latency guarantee.

**Workload.** One cold snapshot supplied a cursor to 2,000 Rust clients. After all resumed, the driver scheduled two writes per second and waited for all recipients before the next write. Every ten transactions comprised eight individual statuses, one move and one batch of 96 statuses. The short run transferred 47,256,000 downstream JSON bytes across all clients, averaging 196.9 bytes per delivery. Its 120 keyed reads returned exactly as many rows as the workload updated.

**Timing.** The clock starts before submitting the SQL update and stops when a Rust client reads the WebSocket text frame, before decoding. The driver then checks client identity, epoch, revision and payload. Last-recipient p95 uses one value per transaction. The test excludes startup, mobile rendering, WAN latency and simultaneous cold downloads. The fixed write rate does not establish maximum throughput.

**Environment.** Apple M4, 16 GiB, macOS 27.4, Rust 1.98.1 and PostgreSQL 18.4 on one machine. The release server and generator used loopback and a disposable database. Server figures exclude the generator and database. The profile sampled a server RSS high of 110.81 MiB every half second. The short check sampled at startup and 30-second intervals. RSS varies with memory pressure. Duration, instrumentation and background activity differed, so these runs cannot establish a version-to-version speedup.

## Ordered JSON comparison

How many bytes does a cached reader need, and how long does the sender spend producing them? We tested the Rust [json-patch 6.0.0 library](https://crates.io/crates/json-patch/6.0.0), DeltaSync and full JSON serialization on the same two arrays. This comparison covers message generation only. The 2,000-socket test above applies exclusively to DeltaSync.

| Change to 100,000 rows | Full JSON, B | Automatic JSON Patch, B | DeltaSync v1, B | Known operation, JSON Patch, B |
|---|---:|---:|---:|---:|
| One status | 4,277,791 | 51 | 130 | 51 |
| First 96 statuses | 4,277,791 | 4,503 | 1,829 | 4,503 |
| Last to first + priority | 4,277,787 | 10,755,567 | 265 | 92 |

| Median generation time | Full JSON, ms | Automatic JSON Patch, ms | DeltaSync v1, ms |
|---|---:|---:|---:|
| One status | 6.983 | 19.087 | 27.276 |
| First 96 statuses | 7.004 | 19.192 | 23.859 |
| Last to first + priority | 7.085 | 32.703 | 26.877 |

- **One field.** Automatic JSON Patch was smaller and faster. DeltaSync also carries the protocol version, base revision and cursor.
- **Batch.** DeltaSync used 59.4% fewer bytes than automatic JSON Patch and took longer to generate. This test uses the default single-feed frame without negotiated `set_many`.
- **Move.** The automatic array diff produced 200,000 operations as IDs and priorities shifted across positions. DeltaSync reused order ranges. With the exact indexes known in advance, an explicit [RFC 6902 move](https://www.rfc-editor.org/rfc/rfc6902.html#section-4.4) and a priority replacement used just 92 bytes. This size reference skips change discovery, so it has no timing column.
- **Full JSON.** Serialization alone had the shortest elapsed time in all three cases. It sent about 4.28 MB per reader per update before compression.

### Method and checks

The [standalone Rust harness](../benchmarks/ordered-json/src/main.rs) starts each case with string IDs from 1 to 100,000, numeric priority equal to ID and status zero. It sets status to one for ID 50001 or IDs 1–96, or moves ID 100000 to the front with priority −1. Each case discards one warm-up and rotates method order across nine timed trials. Tables show median elapsed time and median uncompressed UTF-8 bytes. Random cursor values can change frame length slightly.

Input construction, baseline setup, input cloning and validation are outside timing. Full JSON encodes the new array. Automatic JSON Patch runs `diff` and encodes the operations. DeltaSync runs `Feed::publish` on the complete replacement and `sync` from the previous cursor, including feed maintenance. The live PostgreSQL test uses keyed refresh instead. Neither benchmark time can be added to the other.

Rust decodes the full arrays, applies both kinds of JSON Patch and checks the DeltaSync snapshot against the expected order. The [Dart verifier](../dart/tool/verify_comparison.dart) separately replayed all 27 [recorded frames](ordered-json.json) and checked every ID, priority, status and position. The comparison crate has its own lockfile and adds no dependency to the shipped library.

## Earlier cache measurements

Separate experiments on 100,000 rows show which costs moved. These measurements use their own baselines and fixtures.

| Operation | Earlier | Later |
|---|---:|---:|
| [Server RSS after restart and first edit, 2,000 clients](restart-memory.md) | 4.98 GiB observed | 103.0 MiB median |
| [Dart RAM, one status](dart-ram.md) | 16.89042 ms | 0.00275 ms |
| [Dart RAM, full snapshot decode](dart-ram.md) | 68.26858 ms | 78.21200 ms |
| [Dart checkpoint restore, fresh process, no journal](dart-initial.md) | 33.036 ms | 19.596 ms |

## Reproduce

From the repository root at `473e152`, use Rust and Dart (tested with Dart 3.14.0). The first two commands generate and validate the ordered-list comparison without any services.

```sh
cargo run --release --locked --manifest-path benchmarks/ordered-json/Cargo.toml > comparison.json
(cd dart && dart pub get && dart run tool/verify_comparison.dart ../comparison.json)
```

For live delivery, follow the [macOS prerequisites](soak.md#reproduction). The runner starts its own temporary PostgreSQL cluster and local WebSocket server, then removes them. Require a successful exit and a final `complete` record with 100,000 verified rows. The second command repeats the longer workload on the checked-out code. The [historical profile](soak-tail.md) used `b03be12`.

```sh
python3 examples/benchmark/soak.py --seconds 60 > check.jsonl
python3 examples/benchmark/soak.py --profile > profile.jsonl
```
