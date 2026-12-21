# DeltaSync

**Keep an ordered list in sync across Rust, Dart and Flutter.** Load it once, stream changes to fields and order, and resume from a saved cursor after a disconnect.

[Apache 2.0](LICENSE) · [Try the parcel queue](#try-the-parcel-queue) · [Explore the benchmarks](https://wikkiwk.github.io/deltasync/) · [Inspect raw data](docs/scale.md) · [Reproduce a result](https://github.com/WIKKIwk/deltasync/issues)

[![SQL to reader p95 for one status change on 100,000 rows with 2,000 warm subscribers](site/cover.svg)](https://wikkiwk.github.io/deltasync/)

## Try the comparison

In one example, a dispatcher changes the status of a job. In another, 96 jobs change together. [Switch between them](https://wikkiwk.github.io/deltasync/?n=2000&metric=p95&change=batch) to see what batching costs at 100, 1,000 and 2,000 connections.

Our self-hosted benchmark checks every expected change across **837,000 deliveries**. Each engine ran the same 30 SQL transactions at each load in three rotated trials. The chart shows the median of three p95 results. The database, service and load generator shared a host. DeltaSync sent grouped edits for the batch while the two row streams delivered individual events.

[Method and results](docs/scale.md) · [All trial values (CSV)](site/trials.csv) · [CI run](https://github.com/WIKKIwk/deltasync/actions/runs/50829500207) · [Earlier single-run comparison](docs/peers.md)

## What happens when one row changes?

A dispatcher moves the last job to the front of a 100,000-row queue. DeltaSync sends the new priority and instructions to reuse the existing order. In our [ordered JSON comparison](docs/results.md#ordered-json-comparison), that took **265 bytes** per cached client. Sending the complete array took 4,277,787 bytes. An application that already knew both positions could express the move and priority change in 92 bytes with JSON Patch.

In a separate **30-minute loopback test**, 2,000 WebSockets shared one 100,000-row PostgreSQL feed. We verified **7,200,000 deliveries** across 3,600 transactions. From SQL submission to client receipt, p50 was **7.593 ms** and p95 was **16.272 ms**. Clients resumed from a shared snapshot at two updates per second.

[Read the benchmark report](docs/results.md) for the latest 60-second check, latency chart, trade-offs, raw data and reproduction steps.

## Integration options

**Rust and Dart 0.2.0 preview, WebSocket protocol v1.** One server process, one authorized view per feed, optional named views on one socket. See the [0.2 compatibility guide](docs/api-0.2.md) and the [extraction map](docs/extraction.md) for scope.

### Integrate with an existing stream

For typed snapshots with application-managed authorization, cursors and storage, use Rust `deltasync::patch` and Dart `package:deltasync/patch.dart`. Pair `map_patch` with `applyMapPatch` and `nested_patch` with `applyNestedPatch`. A missing patch leaves the baseline intact. For ordered lists, `sequence_map_patch` adds an optional `edit` map to the upserts and removals. Apply each edit with `applySequenceEdit` against the original list after checking protocol support and disjoint keys. Verify scope and revision before applying any changes. Publish once all fields validate, or request a fresh snapshot on failure. These helpers do not open a socket or create a second cache.

## Try the parcel queue

With Rust and Dart installed, run `cargo run --locked --example parcels` at the repository root. In a second terminal, enter `dart/`, run `dart pub get`, then `dart run example/parcels.dart`. The server listens on loopback. Use `ws://127.0.0.1:8099/parcels` for one feed or `ws://127.0.0.1:8099/windows` for the named views `parcels` and `depots`. The CLI prints five frames and exits. Run the CLI again to see the last saved queue before confirmation.

The [Flutter widget](examples/flutter/lib/main.dart) uses the same stream. Its [widget test](examples/flutter/test/queue_test.dart) needs no server or device. In `examples/flutter/`, run `flutter pub get` and `flutter test`. This example contains Dart sources only. To run on a device, use the widget in an existing Flutter app and set `PARCEL_URL` to a reachable endpoint.

## Add the Rust library

The Rust and Dart snippets pin the same tested Git revision. Update both pins together when upgrading.

```toml
[dependencies]
deltasync = { git = "https://github.com/WIKKIwk/deltasync.git", rev = "0e12691856228214d510255876862df5d1f0587f" }
axum = "0.8"
serde_json = "1.0.157"
```

```rust
use deltasync::Feed;
use serde_json::json;

fn main() -> Result<(), deltasync::InvalidRow> {
    let parcels = Feed::new(vec![json!({"id":"p1","status":"queued"})])?;
    let _app: axum::Router = axum::Router::new().route("/parcels", parcels.route());

    // Keep a clone in your application. Call this after a successful write.
    parcels.publish(vec![json!({"id":"p1","status":"loading"})])?;
    // Serve _app using your existing listener.
    Ok(())
}
```

Use unique, nonempty string IDs. Each publish supplies the complete ordered view. Serialize competing writers in commit order. An identical publish is silent. With `default-features = false`, use `subscribe()` before `sync(cursor)` to plug in another transport.

**Authorization belongs to the host.** Everyone admitted to a route sees the whole feed. For personalized data, authorize the request, select the corresponding feed on the server and call `feed.upgrade(upgrade)` with the `deltasync::DeltaUpgrade` extractor. The host must disconnect revoked subscriptions. Never use a client cursor as proof of access.

Current Dart clients negotiate `set_many` automatically. Identical scalar updates can share a single field map. Older clients continue to receive ordinary `set` changes. No database migration is required. See the [rank move and batch measurements](docs/grouped-moves.md).

For a first snapshot of at least 32,768 rows, the server can use up to three temporary helpers alongside the caller. They exit before the image is returned. Smaller views and single-core hosts use the serial path. No configuration is needed. See the [cold snapshot measurements](docs/cold-workers.md).

The standard `Feed`, `PgFeed` and `Windows` routes automatically send text frames
of 8 KiB or more directly from their payload. A full restart no longer leaves a
snapshot-sized output buffer on each socket. The 4 KiB inbound limit, heartbeat
and v1 protocol stay the same. See the [restart profile](docs/restart-memory.md)
and [connection timings](docs/startup.md).

For a custom Axum handler, extract `deltasync::DeltaUpgrade`, authorize the
request and return `feed.upgrade(upgrade)` or `windows.upgrade(upgrade)`.
Existing `websocket_upgrade(upgrade).on_upgrade(...)` and `serve(socket)`
handlers remain supported. An already upgraded Axum socket uses its original
write buffer. Switch to the new extractor to get direct writes.

## Watch multiple views on one WebSocket

Mount a separate route for each authorized set of views. Register existing
`Feed` or `PgFeed` instances once. Keep ordinary routes for older clients.

```rust
use axum::Router;
use deltasync::{Feed, Windows};

fn routes(left: Feed, right: Feed) -> Router {
    let windows = Windows::new().with("left", left).with("right", right);
    Router::new().route("/windows", windows.route())
}
```

```dart
final views = DeltaWindows(Uri.parse('wss://example.org/windows'));
final left = views.watch('left').listen((view) => print(view.revision));
final right = views.watch('right').listen((view) => print(view.rows.length));
await left.cancel(); // The right view stays connected.
await views.close(clearCache: true); // At logout.
```

For dynamic names, `windows.try_register(name, feed)?` accepts a mutable
registry and returns a typed error without replacing an existing entry.
Dart callers can inspect `DeltaWindowError.code` or keep handling
`StateError`. See [window errors](docs/api-0.2.md#error-handling).

Use one instance per account and permission scope. Listeners of the same
name share one subscription. The first listener opens the transport.
The last cancellation closes it. Pass an optional scoped `ViewCache`
to keep separate journals per window. See [limits, wire format and the
2,000-socket comparison](docs/windows.md) and the [single-window update
measurements](docs/windows-wake.md). Two cached windows can automatically
[resume in one request](docs/windows-resume.md) while retaining separate replies.
If an older server rejects the protocol offer, the client retries with ordinary
v1 opens. A denied name only closes that view. A WebSocket policy close
(1008) ends the instance and clears all its opened views, including detached
ones. Handle storage errors via `onError` and await `close(clearCache: true)`
before reusing a scope.

## Connect PostgreSQL

Enable `postgres` to use an existing SQLx 0.8 pool. The default build skips SQLx. The [complete example](examples/postgres.rs) serves the same Dart and Flutter clients.

```toml
[dependencies]
deltasync = { git = "https://github.com/WIKKIwk/deltasync.git", rev = "0e12691856228214d510255876862df5d1f0587f", features = ["postgres"] }
sqlx = { version = "0.8.6", default-features = false, features = ["postgres", "runtime-tokio"] }
axum = "0.8"
tokio = { version = "1.53.4", features = ["macros", "rt-multi-thread"] }
```

For incremental updates, give `PgSource::keyed` a query, the sort column and a window size. Mount the route behind your authorization middleware.

```rust
use deltasync::postgres::PgSource;

let source = PgSource::keyed(
    "parcels_changed",
    "SELECT id, status, priority FROM public.parcels",
    "priority",
    Some(100),
)?;
let parcels = source.start(&pool).await?;
let app: axum::Router = axum::Router::new().route("/parcels", parcels.route());
```

This returns the first 100 rows in ascending `(priority, id)` order. Use `None` for all matching rows or `"id"` to sort by ID alone. Select a unique, non-null `id` and a non-null integer sort column, or order by `id` alone. Both columns are visible to subscribers. Keep `ORDER BY`, `LIMIT` and `OFFSET` out of the supplied SELECT. The adapter owns the window.

The listener detects the native ID type from PostgreSQL even when the query returns no rows. The same code supports all of these types.

| PostgreSQL `id` | Example argument to `notify_id` | Ordering for equal ranks |
| --- | --- | --- |
| `smallint`, `integer`, `bigint` | `42_i64` | Numeric |
| `uuid` | `sqlx::types::Uuid` value or UUID string | Native UUID order |
| `text`, `varchar` | `"001"`, `"order-42"`, or a `String` | UTF-8 byte order using `COLLATE "C"` |

Select the ID in its original type. Text keys must be nonempty. Keys such as `"01"` and `"1"` are distinct. UUIDs use PostgreSQL's canonical lowercase spelling on the wire. For a text window, use an index like `CREATE INDEX ON public.parcels (priority, id COLLATE "C")` for the ordered lookup.

On startup and reconnect, keyed feeds automatically decode binary columns when all selected fields are boolean, smallint, integer, bigint, text, varchar or UUID. Other projections retain PostgreSQL JSONB conversion. See the [100,000-row startup measurements](docs/windows-load.md).

Choose one way to signal changes before starting the feed.

- **Any writer** — on PostgreSQL 14+, call `source.install_trigger(&pool, "public", "parcels").await?` once as a migration, or use `source.trigger_sql("public", "parcels")?` in your migration tool. The base table must have the same `id` as the query. Reinstall once per table and channel to upgrade older triggers. The keyed trigger uses `deltasync_key_v2()` for row changes and truncation. Normal startup runs no DDL.
- **Application writes** — call `source.notify_id(&mut *tx, id).await?` for one affected ID or `source.notify_ids(&mut *tx, ids).await?` for a group before `tx.commit().await?`. Include both IDs when a key changes. Both approaches notify only on commit.

`notify_ids` accepts an iterator of displayable IDs, including integers, text and UUIDs. It sends one SQL statement for a nonempty group and skips empty input. Each ID uses the existing notification format. For grouped histories pass the affected owner IDs. A trigger-only writer needs no extra call. See the [status snapshot and batch delivery measurements](docs/status-batch.md) and [cold snapshot, connection and status profiles](docs/cold-delivery.md).

Use a trusted, deterministic query where each result depends only on its own ID. Bind server-authorized filters such as `WHERE tenant_id = $1` with `.bind(tenant_id)?`. Notifications expose IDs to database listeners. The adapter rechecks the scoped SQL for every ID and converts IDs to strings on the wire. All subscribers to a feed receive the same rows.

### Transaction grouping in Rust 0.2

For a local checkout alongside your app, use this dependency.

```toml
deltasync = { path = "../deltasync", features = ["postgres"] }
```

The existing `PgSource::keyed` API enables grouping automatically. Upgrade the listener first, then reinstall the keyed trigger once or update your application writer. Either writer is sufficient. Both can coexist during rollout. Use the same database transaction for the data change and any manual hints. No extra table, background worker or Dart change is required.

The two publishers use `ds2:<transaction-id>:<hint>` on the PostgreSQL channel. An ID is a JSON string, a rename carries both IDs, and an empty hint requests reconciliation. PostgreSQL folds byte-identical signals in a transaction. The listener groups a contiguous run from the same backend and transaction, normalizes distinct IDs, then refreshes the scoped projection. A protocol Sync on the listener replaces the 10 ms timer for tagged messages. It costs one database round trip. An ID can be changed again in the next transaction. Rolled-back signals never reach the listener.

Older untagged notifications still use timed batching. Mixed versions can do additional reads. Keep custom publishers on the legacy format unless they implement the tagged format. Update any external consumers of raw PostgreSQL payloads before changing the trigger. The WebSocket format is unchanged.

### What gets read

- Startup reads the initial window. A batch of changes normally uses one parameterized query for distinct IDs. The cache drops deleted and filtered-out rows. A simple field edit updates only its cache entry. Membership and rank changes also recompute local order.
- When a visible row leaves a full window, the same statement fetches the missing replacements after the previous boundary. If an already cached row has moved there before its notification arrives, the adapter retries with its ID included before publishing. Index the primary key and the ordered columns, including filter columns where appropriate. The PostgreSQL query plan determines how many rows the database scans.
- Reconnect, `TRUNCATE`, an unrecognized payload or `source.notify(&mut *tx).await?` reloads the window. Use this explicit invalidation when a write affects unknown IDs.
- If an escaped notification would reach 8,000 bytes, the trigger or `notify_id` sends a tag with an empty hint to reload the window and let the write commit.
- For aggregates, cross-row dependencies or other sort orders, keep `PgSource::new(channel, ordered_sql)?` with the original statement trigger or `notify`. That mode rereads the query on every batch.

Each started feed holds one PostgreSQL session for `LISTEN` and reads. Share it across clients, leave pool capacity for writes and use a direct or session-pooled connection. Clients receive deltas and may skip intermediate states. For tagged batches exceeding 4,096 distinct IDs or 1 MiB of hint data the adapter reloads the projection. Legacy transactions can span multiple batches. A refresh reads the latest committed state and can include later writes.

The first read must succeed. On a detected gap or failed refresh the feed keeps its last valid snapshot, closes sockets and retries with backoff. It listens again and reloads before accepting reconnects. Monitor `parcels.status()` for `Live`, `Recovering` or `Stopped`. Dropping every handle, route and active socket releases the listener.

### Project changed rows and reuse snapshot bytes

Keyed and history feeds automatically reuse unaffected rows. After a rank
change the adapter searches the previous order for the affected positions
and merges only changed ranks. Use `project` for a derived public field or
to omit private SQL inputs from the feed.

```rust
use deltasync::postgres::PgSource;
use serde_json::json;

let source = PgSource::keyed(
    "parcels_changed",
    "SELECT id, priority, quantity FROM public.parcels WHERE tenant_id = $1",
    "priority",
    Some(100),
)?.bind(tenant_id)?.project(|row| json!({
    "id": row["id"],
    "priority": row["priority"],
    "available": row["quantity"].as_i64().is_some_and(|n| n > 0)
}));
let feed = source.start(&pool).await?;
```

Use the existing trigger or writer notification setup. No additional
migration is required. The callback receives a normalized string ID. It
must preserve that ID and the rank field. For histories, preserve the
ordered history array and valid event IDs. A failed validation leaves
the last good view in place and the listener enters recovery.

The mapper must be deterministic and local to one fetched row. Keep access
checks and membership filtering in scoped SQL. Signal all dependent keys
if the data for a projection changes, or issue a broad invalidation. A
keyed refresh projects just the fetched rows, which may include replacements
in a limited window. Startup, recovery, full invalidations and general
`PgSource::new` queries project the complete result.

Snapshot reuse is automatic for both manual and PostgreSQL feeds. The first
`sync(None)` builds an encoded image and row offsets. Later requests for
the same revision share it. After field edits, the next full snapshot copies
unchanged byte ranges and serializes only changed rows. A membership or
order edit also rebuilds the ID index. Each feed can retain one previous
image and its index until the next snapshot, independently of replay limits.
Full frames still cost memory and bandwidth proportional to their size.
Manual `Feed::publish` still accepts a complete ordered list and must
compare it. See the [projection and snapshot measurements](docs/projection-snapshot.md) and [incremental status and move benchmarks](docs/incremental-snapshot.md). The [single-row move and memory study](docs/move-memory.md) covers the current keyed fast path.

### Incremental histories

Use `PgSource::history` when an owner has many events. This example returns
one row per parcel, with a string `id` and an ordered `history` array.
The feed caches that result once for all subscribers. A status edit
refreshes the affected parcel's entire history. An event moving between
parcels refreshes both owners together. An empty group disappears.

```rust
use deltasync::postgres::PgSource;

let source = PgSource::history(
    "parcel_events_changed",
    "SELECT id, parcel_id, happened_at, status FROM public.parcel_events WHERE tenant_id = $1",
    "parcel_id",
    "happened_at",
)?.bind(tenant_id)?;

// In a one-time migration, before the listener starts
source.install_trigger(&pool, "public", "parcel_events").await?;

// At runtime
let feed = source.start(&pool).await?;
let app: axum::Router = axum::Router::new().route("/events", feed.route());
let cached = feed.history_for(parcel_id);
```

- Keep the owner key unchanged in the SELECT and on the table. Give each
  history source its own channel. Use non-null integer, UUID or text owners,
  a unique nonempty event `id` within each owner and a sortable event column.
  Events sort by that column and then the native event ID. Both IDs become
  strings on the wire. Use deterministic collations for text keys.
- Keep each event's eligibility local to its row. Bind authorization filters
  on the server, authorize the route and share only within that scope. Avoid
  a global LIMIT or OFFSET. An index such as
  `(tenant_id, parcel_id, happened_at, id)` supports scoped reads.
- Use the trigger above or call `notify_id` with the **owner ID** inside the
  write transaction. Signal both old and new owners after a move. Use a
  broad `notify` if dependencies outside the event row change.
- `history_for` returns the cursor and a copy of one owner's last valid
  events without SQL. It returns `None` for missing groups and other feed
  types. Check `feed.status()` for freshness. A listener gap triggers a
  full reload. The first read and recovery must fit in memory. Very long
  histories increase per-owner reads and delta size. Bound the source
  with a stable scope suitable for the application's retention policy.

See the [100,000-event history benchmark](docs/postgres-history.md).

### Try the PostgreSQL example

In an empty demo database create `public.parcels` with the following SQL.

```sql
CREATE TABLE public.parcels (id bigint PRIMARY KEY, status text NOT NULL, priority int NOT NULL);
CREATE INDEX ON public.parcels (priority, id);
INSERT INTO public.parcels VALUES (1, 'queued', 1), (2, 'queued', 2);
```

Set `DATABASE_URL` to the demo database, then run these commands from the repository root.

```sh
cargo run --locked --features postgres --example postgres -- --install-trigger
cargo run --locked --features postgres --example postgres
```

Connect the parcel client above. Run `UPDATE public.parcels SET priority = 0, status = 'loading' WHERE id = 2;` in the demo database to move parcel 2 to the front.

## Add the Dart or Flutter library

```yaml
dependencies:
  deltasync:
    git:
      url: https://github.com/WIKKIwk/deltasync.git
      ref: 0e12691856228214d510255876862df5d1f0587f
      path: dart
```

```dart
import 'package:deltasync/deltasync.dart';

final parcels = DeltaSync(Uri.parse('wss://example.org/parcels'));
final views = parcels.watch(); // Stream<DeltaView> for StreamBuilder
```

Keep the client and stream outside widget builds. Read `view.rows` and `view.live`. The first listener connects, later listeners share the socket, and the last cancellation disconnects. Retain the client for a warm RAM view. Call `await parcels.close(clearCache: true)` on logout. Use `onError` for transient diagnostics or `connect` for a custom transport. WebSocket policy close 1008 terminates the view. Other transport failures retry with jitter.

The RAM cache works automatically. Field changes update only the affected rows and their storage pages. Range edits reuse unchanged sections of the order. `view.rows` remains a read-only `List<RowData>`. Read rows by index in a list builder to avoid copying the full list on every update. The [100,000-row Dart benchmark](docs/dart-ram.md) includes replay, order edits and full snapshot costs.

For [native persistence](dart/example/parcels.dart), pass `cache: ViewCache(FileSnapshotStore(directory), scope: scope)` and import `package:deltasync/deltasync_io.dart`. Supply an app-private directory and a stable scope including tenant, user, permissions and filters. Keys also include the endpoint and query except `ticket`. On web, implement `SnapshotStore` with your storage provider. Disk is optional, plaintext, limited to 16 MiB per view and seven days by default. The host owns aggregate eviction. A cached view is display-only until confirmed. Always authorize mutations on the server.

The same `ViewCache` setup now saves incremental changes automatically. Use one writer per scope and endpoint. The native store saves a checkpoint followed by checksummed replay batches. Existing snapshots load without migration. Stores implementing just `SnapshotStore` use separate keys for batches and must support removal of missing keys. New checkpoints share field names across adjacent rows and build the ID index in bulk on restore. The wire format and `view.rows` API stay the same. On macOS and iOS, `FileSnapshotStore` automatically aligns the first journal write when the checkpoint budget permits and rotates later writes into small segments. Keep the `.snapshot` file and any adjacent `.snapshot.parts` directory together. The library clears both on logout. Single-field edits can share a field name and cursor across a journal batch. Older records remain readable. See [initial checkpoint restore](docs/dart-initial.md), [long journal recovery and logout](docs/dart-recovery.md), [grouped and sustained writes](docs/dart-batches.md), [single-write timings](docs/dart-write.md), [100,000-row restore measurements](docs/dart-restore.md) and [journal limits](docs/dart-disk.md).

Await `close(clearCache: true)` before switching accounts. It closes the stream, clears RAM and waits for queued writes before deleting the scoped cache. If deletion fails, the future throws even with an `onError` callback. Retry the same call after storage becomes writable. If deletion and invalidation both fail, old data can remain on disk. Avoid reopening that scope until cleanup succeeds.

## How recovery works

- The client sends `{"v":1}` or includes its last cursor. The cursor pairs a random feed epoch with a revision.
- The server returns ordered rows, or a contiguous replay from the exact base. An empty change list confirms the cached revision. A different epoch, missing history or excessive gap triggers a complete snapshot.
- Each change may add or remove rows, set or unset fields, and replace order or copy ranges from the previous order. Nested fields are replaced as a unit. The Dart reducer applies a batch atomically. Invalid edits force a fresh handshake.
- History defaults to 64 changes, 256 KiB of encoded changes and 90 seconds. The current snapshot is separate. Publish compares the complete input in memory. Network deltas do not imply constant-time server work.

## Verification

See the [0.2 security review](docs/security-0.2.md) for tested isolation controls, dependency notices and deployment checks.

From the repository root, run the following checks with stable Rust and Dart.
The integration test starts the parcel example on an ephemeral loopback port
and stops it on exit. It verifies the single feed, named views, disk recovery,
a denied window, live updates and logout.

```sh
cargo test --locked --all-features --all-targets
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo build --locked --example parcels
cd dart
dart pub get --enforce-lockfile
dart analyze
dart test
dart test integration
```

The manual [compatibility workflow](.github/workflows/postgres.yml) also checks
feature combinations and runs the ignored PostgreSQL and window tests against
a disposable PostgreSQL 18 service. Use a dedicated test database. Some
tests deliberately disconnect their own listeners.

The [wire fixture](dart/test/frames.jsonl) comes from [the Rust producer](examples/frames.rs).
To regenerate after protocol changes, run `cargo run --quiet --example frames > dart/test/frames.jsonl` at the root, then rerun Dart tests. Epochs are randomized.

Run `python3 examples/chaos/run.py` on a dedicated test machine to check recovery with 100,000 rows and 2,000 sockets. The [chaos test report](docs/chaos.md) covers prerequisites, automatic cleanup, a damaged Dart cache and the [memory fix](docs/restart-memory.md) for full restarts.

The [30-minute stability test](docs/soak.md) keeps 2,000 sockets open across 3,600 transactions and checks the final 100,000 rows against PostgreSQL. Run `python3 examples/benchmark/soak.py > soak.jsonl` on a dedicated test machine.

The [short benchmark](docs/benchmark.md) measures a 100,000-row feed with 2,000 simultaneous WebSocket clients resuming from a cached snapshot. The report includes CPU, memory, SQL, payload bytes and delivery percentiles.

This preview has no shared history across processes, client-defined pagination, offline write queue or optimistic ACK tracking. Its throughput and reliability under production load have not been established.

The [0.2 transaction benchmark](docs/postgres-transactions.md) compares mixed trigger and application signals, single edits and reordering on the same host.

## License

DeltaSync is licensed under the [Apache License, Version 2.0](LICENSE). The [Dart package](dart/LICENSE) includes the same license text. Third-party dependencies retain their own licenses.
