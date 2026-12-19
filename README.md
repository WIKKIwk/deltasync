# DeltaSync

Keep an ordered JSON list in sync between an Axum application and Dart or Flutter. The server publishes the current list after a committed change. The client receives a snapshot, then changes to fields, membership and order. Reconnecting clients can reuse a cached list.

**0.1 engineering preview.** One server process, one authorized view per feed, one socket per watched client. The database and the UI remain in the application. See the [extraction map](docs/extraction.md) for the scope of this first version.

## Try the parcel queue

With Rust and Dart installed, run `cargo run --locked --example parcels` at the repository root. In a second terminal, enter `dart/`, run `dart pub get`, then `dart run example/parcels.dart`. The server listens on loopback. The CLI prints five frames and exits. Run the CLI again to see the last saved queue before confirmation.

The [Flutter widget](examples/flutter/lib/main.dart) uses the same stream. Its [widget test](examples/flutter/test/queue_test.dart) needs no server or device. In `examples/flutter/`, run `flutter pub get` and `flutter test`. This example contains Dart sources only. To run on a device, use the widget in an existing Flutter app and set `PARCEL_URL` to a reachable endpoint.

## Add the Rust library

The snippets pin the same tested Git commit. Git must have read access to this private repository. For Cargo with Git credential helpers, set `CARGO_NET_GIT_FETCH_WITH_CLI=true`.

```toml
[dependencies]
deltasync = { git = "https://github.com/WIKKIwk/deltasync.git", rev = "8f003245cc66f0ad6b86a357d9516cea2b2d4c56" }
axum = "0.8"
serde_json = "1"
```

```rust
use deltasync::Feed;
use serde_json::json;

fn main() -> Result<(), deltasync::InvalidRow> {
    let parcels = Feed::new(vec![json!({"id":"p1","status":"queued"})])?;
    let app: axum::Router = axum::Router::new().route("/parcels", parcels.route());

    // Keep a clone in your application. Call this after a successful write.
    parcels.publish(vec![json!({"id":"p1","status":"loading"})])?;
    // Serve app using your existing listener.
    Ok(())
}
```

Use unique, nonempty string IDs. Each publish supplies the complete ordered view. Serialize competing writers in commit order. An identical publish is silent. With `default-features = false`, use `subscribe()` before `sync(cursor)` to plug in another transport.

**Authorization belongs to the host.** Everyone admitted to a route sees the whole feed. For personalized data, authorize the request, select the corresponding feed on the server and call `feed.serve(socket)` after upgrade. The host must disconnect revoked subscriptions. Never use a client cursor as proof of access.

## Connect PostgreSQL

Enable `postgres` to use an existing SQLx 0.8 pool. The default build skips SQLx. The [complete example](examples/postgres.rs) serves the same Dart and Flutter clients.

```toml
[dependencies]
deltasync = { git = "https://github.com/WIKKIwk/deltasync.git", rev = "8f003245cc66f0ad6b86a357d9516cea2b2d4c56", features = ["postgres"] }
sqlx = { version = "0.8.6", default-features = false, features = ["postgres", "runtime-tokio"] }
axum = "0.8"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

In your application startup, pass an ordered query and a channel. Mount the route behind your authorization middleware.

```rust
use deltasync::postgres::PgSource;

let source = PgSource::new(
    "parcels_changed",
    "SELECT id, status FROM public.parcels ORDER BY priority, id LIMIT 100",
)?;
let parcels = source.start(&pool).await?;
let app: axum::Router = axum::Router::new().route("/parcels", parcels.route());
```

Choose one way to signal changes before starting the feed.

- **Any writer** — on PostgreSQL 14+, call `source.install_trigger(&pool, "public", "parcels").await?` once as a migration, or use `source.trigger_sql("public", "parcels")?` in your migration tool. Repeat for every table that can change the result. This creates or replaces the schema's `deltasync_notify_v1()` function and a per-channel statement trigger on the table. Normal startup runs no DDL.
- **Application writes** — call `source.notify(&mut *tx).await?` after the write and before `tx.commit().await?` in every relevant SQLx transaction. Both approaches notify only on commit.

Use trusted SQL with a unique string or integer `id` and a deterministic tie-breaker. Integer IDs become strings on the wire. Bind server-authorized filters such as `WHERE tenant_id = $1` with `.bind(tenant_id)?` on the source. A channel only requests a refresh. All subscribers to a feed receive the same rows.

Each started feed holds one PostgreSQL session for `LISTEN` and reads. Share it across clients, leave pool capacity for writes and use a direct or session-pooled connection. A burst of notifications triggers a fresh read of the entire query window. Clients receive deltas and may skip intermediate states. Bound and index the query accordingly.

The first read must succeed. On a detected gap or failed refresh the feed keeps its last valid snapshot, closes sockets and retries with backoff. It listens again and reloads before accepting reconnects. Monitor `parcels.status()` for `Live`, `Recovering` or `Stopped`. Dropping every handle, route and active socket releases the listener.

### Try the PostgreSQL example

In an empty demo database create `public.parcels` with the following SQL.

```sql
CREATE TABLE public.parcels (id bigint PRIMARY KEY, status text NOT NULL, priority int NOT NULL);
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
      ref: 8f003245cc66f0ad6b86a357d9516cea2b2d4c56
      path: dart
```

```dart
import 'package:deltasync/deltasync.dart';

final parcels = DeltaSync(Uri.parse('wss://example.org/parcels'));
final views = parcels.watch(); // Stream<DeltaView> for StreamBuilder
```

Keep the client and stream outside widget builds. Read `view.rows` and `view.live`. The first listener connects, later listeners share the socket, and the last cancellation disconnects. Retain the client for a warm RAM view. Call `await parcels.close(clearCache: true)` on logout. Use `onError` for transient diagnostics or `connect` for a custom transport. WebSocket policy close 1008 terminates the view. Other transport failures retry with jitter.

For [native persistence](dart/example/parcels.dart), pass `cache: ViewCache(FileSnapshotStore(directory), scope: scope)` and import `package:deltasync/deltasync_io.dart`. Supply an app-private directory and a stable scope including tenant, user, permissions and filters. Keys also include the endpoint and query except `ticket`. On web, implement `SnapshotStore` with your storage provider. Disk is optional, plaintext, limited to 16 MiB per view and seven days by default. The host owns aggregate eviction. A cached view is display-only until confirmed. Always authorize mutations on the server.

## How recovery works

- The client sends `{"v":1}` or includes its last cursor. The cursor pairs a random feed epoch with a revision.
- The server returns ordered rows, or a contiguous replay from the exact base. An empty change list confirms the cached revision. A different epoch, missing history or excessive gap triggers a complete snapshot.
- Each change may add or remove rows, set or unset fields, and replace order or copy ranges from the previous order. Nested fields are replaced as a unit. The Dart reducer applies a batch atomically. Invalid edits force a fresh handshake.
- History defaults to 64 changes, 256 KiB of encoded changes and 90 seconds. The current snapshot is separate. Publish compares the complete input in memory. Network deltas do not imply constant-time server work.

## Verification

Run `cargo test --locked --all-targets` and `cargo clippy --locked --all-targets -- -D warnings`. In `dart/` run `dart analyze` and `dart test`. The WebSocket test uses an in-memory HTTP upgrade. The [wire fixture](dart/test/frames.jsonl) comes from [the Rust producer](examples/frames.rs). To regenerate after protocol changes, run `cargo run --quiet --example frames > dart/test/frames.jsonl` at the root, then rerun Dart tests. Epochs are randomized.

Run `cargo test --locked --all-features --all-targets` for local adapter coverage. The four ignored database tests run separately via the manual [PostgreSQL workflow](.github/workflows/postgres.yml) against a disposable PostgreSQL 18 service. One test disconnects its own listener to exercise recovery.

This preview has no shared history across processes, multiplexed pagination, offline write queue or optimistic ACK tracking. Its throughput and reliability under production load have not been established.
