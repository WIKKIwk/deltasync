# DeltaSync

Keep an ordered JSON list in sync between an Axum application and Dart or Flutter. The server publishes the current list after a committed change. The client receives a snapshot, then changes to fields, membership and order. Reconnecting clients can reuse a cached list.

**0.1 engineering preview.** One server process, one authorized view per feed, one socket per watched client. The database and the UI remain in the application. See the [extraction map](docs/extraction.md) for the scope of this first version.

## Try the parcel queue

With Rust and Dart installed, run `cargo run --locked --example parcels` at the repository root. In a second terminal, enter `dart/`, run `dart pub get`, then `dart run example/parcels.dart`. The server listens on loopback. The CLI prints five frames and exits. Run the CLI again to see the last saved queue before confirmation.

The [Flutter widget](examples/flutter/lib/main.dart) uses the same stream. Its [widget test](examples/flutter/test/queue_test.dart) needs no server or device. In `examples/flutter/`, run `flutter pub get` and `flutter test`. This example contains Dart sources only. To run on a device, use the widget in an existing Flutter app and set `PARCEL_URL` to a reachable endpoint.

## Add the Rust library

Both snippets pin the same tested Git commit. Git must have read access to this private repository. For Cargo with Git credential helpers, set `CARGO_NET_GIT_FETCH_WITH_CLI=true`.

```toml
[dependencies]
deltasync = { git = "https://github.com/WIKKIwk/deltasync.git", rev = "520a7d834c86fef8179a651778984ac929e24229" }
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

## Add the Dart or Flutter library

```yaml
dependencies:
  deltasync:
    git:
      url: https://github.com/WIKKIwk/deltasync.git
      ref: 520a7d834c86fef8179a651778984ac929e24229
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

This preview has no automatic PostgreSQL listener, shared history across processes, multiplexed pagination, offline write queue or optimistic ACK tracking. Its throughput and reliability under production load have not been established.
