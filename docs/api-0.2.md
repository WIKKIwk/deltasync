# DeltaSync 0.2 API compatibility

## Upgrading

Keep using the existing single-feed route, client and cache. The new
error handling APIs are optional. No new configuration, handshake field,
database migration or cache reset is required for this update. Pin the
Rust and Dart revisions shown in the [setup guide](../README.md).

| Server | Client | Supported path |
|---|---|---|
| 0.1 | 0.2 | Single-feed v1 with ordinary field changes |
| 0.2 | 0.1 | Single-feed v1 with ordinary field changes |
| 0.2 | 0.2 | Single feed or named windows, negotiated compact changes |

Keep the single-feed route during a rolling upgrade. The optional window
protocol requires a server with the matching route. Cursor epochs belong
to one feed instance. Expect a new snapshot on restart or a foreign epoch.
Follow the [PostgreSQL upgrade notes](../README.md#transaction-grouping-in-rust-02)
when moving a trigger installation from 0.1.

## Public surface

For 0.2.x, preserve existing public call signatures, return types, feature
names and defaults. Keep required fields, interface implementations and
exhaustive matches source-compatible. Deprecate before removing a public
entry point and reserve breaking changes for a later minor or major line.
A crate version and the wire version evolve independently.

| Entry point | Contract |
|---|---|
| Rust core, no default features | `Feed`, `Frame`, `Cursor`, `Retention`, `InvalidRow` and the public `patch` helpers |
| Rust `axum` (default) | Built-in routes, `DeltaUpgrade`, `websocket_upgrade`, existing `serve` handlers, `Windows`, `WindowFeed` and `WindowRegistrationError` |
| Rust `postgres` | `postgres::{PgSource, PgFeed, Status, Error}` including keyed reads, projections, history and notifications. HTTP helpers also require `axum`. |
| Dart `deltasync.dart` | `DeltaSync`, `DeltaWindows`, `DeltaWindowError`, `DeltaWindowErrorCode`, `DeltaView`, `RowData`, `ViewCache`, `SnapshotStore` and `AppendSnapshotStore` |
| Dart `deltasync_io.dart` | Native `FileSnapshotStore` |
| Dart `patch.dart` | Map, nested map and sequence reducers and the sequence fingerprint |

Treat cursors as opaque values. Keep authorization and cache scope
selection in the application. A cached view with `live == false` is
unconfirmed. Await `close(clearCache: true)` at logout and handle storage
errors before reusing the scope. Application storage adapters implement
`SnapshotStore` or `AppendSnapshotStore`. Private modules, Dart `src/`
imports, file layout, diagnostic wording and JSON object key order are
outside this contract.

## Error handling

For static configuration, `Windows::with` keeps its existing panic on
invalid or duplicate names. For runtime configuration, handle a typed
result. A failed registration preserves the existing registry. Clones
made before registration keep their own set of names.

```rust
use deltasync::{Feed, WindowRegistrationError, Windows};

fn register(views: &mut Windows, feed: Feed) -> Result<(), WindowRegistrationError> {
    views.try_register("orders", feed)
}
```

Match `InvalidName` for blank names or names over 128 UTF-8 bytes and
`DuplicateName` for an exact duplicate. Include a fallback arm for future
variants. For row validation use `InvalidRow(index)`. PostgreSQL callers
can keep matching the existing `postgres::Error` and `Status` variants.

On Dart, `DeltaWindowError` extends `StateError`. Use its `code` to
distinguish window replies while keeping a fallback for transport and
storage errors.

| Event | Where to handle it | Behavior |
|---|---|---|
| `!denied` | Stream error with code `denied` | Clear the named view and stop retrying it |
| Policy close 1008 on a shared socket | Active streams receive `denied` | Close the instance and clear all its views, including detached views |
| `!busy`, `!unavailable` | `DeltaWindows.onError` with `busy` or `unavailable` | Retry the affected view |
| Other `!` reply | `DeltaWindows.onError` with `unknown` | Keep the existing retry behavior |

## Compatibility checks

The [Rust fixture](../tests/api_compat.rs) and [Dart fixture](../dart/test/api_compat_test.dart)
use the public calls shared with 0.1 commit `f08337b`. Keep these tests
free of 0.2-only symbols. The [manual workflow](../.github/workflows/postgres.yml)
exercises them against the current checkout, including Rust core, Axum,
PostgreSQL and both features. The [live test](../dart/integration/api_compat_test.dart)
starts the local parcel demo and checks snapshot, disk restore, live
delivery and logout. Set `DELTASYNC_PARCELS_BIN` to test another server
build. The 0.1 demo uses port 8099 on loopback.

The mixed-version checks used the 0.1 sources with currently resolved
dependencies. They cover the single-feed protocol. They do not guarantee
arbitrary third-party dependency combinations or downgrade of newer disk
formats.
