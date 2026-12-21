# Extraction map

Read-only reference points: ERP da628450 and Mobile V2 53fba9b0.
This is a standalone protocol. Never require either checkout at build time.

| Decision | Reference | Boundary |
| --- | --- | --- |
| Reuse | production_maps/sequence_delta.rs and core/realtime/sequence_delta.dart | Copy and literal ranges over immutable, unique UTF-8 IDs. Preserve the paired fingerprint and tests. |
| Generalize | live_feed.rs, live_hub.rs, live_delta_parts/delivery.rs | One authorized view per feed, bounded history, exact cursors, recovery by snapshot. Share prepared frames across subscribers. |
| Generalize | page_live.rs, order_page_list.rs | The host supplies an ordered list of JSON objects. A page or filtered window is its own view. Keep field changes separate from list membership. |
| Generalize | snapshot_cache.dart, order_page_cache.dart, worker_queue_warm_store.dart | Display a scoped baseline immediately. Only a matching server response confirms freshness. Keep transport independent from cache storage. |
| Keep in host | queue policies, scheduling barriers, permissions, database writes, account selection, metrics, colors, training, printers | The host authorizes the view and publishes committed state. Never infer permission from a cache key or client-supplied filter. |

## First integration gate

Use a queue unrelated to manufacturing. Mount one Rust feed on an existing Axum router and consume it from Dart with a single subscription. Prove first load, a status edit, reordering, reconnect, stale history and scope isolation. Verify Rust output using the actual Dart decoder. Keep the database and UI framework optional.

## PostgreSQL adapter

An optional SQLx listener either refreshes individual integer, UUID or text IDs in a shared ordered cache or reloads a general SQL projection. A bounded keyed feed fills vacancies from the previous window boundary. A migration can install row or statement triggers, or writers can signal from their transaction. The host owns the query and access checks. Each feed uses the same history and client cache protocol as manual publishing.

## Deferred

- Projection sharing across distinct feeds.
- Client-defined pagination, background prefetch and optimistic write receipts. [Server-defined windows](windows.md) can share a socket.
- Sustained load tests and comparisons with full snapshots at equal compression and workload. The [short benchmark](benchmark.md) covers a single shared feed.

Wire compatibility with Accord and its production uptime do not transfer to the extracted code.
