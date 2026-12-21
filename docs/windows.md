# Independent views on one socket

The optional `Windows` route accepts named views from the server's allowlist.
Each entry is an existing `Feed` or `PgFeed`. The application decides which
entries an authenticated user may read. A name never selects arbitrary SQL
or supplies access rights. Mount a fixed registry only where every caller
can read all entries. For account-specific views, construct the authorized
registry in the handler, extract `deltasync::DeltaUpgrade` and return
`windows.upgrade(upgrade)` to use [direct writes](restart-memory.md).
Disconnect a session when its authorization is revoked.

## Protocol

The default is one JSON text command per operation. When both peers
negotiate `deltasync.resume.v1`, the [first two warm opens](windows-resume.md)
can instead share one frame. Here is an example exchange.
The first column of a reply is the decimal subscription ID, followed by
one newline and the ordinary v1 frame. The newline lets Dart route a message
without parsing the snapshot twice.

```json
{"v":1,"op":"open","window":"left","id":1,"set_many":true}
{"v":1,"op":"open","window":"right","id":2,"cursor":{"epoch":[1,2,3,4],"rev":7}}
{"v":1,"op":"close","id":1}
```

* Open with a strictly increasing positive 32-bit ID per connection.
  Use a new ID when reopening. A close has no acknowledgment. The client
  discards in-flight replies with retired IDs.
* An open subscribes before reading its view. A valid cursor produces
  replay or an empty acknowledgment. An absent, expired or foreign
  cursor gives that view a fresh snapshot. Histories, revision numbers
  and optional shared field updates stay independent.
* After the ID and newline, `!denied` rejects an unknown name,
  `!busy` signals a duplicate name or the 32-window limit, and
  `!unavailable` signals a lost database listener. The Dart client
  clears the denied view and retries transient failures independently.
  A WebSocket policy close (1008) ends the entire instance and clears
  every window it opened, including detached views. Use a new instance
  after authorization. Report storage failures via `onError` and retry
  `await views.close(clearCache: true)` before reusing the affected scope.
  Ordinary transport failures reconnect watched views with their own cursors.
* Inbound commands have the existing 4 KiB limit. The first command must
  arrive within 10 seconds. Invalid commands or reused open IDs end the
  connection. The heartbeat and 15-second write deadline are shared.
  There is one writer. A slow transport can delay all its windows.
* A shared socket provides no cross-window ordering or atomic rendering
  guarantee. The server coalesces pending revisions using each feed's
  watch channel. Clients must be able to receive different gaps per view.

Use a separate `DeltaWindows` instance per authorization scope. Its optional
`ViewCache` provides a store and scope template. Each name gets a separate
journal and cache key within that scope. A cancelled view keeps its warm
RAM state until client disposal. Logout clears the names opened by that
instance when awaited with `clearCache: true`. Keep scopes distinct across
accounts, grants and queries. An older client can continue using the
original single-view routes.

## Matched release benchmark

For the subsequent dispatch and frame reuse changes, see the
[single-window update benchmark](windows-solo.md).

One local PostgreSQL table held 100,000 rows. The left and right feeds
covered disjoint halves of 50,000 rows. Both used keyed reads and the
same two database listeners in either configuration. The generator first
read and verified the two baselines, then timed 2,000 logical readers
resuming both cursors. Each reader used two ordinary sockets or one
shared socket. Up to 48 physical sockets connected concurrently.

Four pairs ran with alternating order and a fresh database per server.
Results below are medians across the four runs of each mode. Delivery
starts before the write transaction and ends at receipt of the text frame
in the Rust generator, before decoding. The two-window phase changed one
row in each feed in the same transaction. Each feed used its own notification.

| Metric | Separate | Shared | Change |
|---|---:|---:|---:|
| Physical sockets | 4,000 | 2,000 | −50% |
| Active views | 4,000 | 4,000 | unchanged |
| Resume all views, ms | 157.373 | 74.428 | −52.7% |
| Server RSS after both, MiB | 114.008 | 107.039 | −6.1% |
| Generator RSS after both, MiB | 88.117 | 67.570 | −23.3% |
| One view active, delivery p95, ms | 7.438 | 8.418 | +13.2% |
| Both active, delivery p50, ms | 7.304 | 7.405 | +1.4% |
| Both active, delivery p95, ms | 15.635 | 12.826 | −18.0% |
| Both active, delivery p99, ms | 20.300 | 14.033 | −30.9% |
| Server CPU time for one-view phase, ms | 245 | 280 | +14.3% |
| Server CPU time for two-view phase, ms | 465 | 425 | −8.6% |

Tagging and dispatch add work on a shared connection. One active view
had higher median p95 with the new route. Both-active p95 was lower in
all four pairs, with substantial run-to-run variation. RSS was sampled
at phase boundaries. Process CPU time uses coarse macOS accounting.
Payload sizes vary slightly with the random cursor epoch. A separate
2,000-socket control with two ordinary sockets per reader covered only
1,000 readers. It measured 70.97 ms to join and 7.83 ms both-active p95.
That control served half the logical subscriptions.

Each matched run checked 40,000 single-view and 80,000 dual-view
deliveries across 20 transactions per phase. Including the equal-socket
control, 1,020,000 measured deliveries passed checks for recipient,
identity, epoch, revision, base, row and status. The SQL counters matched
20 reads and writes in the first phase and 40 of each in the second.
A separate Dart VM smoke test verified both initial images over a single
connection, unsubscribe, resume, forced disconnect, disk restore and logout.
These local timings exclude UI rendering and mobile network latency.

## Repeat

Follow the [isolated setup](postgres-transactions.md#repeat) with a fresh
`deltasync_bench` database, `pg_stat_statements` and a descriptor limit
above 4,000 per process. Build the release benchmark with the postgres
feature. Use `windows-serve` and `windows-clients` as the two executable
arguments in their respective processes. Set `BENCH_SERVER_PID` and
`BENCH_WINDOWS=separate`, `shared`, `resume` or `equal-sockets` for the generator.
The server binds only to 127.0.0.1 port 18099.
See [raw results](windows.json).
