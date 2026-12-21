# DeltaSync 0.2 security review

Reviewed 2026-12-21 against `285b4f7`. The additional tests are in
`acd02a9`, `495eaa3` and `9b9fa6e`. Runtime code and dependency pins
are unchanged.

**Release recommendation — hold production sign-off.** The documented
isolation and cleanup controls passed their tests. Three packages in the
resolved Rust graph have published security notices. Resolve the package
versions and verify host controls in each deployment before sign-off.
This is a defensive review of the library, its tests and pinned packages.
It does not certify a deployed service or include penetration testing.

## Package maintenance

On macOS arm64, `cargo tree --locked --all-features --edges normal`
included these packages. The comparison uses published version ranges.
A match does not establish that the application uses the affected API.

| Package | Locked | First fixed version covering the listed notices on this line | Evidence |
|---|---:|---:|---|
| serde_json | 1.0.149 | 1.0.157 | Direct dependency. [0649](https://rustsec.org/advisories/RUSTSEC-2026-0649.html), [0650](https://rustsec.org/advisories/RUSTSEC-2026-0650.html), [0659](https://rustsec.org/advisories/RUSTSEC-2026-0659.html) |
| tokio | 1.52.3 | 1.53.3 | Direct dependency. [0386](https://rustsec.org/advisories/RUSTSEC-2026-0386.html) |
| url | 2.5.8 | 2.5.9 | Via sqlx-core with PostgreSQL enabled. [0592](https://rustsec.org/advisories/RUSTSEC-2026-0592.html) |

Prioritize the JSON dependency because serialization and parsing are central
to the protocol. Review compatible minimums alongside the lockfile. A Rust
library consumer resolves its own graph. Repeat the checks for the consuming
application's lockfile, enabled features and target platform.

The local comparison used the public OSV [crates.io](https://osv-vulnerabilities.storage.googleapis.com/crates.io/all.zip)
and [Pub](https://osv-vulnerabilities.storage.googleapis.com/Pub/all.zip) exports.
It covered 223 registry package/version pairs from Cargo.lock and 50 hosted
pairs from dart/pubspec.lock. It excluded withdrawn records and compared
explicit versions and [SEMVER ranges](https://ossf.github.io/osv-schema/).
The exports contained 3,336 and 14 records respectively. No matching
notice appeared in the Pub export. `rsa` 0.9.10 and `libsqlite3-sys`
0.30.1 matched published entries in Cargo.lock but were absent from the
normal all-feature build graph on this host. Check them separately if
platforms or database features change. These data sets change over time.

## Verified controls and remaining responsibilities

### WebSocket admission, replay and session lifetime

The host selects the authorized feed or named registry before completing
the upgrade. A subscriber can read the entire selected view. In
[the socket tests](../tests/socket.rs), two feeds have the same endpoint,
row IDs and revisions. Switching feeds with the previous cursor produced
only the newly selected snapshot. Same-feed reconnect reproduced the live
delta. [Window tests](../tests/windows.rs) checked independent cursors,
unknown names, reused IDs, the 32-window cap and negotiated resume.

The [built-in transport](../src/transport.rs) caps inbound frames and
messages at 4 KiB. Tests covered the 4,096 and 4,097 byte cases, expiry
without the initial message after 10 seconds, missing pongs and a blocked
write. The [socket implementation](../src/socket.rs) uses a 15-second
write deadline. Configure equivalent limits on custom transports.

**Deployment evidence still required.** Verify TLS, browser Origin
allowlisting, authentication before upgrade, principal-specific registry
selection and active revocation on logout or role changes. Verify
connection and message quotas, redacted logs and session expiry. Do not
log tickets or feed bodies. These are host and gateway responsibilities.
See the [OWASP WebSocket guidance](https://cheatsheetseries.owasp.org/cheatsheets/WebSocket_Security_Cheat_Sheet.html).

### PostgreSQL scope and recovery

The [tenant transfer test](../tests/postgres.rs) runs two parameter-bound
feeds on one notification channel. A committed transfer changed the owner
and label in one update. The old scope received only a removal and an
empty order, including on replay. The new scope received the added row
and correct order. Both final snapshots matched the expected projections.
Other tests checked rollback, parameter binding, trigger identifier quoting,
recovery after listener loss and suspension of the affected window.

**Deployment evidence still required.** Use trusted query definitions and
bind authorized values. Verify the runtime role can read only required
data, separate migration privileges, and test any database row policies
with the actual runtime role. The temporary cluster used a test owner.
The [trigger](../src/postgres/trigger.rs) can publish IDs, so account for
database-wide visibility of notification payloads when deciding whether
IDs are appropriate. Keep sensitive fields out of notifications.
See [PostgreSQL NOTIFY](https://www.postgresql.org/docs/18/sql-notify.html)
and [OWASP parameter binding guidance](https://cheatsheetseries.owasp.org/cheatsheets/SQL_Injection_Prevention_Cheat_Sheet.html).

### Dart cache, permissions and logout

The [grant-scope test](../dart/test/windows_test.dart) used two permission
sets on one store with the same endpoint and names. Ticket rotation kept
the matching scope. A denial cleared the restored window and its cursor.
The sibling and both windows of the other scope retained their own data.
A policy close covers all views including detached ones. [Client tests](../dart/test/client_test.dart)
checked pending writes, deletion failures, retries and restart. The
[file tests](../dart/test/cache_test.dart) checked scoped recovery and
damaged data. The live [Axum/Dart test](../dart/integration/parcels_test.dart)
covered restart, denial and logout.

**Deployment evidence still required.** A cached view can be displayed
before the server confirms access. Create a new scope for a different
tenant, principal, grant set or filter. Await `close(clearCache: true)`
and handle deletion errors before scope reuse. The [optional disk store](../dart/lib/src/cache.dart)
persists plaintext. Its checksums detect corruption. They provide neither
confidentiality nor proof of origin. Keep storage app-private, verify
backup and device protections and disable persistence where those
protections are insufficient. See [OWASP MASVS storage](https://mas.owasp.org/MASVS/controls/MASVS-STORAGE-1/).

## Verification record

| Local check | Result |
|---|---|
| Rust feature checks, formatting, Clippy with warnings denied | Passed |
| Rust all features and targets | 75 passed, 19 deferred to the isolated cluster |
| PostgreSQL 18.4 with TCP disabled, private Unix socket | All 19 deferred tests passed |
| Dart 3.14.0 analysis and tests | No analyzer issues, 51 tests passed |
| Loopback Axum to Dart | 1 passed |

The total is 146 distinct test executions across these suites. Focused
reruns are excluded. Follow the [verification workflow](../.github/workflows/postgres.yml)
with a disposable database named `deltasync_test`. Never direct these
tests at a shared database. The dependency comparison was a separate
point-in-time check outside the workflow.
