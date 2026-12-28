# Where to make changes after #126

Paths below are relative to `src/`. The baseline is main at `4c209ab`.

| Previous owner | Responsibility | Current owner |
| --- | --- | --- |
| main.rs | Process settings, database opening and wiring | main.rs |
| main.rs | Offline commands and operator dispatch | offline.rs |
| main.rs | Listener admission, retries and limits | listener.rs |
| main.rs | TLS, cancellation requests and login negotiation | startup.rs |
| main.rs | Session admission, message loop and rollback | session.rs |
| main.rs | Simple queries and shared bounded response writes | stream.rs |
| core.rs | Session and transaction state | core/session.rs |
| core.rs | Statement binding and decisions | core/bind.rs and core/plan.rs |
| core.rs | Snapshot bounds, page access and visibility | core/scan.rs |
| sql.rs | Parameters and result batches | sql/query.rs and sql/result.rs |
| archive.rs | Upload cursor, retries and background worker | archive/upload.rs |
| archive.rs | Cut selection and redo traversal | archive/replay.rs |
| archive.rs | Restore validation and cluster seeding | archive/restore.rs |
| archive.rs | S3 credentials, AWS SDK requests and responses | archive/client.rs |

Keep archive record encoding and validation in `archive.rs`. The base and
coverage modules share replay. Keep blocking scan batches in `stream.rs`.
Both simple and extended responses use `protocol.rs` to consume the
`ResultSet::pull_step` contract.

## Regression tests

The baseline `cargo test --locked -- --list` contains 80 library, 21 binary
and 11 integration tests. Each stage retains the same 112 leaf names.
For exact filters, nine former binary-root tests now live under
`listener::` (3), `session::` (3), `stream::` (2) and `transfer::tests::` (1).
Six former `archive::` tests gained `upload::` (3), `replay::` (2) or
`client::` (1). Short filters such as `cancel_with_libpq` still work.

Use `tests/startup.rs` for process configuration, `tests/auth.rs` for
authenticated startup and `tests/cancel.py` for plain and TLS cancellation.
The three independent Python suites gained the `diff_` prefix.
See [Running checks](../README.md#running-checks) for registration.
