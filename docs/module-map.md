# Source map

## Follow a query

1. [main.rs](../src/main.rs) reads settings and opens the database.
   [listener.rs](../src/listener.rs) accepts connections.
   [startup.rs](../src/startup.rs) handles TLS, login and cancellation.
2. [session.rs](../src/session.rs) reads client messages and rolls back
   unfinished work. [sql.rs](../src/sql.rs) parses SQL.
3. [Core::decide](../src/core.rs) takes the applied database, session,
   SQL and next log index. It proposes a session, reply and optional log
   entry. Discarding the decision can leave a warmer cache but changes
   no logical data or session state.
4. [Node](../src/database.rs) appends and syncs the journal before telling
   Raft the write is durable. It applies committed entries before publishing
   the session and reply. Recovery uses the same `Core::apply_committed`
   path, one consecutive entry at a time.
5. [stream.rs](../src/stream.rs) runs blocking scan batches. Both simple
   and extended queries use [protocol.rs](../src/protocol.rs) to consume
   `ResultSet::pull_step` and send results.

The standalone server runs one database operation at a time. A cluster
voter handles one SQL decision at a time while processing Raft ticks and
messages. Sessions stream snapshots outside that turn, yielding every
128 messages and after pages with no visible rows.

## Where to make changes

Paths are relative to [src](../src/).

| Task | Files |
| --- | --- |
| Configure limits and authentication | `config.rs`, `auth.rs`, `cancel.rs` |
| Handle prepared statements and result batches | `extended.rs`, `extended/`, `sql/query.rs`, `sql/result.rs` |
| Parse locks and detect deadlocks | `sql/locking.rs`, `locks.rs`, `locks/graph.rs` |
| Track transactions and plan statements | `core/session.rs`, `core/bind.rs`, `core/plan.rs` |
| Read visible rows and cache pages | `core/scan.rs`, `core/buffer.rs` |
| Persist and replay changes | `journal.rs`, `voter.rs`, `core/redo.rs`, `core/checkpoint.rs` |
| Dispatch commands and transfer leadership | `offline.rs`, `transfer.rs` |
| Encode and validate archive records | `archive.rs` |
| Talk to S3 and retry uploads | `archive/client.rs`, `archive/upload.rs` |
| Replay WAL for backups and coverage checks | `archive/replay.rs`, `archive/base.rs`, `archive/coverage.rs` |
| Verify a restore and seed new voters | `archive/restore.rs` |

See the [testing guide](testing.md) for regression suites and the
[design decisions](adr/README.md) for the reasoning behind the implementation.
