# VEDB

VEDB is an experimental SQL database written in Rust. It speaks the PostgreSQL
wire protocol, so you can use `psql` to try it. Run one server locally or
replicate writes across three servers with Raft.

**SQL support is limited.** VEDB starts with the `postgres` database. Tables can store
nullable integer, numeric, boolean, text and bytea columns. You can create tables,
insert rows and filter them in Read Committed transactions. Check the
[PostgreSQL 18 compatibility guide](docs/postgresql-18.md) before trying an
existing application.

## Quick start

Install stable Rust with Cargo and the PostgreSQL client (`psql`). On Apple
Silicon, put `protoc` 3.x on your `PATH` for the Raft build (tested with 3.21.12).

From the repository root, start a server on a trusted machine. The default
listener accepts local connections without a password or encryption.

```sh
cargo run --locked
```

In another terminal, connect to the server.

```sh
psql -X -h 127.0.0.1 -p 55432 -U postgres -d postgres
```

Paste these statements into `psql` on a fresh database.

```sql
CREATE TABLE numbers (answer integer);
INSERT INTO numbers VALUES (42);
SELECT answer FROM numbers;
```

The query returns one row with the value `42`. Quit with `\q` and stop the
server with Ctrl+C. Restart it from the same directory and run just the
`SELECT` again to see the saved row.

Set `VEDB_PORT` to change the port or `VEDB_DATA_DIR` to store data outside
`./vedb-data`. Give each server its own directory. VEDB replays the journal
at startup. Enable [journal recycling](docs/server.md#journal-recycling) to reclaim its committed prefix.

## Documentation

- [SQL and PostgreSQL clients](docs/postgresql-18.md) covers transactions, prepared statements and cancellation.
- [Server settings](docs/server.md) covers TLS, passwords, memory and disk limits.
- [Replication](docs/cluster.md) explains how to start three servers, read from replicas and handle failover.
- [Kubernetes](deploy/kubernetes/README.md) shows how to deploy three persistent voters.
- <a name="archive-inspection"></a>[Backups and recovery](docs/backups.md) explains how to archive writes to S3 and restore a cluster.
- <a name="timed-wal-cutover"></a><a name="rolling-format-activation"></a>[Upgrades](docs/upgrades.md) covers changing builds and activating optional log features.

## Contributing

Use the [ubiquitous language and UML diagram](docs/domain.md) when describing VEDB.
When domain terms, meanings or relationships change, update both the glossary
and diagram in the same change. Highlight each new term and its definition
under **New domain definitions** in the PR description, including drafts.

See [how a statement runs](docs/architecture.md) and the [design decisions](docs/adr/README.md) for architectural context.
Run `./scripts/check` before submitting changes. It needs rustfmt, Clippy,
OpenSSL, Python 3, pytest and `psql`. See the [testing guide](docs/testing.md) for
Python setup, individual checks and comparisons with PostgreSQL 18.
For parallel local builds, see [reuse Rust dependencies across worktrees](docs/worktree-cache.md).

Run `./scripts/backlog` with an authenticated GitHub CLI to list open blockers,
relationship warnings and suggested parallel batches. Use `--json` for automation.
Batches separate declared conflicts, shared interfaces and overlapping implementation paths.
Use `--areas file.json` to supply a map such as `{"87":["src/core"],"110":["src/core/bind.rs"]}`.
The default is `backlog-areas.json` in the common Git directory. Open PRs and
issues named by repeated `--active N` flags reserve their areas. The
[parallel-work skill](.agents/skills/parallel-work/SKILL.md) explains how to check
implementation overlap and landing order.
