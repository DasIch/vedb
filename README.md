# VEDB

On Apple Silicon, put `protoc` 3.x on PATH for the Raft build (tested with 3.21.12).
Run `cargo run` and connect from another terminal with stock PostgreSQL tools.

```sh
PGHOST=127.0.0.1 PGPORT=55432 psql -d postgres -XAtc 'SELECT 1'
```

Both SQL listeners serve one database, `postgres`. If the startup packet
omits the database or supplies an empty name, VEDB uses the startup user
name. Other database names fail with SQLSTATE `3D000`. Existing journals
belong to `postgres`.

Set `VEDB_PORT` to change the server port. The server binds only to IPv4
loopback and accepts local connections without authentication or encryption.

Set `VEDB_DATA_DIR` to choose a data directory (default `./vedb-data`).
Use one server per directory. Startup replays the local voter's journal
before accepting queries. The journal grows without compaction.
Older VED1 directories require an [offline upgrade to VED2](docs/adr/024-format-upgrades.md#ved1-to-ved2-is-migration-required)
before startup. Stop all voters before converting any volume.

The simple query protocol accepts one statement per request. Outside a transaction, each write
autocommits after Raft persistence, commitment and local application.
For example, run these statements in an interactive psql session.

```sql
CREATE TABLE numbers (answer integer);
INSERT INTO numbers VALUES (42);
SELECT answer FROM numbers;
SELECT * FROM numbers;
```

Tables have one signed int4 column. Names are unquoted ASCII identifiers
starting with a letter, up to 63 bytes. Literal `SELECT` accepts nonnegative
int4 values. Use `BEGIN` (or `BEGIN ISOLATION LEVEL READ COMMITTED`),
`COMMIT` and `ROLLBACK` for transactions with inserts and reads. Each
statement sees its own prior inserts and other sessions' committed rows
as of statement start. Disconnecting rolls back open work. Create tables
outside transaction blocks. Aborted rows and transaction metadata are
retained until a future reclamation mechanism is implemented.

Run `cargo test --locked` for unit tests. With `psql` on PATH, run
`cargo build --locked && bash tests/psql.sh` for the acceptance test.
It starts a temporary server on an available port and deliberately issues
one unsupported query to check error recovery. It also kills the server
after an acknowledged insert and checks the column and row after restart.

For the two-session differential test, put PostgreSQL 18's `initdb` and
`pg_ctl` on PATH and install `psycopg[binary]` in a Python environment.
Run `cargo build --locked && python tests/visibility.py` as a non-root user.
It starts temporary PostgreSQL and VEDB servers, prints seeds 0 through
31 as they run, and shrinks mismatches by deleting commands. Replay an
individual seed with `python tests/visibility.py 7`.

## Three local voters

Run this example from the repository root on a trusted host. All SQL and
Raft ports are unauthenticated IPv4 loopback listeners.

```sh
cargo build --locked
for id in 1 2 3; do
  VEDB_CLUSTER_ID=71023 VEDB_BOOTSTRAP=1 VEDB_NODE_ID=$id VEDB_PEERS=56001,56002,56003 \
    VEDB_DATA_DIR="./voter-$id" VEDB_PORT=$((55000 + id)) \
    VEDB_REPLICA_PORT=$((57000 + id)) target/debug/vedb &
done
```

Choose a unique nonzero unsigned 64-bit `VEDB_CLUSTER_ID` for each cluster.
**Use `VEDB_BOOTSTRAP=1` only for the first launch of the three original
voters.** Remove it from restart commands and deployment configuration.
Leaving it enabled on an empty volume would recreate a voter that forgot
its votes. Never reuse a cluster ID for disaster recovery.

Restart with the same cluster ID, ordered peer ports, `VEDB_NODE_ID` (routing
slot 1 through 3) and persistent directory. The server validates these
against the durable `member` file and replays the journal. Earlier cluster
directories without a cluster ID are incompatible. Keep the identity and
journal together and never copy or roll back an individual voter.

If one volume is permanently lost, stop the old process and start its slot
with an empty directory and bootstrap disabled. It saves a fresh member ID
and requests admission. The surviving majority commits learner admission,
replicates the retained log and replaces the old ID through joint consensus.
Wait for replica SQL readiness or a successful primary query on the new
member before taking another voter down. Restart interrupted replacements
with their existing directory. Retired volumes must stay out of service.

Without a surviving majority, replacements report that they are waiting
for quorum and writes cannot proceed. Restore connectivity or restart
intact members first. Permanent loss of a majority requires operator-led
disaster recovery from verified backups in a separate cluster. A lone
journal may lack acknowledged transactions. Never enable bootstrap to
repair a partition or replace missing members.

`VEDB_RAFT_PORT` optionally overrides the local Raft bind port so a TCP
proxy can listen on the advertised port during fault tests.

After election, find the primary by probing the SQL ports with a read.

```sh
for port in 55001 55002 55003; do
  if psql -d postgres -XAt -h 127.0.0.1 -p "$port" -c 'SELECT 1'; then
    echo "Primary on $port"
    break
  fi
done
```

Only the primary serves statements on `VEDB_PORT`. Each statement first commits and
applies a fresh Raft no-op, so even reads require a majority and grow
the journal. Before serving its first statement a new leader also
replicates aborts for unfinished transactions. Unavailable members reject
new connections with SQLSTATE `57P03`. A fenced primary closes existing
sessions with SQLSTATE `08006` on their next query. Reconnect after
failover. If the connection breaks during COMMIT, check the outcome on
the new primary before deciding what to do. VEDB never replays SQL.

Set `VEDB_REPLICA_PORT` to enable a separate read-only listener in cluster
mode (57001–57003 above). Only followers admit new replica connections.
Each session stays on that member and remains read-only after promotion.
Writes fail with SQLSTATE `25006`. Each READ COMMITTED statement sees the
locally applied committed state, which may lag the primary. Reconnecting
to another follower can move the observed state backwards. Run
`SHOW vedb_applied_index` to see the local applied Raft index on either
listener.

For short fault tests, set `VEDB_TEST_PAUSE_APPLY_FILE` to a unique path
per voter. Creating that file pauses follower apply while Raft persists
entries and SQL continues serving reads. Deferred entries accumulate in
memory until file removal or promotion.

Run `cargo build --locked && python3 tests/election.py` with stock
`psql` on PATH. It checks lag and catch-up on one replica connection,
kills the elected leader, partitions its successor,
cuts a COMMIT reply and restarts the cluster. It also loses one or two
volumes, interrupts learner catch-up and joint consensus, and tries to
elect a leader with a retired disk. Run `cargo test --locked
database::cluster` for the deterministic schedules, including a crash
before either follower receives the commit notification.

## Core and shell

`Core::decide` takes an immutable view of the applied database, a session,
SQL text and the next log index. It returns a candidate session, reply and
optional redo proposal. Discarding a decision has no effect. Only
`Core::apply_committed` advances the database, one contiguous entry at a
time. The same transition runs during recovery.

`Node` in `src/database.rs` drives the voter and the journal. It waits for
append and sync before reporting a flush to Raft, then applies committed
entries before publishing the session and reply. The TCP shell streams
the messages produced by `src/protocol.rs`.

Each listener accepts up to 128 simultaneous sessions, including idle
connections. Further connections wait in the TCP backlog. Sessions wait
asynchronously for a turn to execute. The standalone server admits one
blocking database operation at a time. In cluster mode the voter handles
one SQL decision at a time while continuing to process ticks and peer
messages. The session streams the resulting snapshot outside that turn,
yielding every 128 messages and after pages with no visible rows.

### Reproducing tests

`cargo test --locked` includes the Hegel properties and deterministic
single-voter simulations. CI uses the GitHub Actions run ID as the Hegel
seed. For example, to replay a run with seed 42 or run the fixed cases:

```sh
HEGEL_SEED=42 HEGEL_TEST_CASES=1000 cargo test --locked
cargo test --locked database::simulation::crash_matrix
```

The core tests compare interleaved statements against a model of private
and committed rows. The simulator replaces file I/O with buffered and
durable byte arrays. It discards volatile state at a chosen step and runs
the production frame decoder, Raft replay and recovery against the surviving
bytes. Hegel shrinks the values, step, failure choice and torn-write offset.
The fixed tests also interrupt recovery itself. The three-voter tests reuse
the simulated disks with virtual ticks and a FIFO message queue.

The COMMIT replay test runs seeds 0 through 15 twice each. To replay one
schedule and print its ordered events and two inserted values, run

```sh
VEDB_COMMIT_SEED=42 cargo test --locked replay_commit -- --nocapture
```

The seed modulo four selects a crash after buffered append, durable
commit, local apply or reply delivery, respectively. The remaining bits
generate the row values. The client sees a disconnect in the first three
cases. Its history must show either both rows or neither across two
restarts. A separate check requires both rows exactly when the COMMIT
was flushed to the single voter's durable journal.
