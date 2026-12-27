# VEDB

On Apple Silicon, put `protoc` 3.x on PATH for the Raft build (tested with 3.21.12).
Run `cargo run` and connect from another terminal with stock PostgreSQL tools.

```sh
PGHOST=127.0.0.1 PGPORT=55432 psql -XAtc 'SELECT 1'
```

Set `VEDB_PORT` to change the server port. The server binds only to IPv4
loopback and accepts local connections without authentication or encryption.

Set `VEDB_DATA_DIR` to choose a data directory (default `./vedb-data`).
Use one server per directory. Startup replays the single voter's journal
before accepting queries. The journal grows without compaction.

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
The fixed tests also interrupt recovery itself. Network partitions and
multi-voter failover are outside this single-voter simulation.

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
