# VEDB

Before migrating, check the [PostgreSQL 18 compatibility matrix](docs/postgresql-18.md).

On Apple Silicon, put `protoc` 3.x on PATH for the Raft build (tested with 3.21.12).
Run `cargo run` and connect from another terminal with stock PostgreSQL tools.

```sh
PGHOST=127.0.0.1 PGPORT=55432 psql -d postgres -XAtc 'SELECT 1'
```

Both SQL listeners serve one database, `postgres`. If the startup packet
omits the database or supplies an empty name, VEDB uses the startup user
name. Other database names fail with SQLSTATE `3D000`. Existing journals
belong to `postgres`.

Set `VEDB_PORT` to change the server port. The default development listener
accepts local connections without authentication or encryption. See
[SQL authentication](#sql-authentication) for TLS and SCRAM.

Set `VEDB_DATA_DIR` to choose a data directory (default `./vedb-data`).
Use one server per directory. Startup replays the local voter's journal
before accepting queries. The journal grows without compaction.
Older VED1 directories require an [offline upgrade to VED2](docs/adr/024-format-upgrades.md#ved1-to-ved2-is-migration-required)
before startup. Stop all voters before converting any volume.
For existing VED2 journals, check the peer generation. Follow [timed WAL
cutover](#timed-wal-cutover) for pre-VED4 peers or [rolling format
activation](#rolling-format-activation) for VED4 peers.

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
starting with a letter, up to 63 bytes. Scalar `SELECT` accepts int4 arithmetic
with unary signs, parentheses, `+`, `-`, `*`, `/` and `%`. It also accepts
single-quoted and dollar-quoted text. For example, `SELECT 2+3*4 AS "MixedCase"`
returns 14 and `SELECT $tag$a;b$tag$` returns one text value. Quoted aliases
preserve case. The server uses UTF8 and `standard_conforming_strings=on`.
Use `SHOW` to check those settings. Changing them is unsupported. Requests
are limited to 256 tokens and expressions to 32 parser levels.

Use `BEGIN` (or `BEGIN ISOLATION LEVEL READ COMMITTED`),
`COMMIT` and `ROLLBACK` for transactions with inserts and reads. Each
statement sees its own prior inserts and other sessions' committed rows
as of statement start. Disconnecting rolls back open work. Create tables
outside transaction blocks. Aborted rows and transaction metadata are
retained until a future reclamation mechanism is implemented.

The extended query protocol supports prepared reads, inserts and transaction
commands. Bind one non-NULL int4 as decimal text or four big-endian bytes.
Use `SELECT $1::int4`, `SELECT $1` with parameter OID 23, or
`INSERT INTO numbers VALUES ($1)`. Parse takes one statement. Use the
simple query protocol for DDL until transactional DDL is available.
Row descriptions report column names, types and formats. Relation and
attribute IDs remain zero until catalog identity is available.

Prepared statements belong to the connection. A SELECT portal keeps its
Bind snapshot across fetches. Within an explicit transaction, a portal can
survive Sync until Close, error or transaction end. Outside a transaction,
Sync commits pending inserts and drops portals. After an extended protocol
error, the server skips messages through Sync and rolls back implicit work.
Use ROLLBACK to recover a failed explicit transaction.

## Table locks

Use either query protocol to lock one existing table per statement in an
explicit transaction. All eight PostgreSQL table lock modes are supported.
Omitting the mode requests ACCESS EXCLUSIVE. Add NOWAIT to return
`55P03` immediately on conflict.

```sql
BEGIN;
SET LOCAL lock_timeout = '500ms';
LOCK TABLE numbers IN SHARE MODE;
SELECT * FROM numbers;
COMMIT;
```

Scans request ACCESS SHARE and inserts request ROW EXCLUSIVE. In the example
other sessions can read while their inserts wait. Locks last until transaction
end, failure or disconnect. A session can hold locks on up to 128 distinct
tables. During a wait, the server buffers up to 4 KiB of subsequent frontend
messages to detect disconnects. Exceeding that limit cancels the wait with
`53300`. Lock waits consume no database execution slot.

`SHOW lock_timeout` reports the current setting. Zero disables the timeout
and is the default. Use `SET lock_timeout = 100` for milliseconds or quote a
whole number with a unit (`ms`, `s`, `min`, `h`, `d`). SET LOCAL expires at
transaction end. RESET restores zero. A timeout reports `55P03`, cancellation
reports `57014`, and a cycle aborts one transaction with `40P01`. Use ROLLBACK
before retrying a failed transaction.

From another session on the same listener and database, replace 123 with the
waiting libpq connection's backend PID in `SELECT vedb_blocking_pids(123)`.
The result is a comma-separated text list of backend PIDs holding or queued
ahead for conflicting locks, or empty text if unblocked. Locks are local to
the listener and primary admission epoch. Replica sessions can explicitly
request only ACCESS SHARE or ROW SHARE. After failover, reconnect and restart
the transaction. For the PostgreSQL 18 comparison, run `python tests/diff_locks.py`
with the prerequisites below.

## Running checks

Run `./scripts/check` for formatting, Clippy, the parallel Rust suite and
the psql and election tests. Install rustfmt, Clippy, OpenSSL, Python 3 and
psql first. Use `./scripts/check quality` or `./scripts/check test` to repeat
one CI job. Set `HEGEL_SEED` to replay a CI run ID.

Run `./scripts/check all` to include `./scripts/check visibility` and
[`./scripts/check coverage`](#coverage). For visibility, activate a Python
environment with `psycopg[binary]` and put PostgreSQL 18 tools on PATH.
Each run writes fresh client and simulation histories in a new
`target/histories.*` directory.

After building, run `./scripts/check differential` for the independent suites.
CI runs the same suites through `./scripts/check visibility` after comparing
histories. Name each standalone suite `tests/diff_<name>.py` and keep helper
modules outside that prefix. Each suite runs in a separate Python process.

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
individual seed with `python tests/visibility.py 7`. In the same environment,
run `python tests/diff_expressions.py` for arithmetic, text, syntax diagnostics,
lexical settings and extension rejection. Append a seed to replay a case.
Also run `python tests/diff_extended.py` to compare libpq bindings, portal fetches and
pipeline recovery with PostgreSQL 18.

### Checking client histories

Run from a clean checkout after the build above. Use fresh output paths
for each campaign as the writers append one JSON object per schedule.

```sh
VEDB_CLIENT_HISTORY=target/client.jsonl python tests/visibility.py
VEDB_BUILD=$(git rev-parse HEAD) VEDB_SIM_HISTORY=target/sim.jsonl \
  HEGEL_SEED=42 HEGEL_TEST_CASES=1000 cargo test --locked --lib simulation::commit -- --test-threads=1
python tests/test_history.py
python tests/history.py target/client.jsonl target/sim.jsonl
```

Each history identifies the target, VEDB checkout, seed and isolation.
Events use logical invocation and completion ticks, session numbers,
normalized SQL on one initially empty table, integer rows, SQLSTATE
(null on success or disconnect) and an ambiguous COMMIT flag. Statements
run one at a time even when transaction lifetimes overlap. The independent
checker keeps every possible committed multiset until observations exclude
it. PostgreSQL supplies the error and protocol oracle.

CI uploads both traces. The client suite exhausts all 20 merges of two
BEGIN, INSERT, COMMIT sequences with a peer read after every step, then
also checks random schedules. It deletes commands to shrink a mismatch.
Replay a numbered seed as above or rerun the suite for the fixed reverse
commit and small cases. Replay simulator seed 7 with
`VEDB_COMMIT_SEED=7 cargo test --locked --lib replay_commit`. The low
two bits select a crash after append, flush, apply or reply delivery.
The simulator runs 16 fixed schedules plus Hegel cases (2,000 random
cases nightly). These bounds exclude overlapping calls, follower reads
and stronger isolation levels.

## SQL authentication

Development mode accepts unauthenticated connections on loopback only.
For authenticated SQL configure all three settings on every voter before
admitting clients. Both listeners require TLS and SCRAM in this mode.

| Setting | Contents |
| --- | --- |
| `VEDB_SQL_CERT` | Path to this server's PEM certificate chain, leaf first |
| `VEDB_SQL_KEY` | Path to its matching PEM private key |
| `VEDB_SQL_ROLES` | Path to the cluster's durable, shared SQL login registry |

Set `VEDB_SQL_HOST` to the desired bind IP for both SQL ports. It defaults
to `127.0.0.1`. The certificate must cover the host name or IP used by
clients. Use `sslmode=verify-full` with the issuing CA in `sslrootcert`
and `channel_binding=require` for SCRAM-SHA-256-PLUS. Ordinary SCRAM-SHA-256
is available inside TLS for clients without channel binding. VEDB accepts
the PostgreSQL SSLRequest handshake. Negotiation times out after 30 seconds.

Use a separate, administrator-controlled registry for each cluster. Its first
line is `VEDB-SQL-1` followed by one space and the decimal `VEDB_CLUSTER_ID`
(0 for standalone). Subsequent lines contain a stable nonzero u64 role ID,
a case-sensitive UTF-8 login name of at most 63 bytes without whitespace,
and a PostgreSQL SCRAM verifier, separated by whitespace. For example, the
following template uses placeholders for the base64 fields.

```text
VEDB-SQL-1 42
7 app SCRAM-SHA-256$4096:<salt>$<stored-key>:<server-key>
```

Provision a dedicated SQL password with libpq's `PQencryptPasswordConn`
using `scram-sha-256`. Supply the returned verifier without alteration.
Use 4096 to 1000000 iterations and a 16 to 64 byte salt. IDs and names
must be unique. Never reassign an ID. The registry must contain at least
one login and fit in 64 KiB. Protect the file and TLS key as secrets.
Do not reuse SQL credentials for peer, replication or archive access.
SQL listeners reject replication startup requests. All logins still have
the same SQL privileges. Object authorization remains unimplemented.

Mount the same durable registry read-only on all voters with consistent
reads of atomic replacements. Local copies or eventually consistent
mounts can allow stale passwords after rotation or election. Write and
sync a replacement file on the same filesystem, rename it over the
registry and sync its parent directory. Keep role IDs unchanged when
rotating passwords. New connections read the registry during authentication
and recheck the selected verifier before success. Missing, malformed and
wrong-cluster files prevent new logins. Existing sessions continue until
disconnected. Restart each server to rotate its TLS certificate and key.

The registry is external to Raft, WAL and backups. Back it up separately.
Provision it before starting a replacement or restored voter, including
the new cluster ID after restore. A local `sql-auth-required` marker
prevents an authenticated data directory reopening in development mode
if configuration is lost. Older binaries ignore this marker. Fence client
access before a downgrade. Never mix authenticated and development
voters in the same deployment.

Run `cargo test --locked --test auth` with OpenSSL and PostgreSQL 18's
`psql` on PATH for the three-voter rotation and failover test.

## Cancelling a statement

Use libpq cancellation on the current connection. Both listeners accept
protocol 3.0 CancelRequest packets. When TLS is configured, use a client
that supports encrypted cancellation, such as libpq 18's PQcancelBlocking.
The listener ignores plaintext cancellations in this mode.
Each connection gets a random backend
ID and secret. Wait for the cancellation request to finish and drain the
original query before sending another one. The key identifies a session,
so a late request arriving during a new statement can cancel that statement.
Idle requests have no effect and disconnect retires the key.

A cancelled statement reports `57014`. In an explicit transaction, issue
ROLLBACK before resuming. Cancellation interrupts admission waits, pending
read barriers and scans between complete protocol messages. Keep reading
the socket so a blocked row can finish. A write already dispatched for
persistence runs to completion or fencing and may succeed.

After building with the visibility prerequisites above, run
`VEDB_CANCEL_PYTHON=$(which python) cargo test --locked --bin vedb cancel`
for a slow-consumer comparison against PostgreSQL 18. The test uses a small
socket buffer and checks rollback and reuse after the error.

## Admission limits

Each listener admits 128 sessions, plus one extra startup task for
cancellation. Startup negotiation times out after 30 seconds. When full,
new logins receive `53300` after negotiation.

Set these per process before starting VEDB. Use a whole number of bytes
or append a case-sensitive unit. Binary units are `KiB`, `MiB`, `GiB` and
`TiB`. Decimal units are `kB`, `MB`, `GB` and `TB`. For example,
`VEDB_FOREGROUND_BYTES=64MiB` is equivalent to `67108864` or `67108864B`.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `VEDB_FOREGROUND_BYTES` | `64MiB` | SQL requests across both listeners, including queued work and streaming results |
| `VEDB_ENGINE_BYTES` | `512MiB` | Growth watermark for the in-memory log and heap |
| `VEDB_HEAP_BYTES` | `8MiB` | Shared live heap cache per voter |
| `VEDB_DIRTY_BYTES` | Half the heap cache, rounded down to at least one page | Maximum dirty frames before synchronous writeback |
| `VEDB_WAL_BYTES` | `1GiB` | Retained journal watermark, including prior segments |
| `VEDB_DISK_RESERVE_BYTES` | `64MiB` | Filesystem space withheld from ordinary writes |

Each query holds 32 KiB plus three times its body length through response
production. Prepared statements additionally reserve 2 KiB plus twice the
Parse body size, portals reserve 2 KiB plus twice their name length.
A bound portal retains its statement credit even after statement Close.
If the request pool is full the server sends fatal SQLSTATE `53300`
and closes the connection before buffering the body. Retry with backoff.
Allow extra memory above both memory settings for connections, runtime,
kernel, recovery and Raft. Engine admission estimates four times projected
journal bytes plus 512 bytes per log entry and reserves the configured
heap cache. Disk admission also allows for the dirty budget and one new
page. This heuristic does not cap RSS or prevent replay of a journal
larger than the configured watermark.

SQLSTATE `53100` stops growth before a page proposal. Roll back an affected
transaction. Clustered primary reads also append barriers and can stop.
Each open writer reserves 8 KiB for one outcome and Raft framing. Replay
rebuilds the open writer set. Cleanup resolves one writer at a time.
Elections and cleanup may exceed the watermarks. They still require
successful persistence and quorum. External disk consumption or a sync
failure can prevent rollback or restart.

Raft has separate queue budgets of 1 MiB inbound and 128 KiB per outbound
peer, with slots reserved for small control messages. A voter logs when
it stops accepting data because of resource pressure or a backlog exceeding
1,024 unapplied entries. Raft retries while heartbeats continue. Two
healthy voters can proceed. Without a writable quorum requests may wait.
Free space or add storage to resume, or raise the relevant watermark and
restart after checking available resources. Never delete journal segments.

### Shared heap cache

Use positive multiples of 4096 bytes for both heap settings. The dirty
budget must fit in the heap cache. All SQL sessions share one pool.
Multi-page scans recycle cold frames first. A pin protects an image while
the server inspects it and is released before waiting on a client.

Each voter keeps a private buffered `heap.v1` file in the data directory.
Protect it like the journal. Embedded callers must release streaming
results before reopening that directory. Startup replays the verified
seed and committed journal. It reuses exact page matches and rewrites
missing, stale or torn pages locally before serving. Keep all journal
segments and any seed, even after a successful heap sync.

Only committed Raft entries can dirty pages, including provisional
inserts. Follower restart preserves open writers. A new primary replicates
aborts for unresolved writers before serving SQL. Reloads check the page
LSN and CRC32 against the committed image. A failed write leaves its dirty
frame resident. I/O errors during apply stop the voter and require restart.
A failed scan never completes successfully with truncated results. The
cache bounds resident heap images only. The log, catalog, page directory,
slot ownership, kernel file cache and offline archive replay consume
additional memory.

`SHOW vedb_heap` reports local page counts, current and peak resident
and dirty frames, current pins, evictions, reads and writes since startup.
`reused` counts exact matches during recovery. `syncs` counts successful
heap syncs, grouped at seed restore, end of recovery and each apply batch
that brings pending page images to at least 256. `first_images` counts the
first committed image of each page per group, even across evictions.
[Recovery details](docs/adr/013-recovery-and-torn-writes.md#local-heap-repair)
describe the file format and restart boundary.
After building, run `python3 tests/diff_heap.py` with the visibility test
dependencies. It compares all acknowledged inserts across a process kill
with a two-frame cache and prints dirty debt and hot-read p99 during scans.

## Kubernetes

See the [three-voter deployment](deploy/kubernetes/README.md) for a
StatefulSet with stable peer addresses and separate primary and replica
Services. A TLS-enabled peer may use `VEDB_RAFT_HOST` to bind a local IP
while retaining its advertised Service address on disk.

## Raft peers on separate hosts

Use three ordered `ID@IP:PORT` endpoints to require mutual TLS. The ports
may repeat on different hosts. Use a dedicated peer CA and a distinct PEM
certificate and private key per member. For example, on the first host in
a new cluster, set the following variables before starting the server.

```sh
export VEDB_CLUSTER_ID=71023 VEDB_NODE_ID=1 VEDB_BOOTSTRAP=1
export VEDB_PEERS=1@192.0.2.1:5600,2@192.0.2.2:5600,3@192.0.2.3:5600
export VEDB_PEER_CA=/run/vedb/peer-ca.pem
export VEDB_PEER_CERT=/run/vedb/peer-chain.pem
export VEDB_PEER_KEY=/run/vedb/peer-key.pem
```

Substitute reachable IPv4 or bracketed IPv6 addresses. Set the other hosts'
`VEDB_NODE_ID` to 2 and 3. Issue the leaf for both TLS client and server
use, with the single DNS subject alternative name
`peer.<full-member-ID>.cluster-<cluster-ID>.vedb`. For the example it is
`peer.1.cluster-71023.vedb`. Protect the key file and limit network access
to the peer hosts. The peer CA must be separate from SQL credentials.

Remove `VEDB_BOOTSTRAP` after the initial launch. The journal binds the
local ID, cluster, transport and endpoint addresses to the volume. The
VED4 or VED5 peer frame runs inside TLS. A plaintext voter cannot join a TLS
cluster. Use `archive-restore` with the endpoint list as its final argument
for a new TLS cluster from a retained backup. Issue certificates for its
new cluster ID before startup. Keep the old quorum fenced during cutover.
Old binaries cannot open the TLS member file or interoperate on this
transport. Rolling back to the original volumes loses later writes.

To rotate keys, replace the local PEM files, restart one voter and wait for
quorum and catch-up before rotating the next. For CA rotation, first roll
out a trust bundle containing both roots, then roll out new leaves, then
remove the old root in a final pass. Credentials load on process startup.

When replacing a permanently lost volume in a cluster with complete WAL,
choose an unused full member ID above 3 congruent to the original slot
modulo 3. For example, replace `2@` with `5@` while retaining slot 2 and
its address. Issue a certificate for 5 and restart surviving voters with
the updated list. The replacement starts with bootstrap disabled and
`VEDB_NODE_ID=2`. Plan for a write outage during survivor restarts. The
surviving majority must admit and promote the learner through Raft.
Reusing a retired identity cannot restore its vote.

Run `cargo test --locked --test peer_tls` with Python 3, OpenSSL and psql
to exercise three voter processes, key rotation and retired volume fencing.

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

For clusters bootstrapped from an empty database, if one volume is
permanently lost, stop the old process and start its slot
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

### Planned leadership transfer

Enable `VEDB_TRANSFER=1` on each voter that may initiate a transfer. The
default is off. This adds a private Unix socket at `admin/transfer` in
the data directory. Keep that directory private and choose a short path
that fits the platform's Unix socket limit. Run the command locally as
the server user, passing the **current leader's directory** and the full
member ID from the first field of the **target's** `member` file.

```sh
target/debug/vedb transfer-leadership /data/voter1 2
```

The example targets bootstrap member 2. A replacement has a new ID.
The leader rejects transfers to itself, nonvoters and transfers during
membership changes. The request queues behind the active SQL statement,
fences existing primary connections and pauses new primary work,
replacement proposals and idle time fences. A fresh quorum barrier must
apply locally and the target must acknowledge the entire log before Raft
asks it to campaign. Replica sessions retain read-only semantics.
Reconnect primary clients even on timeout. An unfinished transaction is
aborted through consensus before new primary SQL proceeds.

Success means the former leader observed the target as leader in a newer
term. The drain expires after 30 Raft ticks (normally 1.5 seconds). The
operator request has a four-second server budget and a five-second client
timeout. On failure, a delayed election may still occur. Probe the primary
with `SELECT 1` before rerouting clients or retrying. Every new primary
statement still requires a committed barrier. Check ambiguous COMMIT
outcomes before retrying writes.

Run `cargo test --locked --lib transfer` for deterministic schedules and
`cargo build --locked && python3 tests/election.py` for loopback transfer
under write load, including an interrupted campaign.

## Core and shell

`Core::decide` takes an immutable view of the applied database, a session,
SQL text and the next log index. It returns a candidate session, reply and
optional redo proposal. A decision can warm the cache, but discarding it
leaves logical data and session state unchanged. Only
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

## Observe replication and recovery

VEDB sends OTLP/HTTP JSON to a local collector by default. Configure
`OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` or another HTTP
loopback IP and port. The exporter appends `/v1/metrics` and `/v1/traces`.
Use a local sidecar for authenticated remote forwarding. An invalid endpoint
disables export with a diagnostic. Set `OTEL_SDK_DISABLED=true` to opt out.

Compare `vedb.raft.committed` with `vedb.raft.applied` to diagnose delayed
replay. A lower `vedb.archive.verified` indicates archive lag. Check
`vedb.archive.known` and observation timestamps first. Export overload or
a disconnected collector increments `vedb.telemetry.dropped` and reports
the first loss and subsequent doublings to stderr. See the [v1 metrics
and spans](docs/adr/023-observability.md#vedb-telemetry-vocabulary-v1).

## Verify an archive offline

Archiving is opt-in. By default the AWS SDK resolves the S3 endpoint,
region, credentials and retry policy. For local development, explicitly set
`VEDB_TEST_EMULATOR_PORT` to select the loopback [AWS Emulator](https://github.com/aws/aws-emulator)
with dummy signing credentials. Set `AWS_CA_BUNDLE` to the emulator's
`ca.pem` and create an empty bucket before starting the server. For example,
use these settings for a standalone server and for the offline commands.

```sh
export VEDB_TEST_EMULATOR_PORT=9297
export VEDB_ARCHIVE_BUCKET=vedb-example
export VEDB_ARCHIVE_CLUSTER=17
export VEDB_ARCHIVE_HISTORY=9
```

Clustered servers use their existing `VEDB_CLUSTER_ID` as the archive cluster.
Use that value for `VEDB_ARCHIVE_CLUSTER` when inspecting their objects.
Choose stable, nonzero numeric IDs and a fresh history for each independent
bootstrap. All voters on a history must agree on the bucket and IDs.

Each worker reads the Raft committed prefix asynchronously. SQL acknowledgments
can precede upload. Each `<cluster>/<history>/<index>.wal` contains the ASCII
magic VEA1, those three little-endian u64 values, one protobuf Raft entry and
a little-endian CRC32 of all preceding bytes. Voters use conditional creation
and compare the full readback. After a failed upload the worker can verify
up to 15 later entries while retrying the gap. Only a contiguous verified
prefix advances the archive position. Conflicting bytes block the frontier
and produce a diagnostic on stderr.

By default, restart retries from index one or publishes the local restore
seed and retries from its successor. Before expiring a prefix, verify a
retained backup and set `VEDB_ARCHIVE_BASE` to its nonzero Raft position
on each voter. Restart the uploaders with this setting. The archive worker
compares the verified base against the same position in local committed
history, then resumes conditional creation and readback after the base.
It retries failed checks asynchronously while SQL continues. A lagging
voter must catch up before it can verify that base. Budget memory for a
second replay heap during startup and set `VEDB_RESTORE_BYTES` high enough
for the checkpoint. Reset the setting when switching to another history.

Uploads never release local WAL space. If the retained journal reaches
the admission watermark, increase `VEDB_WAL_BYTES` with sufficient disk
and memory headroom and restart to resume writes.
Keep a VEA1 reader that understands timed redo and all WAL after the
retained base, or the full prefix for replay from bootstrap.

### Configure S3 credentials

For AWS, keep the bucket, cluster and history settings above and unset
`VEDB_TEST_EMULATOR_PORT`. Configure a region using an AWS profile or
`AWS_REGION`. The SDK can retry transient failures within the archive's
10-second transfer deadline. All resolved S3 endpoints must use HTTPS.
Use a positive integer for `AWS_MAX_ATTEMPTS` if overriding retries. Invalid
values can cause the SDK configuration task to panic and the transfer to fail.

For a custom path-style S3 service, `VEDB_ARCHIVE_ENDPOINT` overrides endpoint
discovery and the emulator port. Use an HTTPS origin with a DNS name or IPv4
address and optional port. `VEDB_ARCHIVE_REGION` overrides the signing region.
Set `AWS_CA_BUNDLE` for a private CA or unset it for the system trust store.

The AWS SDK for Rust resolves credentials through its default provider chain
and manages their refresh. Give each process a separate IAM principal using
its workload role, AWS environment variables or a shared profile selected by
`AWS_PROFILE`. Before upgrading, migrate each `VEDB_ARCHIVE_*_NETRC` setting
to an SDK credential source. The server and offline tools ignore those legacy
settings.

| Process | Object permissions |
| --- | --- |
| Voter | Read and conditionally create WAL, read the configured retained base |
| Offline backup | Read history, conditionally create bases and manifests |
| Inspection and restore | Read history and list the dedicated bucket to distinguish absent keys |

Adapt the [IAM identity policy examples](tests/fixtures/archive-policies.json)
to the dedicated bucket and history. Apply one policy per role without
additional grants. The examples require [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html)
and grant no deletes. The upload example allows readback of retained base
2 and its manifest. Replace both keys with the exact `VEDB_ARCHIVE_BASE`
position, or remove those grants when no retained base is selected.
For restored voters publishing a seed, also allow read and conditional
create of the two exact seed keys, `<cluster>/<history>/<seed>.base` and
`<cluster>/<history>/<seed>.manifest`. They republish that seed on restart.

### Timed WAL cutover

This upgrade requires a coordinated offline cutover under [ADR 024](docs/adr/024-format-upgrades.md).
The journal still uses VED2 frames. Peer traffic now uses VED4 so older
voters cannot vote or replicate with upgraded voters.

1. Quiesce writes, verify a restorable backup and contiguous archive through
   the final commit, and record its cluster, history and position. Stop all
   voters and disable automatic restarts. Preserve the old tools and volumes.
2. Upgrade all voters and recovery tools together. Start on copies of the
   stopped volumes with clients fenced. The new reader accepts existing WAL
   plus VEC1 and VEC2 checkpoints without conversion. If interrupted before
   activation, stop every voter and retry from the preserved volumes.
3. Reopen writes only after checking quorum and reads. The first fence WAL
   append or VEC3 checkpoint ends safe downgrade to VED3 peers. A server
   with archiving enabled can append a fence even without SQL traffic.
   Older VED2 peers also cannot read timed commits or VEC2 checkpoints.
   After activation, recover with upgraded tools.
   Returning to the preserved cut loses subsequent writes.
4. Keep the same archive history. Position recovery spans the transition.
   After the first timed commit, create and verify a base at a fresh position
   for UTC recovery. Record that position and retain the earlier base for
   pre-cutover targets.

### Rolling format activation

Use this procedure for a three-voter VED4 deployment. Standalone servers
keep their existing write format. The [reader matrix and encoding](docs/adr/024-format-upgrades.md#rolling-format-epoch-2)
describe the compatibility boundary.

1. With `VEDB_ACTIVATE_FORMAT_2_READER` unset, replace one binary at a time.
   Keep the same membership, data directories, endpoints and transport.
   Check catch-up and transfer leadership before restarting the primary.
   Voters keep writing the previous format. You can still roll back.
2. Upgrade the archive, backup and restore tools. Preserve the executable
   for the full retention window, verify a restore from a retained base
   and record the history, base and SQL commit positions. On each host
   stage a read-only executable copy matching its voter build.
3. To authorize the irreversible switch, restart one voter at a time with
   `VEDB_ACTIVATE_FORMAT_2_READER=/path/to/retained/vedb`. Each voter compares
   the file byte for byte with its own executable at startup. A missing
   or different reader fails startup. Keep the path immutable throughout
   the rollout. This check covers the local copy. Operators must retain and
   deploy that build wherever recovery runs.
4. Let all voters catch up. Run `SELECT 1` on the primary to supply a fresh
   barrier if needed and check each log for `applied format epoch 2 at index`.
   If activation waits, check all three opt-ins, available journal capacity,
   replication progress and pending membership changes. Quiesce traffic
   briefly if the slowest voter cannot acknowledge the current prefix.
5. Keep the same archive history and verify a restore from the old base
   through a new SQL commit. After all voters report activation, remove
   the setting on future restarts. Replay or a restored seed retains
   the decision.

Treat enabling the final voter as the end of safe rollback. An activation
append can already prevent an old binary from opening its volume, even
before commit. If interrupted, restart with compatible binaries and let
Raft resolve the prefix. Never truncate the journal to downgrade.

### Archive inspection

Run these commands without a voter directory. Substitute the desired verified
position and a SELECT against the recovered catalog.

```sh
vedb archive-position
vedb archive-replay 4 'SELECT answer FROM numbers'
```

Both commands use production redo. `archive-position [BASE]` verifies the
specified base or defaults to `VEDB_ARCHIVE_BASE`. Without either it checks
WAL from bootstrap. It stops at the first missing segment, even when later
objects exist. Targeted replay requires an explicit base to skip the prefix
and fails on any gap through the target. Both reject corruption or
mismatched coordinates. The output includes the number of open writers. Their changes
remain invisible until the SQL commit record. Replay opens no listener and
writes no restored files.

The position report describes one offline observation, independent of Raft
commit and local apply. For example, `vedb archive-position 3` verifies
backup 3 before reading any suffix.

- `position` is the contiguous verified Raft position within `cluster` and
  `history`. It can include barriers and open transactions.
- `base` is the retained backup position. `restorable_commit` is the latest
  verified SQL commit after that base usable with `archive-restore`.
- `utc_from_us` and `utc_through_us` delimit the inclusive UTC restore
  interval in Unix microseconds. A later commit closes the preceding
  microsecond. A time fence closes its own label.
- `observed_us` is the inspection clock. `base_age_us` measures elapsed
  microseconds since the base's latest engine time label, independent of
  object upload time. A backwards clock can make age unknown.

Unavailable values print as `unknown`. Without a selected base there is no
verified restore target. A tied commit alone cannot establish UTC coverage.
A missing or invalid selected base or corrupt segment fails the command
without publishing a position.

### Independent full backups

Use the same archive settings on an offline host. For example, freeze after
entry 3 with an 8 MiB staging budget, then inspect entries 3 and 5.

```sh
vedb archive-backup 3 8388608
vedb archive-replay 3 3 'SELECT answer FROM numbers'
vedb archive-replay 3 5 'SELECT answer FROM numbers'
```

The two-argument form verifies WAL from bootstrap through the requested
entry. To start from a retained base, supply its position first. For example,
after building base 3, publish a full backup at 5 using only base 3 and
segments 4 and 5.

```sh
vedb archive-backup 3 5 8388608
vedb archive-replay 5 5 'SELECT answer FROM numbers'
```

For a restored history, use the new cluster and history settings and the
published seed position as the first argument. The offline builder joins no
cluster and reads no voter files. Keep the source base and WAL until the new
base has passed verification and retention allows removal.

The byte budget now includes replay and transfer staging. Increase previous
image-only budgets before upgrading. The builder charges 128 KiB for scratch
and small responses, 36 bytes per encoded checkpoint byte for decoded state
and image copies, and 256 bytes per WAL byte for transfer and protobuf
decoding. Replay allows for one entry's maximum checkpoint growth before
fetching each segment. Only one segment is in flight. Success reports
`peak_staging_bytes`, the high-water mark of these conservative charges.
Allow extra process memory for runtime, allocator, stacks and AWS SDK overhead.
An exhausted budget fails the build. Retry with a larger budget.

VEC2 stores the last commit time, current pages, slot owners and transaction
outcomes. VEC3 uses the same layout with a fence time in place of the
commit time. VEC4 wraps either layout to retain format epoch 2.
Page headers rebuild the catalog. The builder conditionally creates
`3.base`, verifies it by readback, then publishes `3.manifest` (VEM1) and
reloads the backup.
Retry the same command after interruption. Conflicting objects are never
overwritten.

With two positions, replay requires the exact base named first. It verifies
the manifest checksum, identity, position, image length and checksum before
loading the checkpoint, then reads only WAL after the base through the second
position. Missing or corrupt objects fail recovery. Open writers remain open.
Neither command deletes history or promotes a restored server.

### Restore three voters at a SQL commit

With archival enabled, issue `SHOW vedb_last_commit` on the **same
connection** after an acknowledged autocommit write or explicit COMMIT.
For example, `cluster=17 history=9 position=10` identifies that write's
inclusive restore target in that archive. Record all three numbers before
returning the connection to a pool. Verify the archive has reached the
position separately. Upload is asynchronous.

Successful reads, other writers and idle fences leave the position intact.
A fresh connection, disabled archival, BEGIN, rollback, a statement error
or a read-only COMMIT leaves no position (`none` outside a failed block).
A lost reply leaves the transaction outcome uncertain. Reconnecting or
subtracting a barrier from the applied index cannot recover its identity.

Keep the source bucket, cluster and history settings above. Choose a verified
base **before** the desired commit. The target is the inclusive Raft index of
an autocommit write or a transaction's COMMIT record. A barrier, provisional
insert or rollback is invalid. The offline command verifies the base and every
subsequent segment through the target before creating any voter files. A gap
or unreachable target fails without opening SQL. Open writers are aborted
in the recovered checkpoint.

For example, given base 4 and good commit 10, choose three free Raft ports
and an empty or absent destination directory.

```sh
vedb archive-restore 4 10 recovered 6201,6202,6203
```

To include every commit through a UTC instant, replace the position with
`utc-us:` followed by microseconds since the Unix epoch. For example, to
include all commits tied at 2023-11-14 22:13:20 UTC, run

```sh
vedb archive-restore 4 utc-us:1700000000000000 recovered 6201,6202,6203
```

Choose a base whose latest commit or fence time is at or before the target.
Older VEC1 bases still support position restores. Each leader records the
greater of its clock reading and the applied timestamp floor in WAL.
These labels can repeat across elections and can differ from wall time.
Use a commit position to separate ties.

Time restore verifies contiguous WAL until a SQL commit strictly after
the target or a time fence at or after it. Replay excludes later records.
A commit stamped T proves coverage through T minus one microsecond.
A fence at T closes T inclusively. Every subsequent commit must be at
least one microsecond later, even after a leadership change.

With archiving enabled, set `VEDB_ARCHIVE_FRESHNESS_MS` to the desired
coverage lag in milliseconds (default 60000, minimum 1000). The leader
samples UTC every third of this interval. At the next check it proposes
a fence through the current time if the previous sample still needs
coverage. Each fence occupies one WAL entry and one archive object.
Every archiving voter attempts a conditional PUT and verifies the object.
Loss of quorum, low WAL headroom or stalled uploads can delay coverage
beyond the budget. Restore reports the last proven limit and refuses
an unverified target.

Record the printed `cluster` and `history` values. Each run generates a fresh
pair. After success, set `VEDB_CLUSTER_ID` and `VEDB_ARCHIVE_HISTORY` to those
values and start all three members with the same peer list. For example,
after exporting the two IDs, run this in a fresh shell with the bucket and CA
configured.

```sh
export VEDB_PEERS=6201,6202,6203 VEDB_BOOTSTRAP=0
export VEDB_ARCHIVE_CLUSTER="$VEDB_CLUSTER_ID"
for i in 1 2 3; do
  VEDB_NODE_ID=$i VEDB_DATA_DIR=recovered/$i VEDB_PORT=$((5500+i)) vedb &
done
wait
```

`VEDB_RESTORE_BYTES` defaults to 64 MiB. It limits each serialized input base
and output checkpoint during restore and the local seed on startup. Allow
additional memory for the replay heap, archive readback and transfer buffers.

Restored clusters cannot admit an empty replacement learner because the WAL
starts after the seed. If a volume is lost, the surviving majority can still
serve SQL. Verify archive coverage and restore a fresh cluster from the new
history to regain three voters.

Keep each member's `seed` file alongside its journal across restarts. If the
offline command was interrupted, retry into another empty directory. With
archiving enabled the new voters publish the recovered checkpoint as their
first base and start WAL at the next index. Use the two-position form of
`archive-replay` with that base on the new history. Commands that scan from
index one assume a history created from an empty database.

The AWS Emulator test below automates the drill in `tests/archive.py`. It
backs up the table, holds a writer with row 99 open, commits row 1 and then
commits rows 2 and 3 together. It prints both commit positions. With all
other sessions idle and leadership stable, the drill subtracts the single
read barrier added by an immediate `SHOW vedb_applied_index`. This calculation
is unsafe with concurrent statements or an election.

After stopping all three voters and deleting their directories, the drill
restores each cut independently. It checks with psql for row 1 alone and
then rows 1, 2 and 3, writes row 4 in each new cluster and checks it after
restart. It compares all source objects byte for byte and tests a missing
segment in a separate bucket.

### AWS Emulator tests

Install Docker or Podman, Python 3, psql, OpenSSL and curl with SigV4 support for the archive tests.
Run from the repository root, optionally setting
`CONTAINER_ENGINE=podman` with a running Podman machine.

```sh
bash tests/archive.sh cargo test --locked archive -- --include-ignored --test-threads=1
```

The wrapper builds the emulator from the AWS LTS package, starts an ephemeral
container on an available loopback port and passes that port to its children
as `VEDB_TEST_EMULATOR_PORT`. Separate worktrees can run concurrently.
The wrapper copies the CA certificate, creates a random bucket for the worker
and failover tests and removes the container on exit. The psql test creates another unique
bucket and deletes the voter directory before replay. All S3 operations go
to that emulator. Ordinary Cargo runs skip the emulator tests. CI runs
them in the coverage job using the command below.

## Coverage

CI requires 85% line coverage across production Rust code. Pull requests also
require 90% coverage of executable lines added or modified since the merge base.
Changes with no executable production lines only need the overall check.

Install cargo-llvm-cov and the Rust llvm-tools-preview component, then
run `./scripts/check coverage` with the [AWS Emulator prerequisites](#aws-emulator-tests).
The command writes `target/coverage.info` and compares the working tree
with the merge base of `origin/main` and `HEAD`. Fetch the latest main
before checking a branch, or set `VEDB_COVERAGE_BASE` to a specific commit.

The check uses LLVM line counts under `src/`. It excludes the test and simulation
modules and rustfmt-formatted inline tests and helpers. The psql, election and
PostgreSQL 18 comparison suites run separately from coverage.
