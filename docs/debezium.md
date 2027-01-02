# Compare logical replication with PostgreSQL 18

**Connector compatibility remains open.** The unmodified PostgreSQL
connector in Debezium 3.3.2.Final runs against PostgreSQL 18.7. On VEDB
the connector passes the role, type and table checks, then stops
when reading the current log position for the initial snapshot. The
[libpq comparison](../tests/debezium/frames.py) exercises the replication
protocol separately. Follow [Stream a publication](server.md#stream-a-publication)
for the supported VEDB commands.

## Reproduce the checks

Use a non-root account with PostgreSQL 18 tools, OpenSSL and the Python
packages from [tests/requirements.txt](../tests/requirements.txt). For the
connector checks install Maven and a JDK. The control used Maven 3.9.9
and OpenJDK 27. The first run downloads the
[pinned connector](../tests/debezium/pom.xml) and its dependencies.

Run from the repository root. Each command creates a temporary PostgreSQL
instance. The VEDB runs also launch three disposable voters with TLS and
SCRAM on loopback. The scripts use generated passwords, dedicated data
directories and separate local offset files. They discard the test data
when the process exits.

```sh
./scripts/doctor --bootstrap --check visibility
export PATH="$PWD/.venv/bin:$PATH"
python3 tests/debezium/roles.py
python3 tests/debezium/frames.py
python3 tests/debezium/compare.py --only pg
python3 tests/debezium/compare.py --only vedb
```

Omit `--only` to run both connector cases in order. The VEDB case exits
nonzero on an unsupported query. The test uses the embedded engine as a
consumer, with the stock PostgreSQL connector and pgJDBC 42.7.7. There
is no Kafka broker.

## Connector settings and result

The [properties file](../tests/debezium/connector.properties) enables
`pgoutput`, an initial snapshot, transaction metadata and file offsets.
It selects `public.cdc_a` and `public.cdc_b` in database `postgres`.
The harness creates the publication named `vedb_pub` before connecting
and disables publication creation in Debezium. User `cdc` has SELECT on
the two tables. The harness supplies the primary port, generated password
and offset path at runtime. The PostgreSQL control uses slot `vedb_123`
and disables TLS on its private loopback endpoint. The VEDB case sets
`database.sslmode=verify-full`, trusts the generated certificate through
`database.sslrootcert`, and uses the slot name returned by the primary.

PostgreSQL delivered the two snapshot rows while a writer held updates
open. After commit the harness checked one three-change transaction,
including full old images. It rejected unpublished changes, savepoint
rollbacks and aborted writes. It checked the default and new value after
adding an integer column. A second consumer used a copy of the saved
offsets and stopped after receiving the first of 96 inserts carrying
3,000 bytes each. A fresh process reused the original offsets after
vacuum, replayed all 96 rows and consumed 32 updates. Idle timeout and a checkpoint invalidated the slot. The next
connection reported the invalidation and delivered no records.

## Login checks

The PostgreSQL 18.7 statement log captured the [role check](../tests/debezium/login.sql)
from `PostgresConnector.checkLoginReplicationRoles` without any bind parameters.
On both servers the stock connector passed this check and the subsequent
[type lookup](../tests/debezium/next.sql). The [stock JDBC comparison](../tests/jdbc/README.md)
checks table, column, primary key and index discovery. On VEDB the
connector now reaches `PostgresConnection.currentXLogLocation` and gets
a syntax error at position 9. Snapshot and streaming remain open under #96.

The [role comparison](../tests/debezium/roles.py) uses PostgreSQL 18
`pg_config` and libpq. It checks simple and prepared results, including
Describe metadata. The login has an empty name array, no inherited AWS
roles, and a stable server-local OID. Its replication flag follows registry
changes on reconnect. Both servers reject a SQL-only replication connection
with 42501. Revoking SELECT leaves the flag true and denies table reads
with 42501 before and after VEDB promotion. PostgreSQL still permits
`IDENTIFY_SYSTEM`. VEDB checks the entire publication on each command and
rejects this one with 55000. See [login roles](postgresql-18.md#inspect-login-roles)
for how VEDB maps registry capabilities.

The replication login can inspect its publication and slot. It sees FULL
identity on configured relation OIDs.

## Publication and slot discovery

The [libpq probes](../tests/debezium/discovery.py) compare the ten
`pg_publication` and 21 `pg_replication_slots` fields with PostgreSQL 18.
They check simple and prepared results, including empty results, Describe,
unknown-column SQLSTATE `42703`, binary LSNs and changes in slot activity.
Clients that read `SELECT *` by position must adopt the PostgreSQL 18
column order. The LSN columns now have type `pg_lsn` and `catalog_xmin`
has type `xid`. Use column names across upgrades. The former text
predicate `WHERE restart_lsn = '0/A'` now returns SQLSTATE `0A000`.
Read the position and compare it in the client until VEDB supports
`pg_lsn` predicates.

* Registry publications have no catalog identity or owning SQL role.
  `oid` and `pubowner` are NULL. VEDB publishes explicit tables and
  streams inserts, updates and deletes. It reports `pubtruncate=false`
  and publishes no generated columns.
* VEDB reports the database OID used by monitoring. It has no separate
  sender process, XID horizons, WAL byte allowance, two-phase decoding
  position or recorded deactivation time. `active_pid`, `xmin`,
  `catalog_xmin`, `safe_wal_size`, `two_phase_at` and `inactive_since`
  are NULL. The PostgreSQL standby synchronization and failover flags
  are false. Promotion preserves the slot through replicated state.
* Compare LSNs within one history. The PostgreSQL control retains WAL
  starting at or before the confirmed position. VEDB reports the first
  decoder input still needed, or the next log index if none is pinned.
  In this workload that index follows the confirmed commit. An open
  writer can retain earlier inputs. After retention expiry VEDB returns
  NULL for both positions and reports `wal_removed`. The control expires
  by `idle_timeout` and retains both positions.

## What the wire comparison checks

The libpq driver uses the same workload with a separate SQL snapshot
and a version 1 replication connection. It compares transaction
boundaries, relation descriptors and tuple bytes. It ignores per-server
relation OIDs, transaction IDs, timestamps, LSN values and repeated
relation descriptors. It checks the begin and commit positions within
each stream and waits for the standby status update to appear in
`confirmed_flush_lsn`. The client reconnects from the saved offset, reads
the large transaction and disconnects without acknowledging it. VEDB
transfers leadership while the consumer is offline. The test checks heap
recycling and the confirmed position before resuming from `0/0`. It
drives enough unpublished writes to exceed the 1 MiB retention limit,
checks the expired slot's status and verifies that dropping it removes
the catalog entry. A successful wire comparison leaves connector
discovery and the connector's own snapshot handoff unverified on VEDB.

The wire run matched two snapshot rows and 35 committed transactions
containing 132 changes. These comprise a three-change transaction, a
single update after DDL, 96 inserts in one transaction and 32 individual
updates after transfer. Redelivery of the insert transaction is counted
once. The driver deliberately leaves a writer open across the snapshot
and commits it after the copy. The PostgreSQL control uses a single
server, so only VEDB changes leaders. The connector comparison checks
row envelopes and transaction metadata and ignores null tombstones.

These bounded checks leave parts of the
[ADR 033 review gate](adr/033-logical-change-capture.md#review-gate)
open. They do not measure WAL bytes, commit p99, decoder spill or
retained bytes over time during a consumer stall. Key changes and
overlapping large transactions also need separate coverage.
