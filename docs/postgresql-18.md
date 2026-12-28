# Using PostgreSQL clients with VEDB

Start with the [psql example](../README.md#quick-start). VEDB implements a
small part of PostgreSQL 18. Check the queries your driver sends on startup
as well as your application SQL. Clients that inspect PostgreSQL catalogs
may fail before they run your first query.

## What works in this checkout

| Feature | Supported behavior | Tests |
| --- | --- | --- |
| Connection | Protocol 3.0, database `postgres`, optional [TLS and SCRAM](server.md) | [Startup](../tests/election.py), [login](../tests/auth.rs) |
| Tables | Create, rename or drop a table with one `integer` column, insert a row, select the column by name or with `*` | [Catalog visibility](../tests/diff_catalog.py) |
| Table privileges | Ownership, SELECT and INSERT grants, revocation and prepared access checks on both SQL listeners | [PG18 comparison](../tests/diff_access.py), [failover](../tests/auth.rs) |
| Scalar queries | Signed 32-bit arithmetic, text literals and aliases | [Expressions](../tests/diff_expressions.py) |
| Transactions | Read Committed, including rollback and recovery after errors | [Two sessions](../tests/visibility.py) |
| Extended protocol | Prepared reads, inserts, table definitions, transaction commands and one integer parameter | [Bindings and portals](../tests/diff_extended.py) |
| Replicas | Read-only sessions that may see older data | [Elections](../tests/election.py) |

Specify `dbname=postgres`. If the name is empty or missing, VEDB uses the
login name. Any other database name fails with `3D000` on either listener.

Simple queries accept batches of statements. Table and column names are unquoted ASCII identifiers
of up to 63 bytes starting with a letter. Requests allow 256 tokens and
expressions allow 32 levels of nesting. Applications that need multiple
columns, updates, deletes, stronger isolation or
[PostgreSQL extensions](adr/003-extension-boundary.md) cannot use this subset.

## Expressions and transactions

Scalar queries accept unary signs, parentheses, `+`, `-`, `*`, `/` and `%`.
Quoted aliases preserve case. Text can use single quotes or dollar quotes.
The server uses UTF8 and `standard_conforming_strings=on`. You can inspect
these settings with `SHOW` but cannot change them.

```sql
SELECT 2 + 3 * 4 AS "MixedCase";
SELECT $tag$a;b$tag$;
```

Send several statements in one simple Query message to run them in an
implicit transaction. The 256-token limit covers the entire message.
VEDB checks syntax before executing any statement. At execution time,
the first error stops the batch and rolls back the implicit transaction,
including table definitions and writes. Empty statements are skipped.
An entirely empty query returns one EmptyQueryResponse.

An explicit `BEGIN` keeps the current transaction open across messages.
`COMMIT` and `ROLLBACK` end it immediately. Remaining statements start a
new implicit transaction. The [libpq batch tests](../tests/diff_batches.py)
compare command tags, errors and transaction state with PostgreSQL 18.

A single write outside a transaction commits automatically. In the table from the
quick start, the first query below sees 42 and 7. The second sees only 42
if no other session has written to the table. Row order is unspecified.

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
INSERT INTO numbers VALUES (7);
SELECT * FROM numbers;
ROLLBACK;
SELECT * FROM numbers;
```

Plain `BEGIN` uses the same isolation level. Each statement sees earlier
inserts in its transaction and other sessions' commits as of statement
start. Use `COMMIT` to keep changes. After an error, use `ROLLBACK` before
continuing. Disconnecting rolls back open work. VEDB retains aborted rows
and transaction metadata. If the connection drops during a commit,
[check the outcome before retrying](cluster.md#failover).

## Transactional table definitions

Before first use, check the [catalog upgrade boundary](upgrades.md#transactional-catalog).
Use either query protocol. Extended Parse accepts one statement at a time.

```sql
BEGIN;
CREATE TABLE measurements (value integer);
INSERT INTO measurements VALUES (17);
ALTER TABLE measurements RENAME TO samples;
COMMIT;
SELECT * FROM samples;
DROP TABLE samples;
```

The writer sees its changes immediately. Other sessions see the committed
definition and rows together. Rename and drop take ACCESS EXCLUSIVE on the
existing name. Reads waiting on that name repeat lookup after the wait.
Creating a table or renaming one reserves the destination name separately.
A drop followed by a create assigns a fresh identity. Prepared statements
resolve names again and reject incompatible result columns with `0A000`.
Dropping tables does not reclaim their pages or earlier catalog versions.

## Table privileges

Configure [authenticated logins](server.md#table-privileges) first.
For a table owned by `app`, the owner can run these statements individually.

```sql
GRANT SELECT, INSERT ON TABLE samples TO reader;
REVOKE INSERT ON samples FROM reader;
```

An SQL administrator can run `ALTER TABLE samples OWNER TO reader`.
The previous owner's privileges move to the new owner. Renaming a table
preserves privileges. Dropping and recreating it resets them.

Grant or revoke SELECT, INSERT, both, or ALL PRIVILEGES on one table
for one role or PUBLIC. Use double quotes to preserve case in role names.
ALL includes the privileges for every LOCK TABLE mode. SELECT permits
ACCESS SHARE. INSERT also permits ROW SHARE and ROW EXCLUSIVE. VEDB
does not support role membership, SET ROLE, grant options or column grants.
A user without ownership or administrative authority gets `42501` on
privilege changes even when PostgreSQL would only warn.

Privileges use the same commit, rollback and replica replay rules as
table definitions. A lagging replica can retain access until it applies
a revocation. Wait for the replica's applied index to reach the revocation
before directing sensitive reads there. An already streaming result can
finish. VEDB checks prepared access at Parse, Describe, Bind and Execute,
including resumed portals. A denial can therefore arrive earlier than in
PostgreSQL. A bound scan cannot use a replacement table's permissions.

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
keys, including name reservations. During a wait, the server buffers up to 4 KiB of subsequent frontend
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
the transaction.

## Prepared statements

Parse one statement at a time. Bind one non-NULL `int4` as decimal text
or four big-endian bytes. Use `SELECT $1::int4`, `SELECT $1` with parameter
OID 23, or `INSERT INTO numbers VALUES ($1)`. Result descriptions include
names, types and formats. Relation and attribute IDs are zero.

Prepared statements last for the connection. A portal holds a bound query
and keeps its read snapshot across fetches.

- Inside a transaction, a portal can survive Sync until Close, an error or transaction end.
- Outside a transaction, Sync commits pending inserts and drops portals.
- After an error, VEDB skips messages through Sync and rolls back implicit work. Roll back an explicit transaction yourself.

## Cancel a query

Use libpq cancellation for the active session on either listener. TLS
servers ignore plaintext requests. Use encrypted cancellation such as
libpq 18's `PQcancelBlocking`. Keep reading results so the current message
can finish. Wait for cancellation and drain the query before sending
another statement. A late cancellation can affect the next query on that
connection. Idle sessions ignore cancellation and disconnect invalidates the key.

Cancellation can interrupt a wait or a scan between messages. A write
already sent for persistence can still succeed. Error `57014` means the
statement was cancelled. Roll back any open transaction.

## Verify compatibility

Run the [PostgreSQL comparison tests](testing.md#compare-with-postgresql-18)
on the revision you plan to use. For a release, record the commit, package
and client versions, failures, skipped checks and seeds. Link results to
reproducible tests and distinguish untested cases from
[deliberate exclusions](adr/001-compatibility-boundary.md).

### Historical results for ae8011e

VEDB 0.1.0 at `ae8011e` passed the psql and election suites and visibility
seeds 0–31 with PostgreSQL, psql and libpq 18.7 and psycopg 3.3.11.
Only visibility compared both servers then. That build rejected arithmetic
and text literals and did not verify TLS or prepared statements.
See the [original report and probe](https://github.com/DasIch/vedb/blob/c4f4f1fa26f96530a1fb2d46a593223dde70f74e/docs/postgresql-18.md) for reproduction steps.
