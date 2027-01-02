# Using PostgreSQL clients with VEDB

Start with the [psql example](../README.md#quick-start). VEDB implements a
small part of PostgreSQL 18. Check the queries your driver sends on startup
as well as your application SQL. Clients that inspect PostgreSQL catalogs
may fail before they run your first query.

## What works in this checkout

| Feature | Supported behavior | Tests |
| --- | --- | --- |
| Connection | Protocol 3.0, one database per connection, optional [TLS and SCRAM](server.md) | [Startup](../tests/election.py), [login](../tests/auth.rs) |
| Tables | Create, rename and drop tables, insert one row, project nullable fields, filter rows and count by group | [Catalog visibility](../tests/diff_catalog.py), [typed results](../tests/diff_typed.py), [grouped counts](../tests/diff_group.py) |
| [Unlogged tables](#unlogged-tables) | Shared staging, savepoints and permanent copies | [Visibility and restart](../tests/diff_unlogged.py) |
| [Temporary tables](#temporary-tables) | Private names, transactional rows, ON COMMIT actions and permanent copies | [Two sessions on PG18](../tests/diff_temp.py) |
| Ordering | Sort by nullable columns and limit the result | [Ordering and portals](../tests/diff_order.py) |
| Sequences | Noncycling sequences, cached allocation and integer identity defaults | [PG18 comparison](../tests/diff_sequences.py) |
| Joins | Two heap inputs with one column equality and optional WHERE | [Both input orders](../tests/diff_joins.py) |
| Table privileges | Ownership, SELECT and INSERT grants, revocation and prepared access checks on both SQL listeners | [PG18 comparison](../tests/diff_access.py), [failover](../tests/auth.rs) |
| Scalar queries | Signed 32-bit arithmetic, text literals and aliases | [Expressions](../tests/diff_expressions.py) |
| Transactions | Read Committed and Repeatable Read, including rollback and recovery after errors | [Two sessions](../tests/visibility.py) |
| Extended protocol | Prepared reads, inserts, table definitions, transaction commands and one integer parameter | [Bindings and portals](../tests/diff_extended.py) |
| Replicas | Read-only sessions that may see older data | [Elections](../tests/election.py) |

Commit durability is fixed. `SHOW synchronous_commit` returns `on`.
SET accepts `on` and DEFAULT, and RESET restores the same policy.
VEDB rejects `off` with SQLSTATE `0A000`.

Start with `dbname=postgres`. A missing or empty name defaults to the login
name. Unknown names fail with `3D000` on either listener.

Administrators can run
`CREATE DATABASE app` and `DROP DATABASE app` as standalone commands on the
primary. Unauthenticated local connections have this authority too. Use
unquoted names. Reconnect to switch databases. Roles are shared, while tables,
grants and locks are local to each database.

The bootstrap database is permanent. Disconnect other primary sessions before
dropping a database or expect `55006`. Replica readers may continue reading
an older snapshot until replay reaches DROP. Subsequent queries on that
connection fail with `08003`. Recreating a database starts with an empty
catalog. Dropping it does not reclaim disk space.

Simple queries accept batches of statements. Table and column names are unquoted ASCII identifiers
of up to 63 bytes starting with a letter. Requests allow 1024 tokens and
expressions allow 32 levels of nesting. Applications that need stronger isolation
or extensions cannot use this subset.

[ADR 003](adr/003-extension-boundary.md) covers 49 of the 60 extensions shipped
with PostgreSQL 18.7, including optional builds. It excludes 11 storage,
cache and log extensions and arbitrary user-defined C functions.
This checkout exposes an empty pg_extension catalog and still rejects `CREATE EXTENSION` with SQLSTATE `0A000`.
Third-party extensions remain outside the target.

## Key discovery

Use `pg_constraint`, `pg_index`, `pg_class`, `pg_am` and `pg_opclass` for
declared primary and unique keys. The two information schema views
`table_constraints` and `key_column_usage` apply the caller's table grants.
A SELECT grant permits column discovery. Only owners, administrators and
roles with INSERT see table constraints through that view.
This checkout also hides ungranted tables in pg_class. This remains a
compatibility gap under [ADR 022](adr/022-access-control.md).

`pg_sequence`, `pg_sequences` and `pg_depend` describe sequence parameters
and identity ownership. `pg_inherits` and `pg_partitioned_table` expose
range partition links. The [PG18 probes](../tests/diff_keys.py) compare
key definitions, vector bounds, dependency kinds and generated names.
VEDB derives logical identifiers and names from the original CREATE records.
Recovery and downgrade use the existing storage format.

Unsupported DDL includes explicit CREATE INDEX, multi-column keys, foreign
keys and expression indexes. For supported objects the catalog describes
one key position. The metadata does not reproduce physical storage
dependencies, the complete system index inventory, or the version-specific
comparison rules of `vedb_ascii`. Generated names do not reserve SQL names,
so an explicit table name can collide with an index name. Use OID links
to distinguish these objects.

## Typed rows

VEDB stores nullable `smallint`,
`integer`, `bigint`, `numeric`, `boolean`, UTF8 `text` and `bytea` fields.
Use one VALUES row per INSERT. Omitted columns default to NULL unless they use [identity](#sequences-and-identity) or an [added constant default](#transactional-column-changes).

```sql
CREATE TABLE sample (id bigint, label text, data bytea, active boolean);
INSERT INTO sample VALUES (42, 'π', '\x00ff', NULL);
SELECT label, id::text AS key, data FROM sample
WHERE active OR active IS NULL;
```

Project columns, `*`, literals, comparisons and explicit casts using `::`
or `CAST(... AS ...)`. The typed subset supports decimal integers, boolean
input, hex or escaped bytea, conversions through text and integer width
changes. Text comparison is bytewise. Use `AND`, `OR`, `NOT`, comparisons
and `IS [NOT] NULL` to filter rows. WHERE keeps only true results.
Use unconstrained `numeric` (also `decimal`) for exact decimal arithmetic.
Decimal points, exponent notation and integer literals outside bigint range
select numeric. Arithmetic supports `+`, `-`, `*`, `/` and `%`. Use
`round(x)` or `round(x, scale)` for ties away from zero. Explicit integer
casts round before checking range. Numeric equality ignores trailing zeros,
while text retains scale. Numeric NaN compares equal to itself and above
finite numbers. Precision and scale declarations, infinity, floating-point
types and numeric bind parameters remain outside this subset.

```sql
CREATE TABLE prices (amount numeric);
INSERT INTO prices VALUES (0.1 + 0.2);
SELECT amount, round(amount * 1.25, 2) FROM prices WHERE amount = 0.30;
```

See the [libpq comparisons](../tests/diff_numeric.py).

Use unquoted column names or unique aliases of plain columns as sort keys.
Each key accepts `ASC` (the default) or `DESC`, followed by optional
`NULLS FIRST` or `NULLS LAST`. Nulls sort last in ascending order and first
in descending order by default. Include a tie breaker when row identity
matters. `LIMIT` accepts a nonnegative integer, `ALL` or `NULL`. The latter
two return every row. Without an explicit order the subset may vary.

```sql
SELECT label FROM sample ORDER BY active DESC NULLS LAST, id LIMIT 3;
```

A heap scan has no guaranteed order. Even with a small positive limit,
sorting needs all qualifying input rows. Each portal sorts runs of up to
1,024 rows or 80 KiB of input values, including unprojected columns.
Larger sorts merge up to 32 temporary runs with at most 80 KiB of merge
heads. Exceeding those limits or the 16 KiB spill record limit returns
`54000`. `LIMIT 0` skips the scan.

For joins, qualify ambiguous columns. With GROUP BY, sort on a projected
group key or a uniquely named count. The sort budget applies to the
grouped output. EXPLAIN ANALYZE does not support ORDER BY or LIMIT.

The table descriptor allows 63 bytes. For a typed table count each column
name plus two bytes per column. A single int4 column keeps its original
63-byte name limit. Each stored tuple has 3,956 bytes available, including
one NULL bit per field rounded up to whole bytes, non-NULL fixed-width
values and two length bytes for each non-NULL text, numeric or bytea value.
Numeric payloads use the bytes of their decimal text.

UPDATE can move a previously
inline value into chunks even when only a neighboring field changes.
New writes store values larger than 3,072 bytes as
immutable chunks and count 11 reference bytes after the two length bytes.
If the tuple still exceeds the page limit, VEDB moves the largest
remaining text or bytea value that saves space into chunks, repeating
until the row fits. Ties use column order. A row can reference up to 12 KiB of payloads
and one redo batch can create up to 12 KiB. Each server keeps up to 8 MiB
of payload bytes in memory outside the page cache. A write that cannot fit
returns `54000`. Close old snapshots and update a small column to advance
the bounded sweep. Large backlogs may need several writes. `SHOW vedb_heap` reports current
`overflow_bytes`, payload fetches in `overflow_reads` and cumulative
payload bytes in `overflow_written` since the last base restore.

**DROP TABLE retains the last payloads indefinitely**, including after
restart. They continue to consume the shared 8 MiB RAM budget. Before
discarding a table with large values, quiesce its users, commit a DELETE
of its rows and release old snapshots. Advance the sweep with committed
small-column updates on a separate helper table. Check `overflow_bytes`
for the expected decrease before dropping the empty table. DELETE is
irreversible after commit, even if a later DROP fails.

SELECT accepts up to
32 output fields and 32 KiB plus twice the SQL length in variable-width
output per row before wire formatting. Exceeding these limits raises `54000`.

## Unique constraints

Declare one inline constraint on the first integer
column, for example `CREATE TABLE items (id bigint PRIMARY KEY, label text)`.
Use `UNIQUE` to allow multiple NULLs. A primary key rejects NULL with
`23502`. Composite keys and table-level declarations are unsupported.

Both SQL protocols wait on the affected non-NULL values before writing.
The check uses current committed rows and the transaction's own changes,
even under REPEATABLE READ. A conflicting commit returns `23505`. A
rollback lets the waiter retry. The synchronous embedded API returns
`55P03` on a conflicting provisional key. See the [PostgreSQL 18
comparison](../tests/diff_unique.py).

Each distinct old or new non-NULL key counts against the transaction's
128 lock entries. Exceeding the limit returns `53200`. Each batch checks
at most 65,536 index partitions across its keys and rechecks at most
4,096 candidate homes, including heap fallback. A larger check returns
`54000` before proposing the batch.

## Row updates

Use typed expressions for SET and WHERE. For example, on the sample table
above, run `UPDATE sample SET label = 'ready', active = true WHERE id = 42`.
All assignments read the previous row. Authenticated users need the
privileges included in ALL, including SELECT. Separate UPDATE grants
and RETURNING are unsupported.

An UPDATE locks matching rows until transaction end. After a wait it
checks the predicate again on the latest committed version. Rows newly
matching during the wait stay outside the statement. A suspended scan
continues to see its original versions. See the [PostgreSQL 18 comparison](../tests/diff_update.py).

UPDATE scans at most 64 home pages and 4,096 slots, including aborted
inserts. Exceeding either bound returns `54000` before writing. The SQL
listener can update all matching rows in that scan. It records exact row
locks in two bits per slot, charged once per home page. A transaction can hold up to 128
entries across these pages, relation locks, key locks and name reservations.

Each redo batch holds up to 64 rows on a new 4 KiB page. A multi-page
update has one transaction outcome and one command tag. Synchronous
embedded updates must still fit a single batch or return `54000`.
VEDB retains older versions, including those from aborted writers.

## Row locks

On a primary SQL listener, use
`SELECT id FROM sample WHERE id = 42 FOR KEY SHARE` inside a transaction
to block DELETE and assignments to the first constrained column until
transaction end. Other KEY SHARE readers and non-key updates can proceed.
The lock follows the row through physical relocation. A waiting statement
rechecks only the homes selected before the wait. KEY SHARE uses the
same scan limits and privileges as UPDATE. It supports a single table
without grouping or a finite LIMIT. The embedded API lacks the listener's
wait graph and rejects this clause. See the [PostgreSQL 18 comparison](../tests/diff_key_share.py).

## Row deletion

Use
`DELETE FROM sample WHERE id = 42` to remove matching rows. Omitting
WHERE deletes every visible row. The command tag gives the number of rows
deleted. Both SQL protocols support DELETE with UPDATE's locking, predicate
rechecks and scan bounds. The listener writes up to 64 deletion markers per
page and commits all pages together. The embedded API accepts one page per
statement. Old snapshots retain access to removed rows. Space is not reclaimed.

Authenticated users need the same privileges as for UPDATE. Separate
DELETE grants, USING and RETURNING are unsupported.

## Grouped counts

```sql
SELECT active, count(*), count(label) AS labeled FROM sample GROUP BY active;
```

Group by one input column from a table or inner join. Qualify ambiguous
columns with the table name or alias. Grouped joins do not support
`EXPLAIN ANALYZE`. After WHERE filtering, all NULL keys form one
group. Each group yields one row in unspecified order. Empty input yields
no rows. Project the key and any combination of `count(*)` for all rows
and `count(column)` for non-NULL values. Counts have type `bigint`.
Each in-memory hash table admits 128 distinct keys with up to 32 KiB of combined text,
bytea and numeric key data. Numeric keys use their text length for this
limit. Equal values such as 1.2 and 1.20 form one group. Timestamptz keys
group by instant and display in the session zone. Duplicate keys consume
no extra space within a run. At either limit the server spills sorted
partial counts to temporary files. It combines matching keys across runs
before projecting rows. The same run count and merge limits apply as for
`ORDER BY`.

## Timestamps

Sessions start in UTC. Use `SET TIME ZONE`, `SET LOCAL TIME ZONE`,
`SHOW TimeZone` and `RESET TimeZone` to select any IANA name or alias in
the bundled chrono-tz database (2025b). Lookup ignores case. For example,
`SET TIME ZONE 'Asia/Kathmandu'` displays modern instants at +05:45.
Time zone rules come from the server binary and may differ from PostgreSQL
installations using another release of the time zone database.

```sql
SET TIME ZONE 'Europe/Berlin';
CREATE TABLE moments (wall timestamp, instant timestamptz);
INSERT INTO moments VALUES ('2024-03-31 02:30', '2024-03-31 02:30');
SELECT wall, instant FROM moments;
SET TIME ZONE 'UTC';
SELECT instant::timestamp FROM moments;
```

The wall clock stays at 02:30. PostgreSQL resolves the spring gap using
the earlier offset, so the instant displays as 03:30+02 in Berlin and
01:30+00 in UTC. For the autumn fold, 02:30 resolves to the later occurrence.
Use an explicit offset to choose the other occurrence.

Both types support ISO dates, hours and minutes, optional seconds with
up to six fractional digits, and optional IANA zone names, Z or numeric
offsets. A plain timestamp ignores the offset. Use typed literals,
`CAST` or `::`. Binary results use PostgreSQL microseconds since 2000.
The tests cover modern transitions in both hemispheres and selected
historical offsets. POSIX zone specifications, arbitrary abbreviations,
BC dates, infinities, precision modifiers and timestamp
bind parameters are outside this subset.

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
implicit transaction. The 1024-token limit covers the entire message.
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

Plain `BEGIN` defaults to READ COMMITTED. `SHOW TRANSACTION ISOLATION LEVEL`
reports the requested level, including READ UNCOMMITTED. Both levels use
the same visibility rules. Each statement sees earlier
inserts, updates and deletes in its transaction and other sessions' commits as of statement
start. Use `COMMIT` to keep changes. Without a savepoint, when a statement fails, the listener
aborts provisional writes before releasing locks. The transaction block
remains failed until you end it. Use `ROLLBACK` before continuing. Disconnecting rolls back open work. VEDB retains aborted rows
and transaction metadata. If the connection drops during a commit,
[check the outcome before retrying](cluster.md#failover).

Use `BEGIN ISOLATION LEVEL REPEATABLE READ` on either SQL listener to
keep the same snapshot of table rows from the first query until transaction
end. A session query such as `SELECT current_schema()` establishes this
snapshot. A `SHOW` command or a statement description alone leaves it unset. The primary also sees its own writes. If another transaction updated or deleted a matching row after the snapshot,
an attempt to update or delete it fails with
SQLSTATE `40001`. Roll back and retry the whole transaction. Two transactions
can still read the same rows and change disjoint rows successfully.

### Savepoints

Use an explicit transaction and up to 16 nested savepoints. Each level
holds a copy of the session's current lock grants. Savepoint names can be
unquoted or double-quoted and can use up to 63 bytes.
Both query protocols accept the following sequence.

```sql
BEGIN;
INSERT INTO numbers VALUES (7);
SAVEPOINT retry;
INSERT INTO numbers VALUES (8);
ROLLBACK TO retry;
RELEASE SAVEPOINT retry;
COMMIT;
```

The insert of 7 survives. The insert of 8 disappears. A statement error
aborts work since the innermost savepoint before releasing that level's locks.
If storage pressure prevents recording this rollback, VEDB spends the
reserved transaction outcome to abort the entire writer and releases all
locks. End the failed transaction with `ROLLBACK` and retry it in full.
Otherwise use `ROLLBACK TO` to resume work, or roll back the transaction. The target
remains available for another retry. Reused names select the newest match.
`RELEASE` keeps changes and locks and removes the target and its descendants.
Sequence values already allocated remain consumed. VEDB rejects
`PREPARE TRANSACTION` with SQLSTATE `0A000`.

## Transactional table definitions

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

### Transactional column changes

A table owner or administrator can use both forms in a transaction.

```sql
ALTER TABLE samples ADD COLUMN scale integer DEFAULT -7;
ALTER TABLE samples ALTER COLUMN value TYPE bigint;
```

ADD COLUMN stores a signed int4 literal in the catalog. Existing pages
remain unchanged. Inserts use it for omitted columns and DEFAULT.
An explicit NULL stays NULL. ALTER COLUMN TYPE between different
smallint, integer and bigint widths physically rewrites visible rows
in batches. Integer constraints and indexed lookups keep the same keys.
A value outside the target range fails the statement with `22003`.

A repeatable-read snapshot taken before another transaction commits a
rewrite sees an empty table, plus any of its own subsequent inserts.
When the transaction itself rewrites the table, it sees the rows copied
under the exclusive lock. Its snapshot of other tables stays unchanged.
Adding a constant default preserves visibility of existing rows.

Both forms take ACCESS EXCLUSIVE until transaction end and honor
`lock_timeout`. A rollback to a savepoint discards later changes and
releases locks acquired after that savepoint. Both forms exclude identity
and collated tables. Descriptors including defaults must fit 63 bytes.
Rewrites use the listener's table lock and the update selection limits
of 64 home pages and 4,096 visited slots. See the [PostgreSQL 18
comparison](../tests/diff_alter.py) for wait and rollback schedules.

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

Scans request ACCESS SHARE. Inserts, updates and deletes request ROW EXCLUSIVE. In the example
other sessions can read while their inserts wait. Locks last until transaction
end, failure or disconnect. A session can hold locks on up to 128 distinct
keys, including row locks and name reservations. During a wait, the server buffers up to 4 KiB of subsequent frontend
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

### Inspect a blocked table lock

Open psql on the same SQL listener and database as the blocked client. Match
the backend PID in the two results. A false `granted` marks a waiter. Check
`vedb_blocking_pids` for the actual blockers, including earlier waiters.

```sql
SELECT pid, vedb_relation, mode, granted FROM pg_locks;
SELECT pid, usename, state, wait_event_type, wait_event, query
FROM pg_stat_activity WHERE wait_event_type = 'Lock';
```

These views cover the current database incarnation and admission epoch.
Each statement takes a separate snapshot, at Bind for an extended query.
A suspended portal keeps its original rows. Requery to see cancellation,
commit or disconnect. Use `pg_catalog.` to qualify either view and `public.`
to read a user table with the same name.

* `pg_locks` lists granted and waiting table locks with `locktype='relation'`.
  The VEDB extension `vedb_relation` gives the lock key as a table name.
  `relation` matches the current `pg_class.oid` when exactly one table has
  that basename in the database. Shared lock keys discard schema names, so
  an ambiguous or missing binding returns NULL. Row waits and private name
  reservations are omitted. More than 256 table locks before filtering
  returns `54000`. Resolving lock identities visits at most 4,096 catalog
  names and matching versions combined before returning `54000`. Each
  monitoring snapshot reserves 512 KiB until its result is released.
* `waitstart` records entry into the queue and is NULL for granted locks.
  All locks use the same path, so `fastpath` is false. VEDB has no PostgreSQL
  virtual transaction IDs, so `virtualtransaction` is NULL. Relation locks
  have NULL `page`, `tuple`, `virtualxid`, `transactionid`, `classid`, `objid`
  and `objsubid`.
* `pg_stat_activity` reports up to 128 client sessions. `datname` and
  `usename` have type `name`. `datid` and `pg_locks.database` both use the
  database incarnation number plus one. `usesysid` is the authenticated
  role ID or NULL on an unauthenticated listener. IDs outside the OID
  range return NULL.
* `backend_start` records session registration. `query_start` and
  `state_change` track dispatch and state transitions. `xact_start` spans
  an active statement or open transaction and clears on completion or
  abort. `query` shows up to 256 UTF-8 bytes of the current or last dispatched
  statement. Sessions awaiting a new query report a client read wait.
  Table waiters show `Lock` and `relation`.
* `backend_type` is `client backend`. `application_name` comes from startup
  and is limited to 63 UTF-8 bytes. `client_addr` and `client_port` identify
  the TCP peer. VEDB does no reverse DNS lookup, has no parallel workers,
  and exposes neither PostgreSQL transaction IDs nor query fingerprints.
  Consequently `client_hostname`, `leader_pid`, `backend_xid`, `backend_xmin`
  and `query_id` return NULL.
* All observers see table locks, PIDs and login names. Administrators and
  sessions of the same role see full activity. Other roles see database,
  role and application identifiers, NULL client addresses, ports, times,
  state, backend type and wait fields, and `<insufficient privilege>` for
  query text. On a
  listener without authentication all clients share access to activity,
  including SQL literals. Backend identities and query text stay local
  to SQL and never become telemetry dimensions.

## Inspect login roles

Under [ADR 022](adr/022-access-control.md), authenticated SQL sessions can
inspect the names and capabilities of the logins in the cluster registry
at authentication. Reconnect after replacing the registry. `pg_roles.oid`
uses the external numeric ID. Values outside the OID range fail discovery
with 54000. No password material enters the catalog. A local listener
without authentication reports no registry roles.

`rolsuper` and `rolcreatedb` indicate the VEDB SQL administrator, who can
bypass table checks and manage databases. Even an administrator needs a
separate replication login. Only an explicit publication binding sets
`rolreplication`. Streaming requires the primary, the postgres database and
current SELECT privileges on every published table. Registry administration
remains external, so `rolcreaterole` is false.

`pg_auth_members` has the PostgreSQL 18 fields and zero rows. The registry
does not support inherited memberships. For MEMBER, USAGE and SET,
`pg_has_role` returns true only for the same identity. This lookup cannot
switch roles. `pg_database` lists postgres and live databases by name and
the same OID used for monitoring. All allow connections, use UTF8 and
are ordinary databases. `has_database_privilege` recognizes CONNECT,
TEMPORARY (TEMP) and CREATE. All configured logins may connect, create
temporary tables and create schemas. Both functions accept names or OIDs
and default the requesting role to the current user. Grant options and
lists of privileges remain unsupported.

## Initialize the SQLAlchemy PostgreSQL dialect

The [startup comparison](../tests/diff_startup.py) uses SQLAlchemy 2.0.59
with psycopg 3.3.11. The stock `postgresql+psycopg` dialect reads
`pg_catalog.version()`, `current_schema()`, the transaction isolation level
and `standard_conforming_strings`. Its optional hstore lookup returns no
rows on a fresh database. Connection reuse and reconnect after disposal
work independently of table reflection.

The [reflection comparison](../tests/reflection/README.md) checks schema
and table discovery, cross-schema OIDs, ordinary and identity columns,
primary keys and single-column unique constraints with their indexes.
Catalog joins can follow leading OID equalities inside conjunctions while
checking the entire join predicate. In extended catalog queries, cast
the parameter explicitly as `$1::regclass` to supply a text relation name
or a four-byte binary OID. The full upstream module
also covers unsupported DDL and extensions. Failures block the compatibility check.

## Discover a table

Use the current database's catalog to connect a table to its composite
type, namespace and columns. For example, after creating table `t` run

```sql
SELECT c.oid, c.reltype, n.nspname, c.relname
FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n
ON n.oid = c.relnamespace WHERE c.relname = 't';
SELECT oid, typrelid, typarray FROM pg_type WHERE typname = 't';
SELECT column_name, data_type FROM information_schema.columns
WHERE table_schema = 'public' AND table_name = 't' ORDER BY ordinal_position;
```

The relation OID matches `typrelid` and `pg_attribute.attrelid`.
The composite type OID matches `reltype`. A rename preserves these IDs.
Dropping and recreating a table allocates fresh IDs. A transaction sees
its own rename while peers see the committed name. Extended queries retain
the rows visible at Bind. Catalog snapshots have a 96 KiB result budget
and return `54000` on overflow. A query numbering columns over
`pg_attribute` can include every built-in descriptor. The server reserves
2 MiB from the foreground pool before evaluating that window and any
enclosing projection. The credit stays with the result until release.
Insufficient credit returns `53300`.

The views cover supported tables in `public` and user schemas. Unqualified
type lookups follow the session search path. Sequence rows appear in
`pg_class`. Administrators, owners and roles with SELECT or INSERT can
discover those tables. This also applies to `information_schema.tables`.
For built-in types, routines, operators, casts and collations, see the
[PostgreSQL 18 catalog inventory](../tests/catalog/README.md#built-in-type-discovery).
Routine signatures include dependencies such as `regclass` for `nextval`
and `currval`. The catalog can describe types that VEDB does not accept
as stored columns. General PostgreSQL catalog joins remain outside this subset.

`tests/diff_discovery.py` compares the psycopg `TypeInfo.fetch` composite
type lookup and the table-selection query captured from
`pg_dump -t public.discovery` against PostgreSQL 18. The lookup accepts
one text parameter to `to_regtype($1)` or a string literal in its place.
Both forms resolve table row types, supported built-ins and their arrays.
For example, `int4` resolves to OID 23 with array OID 1007. The
[driver tests](../tests/diff_builtin_types.py) also check that the absent
`hstore` extension returns no rows on the same prepared statement.
The dump query supports literal
names in anchored patterns. Both lookups cover a schema-qualified rename
with a same-named table later in the search path, including rollback and
commit from a second session. Full dump generation is untested.

## Prepared statements

Parse one statement at a time. Outside the catalog lookup above, bind one `int4` as decimal text,
four big-endian bytes or NULL. Use `SELECT $1::int4`, `SELECT $1` with parameter
OID 23, or `INSERT INTO numbers VALUES ($1)`. An unspecified INSERT parameter
requires an int4 target column or a direct int4 cast. Other inferred types
are rejected before Bind. Result descriptions include
names, types and formats in projection order. Bind can request one
result format for all fields or separate text and binary formats per field.
Relation and attribute IDs are zero.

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

## Sequences and identity

On the primary, a session can allocate values explicitly or let an INSERT
supply the default for one integer identity column.

```sql
CREATE SEQUENCE ticket START WITH 10 INCREMENT BY 2 CACHE 3;
BEGIN;
SELECT nextval('ticket');
ROLLBACK;
SELECT currval('ticket');  -- still 10 in this connection
SELECT nextval('ticket');  -- 12

CREATE TABLE jobs (id bigint GENERATED ALWAYS AS IDENTITY, task text);
INSERT INTO jobs(task) VALUES ('archive');
SELECT currval('jobs_id_seq');
```

The default is ascending bigint with CACHE 1. Negative increments start
at -1 unless START overrides it. The bounds are 1 to the type maximum
or the type minimum to -1. CREATE SEQUENCE accepts AS smallint, integer
or bigint, START, INCREMENT, CACHE and NO CYCLE. GENERATED BY DEFAULT
accepts explicit non-NULL values without advancing the sequence. ALWAYS
requires DEFAULT or omission. Identity options go in parentheses after
IDENTITY. The 63-byte stored descriptor limit includes sequence options.

Use standalone SELECT calls with one unqualified name. The owner and
administrators may call the functions directly. INSERT permission suffices
for an identity default. An identity uses the current table and column
names joined with underscores and suffixed with `_seq`. Avoid overlapping
names. Explicit catalog objects take precedence. There is no automatic
numbering of conflicting names. Each session can allocate from at most
256 distinct sequence roots, including dropped identities.

Creation follows transactional catalog visibility. Rolling back creation
removes the object. Rolling back a row insert or a nextval call on an
existing object leaves issued values consumed and currval session-local.
Each session reserves a range through Raft before issuing the first value.
A fresh quorum check protects cached issues. Disconnect, promotion or
restart can abandon unused values. Gaps and interleaving between sessions
are expected. A sequence does not enforce uniqueness of explicitly
supplied values.

Sequences stop at exhaustion with SQLSTATE `2200H`. Reset, setval,
cycling, ALTER SEQUENCE and DROP SEQUENCE are unsupported. Dropping an
identity table drops its binding transactionally. Recreating it allocates
a fresh root.

## Inner joins

Join up to eight tables using unquoted names or aliases. Each ON clause
must equate a column of the new input with one from an earlier input.
Qualify ambiguous columns. Keys must have matching types or both be numeric (including integers) or temporal. Mixed timestamp and timestamptz keys use the session time zone at Bind. Each matching
pair produces a row. A NULL key never matches, including another NULL.

```sql
CREATE TABLE orders (customer_id int, amount bigint);
CREATE TABLE customers (id int, region text);
SELECT c.region, o.amount FROM customers c JOIN orders o ON c.id = o.customer_id;
EXPLAIN ANALYZE SELECT * FROM orders INNER JOIN customers ON customer_id = id;
```

For these joins, `EXPLAIN ANALYZE` executes the query and returns one
VEDB-specific line for the join and one per input. The nested loop reports output rows after filtering.
The outer and inner scans count visible rows across all passes. An outer NULL
skips its inner pass. The planner estimates 128 rows for each older page,
uses the final page's physical slot count and assumes 1% equality selectivity.
Estimates ignore visibility, NULL frequency, skew and WHERE selectivity.

The planner considers connected loop orders, charging 100 units per page
and one per scanned row. Ties use FROM order. It uses dynamic programming
through six inputs, or five when preserving a useful ordering adds
alternatives. Larger joins use deterministic beam search. Both strategies
allow at most 512 candidate attempts. The executor restarts inner scans at the
original snapshot. Work can grow with the product of the input sizes.
Without ORDER BY, no output order is guaranteed.

When all ORDER BY keys belong to a single input, the planner can sort
that input first and preserve its order through the nested loop. This
requires a single page of integer (int4) columns that fits the sort budget,
same-type join keys, and no WHERE or grouping. The planner charges one
unit per estimated scalar copied into the sort and compares sorting that
outer input with sorting the wider joined rows. LIMIT still counts joined
rows. Other plans sort the result when ordering is required.

## Temporary tables

On the primary, use a temporary table for rows only your connection needs.

```sql
CREATE TABLE published (k integer PRIMARY KEY);
BEGIN;
CREATE TEMP TABLE staging (k integer) ON COMMIT DROP;
INSERT INTO staging VALUES (1);
INSERT INTO published SELECT * FROM staging;
COMMIT;
```

By default, temporary tables shadow permanent tables for unqualified
references. Listing `pg_temp` explicitly in `search_path` sets its priority.
A plain CREATE TABLE makes a temporary table when `pg_temp` is the first
existing schema in that path or when the table name uses that qualifier.
Use `pg_temp.staging` for the private table and `public.staging` for a
permanent table in public. Both the definition and the data participate
in savepoint rollback. `ON COMMIT PRESERVE ROWS` is the default.
`ON COMMIT DELETE ROWS` empties the table and `ON COMMIT DROP` removes
it. Outside an explicit transaction, these actions take effect at the
implicit commit, including the commit of CREATE itself.

Each session can have 16 temporary tables. Each table image holds up to
4096 rows and 256 KiB of scalar slots and variable data. Savepoints can
retain older images. Each image and frozen scan reserves 1 MiB from the
shared foreground pool before copying rows. If the pool cannot grant that
reservation, the statement fails with `53300`. Release old savepoints or
end the transaction to free retained history. A disconnect or restart
discards the private data.
Only committed copies into permanent tables survive a leadership change.

Use single-table SELECT, INSERT VALUES, UPDATE, DELETE and DROP TABLE.
A permanent destination can use an optional column list. The copy source
must be `SELECT * FROM` one temporary or unlogged table. Joins, ALTER TABLE, identity,
collated keys and grants on temporary tables are unsupported. Temporary
tables do not appear in the shared catalog.

## SQL schemas and search paths

Use unquoted names for
user schemas and tables.

```sql
CREATE SCHEMA east;
CREATE TABLE east.t (v integer);
SET search_path = east, public;
SELECT abs(v) FROM t;
RESET search_path;
```

The default path searches a schema named after the login when it exists
and is accessible, then `public`. Both `RESET search_path` and
`SET search_path = DEFAULT` restore this order. An explicit
`SET search_path = public` searches only `public`. `current_schema()`
returns the first accessible schema on the path or NULL when there is none.
Lookup skips missing schemas. Unqualified
creation uses the first existing schema. Only the schema owner or an
administrator can create tables in a user schema. Table privileges apply
to reads. Both schema creation and path changes roll back with the transaction.
Schema names can use 62 bytes. A qualified catalog key including the dot
can use 63 bytes. Same-named tables in different schemas share a conservative
table lock key. A writer can access its own uncommitted CREATE or RENAME
destination without taking the shared lock. On a longer search path the
listener resolves an unqualified name against the writer's catalog before
checking for that exact private destination. Unresolved names and other
sessions' tables still use the shared lock.
System views retain precedence for unqualified names.

The [PG18 comparison](../tests/diff_search_path.py) covers integer and
numeric `abs`, two-argument `round` and ambiguous `generate_series` calls.
You can quote built-in function and cast type names, as in
`SELECT "pg_catalog"."abs"(v::"int2") FROM t`. Quoted names must match the
catalog spelling exactly. For example, use `"int4"` or unquoted `integer`.
Qualifying these functions or cast types with a different schema disables
lookup in `pg_catalog`. A missing schema reports `3F000`. An existing user
schema reports `42883` for the function or `42704` for the type.
Executing set-returning functions remains unsupported.

## Local range partitions

```sql
CREATE TABLE events (k int PRIMARY KEY, payload text) PARTITION BY RANGE (k);
CREATE TABLE early PARTITION OF events FOR VALUES FROM (-10) TO (0);
CREATE TABLE late PARTITION OF events FOR VALUES FROM (0) TO (10);
INSERT INTO events VALUES (-1, 'sample');
UPDATE events SET k = 0 WHERE k = -1;
SELECT k FROM late;
```

Use the first integer field as the sole partition key. A primary key or
unique constraint must cover that field. Create up to 32 disjoint finite
ranges per parent, within the existing 63-byte descriptor limit including
the root and bounds. Each lower bound is inclusive and each upper bound
exclusive. Gaps and NULL keys reject writes with `23514`. Create children
under an exclusive parent lock. Write through the parent and select from
the parent or an individual child. Direct child writes, child joins,
identity, changes to partition layouts, rename and drop are unsupported.
Explicit `LOCK TABLE` on either the parent or a child returns `0A000`
because the lock manager cannot cover both names with one grant.

Single integer comparisons on the key select overlapping ranges at bind
time. The scan probes those intervals in the shared secondary index and
rechecks membership against the visible version. Incomplete index coverage
requires a heap recheck. More complex predicates retain all ranges.
The [PostgreSQL comparison](../tests/diff_partition.py) exercises both
protocols.

## Unlogged tables

Use a shared staging table when another session on the primary needs to
read committed rows. Treat the staging contents as disposable.

```sql
CREATE UNLOGGED TABLE stage(k int PRIMARY KEY);
CREATE TABLE published(k int PRIMARY KEY);
BEGIN;
INSERT INTO stage VALUES(1);
INSERT INTO published SELECT * FROM stage;
COMMIT;
```

The two inserts become visible together. Savepoints and rollback cover
both kinds of table. A permanent copy survives promotion. Replicas reject
reads of unlogged tables with `0A000`. A crash, leadership change, transfer
attempt or backup restore leaves the table empty. Stop a quiescent server
with SIGINT for an orderly restart. Only the same primary with verified
continuity can recover the local image. Refill staging after any reset.

Each image has the [temporary table](#temporary-tables) limits of 4096
rows and 256 KiB. Each version reserves 1 MiB from the foreground pool.
Restart discards all saved images if restoring them would leave less
than 256 KiB for SQL requests. Repeatable Read snapshots retain the
visible versions. Writers serialize per table. A waiting UPDATE or DELETE
rechecks only rows selected before waiting. Repeatable Read merges disjoint
edits at commit. A conflicting change to a selected row can return
`40001`. Retry the transaction. Single-table scans, updates, deletes and
integer uniqueness checks operate in memory. Joins, key-share reads,
ALTER, identity, collated constraints and partitioning are unsupported.

Compare explicit single-row transactions with logged staging using
`./scripts/with-resources timing python tests/unlogged_staging.py` after
building the debug server. The script measures standalone WAL segment
growth after DDL, COMMIT latency and total transaction latency over 256
inserts. Cluster read barriers incur additional WAL traffic.
