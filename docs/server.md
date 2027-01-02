# Server settings

Set environment variables before starting each server.

| Variable | Default | Use |
| --- | --- | --- |
| `VEDB_DATA_DIR` | `./vedb-data` | Private directory for one server |
| `VEDB_SQL_HOST` | `127.0.0.1` | Bind address for both SQL listeners |
| `VEDB_PORT` | `55432` | Standalone or primary SQL port |
| `VEDB_REPLICA_PORT` | Disabled | Read-only port for [followers](cluster.md) |

## Require TLS and passwords

By default anyone on the local host can connect without authentication.
To accept remote connections, configure all three settings below on every
voter before opening access. Both SQL ports then require TLS and default to SCRAM.
Only the primary listener accepts [logical replication](#stream-a-publication) for explicitly provisioned logins. Verify table ownership and grants before enabling authentication on existing data.

| Setting | Contents |
| --- | --- |
| `VEDB_SQL_CERT` | Path to this server's PEM certificate chain, leaf first |
| `VEDB_SQL_KEY` | Path to its matching PEM private key |
| `VEDB_SQL_ROLES` | Path to the cluster's durable, shared SQL login registry |

Use a certificate that covers the address clients use. Connect with
`sslmode=verify-full`, the issuing CA in `sslrootcert` and
`channel_binding=require` for SCRAM-SHA-256-PLUS. Clients without channel
binding can use SCRAM-SHA-256 inside TLS. VEDB accepts PostgreSQL SSLRequest.

### Choose the SQL authentication method

Leave `VEDB_SQL_AUTH` unset or set it to `scram-sha-256` for the default.
Set it to `password` only for clients that need PostgreSQL password
authentication inside TLS. The setting applies to both SQL ports, including
replication sessions. Set it consistently across voters. Each explicit
setting requires the three files above. Other values stop startup.

In password mode the server receives the reusable password inside TLS
and checks it against the same SCRAM verifier. Configure clients with
`sslmode=verify-full`, a trusted `sslrootcert` and `require_auth=password`.
SCRAM channel binding is unavailable in this mode. Clients requiring
binding or SCRAM refuse the connection. VEDB never retries a failed method
with a different method.

For client certificates, set `VEDB_SQL_AUTH=cert` and point
`VEDB_SQL_CLIENT_CA` at a PEM bundle of trusted client issuers. Supply
both settings together. Use a dedicated CA that controls issuance for
**every** login, including administrators and replication users. Restart
each voter after changing trust roots. VEDB checks the client chain at
TLS negotiation and requires exactly one subject common name matching
the requested registry login, including case. The registry still requires
a SCRAM verifier for each login. Certificate mode never requests a password.

Configure libpq with `sslmode=verify-full`, the server issuer in
`sslrootcert`, the client chain in `sslcert`, its private key in
`sslkey` and `sslcertmode=require`. SCRAM channel binding is unavailable.
There is no custom name map or certificate revocation list. Use short-lived
certificates and remove a compromised login from the registry.

### Create the login registry

Use one administrator-controlled file per cluster. The header contains
the decimal cluster ID (0 for standalone). Each following line contains a
permanent role ID, login name and PostgreSQL SCRAM verifier separated by
whitespace. Append the optional fourth field `admin` only for SQL administrators.
Replace the placeholders in this example for cluster 42.

```text
VEDB-SQL-1 42
7 app SCRAM-SHA-256$4096:<salt>$<stored-key>:<server-key>
8 reader SCRAM-SHA-256$4096:<salt>$<stored-key>:<server-key>
9 manager SCRAM-SHA-256$4096:<salt>$<stored-key>:<server-key> admin
```

- Use unique nonzero unsigned 64-bit IDs. Never reuse an ID.
- Use unique case-sensitive UTF-8 names up to 63 bytes without whitespace.
- Generate each verifier with libpq's `PQencryptPasswordConn` and
  `scram-sha-256`. Keep its output intact. Use 4,096 to 1,000,000 iterations
  and a salt of 16 to 64 bytes.
- Include at least one login. Keep the file within 64 KiB. Protect it and
  the TLS key as secrets. Use separate credentials for peers and archives.

Back up the registry separately. Raft and archive backups do not include
it. Provision it before starting replacement voters. After a restore,
update the header for the new cluster.

### Stream a publication

The [PostgreSQL 18 comparison](debezium.md) exercises the wire protocol
with libpq. For the tested Debezium 3.3.2.Final configuration and
snapshot restrictions, see the [connector settings](debezium.md#connector-settings-and-result).

[Activate capture](upgrades.md#logical-slots) on all voters and enable
TLS and SCRAM. Use the same registry on each voter. Reserve a dedicated
login and permanent, logged tables in the public schema of `postgres`.
The example uses `int4` columns and FULL replica identity. Exclude
partitioned tables, numeric columns and table rewrites. The tested schema
change adds a column with a constant default.

1. As an administrator, grant the login SELECT on each table. Read its
   OID with `SELECT oid FROM pg_class WHERE relname='cdc_a'`, checking
   that the name is unambiguous. Drain writers before the first slot.
   On the primary, use the simple query protocol to run
   `SELECT * FROM vedb_create_logical_slot()`. Save the returned
   `slot_name` and `lsn`. Resume writers.
2. Append a fourth field to the dedicated login's registry line, for
   example `replication:vedb_123:vedb_pub:cdc_a=16384,cdc_b=16387`.
   Substitute the returned slot name and actual OIDs. Use lowercase
   identifiers, up to 64 distinct tables, and one login per slot.
   Replace the registry atomically. Changes take effect at login.
   Keep the publication fixed for the lifetime of the slot. Create a
   fresh slot and snapshot to change its membership. Each poll checks
   table identities and current SELECT privileges.
3. On a normal SQL connection as that login, issue the simple query
   `SELECT * FROM vedb_slot_snapshot()`. This returns the handoff LSN
   and opens a repeatable read transaction. Copy the tables, commit,
   and save the copy and position together. Retry incomplete snapshots
   from the beginning.
4. Connect to the primary with `replication=database` and the same login.
   Send `IDENTIFY_SYSTEM` to check the cluster and applied position.
   Use the returned snapshot position in a simple query like the one below.

```sql
START_REPLICATION SLOT "vedb_123" LOGICAL 0/7B ("proto_version" '1', "publication_names" 'vedb_pub', "messages" 'true')
```

The supported syntax uses the quoted names and option order shown above.
Only pgoutput version 1 with text tuples is available. The final messages
option is optional. VEDB emits no logical messages. Each transaction uses
its committed index as the inclusive LSN. The wire transaction ID derives
from this index and wraps. Timestamps record delivery time. Deduplicate
by history and transaction LSN. Persist a complete transaction and its
position before reporting that position as flushed in a standby status
update. A reconnect from `0/0` resumes after durable feedback. A
replication connection reserves 16 KiB for control commands and an extra
3 MiB while streaming. Idle command reads time out after 30 seconds. Send valid status updates
at least once every 60 seconds. A stalled stream loses its connection
and releases its active slot reservation. Its durable position survives.

After promotion, reconnect to the new primary with the same slot and
saved position. On expiry, stop the consumer and use an administrator
connection to issue `SELECT vedb_drop_logical_slot('vedb_123')` with
the actual slot name. Create another slot and repeat the snapshot.
Never reuse the old offsets on a restored history.

### Table privileges

Every login can create a table. Its creator owns it and initially has all
table privileges. Other logins start with none. Only the owner or an SQL
administrator can grant or revoke privileges, rename or drop a table.
An administrator can bypass all table checks and assign ownership to a
different login. No login is an administrator by default. Keep administrative
credentials separate from applications. This designation gives no authority
over peer or archive operations.

Use the [table privilege statements](postgresql-18.md#table-privileges)
on the primary. Keep role IDs stable through credential rotation, renames
and restore. Privileges belong to the ID. Removing a registry entry blocks
new logins but leaves the ID on disk. Transfer ownership and revoke grants
before retiring a role. End existing connections when removing a login or
changing its administrator status, which VEDB reads at authentication.

Without the registry, loopback clients share one development identity.
It can use unowned tables only, and cannot issue privilege statements.

### Rotate credentials

1. Mount the same file read-only on every voter. Independent copies or
   delayed updates can leave old passwords valid after failover.
2. Keep role IDs stable. Write and sync the replacement on the same
   filesystem, rename it over the registry and sync the parent directory.
3. Test a new connection. VEDB checks the verifier again before login
   succeeds. Missing, invalid or wrong-cluster files block new logins.
   Disconnect existing sessions to revoke their access.
4. For a certificate or key change, restart each server.

Never mix authenticated and development voters. The `sql-auth-required`
file prevents a directory from reopening without authentication. Older
versions ignore it, so block client access before a downgrade.

## Memory and disk limits

Use whole bytes or append a case-sensitive unit. For example, `64MiB`,
`67108864` and `67108864B` are equivalent. Binary units are `KiB`, `MiB`,
`GiB` and `TiB`. Decimal units are `kB`, `MB`, `GB` and `TB`.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `VEDB_NODE_BYTES` | Disabled | Total budget used at startup to cap SQL admission |
| `VEDB_RECOVERY_BYTES` | Required with a node budget | Memory withheld from SQL for recovery and replication progress |
| `VEDB_HEADROOM_BYTES` | Required with a node budget | Allowance for untracked memory such as runtime stacks and allocator overhead |
| `VEDB_SPILL_BYTES` | `64MiB` | Temporary file credits shared by sorts and grouped counts on both listeners |
| `VEDB_FOREGROUND_BYTES` | `64MiB` | SQL requests across both listeners, including queued work and streaming results |
| `VEDB_ENGINE_BYTES` | `512MiB` | Growth threshold for the in-memory log and heap |
| `VEDB_HEAP_BYTES` | `8MiB` | Shared live heap cache per voter |
| `VEDB_DIRTY_BYTES` | Half the heap cache, rounded down to at least one page | Maximum dirty frames before synchronous writeback |
| `VEDB_CHECKPOINT_BYTES` | `64MiB` | Separate staging budget for a local checkpoint, including up to 1 MiB for metadata |
| `VEDB_RECYCLE_BYTES` | Disabled | Target retained WAL size before attempting reclamation |
| `VEDB_WAL_BYTES` | `1GiB` | Retained journal threshold, including prior segments |
| `VEDB_DISK_RESERVE_BYTES` | `64MiB` | Filesystem space withheld from ordinary writes |

These thresholds control new work. Leave room for connections, recovery,
Raft, the runtime and the operating system. Replay can exceed the thresholds.

### Cap SQL admission across both listeners

Set `VEDB_NODE_BYTES` below the container memory limit. Set positive recovery
and headroom allowances using peak measurements for your workload, including
restart and catch-up under load. At startup VEDB subtracts the larger of the
engine and heap limits, then checkpoint staging, recovery and headroom. The
engine threshold already includes the heap. The remaining bytes cap
`VEDB_FOREGROUND_BYTES`. Startup fails if the reservations leave no room.
Without a node budget the existing foreground limit applies directly.

For example, with the default engine and checkpoint limits, a 608 MiB budget,
10 MiB for recovery and 14 MiB headroom leave 8 MiB for SQL. These numbers
illustrate the arithmetic. The cap withholds capacity from SQL admission.
It does not preallocate memory, guarantee recovery or enforce an RSS limit.

Sorts and grouped counts check cancellation between temporary records and
during merging. A pending filesystem operation may delay cancellation.
An unfinished run releases its disk credits on error. Finishing the query,
canceling it or closing the portal releases earlier runs and the workspace.

To measure the effect on short writes, build with `cargo build --locked`
and run `python tests/spill_pressure.py` in the PostgreSQL 18 test environment
with `psutil` installed. It exercises a slow reader, a lock waiter and 100
updates under a 960 KiB SQL cap for each operator. It measures sampled server
RSS, update p99 and the time from the cancellation request through draining
the response. The extra file descriptor count includes anonymous spill files
and may include other server activity. The script compares complete results
with PostgreSQL before cancellation and after retry. It then caps temporary
file credits at 13 runs, forces a competing query to fail with `53100` and
kills the server during each operator's merge. It checks for leftover files
and compares both queries with PostgreSQL after each restart.

## When the server runs out of space

| Symptom | Action |
| --- | --- |
| `53300` at login or during a request | Close idle sessions and retry with backoff. Reconnect if the request exhausted the shared memory budget. |
| `53100` | Roll back. Free space, add storage or raise the relevant limit and restart after checking capacity. **Never delete journal segments.** |
| Cluster requests stall | Check for a writable majority. Even primary reads write to the journal. Elections and cleanup need durable writes and may exceed the limits. |

Each listener allows 128 sessions and one extra startup task for cancellation.
Negotiation times out after 30 seconds. Raft reserves room for control
messages within 1 MiB inbound and 128 KiB per outbound peer. A voter logs
when it stops accepting data under pressure or falls over 1,024 entries
behind. Heartbeats and retries continue.

### Estimate capacity

- Each request reserves 192 KiB plus eight times its body length through
  the response to cover typed projections, binary and text conversion and
  queued frames. A prepared statement holds 16 KiB plus eight times the Parse
  size. A portal adds 16 KiB plus eight times its name and SQL lengths.
  It keeps the statement allocation even after Close.
  A heap sort reserves another 128 KiB and grouped counts reserve 320 KiB
  until the query reaches EOF or the portal is dropped. A suspended portal
  keeps its workspace. A grouped query with a heap sort holds both
  reservations. If the reservation fails the statement returns `53300`.
  Close unused portals to release their reservations.
  Sorts and grouped counts that spill reserve 128 KiB per run from a
  process-wide spill disk pool before opening anonymous files in the system
  temporary directory. Set `VEDB_SPILL_BYTES` to fit the space available on
  that volume. Only whole runs fit. A value below 128 KiB disables spilling,
  including zero. Queries that need more credits return `53100` immediately.
  Restarting the process creates a fresh pool. Reaching EOF or
  dropping the portal releases the files and credits.
  If a sort or group directory, spill buffer or merge row fails a checked
  allocation, the statement returns `53200`. An unfinished run releases
  its disk credits immediately. These checks cover selected workspace
  allocations. The process can still run out of memory elsewhere.
  Allow separate space for filesystem overhead and recovery. These credits
  do not measure free space or reserve blocks on the underlying volume.
- The engine estimates four times projected journal bytes plus 512 bytes
  per entry and the heap cache. Disk checks allow for dirty pages and one
  new page. Each writer reserves 8 KiB to finish its transaction. Recovery
  rebuilds this list and resolves writers one at a time. A full disk or
  sync failure can still block rollback or restart.

### Secondary indexes

VEDB automatically indexes the first smallint, integer or bigint field of
a relation. Equality and range scans recheck visible versions at candidate
homes. Duplicate keys can identify multiple homes. Updates retain older
keys, including across rollback. A change to another field leaves the
index entry in place.

Simple primary-key equality reads probe each indexed partition at bind.
With complete coverage and at most one candidate home, a miss visits no
heap pages and a visible hit reads one version directly into a scalar
result. The projection still checks the key against the visible version.
Ambiguous historical homes, incomplete coverage, grouping, ordering and
explicit limits retain the general scan path.

One server indexes up to 1,024 home pages, 2,048 entries per page and
65,536 entries overall. At capacity, queries recheck affected slots for
overlapping ranges or scan unindexed pages. To persist the index in redo
and backups, follow the [index rollout](upgrades.md#secondary-index-pages).
Until activation VEDB reconstructs the index from heap images.

### Inspect version retention

Single-batch
updates and deletes inspect at most 16 update pages in the metadata directory
and can replace one obsolete page. A replacement can check up to 64 home
tuples to remove obsolete integer keys. Original home keys, overflow
intervals and saturated global indexes retain conservative candidates.
Catalog and savepoint records retain their outcome dependencies.
Autocommit inserts can reuse vacant slots on the relation's tail page
when all read pins and frozen selections have drained. A vacancy probe
checks at most 16 versions per home and 1,024 versions per page. When
these limits prevent proving vacancy the insert appends instead.
Recycling follows write demand and leaves allocated files at their high
water mark. A long-lived reader or writer can still cause growth.

Use `SHOW vedb_heap` to inspect the local policy and counters.

- `horizon` and `horizon_age` give the oldest pinned position and its
  distance from the applied position in log entries. `oldest_reader` and
  `oldest_writer` identify blockers by position, with zero for none.
  `frozen_selections` counts handles to selections waiting for rechecks.
- `retained_bytes` and `reusable_bytes` estimate storage in 4 KiB update
  pages. `purge_backlog` counts eligible batches. Each inspection covers up
  to 512 batches and 1,024 home references. Compare `sampled_batches`
  with `total_batches`. Unsampled pages count as retained, so reusable
  space and backlog are lower bounds during large workloads.
  A page may only be
  recycled within its database and after all of the new batch's homes.
- `recycled_batches`, `reused_homes` and `replay_conflicts` count events
  since startup or checkpoint installation. The follower's
  `replay_delay_ms=0` policy immediately fences conflicting local readers.
  Discard partial results and retry the transaction on a fresh snapshot.

### Inspect the heap cache

Run `SHOW vedb_heap` to see page counts, current and peak resident and dirty
pages, pins, evictions, reads and writes since startup. Set both heap and
dirty limits in positive multiples of 4,096 bytes. The dirty limit cannot
exceed the heap limit.

Sessions share the cache. Scans reuse cold pages first and release pins
before waiting on clients. Each voter keeps a private `heap.v1` file.
Protect it like the journal. Embedded callers must release streaming
results before reopening the directory.

At startup, VEDB restores a local checkpoint or the original seed, applies
the committed suffix and repairs missing, stale or torn pages. Keep the
seed and **all** journal segments even after a heap sync. Reloads check the page's log
position and checksum. Only committed Raft entries change pages. They
can include inserts awaiting SQL commit. Followers preserve open writers
across restarts. A new leader aborts unresolved writers before serving SQL.

A failed write leaves the page in memory. An I/O error during apply stops
the voter. Restart it to recover. A failed scan returns an error even if
the client received some rows. The cache limit excludes the log, catalog,
page metadata, kernel cache and offline replay.

For [heap recovery](adr/013-recovery-and-torn-writes.md#local-heap-repair),
`reused` counts matching pages and `syncs` counts successful heap syncs.
VEDB syncs at checkpoints, after seed restore, after recovery and after
an apply batch brings pending images to at least 256. `first_images` counts each page's
first committed image per group, even across evictions.

### Choose data file I/O

`VEDB_DATA_IO` applies to both `heap.v1` and `index.v1`. Restart to change
the mode. Keep WAL, checkpoint envelopes and the data directory together.
Protect both data files like the journal. Both require exclusive ownership
and a single hard link.

* `buffered` is the portable default while volume validation is pending.
* `direct` requires Linux, reported `STATX_DIOALIGN` requirements compatible
  with aligned 4,096-byte operations and accepted `O_DIRECT` on both files.
  Startup fails if those checks fail. Use this mode for comparisons.
* `auto` tries direct mode and logs the selected mode. It falls back to
  buffered I/O on other platforms, unavailable alignment information,
  incompatible alignment or an unsupported direct flag. A runtime I/O
  failure still stops the operation.

WAL and checkpoint envelopes stay buffered. The local index file holds
the same sorted leaves as the in-memory secondary index in checkpoint
encoding, padded to a page boundary. At each heap sync VEDB compares
the file against the committed tree and repairs changed pages before
finishing the sync. Recovery reconstructs the tree from authoritative
history before checking the local file. Queries still use the resident
tree. Budget additional space for the local copy and its temporary
encoding during sync (under 3 MiB each at the current limits).

A direct flag alone cannot certify cache bypass or persistence. Follow
the [volume comparison](../deploy/kubernetes/data-io.md) before choosing
a mode. Earlier releases ignore the local index copy. On downgrade keep
the existing [format activation limits](upgrades.md#secondary-index-pages).

### Local restart checkpoints

Each voter attempts a checkpoint every 1,024 applied entries. Set
`VEDB_CHECKPOINT_ENTRIES` to an integer count or zero to stop new
checkpoints. Existing checkpoints still load. Size the staging budget for
one full image plus 1 MiB of metadata and leave disk space for the previous
copy during publication. Capturing and syncing an image pauses apply locally.
Watch for skipped checkpoint diagnostics if staging space runs low.

Protect `checkpoint.v1` like the journal. Startup checks the file, member
identity and journal history before restoring the heap and membership.
Before recycling, a missing file causes full replay from the original seed or empty state.
A damaged, mismatched or oversized file stops startup. Check the volume
identity and staging limit first. With the server stopped and the complete
original journal and seed available, move the suspect checkpoint aside
and restart. VEDB ignores interrupted writes in `checkpoint.tmp`.

### Journal recycling

Set `VEDB_RECYCLE_BYTES` below the WAL and engine growth thresholds, for
example `16MiB` with the defaults. This is a one-way storage upgrade.
Enable it only after upgrading every recovery binary. Preserve
`checkpoint.v1`, the numbered `.anchor`, the retained WAL and any seed
together. After recycling, a missing checkpoint stops recovery. Restore
from backup if the restart boundary is lost.

At a fully applied log tip the server syncs a complete recovery image and
switches to an empty WAL segment. This replaces periodic local checkpoints
after the first switch. Set the checkpoint budget high enough for the
entire database and metadata. Insufficient staging space stops growth.
An I/O failure during publication stops the voter. Removing
the setting stops future switches and preserves the existing boundary.

With archiving, configure a retained `VEDB_ARCHIVE_BASE` on all cluster
members. Keep it and its suffix available for recovery. Recycling waits
for verified contiguous upload through the applied tip. Standalone
servers can also verify from the beginning of history. Restart rechecks
coverage before upload resumes. Install an archive snapshot on a voter
missing the retained prefix. If the leader advances past the handoff,
retry with a newer snapshot.

Without archiving, every current voter must match the committed tip
before recycling. Restore connectivity to release that constraint.
Empty replacements cannot acquire retired history without a backup.
While uploads or followers lag, ordinary WAL, disk and engine admission
limits still apply. Set `VEDB_ARCHIVE_LAG_ENTRIES` to a positive maximum
distance between a proposed index and the verified archive frontier for
a separate admission limit. With this setting, growth waits for the first
verified frontier on startup. By default only resource limits apply.
Leave headroom for rollback and checkpoint staging.
Retry refused writes after the backlog clears.

## Observe replication and recovery

VEDB sends OTLP/HTTP JSON to a local collector by default. Configure
`OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` or another HTTP
loopback IP and port. The exporter appends `/v1/metrics` and `/v1/traces`.
Use a local sidecar for authenticated remote forwarding. An invalid endpoint
disables export with a diagnostic. Set `OTEL_SDK_DISABLED=true` to opt out.

Check `vedb.recovery.checkpoint` for the restored local index, or zero
when no local checkpoint loaded. `vedb.recovery.replayed` counts prior
entries applied after that point. All retained WAL is still scanned.

Compare `vedb.raft.committed` with `vedb.raft.applied` to diagnose delayed
replay. A lower `vedb.archive.verified` indicates archive lag. Check
`vedb.archive.known` and observation timestamps first. Export overload or
a disconnected collector increments `vedb.telemetry.dropped` and reports
the first loss and subsequent doublings to stderr. See the [v1 metrics
and spans](adr/023-observability.md#vedb-telemetry-vocabulary-v1).
