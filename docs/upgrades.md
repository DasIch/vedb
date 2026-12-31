# Upgrade an existing database

Check the format before starting a new binary. Keep a verified backup and
preserve the old volumes and tools. Stop every voter before converting files.

## VED1 journals

Follow the [offline conversion procedure](adr/024-format-upgrades.md)
for each volume. The command takes separate source and destination paths.

```sh
target/debug/vedb upgrade SOURCE TARGET
```

## VED2 journals

Check the peer version first. For VED4, follow the [rolling upgrade](#rolling-format-activation).
For transactional DDL, also follow the [catalog procedure](#transactional-catalog).
Authenticated deployments must follow the [table access procedure](#table-access).
The offline steps below apply to
clusters with peers older than VED4.

### Upgrade pre-VED4 peers

Upgrade the entire cluster together. The journal still uses VED2, but the
VED4 peer protocol prevents older and newer voters from forming a quorum
together. Cluster directories without a cluster ID are incompatible.

1. Stop writes. Verify that you can restore a backup and that the archive
   has no gaps through the last commit. Record the cluster ID, history ID
   and position. Stop every voter and disable automatic restarts.
2. Upgrade the servers and recovery tools together. Start the new servers
   on copies of the stopped volumes. Keep clients disconnected. The new
   reader accepts existing WAL and VEC1 and VEC2 checkpoints.
3. Check that the cluster has a majority and can serve reads before
   allowing writes. Keep the same archive history so you can restore
   by position across the upgrade.
4. After the first timestamped commit, [create and verify a new base](backups.md#create-and-verify-a-full-backup)
   for recovery by time. Record its position. Keep the previous base for
   recovery to an earlier point.

### When can I roll back?

**An archiving server can write a time fence even with no clients.**
The first fence in the log or the first VEC3 checkpoint makes a downgrade
to VED3 unsafe. Older VED2 peers also cannot read timestamped commits
or VEC2 checkpoints.

If interrupted before that boundary, stop every voter and retry from
the saved volumes. Afterward, use the upgraded recovery tools. Going
back to the saved volumes loses every write made since the upgrade.

## Rolling format activation

Use this procedure for a three-voter VED4 deployment. Keep transactional
DDL disabled in clients until the catalog upgrade is complete. The [reader matrix and encoding](adr/024-format-upgrades.md#rolling-format-epoch-2)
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

## Transactional catalog

The first `ALTER TABLE ... RENAME TO`, `DROP TABLE`, or transactional
`CREATE TABLE` changes the durable format. This includes CREATE over the
extended protocol, which uses an implicit transaction. Unauthenticated simple autocommit
CREATE with a single int4 column retains its previous encoding until this switch. The switch is
independent of format epoch 2 and applies to standalone deployments too.

1. Withhold these operations while upgrading. Retain the new executable
   as the recovery tool and verify an isolated restore of an existing
   base. Replace all voters, keep membership stable and check replication.
   The primary requires successful append responses from both other
   catalog-capable voters in its current term before the first change.
   If a voter is missing or still running an earlier release, a first
   catalog change can fail with `0A000`. Check the rollout before retrying.
2. **The last safe downgrade point precedes the first catalog proposal.**
   An uncommitted append can prevent an older executable from opening the
   volume. Rolling back the SQL transaction does not undo the switch.
   If interrupted, restart with the upgraded binaries and allow Raft to
   resolve the log. Never truncate the journal to downgrade.
3. Keep the existing history and contiguous WAL. Verify recovery across
   the first mixed transaction from a retained base, then publish and
   verify a new base. Keep the upgraded tools through the retention window.

See [ADR 024](adr/024-format-upgrades.md#transactional-catalog-records)
for the peer, journal and base encodings.

## Typed rows

This is a rolling upgrade. Follow the [catalog procedure](#transactional-catalog)
first. During deployment, withhold CREATE except for single int4 tables and
keep all inserted values non-NULL. Upgrade every voter and recovery reader,
verify an isolated restore of an older backup and allow both peers to
acknowledge replication in the current leader term. Until then the first
typed write may return `0A000`.

**The last safe downgrade point precedes the first typed proposal.** Creating
a table with multiple columns or a non-int4 type, or inserting NULL into a
single int4 table, switches the format. This includes standalone servers.
An uncommitted append can block downgrade. SQL rollback cannot restore
compatibility. After interruption restart with upgraded binaries, retain
the contiguous WAL and matching recovery tool and verify a new base.
Earlier bases can cross this boundary in the same history using the new
reader. Never truncate the journal to downgrade.

Before upgrading, check for legacy columns named `true`, `false` or `null`.
A bare projection of the matching name on these tables still reads the stored
integer. Use `SELECT *` to export these rows and recreate the table with a
different column name before relying on SQL literals. New tables reject these
three names.

See [ADR 024](adr/024-format-upgrades.md#typed-heap-pages) for the encodings.

## Table access

Keep clients disconnected during this upgrade. Older voters serve tables
without checking privileges. The first authenticated CREATE or access
change, including an uncommitted proposal, ends safe downgrade. Older
servers and recovery tools cannot read the new records. This also applies
to standalone databases.

1. Save a verified backup and the matching role registry. Retain the new
   recovery reader and upgrade every voter. The first access change
   requires both other voters to acknowledge support in the leader's term,
   even on clusters already using the transactional catalog. Retry
   `0A000` after all voters are available and caught up.
2. On upgraded voters provision the same [registry](server.md#create-the-login-registry).
   Earlier readers reject the optional `admin` field. Existing tables
   have no recorded owner. Ordinary authenticated logins lose access by
   default. Use an explicitly designated SQL administrator on the primary
   to assign each table with `ALTER TABLE t OWNER TO app`, then grant the
   privileges needed by other logins. Verify access on both listeners.
3. Reopen traffic and verify a restore across the change. Retain the new
   reader for the full backup window. After an interrupted rollout, resume
   with compatible binaries. Returning to saved pre-upgrade volumes loses
   subsequent writes and restores the former unrestricted access policy.

## Check credentials

Replace legacy `VEDB_ARCHIVE_*_NETRC` settings with [AWS SDK credentials](backups.md#s3-access).
Older binaries ignore the [SQL authentication marker](server.md#rotate-credentials)
and cannot open TLS peer identity files. Keep clients disconnected during a rollback.

## Database namespaces

Upgrade every voter and recovery reader before issuing `CREATE DATABASE`.
The first proposal requires namespace reader acknowledgments from both peers
in the current term. A missing acknowledgment can cause `0A000`. The first
append and subsequent traffic after application use VEDA. Catalog checkpoints
record database creation and retirement in commit order.

The last safe downgrade point precedes that first proposal, including on
standalone installations. Dropping every new database does not reverse the
switch. Keep the upgraded tools, verify restore across the first CREATE and
publish a fresh base.

## Row updates

Before the first UPDATE, upgrade the recovery reader and every voter.
Keep updates disabled at the client while rollback remains necessary.
The primary rejects a nonempty UPDATE with `0A000` until every voter has
advertised support in its term. Older readers cannot consume the first
proposal, even if its transaction rolls back. After that point, recover
with a current executable or restore an earlier backup to a separate
history and reconcile subsequent writes. Readers must support both
[typed pages and update records](adr/024-format-upgrades.md#row-updates).

## Row deletion

Before issuing DELETE, upgrade the recovery reader and every voter, even
if the cluster already supports UPDATE. The primary rejects nonempty
deletes with `0A000` until every voter advertises support in its term.
The first [deletion record](adr/024-format-upgrades.md#row-deletion)
prevents downgrade, including when its transaction aborts. Use an upgraded
reader for recovery or restore a backup from before that record on a
separate history and reconcile subsequent writes.

## Numeric columns

Roll out the new binary to all voters and recovery readers before creating
numeric columns, even on a cluster already using typed rows. Verify an
isolated restore of an earlier backup and retain the new reader through the
retention window. Continue using the old SQL subset until every voter has
acknowledged replication in the current term. Earlier CREATE attempts on
an upgraded primary can return `0A000`.

The last safe downgrade point precedes the first numeric CREATE proposal.
An uncommitted append can preclude downgrade even if SQL later rolls back.
Use upgraded binaries to restart after interruption. Restore earlier bases
with a contiguous suffix and the new reader in the same recovery chain.
Verify a fresh backup after activation.

## Timestamps

Upgrade recovery tools and all voters before the first CREATE containing
`timestamp` or `timestamptz`. Voters require the temporal reader capability
even if typed tables already exist. During a rolling upgrade the new
primary rejects incompatible CREATE with `0A000`. Existing typed tables
remain usable. Standalone servers activate the format on first use.

Treat the first temporal CREATE proposal as the downgrade boundary,
even if the transaction rolls back. Earlier binaries cannot read the new
descriptors or join an activated cluster. Keep a verified pre-activation
backup for rollback, which loses later writes. Prefer a forward fix.

## Sequences

Follow the [typed heap procedure](#typed-rows) and withhold
CREATE SEQUENCE and identity declarations during rollout. Upgrade all
voters, standalone servers and backup readers. The first declaration
requires acknowledgments from both peers in the current term. If it
returns `0A000`, verify the deployed versions and replication before
retrying.

The final safe downgrade point precedes the first sequence or identity
proposal. Even a transaction that rolls back can leave unreadable records
for earlier binaries. Keep the new recovery reader and verify a new base
plus suffix restore. After interruption restart with compatible binaries.
Restoring an older backup to downgrade can lose subsequent writes and
reuse values already issued to clients. Fence the original cluster and
reconcile external identifiers before using a restored history.

See [ADR 024](adr/024-format-upgrades.md#sequence-reservations) for formats.

## SQL schemas

Upgrade the recovery reader, standalone servers and every voter before using
`CREATE SCHEMA`. The primary requires schema support from both peers in the
current term. A rolling upgrade can return `0A000` until both acknowledge.

The first schema proposal can leave catalog keys unreadable by older
binaries even after rollback. Stop before that proposal to retain downgrade
support. After activation use a forward fix or restore a verified earlier
backup and reconcile subsequent writes.

## Secondary index pages

This switch is independent of format epoch 2. Run it separately from
other upgrades. Keep the same cluster, archive history and contiguous WAL
throughout. Verify the [reader and storage requirements](adr/024-format-upgrades.md#secondary-index-pages).

1. Keep `VEDB_ACTIVATE_INDEX_READER` unset. Install the new voters one at
   a time and upgrade every recovery tool. Transfer leadership and verify
   reads and writes while the old format is still in use. Test an isolated
   restore of a retained base and record its history and position.
2. Allow space for index pages in checkpoints, backups and restore staging.
   Retain an immutable executable copy of the new build on each host and
   wherever restores run for the whole retention window.
3. Restart one voter at a time with
   `VEDB_ACTIVATE_INDEX_READER=/path/to/retained/vedb`. Each host checks
   that the executable matches its server. The last safe downgrade point
   is **before starting the final opted-in voter**. For a standalone
   server the boundary is before its first opted-in start.
4. Let the voters catch up with stable membership. Issue `SELECT 1` on
   the primary for a fresh barrier and check all logs for
   `applied secondary index format at index`. Record the position.
   If interrupted, retain the upgraded binaries and resume the rollout.
   Never truncate WAL to undo an activation. An uncommitted activation
   can already prevent downgrade.
5. Verify an isolated restore from the old base through an indexed update,
   then create and verify a new base. Restore targets on either side of
   the switch with the new reader. After activation has applied on all
   voters, the setting can be removed on future restarts.

## Unique constraints

Install the upgraded recovery tools, standalone servers and all voters
before creating a table with a primary key or unique constraint. Until
both peers confirm support in the current term the primary returns
`0A000` for the first such definition. No index activation is required.

The last safe downgrade point is before the first constrained CREATE
proposal, even if its transaction later aborts. Thereafter use a forward
fix or restore an earlier verified backup and reconcile subsequent writes.

## Savepoints

Upgrade every voter, backup and recovery tool before issuing the first
`SAVEPOINT` on a primary. Even a transaction that rolls back leaves
[durable markers](adr/024-format-upgrades.md#savepoints). The primary
checks that all three voters advertise support before first use.
A replica serving read-only SQL keeps savepoints local.

After the first marker, earlier readers cannot replay the journal, restore
later bases or join the cluster. Keep the upgraded readers. To return to
an earlier binary, restore a verified backup and replay only through the
position before the first marker, losing subsequent commits.

## Collated indexes

Install matching recovery tools and upgrade every voter before proposing
the first collated table. Keep this build throughout backup retention.
Older readers cannot follow the new history even if the CREATE aborts.
After the first proposal use a forward fix or restore an older verified
backup and reconcile subsequent writes.

```sql
CREATE TABLE labels (label text COLLATE vedb_ascii UNIQUE);
ALTER TABLE labels UPGRADE COLLATION;
ALTER TABLE labels VALIDATE COLLATION;
```

The initial version compares UTF-8 bytes. Version 2 maps ASCII A through Z
to a through z before comparison and leaves all other bytes unchanged.
Both tables of rules are built into the executable and independent of the
host locale. Stored text keeps its original spelling.

Run each ALTER separately in autocommit. UPGRADE switches reads to version
2 and disables indexed ranges and writes. VALIDATE scans current rows,
checks uniqueness and publishes version 2 for the index in one catalog
change. A collision returns 23505 and leaves writes fenced. Run
`ALTER TABLE labels REVERT COLLATION` to restore version 1, correct
conflicting values and repeat both steps. REVERT is available only while
validation is pending. Other bytewise tables remain usable.

This release admits a single text column with the unique declaration
shown above. Joins and version 2 grouping are unsupported. Writers share
one exclusive key grant. The derived index scans up to 64 home pages and
4096 slots including historical inserts. Keep the table within both limits.

## Incremental reclamation

Upgrade restore tools, archive readers, replacement images and every
voter before sustained write churn. Keep the prior backup and verify a
restore first. A standalone database can start recycling immediately.
A cluster keeps appending during the upgrade until every voter advertises
support. A single update, delete or insert can then activate the
[reclamation format](adr/024-format-upgrades.md#incremental-reclamation)
automatically. Older readers cannot process VEDL frames, the new redo or
VEP1 checkpoints. After activation, roll forward with compatible binaries.
Restoring the pre-upgrade backup to older binaries loses subsequent writes.

## Overflow payloads

Upgrade the recovery reader, all voters and any learners before enabling
writes that can create overflow payloads. INSERT and UPDATE can activate
the format when a text or bytea field exceeds 3,072 bytes or the combined
tuple exceeds 3,956 bytes. Updating a neighboring column can re-encode
an existing inline value into chunks. Test recovery from an
older base with the upgraded reader. Keep large writes disabled during
leadership transfers until every voter is upgraded. An upgraded leader
can return `0A000` while waiting for current-term reader acknowledgements.

The last safe downgrade point precedes the first overflow proposal,
including an insert or update that rolls back. After that point, use
only [VEDM-compatible readers](adr/024-format-upgrades.md#vedm-overflow-payloads)
for replication, restart and restore. Preserve the old chain and matching
reader for earlier targets.

## Transactional column changes

Before using ADD COLUMN with an integer default or ALTER COLUMN TYPE,
upgrade every voter, learner, deployment image and recovery tool. Test
the new recovery reader on a copy of the pre-upgrade base. A mixed
cluster continues using the prior format for existing operations.
The leader can report `0A000` until it receives all voter acknowledgements.

The last safe downgrade precedes the first altered descriptor proposal,
even for a transaction that rolls back. After that point use
[VEDN-compatible binaries](adr/024-format-upgrades.md#vedn-transactional-column-changes)
for replication, restart and restore. The same archive chain supports
recovery from an older base through the transition with the new reader.
Restoring the pre-upgrade backup to old binaries loses later commits.

## Range partitions

Upgrade every voter, learner and restore tool before using partitioned
DDL. Verify recovery from a pre-upgrade base first. Ordinary tables keep
the existing format. Partitioned DDL may return `0A000` until every
voter has acknowledged support in the current term.

The last safe downgrade precedes the first partition descriptor proposal,
even if the transaction aborts. Use [VEDO readers](adr/024-format-upgrades.md#vedo-local-range-partitions)
for restart, replication and recovery through that point. Keep the
pre-upgrade base and matching tools for earlier targets. Returning to
that base discards subsequent commits.

## Logical capture

Capture adds complete row values to WAL, including sensitive values that
can outlive their heap versions. Apply the same access controls to archives
and retained bases. Allow for increased journal traffic and replication
load. A single physical batch can carry up to 48 KiB of logical input.
Larger batches fail before proposal with SQLSTATE 54000. Split wide
updates or deletes into smaller statements within the same transaction.

1. Leave `VEDB_ACTIVATE_LOGICAL_READER` unset while upgrading voters and
   recovery tools. Transfer leadership, test ordinary traffic and restore
   a retained base on an isolated server. Keep an executable copy of
   this build for the entire retention window.
2. Restart voters one at a time with
   `VEDB_ACTIVATE_LOGICAL_READER=/path/to/retained/vedb`. Each voter
   checks the copy against its own executable. Downgrade is safe only
   before starting the final opted-in voter or the first opted-in
   standalone server. An uncommitted activation may already be durable.
3. With all three voters caught up and membership stable, drain writers
   and run `SELECT 1` on the primary. Check every voter log for
   `applied logical capture at index` and record that index. The setting
   may be removed after activation. Keep upgraded binaries if interrupted.
4. Keep the same history and contiguous WAL. With the new reader, verify
   recovery from the retained base to a commit on each side of activation,
   then publish and restore a new base. See [the format decision](adr/024-format-upgrades.md#vedp-logical-capture).

### Local capture cost

Run `./scripts/with-resources timing ./scripts/with-sccache cargo test --lib logical_capture_cost -- --ignored --nocapture`
to compare 1,000 durable autocommit key updates after 50 warmup updates
on a fresh standalone database per mode. One debug build on macOS 27.0.1
arm64 measured 4,175,851 WAL bytes and 11.033 ms p99 with capture off,
then 4,240,853 bytes and 12.668 ms with capture on. The increment was
65,002 bytes and 1.635 ms p99 in that run. The row had one int4 key and
five bytes of text. Replication, wider rows and concurrent writers were
outside this measurement.

## Unlogged tables

Before the first CREATE UNLOGGED TABLE, upgrade every voter, learner and
recovery tool and verify replay from a pre-upgrade base. An older voter
can prevent activation with SQLSTATE `0A000`. The last safe downgrade
precedes the first unlogged catalog proposal, even if it later aborts.
Use [VEDQ readers](adr/024-format-upgrades.md#vedq-unlogged-tables)
for subsequent restart, replication and recovery. Restoring an earlier
base to older software loses later commits. The archive chain continues
through activation with the upgraded reader. Restores start with empty
unlogged tables. Never copy `unlogged.clean` into a restored volume.
