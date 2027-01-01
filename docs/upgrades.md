# Changing VEDB builds

VEDB currently supports one build across a deployment. Use matching binaries
for voters, learners, standalone servers and recovery tools. Peer frames use
`VEDR`. Receivers reject other prefixes before reading a message body.

## Changing builds

There is no backward compatibility guarantee for data directories,
checkpoints, WAL or backups. Mixed-version rolling upgrades are unsupported.
A matching peer prefix alone does not establish that two builds are compatible.

1. Stop writes and verify a recovery copy with the original build. Preserve
   that build, the original volumes, the login registry and the archive.
2. Stop all voters and disable automatic restarts. Keep the old deployment
   fenced. Start the new build with fresh directories and a new archive
   history. If data must survive, export it before shutdown and verify the
   imported rows and privileges before reopening traffic.
3. Exercise reads, writes, leadership transfer and restart. Create a
   [base](backups.md) and verify recovery with the new toolchain.

Returning to the saved deployment loses writes made since the cutover.
Never truncate a journal to force it to open. The standalone `upgrade`
command is a specific VED1 journal converter and cannot migrate arbitrary
older installations.

## Optional features

All voters already support the same SQL features. Ordinary DDL, DML and
reclamation require no per-feature reader negotiation. Three optional
changes to the contents of the log have explicit activation records.

| Option | Effect | Scope |
|---|---|---|
| `VEDB_ACTIVATE_FORMAT_2_READER` | Checked commit records | Cluster |
| `VEDB_ACTIVATE_INDEX_READER` | Persist secondary index data | Cluster or standalone |
| `VEDB_ACTIVATE_LOGICAL_READER` | Record logical input | Cluster or standalone |

Set the option to the path of a retained executable copy of this build.
Each server compares the copy with its own executable at startup. Keep
that copy available for the recovery window. On a cluster, configure all
three voters and let them catch up with stable membership. Issue
`SELECT 1` on the primary to supply a fresh barrier if needed. Activation
requires acknowledgements for the same log prefix and sufficient journal
space. Check the applied index in each server log before removing the
setting on subsequent restarts. A committed activation persists across
restart and recovery. Verify restores to both sides of the activation.

## Secondary index pages

Allow space for index pages in checkpoints, backups and recovery staging.
Until activation the engine rebuilds the index from heap images. After
activation, verify an indexed update and restore a newly created base.

## Collated indexes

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

## Logical capture

Capture adds complete row values to WAL, including sensitive values that
can outlive their heap versions. Apply the same access controls to archives
and retained bases. Allow for increased journal traffic and replication
load. A single physical batch can carry up to 48 KiB of logical input.
Larger batches fail before proposal with SQLSTATE 54000. Split wide
updates or deletes into smaller statements within the same transaction.

Drain writers before activating capture. Verify that every voter logs
`applied logical capture at index` and record that index.

### Local capture cost

Run `./scripts/with-resources timing ./scripts/with-sccache cargo test --lib logical_capture_cost -- --ignored --nocapture`
to compare 1,000 durable autocommit key updates after 50 warmup updates
on a fresh standalone database per mode. One debug build on macOS 27.0.1
arm64 measured 4,175,851 WAL bytes and 11.033 ms p99 with capture off,
then 4,240,853 bytes and 12.668 ms with capture on. The increment was
65,002 bytes and 1.635 ms p99 in that run. The row had one int4 key and
five bytes of text. Replication, wider rows and concurrent writers were
outside this measurement.
