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
Standalone servers keep their write format. The offline steps below apply to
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

Use this procedure for a three-voter VED4 deployment. Standalone servers
keep their existing write format. The [reader matrix and encoding](adr/024-format-upgrades.md#rolling-format-epoch-2)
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

## Check credentials

Replace legacy `VEDB_ARCHIVE_*_NETRC` settings with [AWS SDK credentials](backups.md#s3-access).
Older binaries ignore the [SQL authentication marker](server.md#rotate-credentials)
and cannot open TLS peer identity files. Keep clients disconnected during a rollback.
