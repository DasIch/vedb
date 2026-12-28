# Back up and restore VEDB

VEDB can copy its write-ahead log (WAL) to S3. A full backup, or **base**,
captures the database at one log position. To recover, VEDB loads a base
and replays later entries into a new three-voter cluster.

**Uploads happen after Raft commits and can lag behind SQL.** Verify the
archive before relying on it. Uploading never frees local journal space.
See [disk limits](server.md#memory-and-disk-limits).

## Enable archiving

Build from the repository root. The examples use a standalone server,
an existing empty bucket and sample IDs. Use your own values.

```sh
cargo build --locked
export PATH="$PWD/target/debug:$PATH"
export VEDB_ARCHIVE_BUCKET=vedb-example
export VEDB_ARCHIVE_CLUSTER=17
export VEDB_ARCHIVE_HISTORY=9
```

Choose stable nonzero numeric IDs and a fresh history for every independent
bootstrap. Clustered servers use `VEDB_CLUSTER_ID`. Set `VEDB_ARCHIVE_CLUSTER`
to that value for offline commands. Use the same bucket and history on
every voter. Configure access before starting the servers.

### S3 access

- **AWS** — Use a workload role, AWS credentials in the environment or an
  `AWS_PROFILE`. Set the region in the profile or `AWS_REGION`. The AWS SDK
  refreshes credentials and retries within a ten-second transfer deadline.
  If set, `AWS_MAX_ATTEMPTS` must be a positive integer.
- **Custom S3** — Set `VEDB_ARCHIVE_ENDPOINT` to an HTTPS origin with a DNS
  name or IPv4 address and optional port. This selects path-style access
  and overrides endpoint discovery and emulator settings. Override the
  signing region with `VEDB_ARCHIVE_REGION`. For a private CA, set `AWS_CA_BUNDLE`.
- **Local tests** — Set `VEDB_TEST_EMULATOR_PORT` to the loopback emulator
  port and `AWS_CA_BUNDLE` to its `ca.pem`. This uses dummy credentials.
  Unset the emulator port for AWS. See [archive tests](testing.md#archive-tests).

Use HTTPS and separate credentials for each role.

| Process | Object permissions |
| --- | --- |
| Voter | Read and conditionally create WAL, read the configured retained base |
| Offline backup | Read history, conditionally create bases and manifests |
| Inspection and restore | Read history and list the dedicated bucket to distinguish absent keys |

Adapt the [IAM identity policy examples](../tests/fixtures/archive-policies.json)
to the dedicated bucket and history. Apply one policy per role without
additional grants. The examples require [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html)
and grant no deletes. The upload example allows readback of retained base
2 and its manifest. Replace both keys with the exact `VEDB_ARCHIVE_BASE`
position, or remove those grants when no retained base is selected.
For restored voters publishing a seed, also allow read and conditional
create of the two exact seed keys, `<cluster>/<history>/<seed>.base` and
`<cluster>/<history>/<seed>.manifest`. They republish that seed on restart.

## Check the archive

Run these commands on an offline host with the same archive settings.
They open no SQL listener and need no voter files. Replace the sample
positions and query with ones from your archive.

```sh
vedb archive-position
vedb archive-replay 4 'SELECT answer FROM numbers'
```

Each voter creates objects under `<cluster>/<history>/<index>.wal` and
checks the bytes it reads back. It can verify up to 15 entries beyond a
failed upload while retrying. Conflicts appear on stderr. Only entries
before the first gap count toward the verified position.

`archive-position [BASE]` verifies the named base or `VEDB_ARCHIVE_BASE`.
Without either, it starts at the beginning of the log. A gap stops the
scan. Corruption or an invalid base fails the command.

| Field | Meaning |
| --- | --- |
| `position` | Last consecutive verified entry. This can include read barriers and unfinished transactions. |
| `base` | Verified full backup used for this check |
| `restorable_commit` | Latest verified SQL commit after the base |
| `utc_from_us`, `utc_through_us` | Inclusive recovery interval in Unix microseconds |
| `observed_us` | Inspection time |
| `base_age_us` | Time since the base's latest database timestamp, independent of upload time |

Missing values print as `unknown`. Select a base to verify restore targets.
A clock that moves backwards can make the age unknown. Replay fails on
gaps through the requested position. It reports open writers but hides
their rows until commit.

## Create and verify a full backup

The first command below builds a base at entry 3 with an 8 MiB memory
budget. The next two read that base alone and then with entries 4 and 5.

```sh
vedb archive-backup 3 8388608
vedb archive-replay 3 3 'SELECT answer FROM numbers'
vedb archive-replay 3 5 'SELECT answer FROM numbers'
```

To make a new independent base at 5 from base 3, supply both positions.

```sh
vedb archive-backup 3 5 8388608
vedb archive-replay 5 5 'SELECT answer FROM numbers'
```

Without an explicit starting base, backup and replay require the entire
log from bootstrap. With a base, they check the manifest, identity,
position, length and checksums before reading later entries. The builder
creates the base, reads it back, publishes its manifest and reloads it.
Retry an interrupted command with the same arguments. Conflicting objects
are never overwritten.

The last backup argument limits staging in bytes. Allow 128 KiB for
scratch space, 36 bytes per encoded checkpoint byte and 256 bytes per
WAL byte for one entry at a time, plus space for checkpoint growth.
Increase the budget if the build fails. `peak_staging_bytes` reports the
highest estimate. Allow extra memory for the runtime, allocator and SDK.

### Retain a newer base

Keep the old base and WAL until the new backup passes verification and
your retention policy allows removal. Before expiring any archive prefix,
set `VEDB_ARCHIVE_BASE` to the verified position on **every voter** and
restart them. Each voter must catch up and match the backup to its local
history before uploads resume. SQL continues during retries. Allow memory
for a second replay and ensure `VEDB_RESTORE_BYTES` fits the checkpoint.

Keep all WAL after the retained base and compatible recovery tools.
Reset the base setting when changing histories. Without it, a restart
rechecks from entry one or republishes the restore seed and continues
from the following entry.

## Restore a cluster

### Choose a commit

With archiving enabled, run `SHOW vedb_last_commit` on the **same connection**
immediately after a successful autocommit write or `COMMIT`. Save the
cluster, history and position before returning the connection to a pool.
Reads, other sessions and time fences leave this value intact. A new
session, disabled archiving, `BEGIN`, rollback, a statement error or a
read-only commit leaves no usable position.

If the commit reply was lost, reconnecting or subtracting a barrier from
the applied index cannot identify that commit. Check the data first.

Keep the source archive settings. Choose a verified base strictly before
the desired SQL commit. A read barrier, provisional insert or rollback is
invalid. For example, verify coverage from base 4, then restore through
commit 10 into an empty or absent directory with three free peer ports.

```sh
vedb archive-position 4
vedb archive-restore 4 10 recovered 6201,6202,6203
```

The command verifies all required entries before creating voter files.
It aborts unfinished transactions in the recovered checkpoint. If
interrupted, retry in another empty directory.

### Choose a time instead

Use a base at or before the target time. This example includes all commits
through 2023-11-14 22:13:20 UTC, expressed in microseconds since the Unix epoch.

```sh
vedb archive-restore 4 utc-us:1700000000000000 recovered 6201,6202,6203
```

Leader timestamps never decrease but may repeat or differ from wall
time. Use a position to separate ties. VEC1 bases support positions only.

A commit at time T proves coverage through the preceding microsecond.
A time fence at T proves coverage through T itself, since all later
commits must have a later timestamp, even after an election. Restore
checks consecutive entries until it finds that proof. Otherwise it
reports the last verified time and refuses the restore.

`VEDB_ARCHIVE_FRESHNESS_MS` sets the desired lag (default 60000, minimum
1000). The leader samples time every third of the interval. If the previous
sample still lacks coverage, it proposes a fence. Each fence costs one WAL
entry and one object. Quorum loss, low space or slow uploads can delay it.

### Start the restored voters

Keep the old cluster isolated. Save the **new** cluster and history IDs
printed by restore. In a fresh shell, set `VEDB_CLUSTER_ID` and
`VEDB_ARCHIVE_HISTORY` to those values. Configure the bucket, credentials,
CA and binary path again. For authenticated SQL, provision the
[registry](server.md#create-the-login-registry) with the new cluster ID.
Use the same peer list passed to restore. This local example uses loopback.

```sh
export VEDB_PEERS=6201,6202,6203 VEDB_BOOTSTRAP=0
export VEDB_ARCHIVE_CLUSTER="$VEDB_CLUSTER_ID"
for i in 1 2 3; do
  VEDB_NODE_ID=$i VEDB_DATA_DIR=recovered/$i VEDB_PORT=$((5500+i)) vedb &
done
wait
```

VEC4 checkpoints preserve [format epoch 2](upgrades.md#rolling-format-activation) across restores.
Keep each `seed` file with its journal. The new history starts with that
seed as its first base. Supply its position explicitly to backup and replay.
`VEDB_RESTORE_BYTES` (default 64 MiB) limits each input base, output
checkpoint and startup seed. Allow extra memory for replay and transfers.

If a restored voter loses its volume, keep the surviving majority running.
[Install an archive snapshot](cluster.md#install-an-archive-snapshot) in
the same cluster and history before starting a replacement learner.
