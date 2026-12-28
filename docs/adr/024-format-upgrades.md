# ADR 024: Format upgrades

Status: Accepted · Area: Operations

## Decision and rationale

Version consensus commands, WAL, pages and backup formats. Separate software deployment from format activation. Classify each format change and declare its last safe downgrade point and PITR boundary before rollout.

- **Rolling-compatible:** New binaries read the old format and keep writing it during mixed-version operation. Activate the new format through a Raft-committed capability epoch after checking voter and recovery-tool compatibility. Keep recovery readers for the retention window. Incompatible binaries must refuse participation after activation.
- **Migration-required:** Quiesce writes and perform a coordinated offline migration when mixed-format operation is unsafe. Verify a restorable pre-migration backup and archive through the cutover. If migration starts a new recovery chain, retain the old chain and matching recovery tooling for pre-cutover targets and create and verify a new base before reopening writes. Record the history and position on each side so operators can select the right chain.

## Alternatives considered

Automatic conversion at process startup can strand older voters. Requiring every format change to be online imposes mixed-format support even for rare incompatible rewrites.

## Review gate

During a mixed-version rollout, transfer leadership and confirm writes stay in the old format until activation. Restore from an old base through new WAL and reject incompatible downgrade before writing. For an offline cutover, interrupt the migration, exercise the documented recovery path, and restore independently to targets on both sides of any chain boundary.

## References

- <https://raft.github.io/raft.pdf>
- <https://www.postgresql.org/docs/18/continuous-archiving.html>
- <https://github.com/zalando/postgres-operator/blob/master/docs/administrator.md#minor-and-major-version-upgrade>

## VED1 to VED2 is migration-required

VED2 changes the WAL magic and prefixes every Raft peer frame with the same
four bytes. A VED1 receiver reads that prefix as an oversized message.
A VED2 receiver requires the prefix before reading the length. Mixed voters
cannot replicate or vote together. Keep the old deployment fenced throughout
cutover because two independent quorums could otherwise accept writes.

1. Quiesce clients, stop all voters and disable automatic restarts. Archive
   every complete data directory through cutover, including member identities.
   Record the cluster and member IDs, binary version, final WAL segment and
   byte offset per volume. Verify recovery from copies with the old binary
   on an isolated network. Keep the originals and matching tools.
2. Run `vedb upgrade /path/to/old /path/to/new` on each stopped volume
   using the new binary and a fresh destination. The converter locks the
   source, preserves Raft terms, indexes, membership and transaction outcomes,
   and omits only an incomplete final frame. If interrupted or unsuccessful,
   discard the destination and retry from the intact source. Never remove
   `incomplete.wal` manually.
3. Before allowing writes, archive the converted volumes as a new base.
   Record the corresponding VED2 positions and verify an isolated restore
   with the new binary, including election and committed row visibility.
   Point every `VEDB_DATA_DIR` at its converted volume with the same peer
   configuration. Start all members with the new binary and reopen traffic.

The last safe rollback is before accepting writes on VED2. Stop all new
processes and restart the entire old deployment from its VED1 volumes.
Older binaries reject VED2 frames. No reverse conversion is provided.
WAL byte offsets change, so keep separate recovery chains. Use the old
base, archive and reader for pre-cutover restores and the verified VED2
base and VED2 archive thereafter. Never splice segments across the boundary.
VEDB currently replays whole journals and has no arbitrary PITR selector.

### VED2 encoding

The checksummed frame body remains a length-delimited Raft hard state and
entries. Empty normal entries remain no-ops and membership entries retain
their Raft encoding. Nonempty normal entries begin with command version 1
and an opcode, each one byte. All integers below are little-endian u64.

| Opcode | Body in order |
| --- | --- |
| 1 | Database ID, page number, versioned page |
| 2 | Database ID, page number, versioned page, writer ID |
| 3 | Writer ID to commit |
| 4 | Writer ID to abort |

A versioned page starts with one version byte (1), followed by the original
4096-byte image with LSN, count, relation and column names, slots and tuples.
Only the offline VED1 reader interprets legacy lengths and suffixes, including
images without database IDs. Unknown versions fail recovery before tail
repair or campaigning, even in an uncommitted suffix.
