# ADR 014: Checkpoint and log truncation

Status: Accepted · Area: Persistence

## Question

When is local history disposable?

## Recommendation and rationale

Publish durable checkpoints with redo start, transaction and undo metadata; produce consensus snapshots at a known applied index. Compact only after recovery dependencies and required archive uploads are satisfied; bootstrap laggards from snapshots.

## Alternatives not recommended now

Waiting for every follower pins unbounded logs; treating checkpoint completion as archive completion can break PITR.

## Review gate

Disconnect a follower and pause archive uploads through a checkpoint. Verify unarchived WAL survives restart and backpressure precedes disk exhaustion. Resume uploads, verify continuity, compact, and bootstrap the lagging follower from a snapshot. Independently restore through a transaction committed during the outage.

## References

- <https://raft.github.io/raft.pdf>
- <https://www.postgresql.org/docs/18/wal-configuration.html>
- <https://www.postgresql.org/docs/18/continuous-archiving.html>

## Accepted amendment: archive-backed Raft snapshot installation

Use retained Raft entries directly when they cover the gap. After compaction, bootstrap from a verified base in object storage and, if needed, contiguous archived entries up to an agreed handoff index, then continue with the leader’s retained suffix. Publish or retain trustworthy index, term, committed configuration and cluster/history identity at the install boundary; SQL redo alone does not encode membership. Before compaction or object expiry, verify a recoverable path to the live suffix. Pin the handoff during transfer within a budget or retry from a newer boundary.

Install into separate files, verify the manifest and atomically activate a complete state and matching Raft snapshot boundary. Keep receiver identity and never roll back newer applied state. Preserve open transactions; this is catch-up in the existing history, not PITR into a new cluster. A new node joins as a learner and must catch up before promotion.

If required archive objects are unreachable, pause bootstrap and report degraded redundancy. Keep existing quorum rules and voters; no live peer full-copy fallback is required. Test steady-state writes and elections with a surviving majority during an archive outage, stalled bootstrap after compaction, and successful resumption after archive recovery. Crash around activation and verify no partial state is exposed.

## Local restart boundary

At a complete applied batch ending at index B, freeze the local state
machine and capture the resumable Core image, including catalog, page
images, open writers and transaction outcomes. Bind the image to B, its
term, the complete committed configuration (including joint consensus),
retired member IDs and a SHA-256 digest of the local member identity and
journal through the last flushed frame. The identity includes any restore
seed coordinates. The journal digest can cover uncommitted entries.
Only B advances the applied frontier. Redo starts at B + 1.

Write a checksummed VLC1 file, sync it, rename it over the previous
checkpoint and sync the directory. Ignore temporary files on restart.
Validate the published generation against the retained journal before
restoring it. Load membership and retired IDs before delivering the suffix.
An applied checkpoint also records a commit that a single voter's light
Ready may have learned after flushing the last HardState. Preserve open
transactions across replay until their outcome or leader cleanup.

Keep the full WAL and original restore seed. Startup rebuilds the retained
Raft log and checks all frames for compatibility and corruption. It skips
state machine application through B. This local file cannot serve as an
archive base, a PITR target, a peer snapshot or permission to recycle WAL.
