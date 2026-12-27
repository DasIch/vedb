# ADR 018: Checkpoint and log truncation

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
