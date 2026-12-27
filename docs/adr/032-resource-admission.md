# ADR 032: Resource admission and forward progress

Status: Accepted · Area: Execution / Availability

## Decision: bounded admission, fail closed on exhaustion

Implement three separate controls. Do not promise that arbitrary rollback completes on a full volume.

1. **Memory.** Start with a configured node budget below the container limit. Subtract the buffer pool, fixed engine allocations and a protected progress pool before granting foreground execution memory. Acquire byte credits before growing sorts, hashes, Raft proposal buffers or result queues. A blocked request owns no worker; spill only after acquiring disk credits. Bound wait queues by count and bytes, and reject on overflow. Account for untracked Rust allocations, stacks and kernel charges through measured headroom; credits alone cannot guarantee no OOM.
2. **WAL.** Before accepting each mutation batch, charge forward WAL plus an operation-specific conservative rollback-WAL bound. Keep the outstanding rollback obligation backed by available log space; reconstruct it from durable redo/undo state on a successor before admitting growth. Track capacity and ordinary producer backlog separately from protected rollback space. Pace producers against checkpoint and archive progress separately; checkpoints cannot recycle unarchived segments. Keep emergency disk headroom for recovery only, not as credit for user writes or as proof of guaranteed rollback. Use conservative disk watermarks for other file growth rather than predicting every filesystem allocation.
3. **Replication.** Bound the leader proposal backlog. Each voter must be able to persist a log entry before acknowledging it; reserve for pending apply growth before counting a voter as locally ready for new data proposals. A voter that lacks capacity must not fake durability. Keep consensus protocol traffic serviceable; one lagging voter need not stop two healthy ones. Quorum loss or pinned archive history can legitimately stop writes.

## Feasibility gate before promising bounded recovery

Do not reserve a guessed percentage or assume abort frees bytes. First trace the physical allocations required for an insert, update with page splits, overflow-value replacement, abort and restart. In particular ask whether undoing one operation can split an index, allocate pages, or generate more recovery WAL. Implement restartable cleanup with a durable cursor and bounded steps. Reserve for the total WAL that cannot be recycled during cleanup, not just its largest step. A fixed progress pool is a guarantee only for operations with a demonstrated bound and storage that backs the reservation across restart. Account for reservations on successor nodes or reconstruct obligations before reopening admission. Without such bounds, apply conservative watermarks and operator-visible write stops; ENOSPC may require adding storage or repairing the archive before recovery can finish. No timing or completion guarantee under external disk consumption, thin-storage exhaustion, or loss of quorum.

## Alternatives

Per-operation limits are simple local safeguards but concurrent plan nodes and sessions multiply demand. Fixed workload pools isolate critical work but strand idle capacity. Purely reactive throttling adapts well to congestion yet can trigger too late to finish rollback. Combine reactive scheduling with non-borrowable recovery headroom; defer threshold values to measurement.

## Review gate

Run a long partially replicated writer, short updates, and spilling queries under a fixed cgroup memory and volume budget. Stall archive progress, slow one voter, cancel the large writer near the hard watermark and transfer leadership mid-cleanup. Inject allocation failures and restart. Verify bounded queues, no acknowledged loss or premature truncation, idempotent cleanup, and continued bounded completion when quorum and reserves remain available. Restore archive service and verify safe admission resumes. Measure offered versus admitted load, retries, p99, peak memory, minimum remaining durable space and time to drain.

## References

- <https://www.postgresql.org/docs/18/runtime-config-resource.html>
- <https://www.cockroachlabs.com/docs/stable/admission-control>
- <https://learn.microsoft.com/en-us/sql/relational-databases/memory-management-architecture-guide>
- <https://learn.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-log-architecture-and-management-guide>
- <https://github.com/mysql/mysql-server/blob/8.4/storage/innobase/include/log0chkp.h>
