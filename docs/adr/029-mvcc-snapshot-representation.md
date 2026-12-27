# ADR 029: MVCC snapshot representation

Status: Accepted · Area: Transactions

## Decision

Use distinct transaction IDs for provisional versions and an ordered commit position for visibility. Within a history, identify each SQL outcome by its ordered WAL record position (Raft index plus record ordinal if needed). Maintain a recoverable transaction-status map. Publish the applied snapshot frontier only after all changes and outcome metadata through that point can be read consistently. A primary read barrier and replica routing follow ADR 007; Raft commitIndex alone is not the applied frontier.

For versions written by another transaction, accept only a committed writer at or before the snapshot; otherwise follow undo. Interpret deletions and index entries under the same snapshot. Treat own writes according to command boundaries and savepoint rollback. Pin the frontier per statement or transaction as required by ADR 001; preserve READ COMMITTED's concurrent-update recheck path. Snapshot visibility alone does not enforce serializability. Retain outcome metadata while any reachable version needs it, or stamp resolved versions before reclaiming it. Use a recoverable identity namespace that avoids reusing IDs referenced in retained history across elections.

## Alternatives

PostgreSQL-style active-ID snapshots encode which transactions were running at capture; they naturally describe concurrent writers but require active-set tracking. A scalar applied commit position is cheap to capture across sessions and fits single-group Raft and undo; its costs are status lookups, retention and coordination of apply publication. Wall-clock timestamps introduce clock-ordering concerns without improving single-group ordering.

## Review gate

Use generated libpq schedules with overlapping writers committing in reverse start order. Hold an old snapshot across commits, rollback to savepoint, delete and indexed-key update. Pause replica apply between redo and outcome publication, then promote and restart. Compare with allowed PG18 observations: no partial commits, no aborted writes, own writes correctly scoped. Measure snapshot acquisition at high concurrency and status/undo lookup costs under long snapshots.

## References

- <https://www.postgresql.org/docs/18/functions-info.html#FUNCTIONS-PG-SNAPSHOT>
- <https://docs.oracle.com/en/database/oracle/oracle-database/19/cncpt/data-concurrency-and-consistency.html>
- <https://www.sqlite.org/wal.html#concurrency>
