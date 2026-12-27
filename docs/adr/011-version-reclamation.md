# ADR 011: Version reclamation

Status: Accepted · Area: Persistence

## Question

Who establishes that obsolete row and index versions are safe to reuse, and what happens when readers retain history faster than it can be reclaimed?

## Contract

For the undo prototype in ADR 010, track snapshot visibility and rollback dependencies. Use a conservative safe horizon and an incremental purge queue. Discover candidates from committed update/delete history; in bounded batches prune obsolete undo and stale index entries, and recycle deleted row handles only after outstanding references are safe. Keep the chain needed to reconstruct the oldest eligible version, including intermediate deltas. Budget purge IO and expose horizon age, oldest blocker, retained bytes (estimated), purge backlog and reusable capacity.

A replica can serve an old snapshot while its apply position advances. Before it applies a replicated cleanup that would invalidate that snapshot, it must either delay replay or explicitly cancel the conflicting query/transaction. Prefer bounded replay delay followed by cancellation on the replica rather than letting an isolated reader indefinitely pin primary storage. Make retention limits and cancellations observable. On the primary, prefer warnings and purge catch-up first; treat snapshot expiration or write backpressure under storage pressure as an explicit operator policy. Choose defaults against the migration contract in ADR 001.

## Alternatives and costs

PostgreSQL 18 uses heap versions, page pruning and vacuum, including visibility-map skipping and index cleanup. That design suits heap-resident history; an undo history list provides a more direct source of candidates for VEDB. InnoDB similarly purges undo and delete-marked records after read views permit. Retention-window designs can bound space at the cost of snapshot-too-old errors or write failures under pressure. No reclamation scheme simultaneously guarantees finite storage, unbounded historical reads and unrestricted writes.

## Review gate

Keep an old snapshot open while updating a row and changing indexed keys repeatedly on the primary. Repeat on a lagging replica as replay advances. Compare index and heap scans at each snapshot; require either correct results or explicit cancellation. Roll back a long writer to test undo dependencies. Crash during purge and transfer leadership; verify no premature reuse, eventual drain after blockers release, and safe restart of interrupted batches. Measure foreground p99 latency and space reuse under sustained churn.

## References

- [PostgreSQL 18 routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html) and [standby conflicts](https://www.postgresql.org/docs/18/hot-standby.html#HOT-STANDBY-CONFLICT)
- [InnoDB multi-versioning](https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html) and [purge configuration](https://dev.mysql.com/doc/refman/8.4/en/innodb-purge-configuration.html)
- [Oracle undo management](https://docs.oracle.com/en/database/oracle/oracle-database/19/admin/managing-undo.html)
