# ADR 028: Transaction lifecycle across SQL, WAL and Raft

Status: Accepted · Area: Transactions

## Decision

Use one durable log per voter: Raft entries carry the physical redo payload used to recover database state (heap, indexes, undo and full-page images). Raft control records and election metadata are distinct from SQL redo. Only flush page versions whose redo is in the authoritative committed prefix. Archive that prefix asynchronously, including provisional transaction records; SQL commit boundaries determine visibility on restore.

Stream bounded, transaction-tagged redo batches into the single Raft log as needed. Append an ordered SQL commit record after all changes it covers. Distinguish durable acceptance of redo by Raft from visibility of committed SQL data. Replicas may apply quorum-committed redo as provisional state under MVCC. Publish the outcome atomically after applying all prerequisites; preserve the acknowledgment contract of ADR 005. Uncommitted suffixes of the Raft log cannot determine SQL outcomes.

Small transactions can combine their changes and commit in one proposal. Pipeline large batches with bounded outstanding bytes; transaction size need not fit memory or one Raft entry. Preserve redo-protected undo, including savepoint rollback effects. Physical redo generation must order concurrent modifications to a shared page consistently with page LSNs; do not interleave arbitrary private page images.

## Leadership change

Before serving as primary, establish the authoritative committed prefix in the new term. Preserve every SQL commit in that prefix, including commits whose replies were lost. Fence the old owner, deterministically abort its remaining open transactions via replicated outcomes, and recover/undo provisional effects before serving, consistently with ADR 013. Followers replaying normal committed batches retain live open transactions; a follower restart alone is not a reason to abort transactions owned by a healthy leader.

## Alternatives and costs

A logical-command Raft log plus a separate local physical WAL allows different replica layouts but requires coordinating two recovery positions. Commit-time private staging reduces quorum traffic for aborted work but needs private spill, validation and a way to publish arbitrarily large transactions without one giant consensus entry. Chunking at commit moves network and persistence work onto the commit path. Replicated logical intents also permit incremental writes, but add intent lookup/resolution and diverge from physical redo. Streaming redo uses bandwidth and undo space even for aborted transactions; admission and batch sizing must bound resource contention.

## Review gate

Interleave a transaction larger than the memory budget with a small committing transaction, including disjoint rows sharing a page. Kill the leader after a quorum-durable provisional batch, immediately before and after the SQL commit record becomes authoritative, and after apply but before reply. Check follower reads, promotion, restart and PITR: no partial transaction visible, all acknowledged commits survive, and unknown outcomes are atomic. Measure small-transaction p99, failover time, peak outstanding bytes and wasted replication on abort-heavy loads.

## References

- [PostgreSQL WAL](https://www.postgresql.org/docs/18/wal-intro.html) and [transaction status storage](https://www.postgresql.org/docs/18/storage-file-layout.html)
- [InnoDB crash recovery](https://dev.mysql.com/doc/refman/8.4/en/innodb-recovery.html)
- [SQLite WAL format](https://www.sqlite.org/fileformat2.html#walformat)
- [CockroachDB transaction layer](https://www.cockroachlabs.com/docs/stable/architecture/transaction-layer)
