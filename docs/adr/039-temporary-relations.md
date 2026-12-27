# ADR 039: Temporary relations

Status: Accepted · Area: Transactions

## Decision

Implement PostgreSQL TEMP tables as session-local relations on the serving node. Use a private catalog namespace and temporary storage outside the replicated database state. Retain normal transactional semantics within the session (including savepoint rollback and ON COMMIT actions). Reclaim local objects on session termination and sweep orphaned temporary storage on restart. A connection lost during failover reconnects as a new session.

When a permitted statement copies temporary data into a permanent table, replicate the resulting permanent changes, not SQL requiring access to the private table. Keep replica endpoint write restrictions intact. Shared UNLOGGED tables have a different lifetime and visibility contract and require a separate decision.

## Alternatives considered

Replicating temporary relations spends quorum and archive bandwidth on state that does not survive reconnection. Treating every statement touching a temporary table as local loses durable changes in mixed transactions.

## Review gate

Run libpq schedules against PG18: two sessions create same-named temporary tables, exercise default ON COMMIT PRESERVE ROWS, DELETE ROWS, DROP and savepoint rollback. Insert into a permanent table from a temporary one; fail over after commit acknowledgment. Check that the copied rows survive, the reconnected session has no old temporary relation, and rolled-back copies never appear.

## References

- <https://www.postgresql.org/docs/18/sql-createtable.html>
- <https://www.postgresql.org/docs/18/sql-declare.html>
