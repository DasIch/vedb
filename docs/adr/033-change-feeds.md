# ADR 033: Change feeds

Status: Accepted · Area: Operations

## Decision and rationale

Keep physical WAL internal. Target PostgreSQL 18 logical replication using built-in pgoutput so existing CDC clients can migrate unchanged. Treat publications, logical slots, replication commands, message formats, catalog discovery, permissions, replica identity and consumer feedback as parts of the public interface. Scope compatibility claims to tested connector workflows.

Provide a consistent snapshot-to-stream handoff and durable LSN resume positions across elections. Preserve transaction boundaries, required old row values and decoding dependencies until safe to reclaim. Allow redelivery after disconnect; invalidate a slot explicitly if retention limits preclude resumption. Document any retention default differing from PostgreSQL.

## Alternatives considered

A proprietary feed needs custom connectors. Exposing physical redo ties consumers to storage internals. Supporting pgoutput semantics requires neither PostgreSQL's native module ABI nor third-party output plugins.

## Review gate

Run an unmodified Debezium PostgreSQL connector against PG18 and VEDB. Snapshot during writes, stream multi-table transactions, transfer leadership and reconnect from a saved offset. Verify completeness, transaction boundaries, absence of aborted writes and compatible redelivery. Exercise replica identity FULL and explicit slot invalidation after retention expiry.

## References

- <https://www.postgresql.org/docs/18/protocol-replication.html>
- <https://www.postgresql.org/docs/18/protocol-logicalrep-message-formats.html>
- <https://www.postgresql.org/docs/18/logicaldecoding-explanation.html>
- <https://debezium.io/documentation/reference/stable/connectors/postgresql.html>
