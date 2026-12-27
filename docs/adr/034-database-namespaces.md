# ADR 034: Database namespaces within a cluster

Status: Accepted · Area: Contract / Storage

## Decision and rationale

Use one storage engine and Raft group with typed database-scoped identifiers. Bind each session to a database ID at connection time. Require database scope in catalog, relation, lock, and plan-cache APIs and keys. Give cluster-wide objects such as roles a distinct identifier type. A recreated database receives a fresh identity. Preserve PostgreSQL's one-database-per-connection semantics; ordinary SQL cannot join relations across databases. Files may still be grouped by database for deletion and accounting.

This shares buffers, WAL and recovery while making a missing database scope difficult to express. Separate storage/catalog instances per database give stronger physical isolation but duplicate lifecycle machinery and complicate shared budgets, role changes and recovery without independent failover.

## Review gate

Use two databases with identical schema and table names and warm both plan caches. Exercise same-named relations concurrently to verify locks and permissions are scoped correctly. Disconnect sessions as required for DROP DATABASE, drop and recreate one database under the same name, then repeat across failover. Stale identifiers and cached plans must not bind to the new incarnation or affect the untouched database; roles remain cluster-wide.

## References

- <https://www.postgresql.org/docs/18/storage-file-layout.html>
- <https://www.postgresql.org/docs/18/catalog-pg-authid.html>
- <https://www.cockroachlabs.com/docs/stable/architecture/sql-layer>
