# VEDB architecture review

Each record carries its review status. Working assumptions: PostgreSQL 18 client compatibility, single-region transactional workloads, three independently placed full replicas, crash faults (not Byzantine faults), and separate object storage. No workload measurements or recovery SLA have been supplied. Review in order; record amendments and acceptance in each file. Revisit layout and execution after benchmarks.


## Contract

- [001 — Compatibility boundary](001-compatibility-boundary.md)
- [002 — SQL front end](002-sql-front-end.md)
- [001 § Values and ordering (formerly 003)](001-compatibility-boundary.md#contract-003)
- [001 § Catalog and metadata (formerly 004)](001-compatibility-boundary.md#contract-004)
- [003 — Extension boundary](003-extension-boundary.md)
- [034 — Database namespaces within a cluster](034-database-namespaces.md)

## Availability

- [004 — Replication unit](004-replication-unit.md)
- [005 — Commit contract](005-commit-contract.md)
- [006 — Membership and fencing](006-membership-and-fencing.md)
- [007 — Read routing](007-read-routing.md)
- [001 § Connection continuity (formerly 010)](001-compatibility-boundary.md#contract-010)
- [008 — Scaling boundary](008-scaling-boundary.md)

## Persistence

- [009 — Primary layout](009-primary-layout.md)
- [010 — Row version placement](010-row-version-placement.md)
- [011 — Version reclamation](011-version-reclamation.md)
- [012 — Buffer management](012-buffer-management.md)
- [025 — File I/O mode](025-file-io-mode.md)
- [026 — Large variable-length values](026-large-values.md)
- [027 — Sequences and identity allocation](027-sequences-and-identity.md)
- [001 § Temporary relations (formerly 039)](001-compatibility-boundary.md#contract-039)
- [013 — Recovery and torn writes](013-recovery-and-torn-writes.md)
- [014 — Checkpoint and log truncation](014-checkpoint-and-log-truncation.md)
- [031 — Archive-replay base backup builder](031-physical-snapshot-capture.md)

## Transactions

- [028 — Transaction lifecycle across SQL, WAL and Raft](028-transaction-lifecycle.md)
- [029 — MVCC snapshot representation](029-mvcc-snapshot-representation.md)
- [001 § Shared UNLOGGED relations](001-compatibility-boundary.md#unlogged-relations)
- [030 — Serializable enforcement](030-serializable-enforcement.md)

- [001 § Isolation contract (formerly 019)](001-compatibility-boundary.md#contract-019)
- [001 § Locking and deadlocks (formerly 020)](001-compatibility-boundary.md#contract-020)
- [001 § Atomicity scope (formerly 021)](001-compatibility-boundary.md#contract-021)
- [001 § Schema evolution (formerly 023)](001-compatibility-boundary.md#contract-023)

## Execution

- [032 — Resource admission and forward progress](032-resource-admission.md)

- [015 — Execution model](015-execution-model.md)
- [016 — Plan search](016-plan-search.md)
- [017 — Session scheduling](017-session-scheduling.md)
- [018 — Analytical storage](018-analytical-storage.md)

## Operations

- [033 — Logical change capture](033-logical-change-capture.md)

- [019 — Archive protocol](019-archive-protocol.md)
- [020 — Base backups](020-base-backups.md)
- [021 — Point-in-time recovery](021-point-in-time-recovery.md)
- [022 — Access control](022-access-control.md)
- [001 § Change feeds (formerly 033)](001-compatibility-boundary.md#contract-033)
- [023 — Observability](023-observability.md)
- [024 — Format upgrades](024-format-upgrades.md)

## Cross-record research notes

- **Failover is not read consistency.** [etcd's API guarantees](https://etcd.io/docs/v3.5/learning/api_guarantees/) distinguish default linearizable operations from cheaper, potentially stale reads. ADR 007 adopts that distinction, not etcd's name “serializable” for the stale mode: SQL isolation and replica freshness are separate contracts.
- **Update amplification depends on workload.** [Uber's migration retrospective](https://www.uber.com/blog/postgres-to-mysql-migration/) is an operator critique, not a universal benchmark. [PostgreSQL's HOT documentation](https://www.postgresql.org/docs/18/storage-hot.html) explains why page space and which columns change matter. For ADR 010, vary fillfactor, row growth and indexed-column updates, and record the actual HOT rate in the PG baseline before attributing a win to undo.
- **A backup is a dependency chain.** [PostgreSQL continuous archiving](https://www.postgresql.org/docs/18/continuous-archiving.html) requires uninterrupted WAL but not an atomic filesystem snapshot when its online backup protocol is followed. ADR 020 deliberately chooses an immutable checkpoint snapshot to simplify the first backup protocol, not because fuzzy backups are impossible.

## Scope for subsequent review rounds

This is a first-pass register, not a complete PostgreSQL feature inventory. Split out decisions on TOAST/large values, sequences and identity, temporary/unlogged relations, triggers, stored procedures, parallel query, bulk loading, statistics estimation, replication-slot compatibility and multi-region placement as the compatibility target and workloads become clearer.
