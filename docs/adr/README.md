# VEDB architecture review

Each record carries its review status. Working assumptions: PostgreSQL 18 client compatibility, single-region transactional workloads, three independently placed full replicas, crash faults (not Byzantine faults), and separate object storage. No workload measurements or recovery SLA have been supplied. Review in order; record amendments and acceptance in each file. Revisit layout and execution after benchmarks.


## Contract

- [001 — Compatibility boundary](001-compatibility-boundary.md)
- [002 — SQL front end](002-sql-front-end.md)
- [001 § Values and ordering (formerly 003)](001-compatibility-boundary.md#contract-003)
- [001 § Catalog and metadata (formerly 004)](001-compatibility-boundary.md#contract-004)
- [005 — Extension boundary](005-extension-boundary.md)

## Availability

- [006 — Replication unit](006-replication-unit.md)
- [007 — Commit contract](007-commit-contract.md)
- [008 — Membership and fencing](008-membership-and-fencing.md)
- [009 — Read routing](009-read-routing.md)
- [001 § Connection continuity (formerly 010)](001-compatibility-boundary.md#contract-010)
- [011 — Scaling boundary](011-scaling-boundary.md)

## Persistence

- [012 — Primary layout](012-primary-layout.md)
- [013 — Row version placement](013-row-version-placement.md)
- [015 — Version reclamation](015-version-reclamation.md)
- [016 — Buffer management](016-buffer-management.md)
- [036 — File I/O mode](036-file-io-mode.md)
- [037 — Large variable-length values](037-large-values.md)
- [038 — Sequences and identity allocation](038-sequences-and-identity.md)
- [001 § Temporary relations (formerly 039)](001-compatibility-boundary.md#contract-039)
- [017 — Recovery and torn writes](017-recovery-and-torn-writes.md)
- [018 — Checkpoint and log truncation](018-checkpoint-and-log-truncation.md)

## Transactions

- [001 § Isolation contract (formerly 019)](001-compatibility-boundary.md#contract-019)
- [001 § Locking and deadlocks (formerly 020)](001-compatibility-boundary.md#contract-020)
- [001 § Atomicity scope (formerly 021)](001-compatibility-boundary.md#contract-021)
- [001 § Schema evolution (formerly 023)](001-compatibility-boundary.md#contract-023)

## Execution

- [024 — Execution model](024-execution-model.md)
- [025 — Plan search](025-plan-search.md)
- [026 — Session scheduling](026-session-scheduling.md)
- [027 — Analytical storage](027-analytical-storage.md)

## Operations

- [028 — Archive protocol](028-archive-protocol.md)
- [029 — Base backups](029-base-backups.md)
- [030 — Point-in-time recovery](030-point-in-time-recovery.md)
- [032 — Access control](032-access-control.md)
- [001 § Change feeds (formerly 033)](001-compatibility-boundary.md#contract-033)
- [034 — Observability](034-observability.md)
- [035 — Format upgrades](035-format-upgrades.md)

## Cross-record research notes

- **Failover is not read consistency.** [etcd's API guarantees](https://etcd.io/docs/v3.5/learning/api_guarantees/) distinguish default linearizable operations from cheaper, potentially stale reads. ADR 009 adopts that distinction, not etcd's name “serializable” for the stale mode: SQL isolation and replica freshness are separate contracts.
- **Update amplification depends on workload.** [Uber's migration retrospective](https://www.uber.com/blog/postgres-to-mysql-migration/) is an operator critique, not a universal benchmark. [PostgreSQL's HOT documentation](https://www.postgresql.org/docs/18/storage-hot.html) explains why page space and which columns change matter. For ADR 013, vary fillfactor, row growth and indexed-column updates, and record the actual HOT rate in the PG baseline before attributing a win to undo.
- **A backup is a dependency chain.** [PostgreSQL continuous archiving](https://www.postgresql.org/docs/18/continuous-archiving.html) requires uninterrupted WAL but not an atomic filesystem snapshot when its online backup protocol is followed. ADR 029 deliberately chooses an immutable checkpoint snapshot to simplify the first backup protocol, not because fuzzy backups are impossible.

## Scope for subsequent review rounds

This is a first-pass register, not a complete PostgreSQL feature inventory. Split out decisions on TOAST/large values, sequences and identity, temporary/unlogged relations, triggers, stored procedures, parallel query, bulk loading, statistics estimation, replication-slot compatibility and multi-region placement as the compatibility target and workloads become clearer.
