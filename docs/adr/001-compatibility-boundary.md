# ADR 001: Compatibility boundary

Status: Accepted · Area: Contract

## Question

What does PostgreSQL compatibility mean for an application migrating to VEDB?

## Decision and rationale

An application that works against vanilla PostgreSQL 18 should be able to switch to VEDB by changing its connection target alone. Compatibility covers the client protocol, SQL results, catalog queries and transaction behavior that applications observe. Publish a tested feature matrix for each release so operators can assess migration readiness.

Preserve PostgreSQL defaults and the semantics of each requested isolation level, including snapshot visibility, concurrent writes, savepoints, failed-transaction state and SQLSTATEs. Stronger guarantees, such as greater commit durability, are appropriate defaults when they preserve application behavior. Offer improvements that change observable semantics as explicit opt-ins.

## Scope and evidence

SQLAlchemy is the sole mandatory external ecosystem suite for the
current compatibility milestone. Run the stock test tree with the same
driver and configuration on both databases. Existing connector and driver
checks remain regression tests. Debezium checks in this record and ADR 033
verify change capture separately from milestone certification. PostgreSQL's own tools and tests retain
their separate requirements.

Support migration in both directions with stock PostgreSQL 18 pg_dump,
psql and pg_restore. Restore plain SQL and archive dumps into fresh databases.
Compare schemas, data, constraints, sequences, ownership and grants with
equivalent roles and dependencies provisioned. Include supported extensions.
This is logical migration, independent of physical backup formats.

Support all combinations of server and client encodings, locale providers
and collations available in the equivalent PostgreSQL 18 reference
environment. Record build options, locale data and library versions.
Compare conversion errors, round trips, ordering and uniqueness through
scans and indexes. Preserve replica agreement during upgrades.

### Accounting for compatibility results

Require zero failures for in-scope behavior. Keep the complete upstream
inventory, original assertions, raw outcomes and reference results. Report
passed, failed, skipped, unexecuted and exempt cases separately. A script
that exits successfully without exercising its assertions proves nothing.
An unexpected skip, timeout, missing dependency, unclassified difference
or regression blocks certification. Apply these rules to both suites.

- For an architectural difference, record each affected case or assertion,
  the exact ADR provision, the observed difference and its rationale.
  Test equivalent behavior independently wherever applicable. If there is
  no equivalent, explain why and test the documented boundary. A fixture
  failure never exempts dependent cases automatically.
- A failure on PostgreSQL blocks certification until root-cause analysis
  resolves it or independent reproduction confirms an upstream defect.
  Record versions, a minimal reproducer, supporting evidence and a retest
  condition. Exempt only the confirmed defect. Any additional VEDB failure
  remains blocking.

Review exceptions on upstream changes. Never count them as passes or
use missing implementation as grounds for an exemption.

## Alternatives considered

- **Binary compatibility** would also bind page formats and extension ABIs. That would constrain storage and execution choices beyond the application migration contract.
- **Wire compatibility alone** would let clients connect while allowing the same transaction to produce different results. Applications depend on those results for correctness.

## Review gate

Run property-based differential tests through libpq against PostgreSQL 18 and VEDB. Generate transaction command sequences and controlled two-session interleavings for each supported isolation level. Compare statement results, SQLSTATEs and final committed state. For races, check that each observed outcome belongs to the set PostgreSQL permits.

Include properties for READ COMMITTED visibility after an intervening commit, REPEATABLE READ snapshot stability and recovery from a statement error via rollback to a savepoint. Record failing seeds and shrink failures to reproducible traces.

## References

- <https://www.postgresql.org/docs/18/protocol.html>
- <https://www.postgresql.org/docs/18/catalogs.html>
- <https://www.postgresql.org/docs/18/transaction-iso.html>

## Detailed compatibility contract

These accepted clauses preserve the original decisions, including implementation obligations, exceptions, alternatives, review gates and references. Former numbers refer to the pre-consolidation register (Git commit 7c24682), not the current ADRs.

- [Values and ordering](#contract-003) (formerly ADR 003)
- [Catalog and metadata](#contract-004) (formerly ADR 004)
- [Connection continuity](#contract-010) (formerly ADR 010)
- [Isolation contract](#contract-019) (formerly ADR 019)
- [Locking and deadlocks](#contract-020) (formerly ADR 020)
- [Atomicity scope](#contract-021) (formerly ADR 021)
- [Schema evolution](#contract-023) (formerly ADR 023)
- [Change feeds](#contract-033) (formerly ADR 033)
- [Temporary relations](#contract-039) (formerly ADR 039)
- [Shared UNLOGGED relations](#unlogged-relations)

<a id="contract-003"></a>

### Values and ordering (formerly ADR 003)

Status: Accepted · Area: Contract

#### Question

Which type semantics constrain storage?

#### Recommendation and rationale

Match PG numerics, NULL logic, timestamps and casts for admitted types. Use the same comparison semantics for SQL and indexes. For fixed bytewise ordering, the bytes fully determine the order. For locale-aware ordering, pin the comparison rules and locale data across replicas and record their version with each dependent index. Change the active rules through an explicit upgrade.

After a rule-version mismatch, route reads through valid access paths and enforce uniqueness under the active rules or block affected writes. Rebuild and validate the index before marking it usable with the new version.

#### Alternatives not recommended now

Host-language coercions lose precision; byte ordering alone changes ORDER BY and uniqueness.

#### Review gate

Compare NaN, DST folds and NULL uniqueness against PostgreSQL 18. Exercise a collation upgrade with changed ordering and equality: verify range results against a full scan, detect newly conflicting unique keys, and keep bytewise indexes usable throughout.

#### References

- <https://www.postgresql.org/docs/18/datatype.html>
- <https://www.postgresql.org/docs/18/collation.html>

<a id="contract-004"></a>

### Catalog and metadata (formerly ADR 004)

Status: Accepted · Area: Contract

#### Question

How should clients discover schema?

#### Recommendation and rationale

Use transactional internal catalog rows with stable object IDs and PG-compatible views for supported objects. This separates storage migrations from driver contracts.

#### Alternatives not recommended now

Cloning catalog files couples disk formats; information_schema alone misses real driver queries.

#### Review gate

Replay representative driver and pg_dump introspection queries through libpq against PostgreSQL 18 and VEDB. Test catalog visibility from two sessions across a transactional rename, covering commit and rollback. Compare object relationships and ID stability within each database.

#### References

- <https://www.postgresql.org/docs/18/catalogs.html>
- <https://www.postgresql.org/docs/18/explicit-locking.html>

<a id="contract-010"></a>

### Connection continuity (formerly ADR 010)

Status: Accepted · Area: Availability

#### Question

What survives leader loss?

#### Recommendation and rationale

Expose a role-aware endpoint; terminate affected sessions and let drivers reconnect. Mark ambiguous commits as unknown, never silently replay arbitrary SQL.

#### Alternatives not recommended now

Migrating session state includes temp objects and locks; transparent retries can repeat external effects.

#### Review gate

Exercise two failovers: discard a pending entry before quorum commitment; then drop the reply after durable commitment. In both tests the client observes connection loss. Reconnect to the primary and verify that the first transaction is absent and the second is present exactly once, with no server-side replay.

#### References

- <https://www.postgresql.org/docs/18/protocol.html>
- <https://www.mongodb.com/docs/manual/core/replica-set-elections/>

<a id="contract-019"></a>

### Isolation contract (formerly ADR 019)

Status: Accepted · Area: Transactions

#### Question

Which anomalies are permitted?

#### Recommendation and rationale

Implement PG read committed with statement snapshots and write-conflict rechecks, then repeatable read via transaction snapshots. PostgreSQL-compatible SERIALIZABLE is a target, not an optional substitute for lower levels. Until tested, explicitly reject it and document that applications using it cannot yet migrate unchanged (see [ADR 001](001-compatibility-boundary.md)).

#### Alternatives not recommended now

Snapshot isolation alone permits write skew; default serializable adds retries and changes application behavior.

#### Review gate

Use property-based tests through libpq against PostgreSQL 18 and VEDB. Generate small initial tables, transactions (point and predicate reads, inserts, updates, commit and rollback), and controlled multi-session interleavings. Record observations, SQLSTATEs and final rows. Check each history against an independent model of the requested isolation level; use PG18 to validate the model and compare allowed outcomes rather than demanding identical winners. Include own writes in every snapshot model.

- READ COMMITTED (also requested as READ UNCOMMITTED): plain SELECT sees committed data at statement start plus own writes. Generate concurrent UPDATE waits and check predicate re-evaluation after the blocking writer commits.
- REPEATABLE READ: ordinary reads, including predicate scans, agree with one transaction snapshot plus own writes. Exercise concurrent updates of the same row and the PostgreSQL serialization-failure path. Include write skew as a permitted outcome for disjoint writes; do not require it on every run.
- SERIALIZABLE: for bounded histories, enumerate serial orders of committed transactions over the generated initial state. At least one must reproduce their reads, affected rows and final state. Include predicate-dependent write skew; verify serialization failures report SQLSTATE 40001. Test explicitly synchronized conflicting schedules so the checker cannot pass solely by observing serial execution.

Record the seed and schedule; shrink rows, operations and scheduling steps while preserving the failure. Keep minimized counterexamples as regression tests. Exercise checker sensitivity with intentionally invalid histories (dirty read, changed repeatable read, nonserializable committed cycle).

Run generated isolation workloads against the production core in the deterministic simulator from ADR 004. Generate fault schedules together with transactions; accelerate rare legal conditions such as page splits and delayed lock wakeups. Reuse a client-history format across simulation and Jepsen-style black-box tests on Kubernetes. Record isolation level, connection target, invocation/completion, observations and known versus ambiguous outcomes. Keep checkers independent of internal state. Use Elle for larger supported workloads and exact SQL models for small predicate-sensitive histories.

#### References

- <https://www.postgresql.org/docs/18/transaction-iso.html>
- <https://www.postgresql.org/docs/18/mvcc.html>
- <https://github.com/jepsen-io/elle>
- <https://doi.org/10.1145/3448016.3457559>

<a id="contract-020"></a>

### Locking and deadlocks (formerly ADR 020)

Status: Accepted · Area: Transactions

#### Question

How do conflicting operations wait?

#### Recommendation and rationale

Use transaction-owned row write locks and schema locks; detect cycles in a wait-for graph and abort one victim. Ordinary reads use MVCC. Match PostgreSQL 18’s observable row- and table-lock conflict matrices and report deadlock_detected (40P01) for a detected deadlock. Internal lock representation, detector scheduling and victim selection are implementation choices.

#### Alternatives not recommended now

Timeout-only deadlock handling stalls progress; optimistic-only validation wastes work under contention.

#### Review gate

Generate compatible and conflicting lock requests across sessions; verify both progress and required waits against PostgreSQL 18. Include KEY SHARE versus non-key updates and deletes. Reverse lock order to create cycles; verify 40P01, rollback, cancellation and lock release.

#### References

- <https://www.postgresql.org/docs/18/explicit-locking.html>
- <https://www.postgresql.org/docs/18/mvcc.html>

<a id="contract-021"></a>

### Atomicity scope (formerly ADR 021)

Status: Accepted · Area: Transactions

#### Question

Support prepared transactions?

#### Recommendation and rationale

Support local atomic transactions and savepoints via undo markers.
Externally prepared transactions (XA and two-phase commit) are outside
the compatibility contract because orphaned participants retain locks
across leadership changes. SQL prepared statements and protocol Parse
and Bind remain in scope.

#### Alternatives not recommended now

Best-effort prepared state in RAM breaks XA; durable 2PC is feasible but adds operator recovery surface.

#### Review gate

Roll back nested savepoints across unique violations; check that prior writes survive rollback to the savepoint and subsequent writes can commit. Reject PREPARE TRANSACTION, COMMIT PREPARED and ROLLBACK PREPARED explicitly. Verify that no prepared state or locks remain after rollback. Exercise normal prepared statements separately.

#### References

- <https://www.postgresql.org/docs/18/two-phase.html>
- <https://www.postgresql.org/docs/18/transaction-iso.html>

<a id="contract-023"></a>

### Schema evolution (formerly ADR 023)

Status: Accepted · Area: Transactions

#### Question

How disruptive may DDL be?

#### Recommendation and rationale

Use transactional catalog versions and blocking transactional rewrites. Match PostgreSQL 18 per-operation ALTER TABLE lock modes. Distinguish lock strength from the need for a physical rewrite: adding a column with a constant default can be metadata-only. Honor configured lock_timeout (default 0, disabled) and report blockers.

#### Alternatives not recommended now

Online dual-write/backfill reduces downtime but requires version transitions and validation; nontransactional DDL complicates recovery.

#### Review gate

Test concurrent readers and writers across metadata-only and rewriting ALTER operations, including commit, rollback and configured lock timeout. Kill the leader during ALTER and verify the resulting schema and rows are wholly old or wholly new.

#### References

- <https://www.cockroachlabs.com/docs/stable/online-schema-changes>
- <https://www.postgresql.org/docs/18/explicit-locking.html>
- <https://www.postgresql.org/docs/18/sql-altertable.html>

<a id="contract-033"></a>

### Change feeds (formerly ADR 033)

Status: Accepted · Area: Operations

#### Decision and rationale

Keep physical WAL internal. Target PostgreSQL 18 logical replication using built-in pgoutput so existing CDC clients can migrate unchanged. Treat publications, logical slots, replication commands, message formats, catalog discovery, permissions, replica identity and consumer feedback as parts of the public interface. Verify both publisher and subscriber behavior under [ADR 033](033-logical-change-capture.md). Scope compatibility claims to tested workflows.

Provide a consistent snapshot-to-stream handoff and durable LSN resume positions across elections. Preserve transaction boundaries, required old row values and decoding dependencies until safe to reclaim. Allow redelivery after disconnect; invalidate a slot explicitly if retention limits preclude resumption. Document any retention default differing from PostgreSQL.

#### Alternatives considered

A proprietary feed needs custom connectors. Exposing physical redo ties consumers to storage internals. Supporting pgoutput semantics requires neither PostgreSQL's native module ABI nor third-party output plugins.

#### Review gate

Run an unmodified Debezium PostgreSQL connector against PG18 and VEDB. Snapshot during writes, stream multi-table transactions, transfer leadership and reconnect from a saved offset. Verify completeness, transaction boundaries, absence of aborted writes and compatible redelivery. Exercise replica identity FULL and explicit slot invalidation after retention expiry.

#### References

- <https://www.postgresql.org/docs/18/protocol-replication.html>
- <https://www.postgresql.org/docs/18/protocol-logicalrep-message-formats.html>
- <https://www.postgresql.org/docs/18/logicaldecoding-explanation.html>
- <https://debezium.io/documentation/reference/stable/connectors/postgresql.html>

<a id="contract-039"></a>

### Temporary relations (formerly ADR 039)

Status: Accepted · Area: Transactions

#### Decision

Implement PostgreSQL TEMP tables as session-local relations on the serving node. Use a private catalog namespace and temporary storage outside the replicated database state. Retain normal transactional semantics within the session (including savepoint rollback and ON COMMIT actions). Reclaim local objects on session termination and sweep orphaned temporary storage on restart. A connection lost during failover reconnects as a new session.

When a permitted statement copies temporary data into a permanent table, replicate the resulting permanent changes, not SQL requiring access to the private table. Keep replica endpoint write restrictions intact. Shared UNLOGGED tables have a different lifetime and visibility contract as described below.

#### Alternatives considered

Replicating temporary relations spends quorum and archive bandwidth on state that does not survive reconnection. Treating every statement touching a temporary table as local loses durable changes in mixed transactions.

#### Review gate

Run libpq schedules against PG18: two sessions create same-named temporary tables, exercise default ON COMMIT PRESERVE ROWS, DELETE ROWS, DROP and savepoint rollback. Insert into a permanent table from a temporary one; fail over after commit acknowledgment. Check that the copied rows survive, the reconnected session has no old temporary relation, and rolled-back copies never appear.

#### References

- <https://www.postgresql.org/docs/18/sql-createtable.html>
- <https://www.postgresql.org/docs/18/sql-declare.html>

<a id="unlogged-relations"></a>

### Shared UNLOGGED relations

Keep shared UNLOGGED rows in a primary-local storage domain with local MVCC; replicate catalog definitions, not row or index contents. Preserve contents on clean restart of the same primary with verified continuity. Reset local contents after crash and begin empty on leadership transfer. Fence stale local contents by leadership generation, including when a former primary returns. Standby queries against these tables fail explicitly. Backups preserve the definition but restore empty contents.

Mixed transactions require atomic visibility while the primary is healthy: serialize local publication with the normal SQL outcome and preserve savepoint/abort semantics. Replicate the resulting permanent writes even when their source is unlogged. Isolate local pages, allocations and undo from replicated physical redo so replay does not require missing page contents. If this separation is unavailable, reject UNLOGGED explicitly rather than silently treating it as TEMP or permanent.

#### Alternatives and costs

Fully logging rows simplifies recovery but removes the principal write-path benefit and changes crash/standby behavior. Treating them as temporary loses cross-session visibility. Explicit non-support avoids a second storage lifecycle at the cost of blocking applications that use shared transient staging.

#### Review gate

Compare cross-session visibility and rollback against PG18. Check clean restart, crash, planned transfer and old-leader rejoin. Promote after a committed transaction modifies both permanent and unlogged rows; keep permanent rows, reset unlogged data and reject stale access. Benchmark shared staging against logged tables; measure actual WAL bytes and commit latency separately.

#### References

- <https://www.postgresql.org/docs/18/sql-createtable.html>
- <https://www.postgresql.org/docs/18/hot-standby.html>
