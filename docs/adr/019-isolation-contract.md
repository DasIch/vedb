# ADR 019: Isolation contract

Status: Accepted · Area: Transactions

## Question

Which anomalies are permitted?

## Recommendation and rationale

Implement PG read committed with statement snapshots and write-conflict rechecks, then repeatable read via transaction snapshots. PostgreSQL-compatible SERIALIZABLE is a target, not an optional substitute for lower levels. Until tested, explicitly reject it and document that applications using it cannot yet migrate unchanged (see [ADR 001](001-compatibility-boundary.md)).

## Alternatives not recommended now

Snapshot isolation alone permits write skew; default serializable adds retries and changes application behavior.

## Review gate

Use property-based tests through libpq against PostgreSQL 18 and VEDB. Generate small initial tables, transactions (point and predicate reads, inserts, updates, commit and rollback), and controlled multi-session interleavings. Record observations, SQLSTATEs and final rows. Check each history against an independent model of the requested isolation level; use PG18 to validate the model and compare allowed outcomes rather than demanding identical winners. Include own writes in every snapshot model.

- READ COMMITTED (also requested as READ UNCOMMITTED): plain SELECT sees committed data at statement start plus own writes. Generate concurrent UPDATE waits and check predicate re-evaluation after the blocking writer commits.
- REPEATABLE READ: ordinary reads, including predicate scans, agree with one transaction snapshot plus own writes. Exercise concurrent updates of the same row and the PostgreSQL serialization-failure path. Include write skew as a permitted outcome for disjoint writes; do not require it on every run.
- SERIALIZABLE: for bounded histories, enumerate serial orders of committed transactions over the generated initial state. At least one must reproduce their reads, affected rows and final state. Include predicate-dependent write skew; verify serialization failures report SQLSTATE 40001. Test explicitly synchronized conflicting schedules so the checker cannot pass solely by observing serial execution.

Record the seed and schedule; shrink rows, operations and scheduling steps while preserving the failure. Keep minimized counterexamples as regression tests. Exercise checker sensitivity with intentionally invalid histories (dirty read, changed repeatable read, nonserializable committed cycle).

Run generated isolation workloads against the production core in the deterministic simulator from ADR 006. Generate fault schedules together with transactions; accelerate rare legal conditions such as page splits and delayed lock wakeups. Reuse a client-history format across simulation and Jepsen-style black-box tests on Kubernetes. Record isolation level, connection target, invocation/completion, observations and known versus ambiguous outcomes. Keep checkers independent of internal state. Use Elle for larger supported workloads and exact SQL models for small predicate-sensitive histories.

## References

- <https://www.postgresql.org/docs/18/transaction-iso.html>
- <https://www.postgresql.org/docs/18/mvcc.html>
- <https://github.com/jepsen-io/elle>
- <https://doi.org/10.1145/3448016.3457559>
