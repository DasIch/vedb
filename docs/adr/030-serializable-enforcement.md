# ADR 030: Serializable enforcement

Status: Accepted · Area: Transactions

## Decision

Require serializable committed histories; select the enforcement mechanism on measured OLTP goodput, tail latency and resource use, including interference from large transactions. Prototype serializable snapshot isolation (SSI) on the writable primary as the first candidate, not as a requirement to reproduce PostgreSQL victim selection. Use ADR 029 snapshots and existing same-row write-conflict checks. Track nonblocking predicate reads and read/write antidependencies, including writes to a version invisible to a concurrent reader. Detect dangerous structures using overlap and commit ordering; abort a participant with SQLSTATE 40001 when necessary. Use PostgreSQL SSI as the algorithmic reference, not a bespoke cycle heuristic. A SELECT returning no rows still has a read footprint. Track key ranges for index scans and conservatively use relation markers for heap scans or memory-pressure promotion. Markers must survive until overlapping transactions can no longer form a dangerous structure.

Serialize conflict validation and commit-order reservation so concurrent candidates cannot both pass on stale dependency state; batch durable outcomes using ADR 028. Do not retain provisional approvals across leader changes. With old sessions terminated and outstanding old-leader transactions resolved before admitting new work, start a new tracker for the new leadership epoch. Handle SERIALIZABLE READ ONLY DEFERRABLE by waiting for a proven safe snapshot. Keep follower semantics explicit: do not advertise primary SSI on a standby without a corresponding proof/protocol. Match PG18's hot-standby restriction on SERIALIZABLE for the initial replica path.

## Alternatives

Strict two-phase locking with range/gap protection blocks conflicting writes, adds deadlocks and changes reader/writer behavior. Commit-order optimistic validation (abort on a concurrent committed write intersecting a read footprint) fits the Raft order, but rejects some legal serial orders that SSI admits. Plain snapshot isolation misses disjoint-write cycles. SSI adds memory, index integration and subtle concurrency invariants; conservative footprints can cause false positives.

## Review gate

Use independent bounded-history serializability checks and PG18 differential schedules. Exercise empty-range phantoms, write skew, ordered non-cyclic conflicts, safe deferrable reads, marker escalation, concurrent commit approval, and failover between validation and durable commit. Include transactions overlapping a previously committed participant. Compare SSI against commit-order range validation using identical workloads, durability, memory budgets and client retry policy. Include long read-write scans, sparse reads and a large streaming write concurrent with short OLTP transactions. Measure logical operations completed per second, retry-inclusive p99 by workload class, conflict-state memory, retained history, and large-transaction completion/starvation. Stress metadata limits: escalate, spill or abort safely rather than discard dependencies. Preserve ADR 028 streaming; do not require a fixed payload-size or elapsed-time cap for correctness. Do not require identical victim selection or retry counts.

## References

- <https://www.postgresql.org/docs/18/transaction-iso.html>
- <https://www.postgresql.org/docs/18/hot-standby.html>
- <https://www.vldb.org/pvldb/vol5/p1850_danrkports_vldb2012.pdf>
- <https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html>
- <https://apple.github.io/foundationdb/developer-guide.html#conflict-ranges>
