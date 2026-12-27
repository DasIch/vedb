# ADR 004: Replication unit and leader election

Status: Accepted · Area: Availability

## Decision

Use one Raft group per cluster for a single order of catalog and data changes. Deploy three full voters in independent failure domains within one region. A communicating majority can make progress after a leader failure once communication and scheduling stabilize. One leader handles writes; losing quorum trades availability for safety. The fault model covers crashes, restarts and partitions.

## Rationale and alternatives

Raft couples voting eligibility to log freshness and specifies how a new leader repairs divergent suffixes. Together with its quorum and current-term commit rules, this preserves acknowledged commits across elections. Multi-Paxos and Viewstamped Replication also support this architecture; prefer Raft for its explicit election and log-repair rules and available Rust implementations. External election plus asynchronous streaming separates primary selection from data durability. Per-shard groups spread writes but add cross-group transaction coordination.

## Verification: deterministic simulation and independent oracles

Use the production Rust core for Raft transitions, transaction visibility, recovery and promotion. The shell executes explicit effects. Inject time, randomness, scheduling, message delivery and storage completions through interfaces. A simulated shell drives these interfaces with virtual time and a seeded scheduler. Model buffered writes separately from durable state; a crash discards volatile state, and restart runs production recovery. Capture seed, build, workload and ordered fault/scheduling decisions; replay and minimize failures into regression cases.

Exercise both planned leader transfer under load and abrupt failover. Delay, drop, duplicate and reorder messages; isolate and rejoin an old leader; crash nodes around append, flush, apply and client reply. Include quorum loss and recovery. Pin one regression to a leader crash after acknowledging a majority-durable commit but before notifying followers of commitment. Check that the successor preserves it.

Check two layers independently:

- **Protocol invariants at every simulated step:** one elected leader per term, matching committed prefixes, no replacement of committed entries, ordered application and durable recovery. Check eventual progress separately after faults cease and a healthy majority can communicate.
- **Client-visible transaction histories:** record invocations, results, SQLSTATEs and connection loss. Check against an independent model of the requested PostgreSQL isolation level, calibrated with controlled libpq schedules against PostgreSQL 18. Check atomic visibility of multi-row writes, acknowledged-commit survival, absence of aborted writes, statement snapshots at READ COMMITTED and stable snapshots at REPEATABLE READ. For SERIALIZABLE workloads check for a legal serial history. Model ambiguous COMMIT replies as either committed or aborted, consistently across later observations. A lost session may terminate a transaction; it never licenses partial effects. Include catalog and data updates in the same transaction.

## Review gate

Run fixed regressions and bounded exhaustive small-cluster schedules in CI; run longer randomized campaigns on a schedule. Publish explored bounds, seeds and coverage by fault boundary, election path and isolation workload. Require replayable counterexamples and retain minimized regressions. Complement simulation with black-box libpq histories against real processes under partitions, kills and restarts: these exercise the production shell and validate simulator assumptions. The aim beyond a black-box campaign is *additional observable invariants and reproducible internal fault schedules*, not a claim of exhaustive correctness.

## References

- [Raft extended paper](https://raft.github.io/raft.pdf)
- [FoundationDB: simulation testing in a transactional database](https://doi.org/10.1145/3448016.3457559)
- [Elle: transactional history checking](https://www.vldb.org/pvldb/vol14/p268-kingsbury.pdf)
- [PostgreSQL 18 transaction isolation](https://www.postgresql.org/docs/18/transaction-iso.html)
