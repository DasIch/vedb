# VEDB engineering standards

Numbers in parentheses identify records in the [ADR index](../../../../docs/adr/README.md).

## Architecture

- **A1** Functional core, imperative shell (002, 004, 016, 017). Keep decisions and transitions deterministic over explicit inputs. The shell performs effects such as I/O and scheduling. Local mutation of explicitly supplied state is fine.
- **A2** Explicit nondeterminism (004). Inject time, randomness, scheduling, message delivery and storage completions wherever they influence correctness.
- **A3** Shared production core (004). Drive production algorithms from the simulated shell, including restart and recovery. Keep independent models for checking results.
- **A4** Domain boundaries (029, 034). Distinguish identifiers, log positions, transaction identities and database scopes with types where mix-ups could break correctness.
- **A5** Policy and mechanism (016). Make semantics, legality, strategy selection, costing and execution independently testable.
- **A6** Authoritative transitions (004, 028, 033). Trace persistence, replication and visibility to one authoritative decision. Check that derived state can be reconstructed consistently.

## Distributed systems and durability

- **D1** Single log (004, 028). Raft carries physical redo. Reject divergent recovery and replication histories.
- **D2** Durability boundaries (004, 005, 028). Distinguish buffering, persistence, replication, commitment, application and acknowledgment at each transition.
- **D3** Commit success (005). Require a durable quorum under Raft's commit rules and local leader application before SQL success.
- **D4** Fencing (006, 007). Trace lost authority, stale sessions and a former leader resuming. Prevent stale authoritative operations.
- **D5** Read consistency (007). Check quorum leadership confirmation and apply progress for primary reads. Preserve the replica endpoint's read-only and freshness contract.
- **D6** Atomic recovery (004, 013, 028). Check crashes and ambiguous replies for partial effects, including transactions spanning catalog and data changes.
- **D7** Safe reclamation (011, 014, 019). Identify every visibility, rollback, recovery, replication and archive consumer before freeing history, WAL or snapshots.
- **D8** Versioned formats (024). Check consensus commands, WAL, pages and backups across old and new readers, writers, activation and rollback.

## Resources and progress

- **R1** Bound memory, connections, queued work, proposals and retained history (012, 017, 032). Check counts and bytes, including aggregate and transient costs.
- **R2** Admission before growth (032). Acquire credits before allocation or accepting obligations, including forward and rollback WAL.
- **R3** Protected progress (032). Preserve capacity for rollback, recovery and consensus traffic during foreground saturation.
- **R4** Cooperative execution (015, 017). Bound CPU between yields and isolate blocking work behind admission limits.
- **R5** Efficient execution (015, 026). Avoid unnecessary copying and materialization. Check streaming, batch size and large-value handling.
- **R6** Overload (032). Specify wait, spill, rejection and failure behavior. Check recovery after exhaustion.

## PostgreSQL compatibility

- **P1** PostgreSQL 18 behavior (001, 002). Check supported results, types, SQLSTATEs, cursor positions and transaction behavior.
- **P2** Concurrent outcomes (001, 004, 030). Verify membership in the allowed histories for the requested isolation level, including own writes.
- **P3** Compatibility boundary (001, 003). Reject misleading acceptance, silent semantic divergence and accidental extension support.
- **P4** Scope (028, 029, 034). Trace session, database, transaction and cluster ownership across connections and transitions.

## Operations and decisions

- **E1** Evidence for optimization (009, 016, 025, 030). Compare representative workloads with equivalent resource budgets and report tradeoffs.
- **E2** Observability (023). Make transitions, failures, pressure and recovery diagnosable. Distinguish consensus progress from archive progress.
- **E3** Upgrade and rollback (024). Identify irreversible transitions, activation prerequisites and safe operational recovery steps.
- **E4** Least privilege (022). Preserve trust boundaries and use established security implementations.
- **E5** Decision consistency (all affected ADRs). Surface intentional departures for explicit architectural reconsideration. Distinguish accepted invariants from hypotheses awaiting benchmarks.
- **E6** Formal specification alignment (all affected ADRs). Keep models under `specs/`, their documented assumptions and action mappings, production behavior and deterministic scenarios consistent with the accepted contract. Check changes in either direction. Require an update wherever a change invalidates that correspondence. Explain why an unchanged abstraction still covers the changed behavior.
