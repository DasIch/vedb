# Verification standards

Numbers in parentheses identify records in the [ADR index](../../../../docs/adr/README.md).

- **T1** Property-based testing (001, 002, 004). Default to Hegel for meaningful input spaces or invariants. Inspect generators, edge cases, shrinking and assertions.
- **T2** Deterministic simulation testing (DST, 004, 005, 006). Exercise schedule-sensitive correctness, distributed transitions, durability and recovery with virtual time, controlled delivery and separate buffered and durable state.
- **T3** Independent oracles (001, 004). Check against an independent model, reference system or separately specified invariant. Explain how the check could detect a production bug.
- **T4** Differential testing (001, 002). Compare PostgreSQL-visible behavior through libpq against PostgreSQL 18, allowing all legal race outcomes.
- **T5** Reproducibility (002, 004). Capture seed, build, workload and ordered scheduling and fault decisions. Replay, minimize and retain failures as regressions.
- **T6** Fault boundaries (004, 005, 013, 028). Inject failures immediately before and after append, flush, commit, apply, visibility and reply as applicable.
- **T7** Safety and liveness (004, 032). Check invariants at every step and separately check eventual progress once faults cease and prerequisites return.
- **T8** Real processes (004). Complement simulations with real clients, filesystems, partitions, process kills and restarts to validate shell assumptions.
- **T9** Exploration bounds (004). Report schedules, fault classes, election paths, isolation workloads and input bounds exercised. Distinguish fixed regressions and bounded exhaustive CI runs from longer randomized campaigns.
- **T10** Bounded model checking (004, 005, 007, 028). Separate assumptions from checked properties. Derive observations from transitions so violations remain detectable. Verify scenario reachability, including each permitted ambiguous outcome. Check that the default configuration exhausts its documented bounds and negative controls fail for the intended properties.

## Verify each changed invariant

For each applicable row, identify the forbidden behavior, the smallest
counterexample and the assertion that would fail. Combine equivalent cases.
A test exercising the line provides a starting point for this check.

| Behavior | Evidence to look for |
| --- | --- |
| Validation or authorization | Falsify each necessary condition while its neighbors hold. Check the valid case too. |
| Reservations and capacity | Derive the bound independently, for example from serialized bytes. Check exact fit, one short, the last permitted entry and the first rejected one. |
| Encoding and recovery | Reject truncated, malformed and cross-record inconsistencies. Check restored contents against an independent history, including plausible incorrect states. |
| Distributed transitions | Withhold one prerequisite at a time, including stale acknowledgements. Restore it and require bounded progress. |
| Retries and waits | Force a non-progressing peer or child. Require a deadline, useful diagnostics and cleanup. |
| Optimizations | Observe the intended path and compare results with an independent reference. |

Prefer an independent oracle, then an observable invariant, then a targeted
boundary example. Check internal details directly when the mechanism itself
is required. For each survivor distinguish a product defect, missing test,
or equivalent behavior. For equivalence explain why all reachable inputs
give the same observable result and seek independent review. Simplify the
code where possible. Any narrow exclusion needs its own reviewed rationale.
Classification alone never waives CI.

## Select evidence by change

| Change | Expected evidence |
|---|---|
| Pure algorithm | Generated properties and focused examples |
| Parser or binder | Generated valid and malformed differential cases |
| Encoding or durable format | Round trips, malformed inputs and compatibility properties |
| Transactions | Generated histories checked against independent isolation models, including ambiguous commits |
| Raft or membership | DST with generated delivery schedules, partitions, quorum loss and interrupted membership changes |
| WAL or recovery | DST with crashes, truncation, torn writes and persistence boundaries |
| Formal model or behavior it covers | Check correspondence under E6, run the affected model checks under T10 and compare witnesses with the corresponding production-code tests |
| Resource admission | Generated exhaustion and recovery workloads |
| Network protocol | Real clients and malformed input |
| Mechanical refactor | Existing relevant regressions |
| Bug fix | Reproducing regression, generalized into a property when meaningful |
| Documentation or ADR | Check references, internal consistency and agreement with accepted decisions |
| Agent instructions or skills | Exercise representative invocation branches and completion criteria |
| Build, dependencies or CI | Validate affected configuration and run affected build or CI commands |
| Test infrastructure | Show the test detects the intended failure and passes on correct behavior |

Combine rows for overlapping changes. Explain why any applicable evidence is missing and what uncertainty remains.
