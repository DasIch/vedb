# Standards review

Read the [engineering standards](engineering-standards.md) and [testing standards](testing-standards.md). Use the [ADR index](../../../../docs/adr/README.md) to locate affected decisions. Check each record's status and verification requirements.

Account for every changed file, grouping related files by subsystem. For each subsystem, track applicable standards, governing ADRs, evidence and gaps. Explain each unverified standard. Review introduced changes and regressions. Unrelated gaps between current implementation and target architecture are outside scope.

## Rust and server checks

Apply the following checks where relevant, including semantic issues that automated checks miss. Consult Rust documentation, the Rust API Guidelines, Rustonomicon and dependency contracts when uncertain.

- **Design**. Check module boundaries, minimal visibility, idiomatic traits and iterators, precise names, coherent abstractions and domain types that exclude invalid states. Look for duplication, scattered changes, repeated branching, misplaced responsibilities, groups of parameters and speculative abstractions. Treat smells as judgment calls and respect documented conventions.
- **Ownership**. Trace moves, borrowing, lifetimes, clones, shared ownership, interior mutability, drop order, cleanup and temporary defaults. Check aliasing assumptions and whether guards survive longer than intended.
- **Failures**. Verify error context, propagation, recovery, explicit configuration defaults, panic invariants, intentional ignored results, shutdown and retry limits. Trace partial success, cancellation, timeout, rollback and lost replies. Check whether retrying can duplicate effects.
- **Concurrency**. Check Send/Sync assumptions, lock order, awaits under locks, blocking executor work, fairness, starvation, task supervision, channel closure, producer and consumer behavior under backpressure. Account for work continuing after cancellation.
- **Safety**. Validate each unsafe proof against actual lifetimes, alignment, initialization, provenance, FFI return contracts, thread safety and platform differences. Check arithmetic, conversions, indexing, Unicode boundaries, endianness and debug/release differences.
- **Server inputs and output**. Trace untrusted lengths and values through parsing, allocation and output. Check logs for sensitive data. Trace upgrade and rollback behavior across mixed-version peers and persisted data.
- **Maintenance**. Check hot-path allocations, I/O, complexity, portability, dependency features and justification. Verify comments explain invariants.

## Formal specifications

Apply E6 and T10 when a change touches a model, its runner or a contract, implementation path or test it covers. Look for relevant models under `specs/` even when the diff leaves that directory untouched.

- Trace the affected ADR and production paths through the model's actions, guards, assumptions and observable results. Check the reverse mapping for model changes. Flag newly possible production schedules that the model rules out, stale mappings and weakened properties or bounds that hide a regression.
- For [commit failover](../../../../specs/commit/README.md), follow `Replica::start` and `Replica::drive` through voter persistence, application, delivery and recovery. Compare each witness with the corresponding deterministic Rust case at the same interruption point. Check both uncertain outcomes, row multiplicities and primary versus replica visibility. Record missing counterparts as verification gaps.
- Run the documented exhaustive check and witness searches on the reviewed snapshot. For model or harness changes, also reproduce the negative controls and identify the violated properties. Verify the documented tool versions, bounds and state counts. Report discrepancies and any checks you could not run. A bounded safety result alone cannot establish Rust correctness or progress.

## Verification

For tests that consume results, retry work or wait on a peer, trace what happens if the implementation keeps producing rows, yields forever or stays silent. Verify each wait has a bound and exhaustion fails with a diagnostic. Check that the bound still permits the largest valid fixture.

Select and combine rows from the testing standards for each changed behavior. Run applicable CI checks on the reviewed snapshot, including fmt, Clippy, locked tests and the built server's integration suites where relevant. Report commands, results, exploration bounds and gaps. Distinguish observed failures from plausible risks. Classify findings using the [review rules](../SKILL.md#findings-and-verdict).
