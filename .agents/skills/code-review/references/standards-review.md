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

## Verification

Select and combine rows from the testing standards for each changed behavior. Run applicable CI checks on the reviewed snapshot, including fmt, Clippy, locked tests and the built server's integration suites where relevant. Report commands, results, exploration bounds and gaps. Distinguish observed failures from plausible risks. Classify findings using the [review rules](../SKILL.md#findings-and-verdict).
