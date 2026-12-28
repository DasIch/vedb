---
name: code-review
description: Review vedb changes, a PR, or work since a revision against the task and Rust engineering standards. Required before every PR.
---

Adapted from [Matt Pocock's code review workflow](https://github.com/mattpocock/skills/blob/main/skills/engineering/code-review/SKILL.md).

## Establish scope

Resolve the supplied revision or the intended PR base. Verify the target branch is current and compute its merge base with HEAD. Record both SHAs, run `git log --oneline BASE..HEAD` and inspect `git diff BASE HEAD` using the merge base for BASE. For work in progress also inspect staged, unstaged and relevant untracked files. Keep unrelated local changes outside a PR review. Stop on an unresolved base or empty change.

Read the originating request, linked issue, acceptance criteria and relevant design docs. Discover applicable AGENTS.md files, contributing guides, coding standards, README, CI and lint settings. Trace changed behavior through callers, tests and failure paths. Review vedb as a server. Internal crate visibility alone creates no external compatibility or documentation requirement.

## Independent reviews

Run two read-only reviews in parallel with fresh-context agents when supported. Give both the scope, diff commands and commit list. Give the standards reviewer the project rules and this entire checklist, and the spec reviewer the original requirements. Otherwise perform separate passes yourself.

### Standards

Read both [engineering standards](references/engineering-standards.md) and [testing standards](references/testing-standards.md). Include both in the standards reviewer's brief. Identify affected subsystems, read the relevant accepted ADRs in [the index](../../../docs/adr/README.md), and select verification methods by behavior changed. Report relevant tests, exploration bounds and gaps. Cite the standard ID and ADR for each applicable finding.

- **Blocking** applies to violations of accepted architectural or correctness invariants, including A1–A3 where relevant, and missing evidence essential to correctness.
- **Required when applicable** is the default for other applicable standards. Require a concrete justification for omissions and flag unsupported exceptions.
- **Advisory** applies to discretionary maintenance and optimization opportunities.

Review introduced changes and regressions. Unrelated gaps between the current implementation and the target architecture do not block a PR.

Apply all relevant Rust best practices requiring judgment, including ones outside this checklist. Consult Rust documentation, the Rust API Guidelines, Rustonomicon and dependency contracts when uncertain. Check what automated tools actually enforce and inspect semantic gaps even when checks pass.

- **Design**. Check module boundaries, minimal visibility, idiomatic traits and iterators, precise names, coherent abstractions and domain types that exclude invalid states. Look for duplication, scattered changes, repeated branching, misplaced responsibilities, groups of parameters and speculative abstractions. Treat smells as judgment calls and respect documented conventions.
- **Ownership**. Trace moves, borrowing, lifetimes, clones, shared ownership, interior mutability, drop order, cleanup and temporary defaults. Check aliasing assumptions and whether guards survive longer than intended.
- **Failures**. Verify error context, propagation, recovery, explicit configuration defaults, panic invariants, intentional ignored results, shutdown and retry limits. Trace partial success, cancellation, timeout, rollback and lost replies. Check whether retrying can duplicate effects.
- **Concurrency**. Check Send/Sync assumptions, lock order, awaits under locks, blocking executor work, fairness, starvation, task supervision, channel closure, backpressure and bounded memory. Account for work continuing after cancellation.
- **Safety**. Validate each unsafe proof against actual lifetimes, alignment, initialization, provenance, FFI return contracts, thread safety and platform differences. Check arithmetic, conversions, indexing, Unicode boundaries, endianness and debug/release differences.
- **Server behavior**. Follow untrusted lengths and inputs through parsing, allocation and output. Check resource budgets, logging of sensitive data, protocol compatibility, transaction isolation, replica permissions, fencing, quorum and membership changes. Trace WAL write, sync, acknowledgement, crash recovery, upgrades and rollback on disk.
- **Cost and maintenance**. Check hot-path allocations, copying, I/O, complexity, portability, dependency features and justification. Verify comments explain invariants. Require proportionate evidence for performance claims and regression coverage for failures, boundaries, concurrency and recovery. Consider determinism and reproducibility.

Run applicable checks from CI, including fmt, Clippy, locked tests and the built server's integration suites where relevant. Report unavailable checks and distinguish observed failures from plausible risks.

### Spec

Map each requested behavior to implementation and evidence. Identify missing or partial requirements, incorrect results and unrequested scope. Cite the requirement for each finding. If no spec is available, mark this pass unavailable and explain what could not be verified.

## Report

Keep Standards and Spec separate. For each issue give severity, file and line, triggering scenario, impact, supporting rule or requirement, suggested correction and regression check. Separate blockers from suggestions. Finish with counts and highest severity per pass, checks run, gaps and reviewed base and head. State explicitly when a pass has no findings.
