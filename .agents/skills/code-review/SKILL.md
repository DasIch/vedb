---
name: code-review
description: Review working-tree changes, a pull request or changes since a revision against requirements and engineering standards.
---

Adapted from [Matt Pocock's code review workflow](https://github.com/mattpocock/skills/blob/main/skills/engineering/code-review/SKILL.md).

## Establish scope

- **Pull request.** Resolve the target branch and proposed head from the PR or publication plan. Verify the target is current. Use the proposed commits exclusively, even when the checkout differs.
- **Since a revision.** Resolve the supplied revision as the target and current HEAD as the head.
- **Working tree.** Inspect staged and unstaged diffs and read relevant untracked files. Include committed changes when requested.

For committed changes, record the target, merge base and head SHAs separately. Use the merge base as BASE and the resolved head as HEAD_SHA in `git log --oneline BASE..HEAD_SHA` and `git diff BASE HEAD_SHA`. For a divergent “since” revision, disclose the common ancestor used. Stop on unresolved scope or an empty change.

Collect the originating request, linked issue, acceptance criteria and relevant design docs where available. Discover applicable AGENTS.md files, contributing guides, coding standards, README, CI and lint settings. Review vedb as a server. Internal crate visibility alone creates no external compatibility or documentation requirement.

## Incremental review

Keep the target, merge base, reviewed head, requirements, findings and
supporting checks for each pass. For a follow-up, first verify
`git merge-base --is-ancestor PREVIOUS HEAD_SHA`. Use incremental review
only when the target, merge base and requirements are unchanged, both
previous passes are available and the change is confined to tests or
documentation that preserves the reviewed behavior. Otherwise review the
full proposed diff. Always review production changes, architectural changes,
test infrastructure, changed gates and rewritten history in full.

Give each reviewer the evidence from their own pass and
`git diff PREVIOUS HEAD_SHA`. Verify that assertions and fixtures still
exercise each affected invariant. Revisit every earlier finding, including
accepted exceptions. Rerun affected checks and fault controls. Identify
which earlier evidence still applies and why. Escalate to a full review
when the scope is uncertain. Record a fresh verdict for each pass on
HEAD_SHA before declaring Ready.

## Independent reviews

Run two read-only reviews in parallel with fresh-context agents when supported. If all supported slots are busy, queue the reviews until slots free up. When independent agents are unavailable, perform separate passes and disclose that limitation. Give each reviewer the scope, diff commands, commit list, project rules, findings criteria and only their own assignment. Trace changed behavior through callers, tests and failure paths.

- **Standards.** Follow the [standards review](references/standards-review.md) through verification. Return coverage gaps and findings with applicable standard IDs and ADRs.
- **Spec.** Give this reviewer the original requirements. Account for every acceptance criterion as satisfied, partial, missing or unverifiable. Cite implementation and verification evidence or identify what is missing. Flag incorrect results and unrequested scope. Cite the requirement for each finding. If no requirements are available, report Spec unavailable and explain the uncertainty.

## Fault injection

Start with the [changed invariant checks](references/testing-standards.md#verify-each-changed-invariant).
For changed Rust production code inspect the [local mutation report](../../../docs/testing.md#mutation-testing)
for the reviewed snapshot. Confirm the selected and total counts, seed,
omitted areas and any prior CI failures. Run missing targeted checks before
a Ready verdict. Treat an empty inventory on changed behavior as a reason
to inspect scope and supply a manual control.

For important correctness properties, consider which domain faults could
escape the tests. Use the mutation report and existing evidence to decide
which faults are worth trying manually. Test each independently in a
disposable copy of the reviewed revision. Compare the relevant tests with
and without the fault using the same seed. Report the commands, seeds and
outcomes for each fault, or explain any verification gaps. Judge survivors
against the required behavior before requesting new assertions.

## Findings and verdict

Reconcile findings against the reviewed snapshot and evidence. Apply these rules to both passes.

- **Blocking.** Resolve violations of accepted architectural or correctness invariants (including A1–A3 where relevant) and gaps in evidence essential to correctness. Justification alone cannot clear a blocker.
- **Required.** Default for other unmet requirements and applicable standards. Resolve or record a concrete justification accepted by the reviewer. Flag unsupported exceptions.
- **Advisory.** Discretionary maintenance and optimization suggestions may remain open.

Return **Ready** only when both passes have reported outcomes, all blockers are resolved and every required finding is resolved or justified. A disclosed unavailable Spec counts as an outcome. An unfinished pass or unresolved mandatory finding means **Not ready**.

## Report

Keep Standards and Spec separate. Report exceptions concisely. For each issue give severity, file and line, triggering scenario, impact, supporting rule or requirement, suggested correction and regression check. Include accepted justifications. Give counts and highest severity per pass, explicitly marking completed passes with no findings. Finish with checks run, gaps, reviewed revisions or working-tree scope and the verdict.
