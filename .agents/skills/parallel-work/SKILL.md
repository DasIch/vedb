---
name: parallel-work
description: Identify unblocked VEDB issues, schedule parallel implementation, or reconcile a batch of overlapping PRs.
---

## Plan

1. Run `./scripts/backlog --json` from the repository root. Check warnings affecting the requested scope. Verify closed prerequisites against main. Check open PRs for omitted links. The planner matches a line starting with `For #75` or explicit links like `Refs #75` in main-targeting PR titles and bodies. Resolve unknown relationships before scheduling those issues.
2. Reconcile [acceptance evidence](#acceptance-evidence) for selected issues. During implementation or reconciliation, [close verified issues](#close-verified-issues) before assigning work. For planning alone, report candidates without changing GitHub. Resolve each “needs completion plan” warning before dispatch. Schedule from refreshed batches, prioritizing issues that can finish. Locate shared implementation areas with targeted searches such as `rg -n -C 3 'symbol' src tests`. Read the relevant function or ADR section around each hit. Expand only where a caller, invariant or failure path needs tracing. Share paths and line ranges with workers so they can open the same evidence.
3. Refine the suggested batches. Record expected shared files and directory roots for selected issues in `$(git rev-parse --git-common-dir)/backlog-areas.json` as a JSON map such as `{"87":["src/core/bind.rs"],"110":["src/core/bind.rs","src/locks"]}`. Keep unrelated entries. Include open PRs touching these areas. Rerun `./scripts/backlog --json` with `--active N` for each assigned issue without a PR. Check `overlaps` and `waiting_for` before dispatch. Group changes touching the same parser rules, persisted formats, transaction paths or fixtures. Assign each shared contract an owner, a landing order and a combined regression case. Queue overlapping edits behind the owning change. Allow independent preparation up to the stopping point in the [issue relationships](../issue-writing/SKILL.md).
4. Report issue numbers, implementation areas, outstanding blockers, landing order and evidence for exceptions. For planning requests, finish here.

## Acceptance evidence

Compare the goal, acceptance test and parallel work sections with merged PRs and current main. Record local notes in `$(git rev-parse --git-common-dir)/backlog-evidence.json` keyed by issue number. Preserve unrelated entries. Use `--evidence PATH` for an alternate file. Copy `main` and the issue’s `updated_at` from the JSON plan.

```json
{
  "75": {
    "main": "<full tested SHA>",
    "updated_at": "<issue timestamp>",
    "change": "Restart now passes. Short-write latency is still unmeasured.",
    "criteria": {
      "Follower restart": {
        "status": "passed",
        "evidence": "<command and observed result on main>",
        "prs": [239, 245]
      },
      "Short-write p99": {
        "status": "pending",
        "evidence": "Existing timing run omitted sustained load",
        "prs": [219]
      }
    },
    "completion_plan": "Extend the shared-page workload to sustained load and measure short-write p99 across recycling."
  }
}
```

The example shows two criteria. Cover every requirement from the goal and acceptance test. Convert old free-text notes on reconciliation. Keep optional improvements separate. For each criterion list implementing PR numbers (empty if none), commands and results or the verification gap. Use `passed` only for verified main behavior, `pending` for actionable work and `blocked` with a concrete `blocker` for an external dependency or decision. Record what changed since the previous session, including any lack of progress.

Recheck stale evidence against the latest issue and main. For repeated merges, explain in `completion_plan` how to finish every remaining criterion and verify the result. Surface architectural blockers immediately. Refresh the planner after writing notes. The coordinator owns the shared file.

## Close verified issues

Check each candidate against the live issue, merged changes and current main. Skip closed issues. When every acceptance criterion passes on main and no associated PR remains open, close the issue as completed without asking for confirmation. Comment once with the implementing PRs, tested SHA and acceptance results, reusing existing evidence comments. Verify the closed state and refresh the backlog before scheduling newly unblocked work.

For work awaiting merge, use the [PR linkage rules](../pr/SKILL.md#summary).

## Schedule verification

- With four slots, start with a coordinator, two independent implementers and one available review slot. As work finishes, free a second slot for the two fresh-context [review passes](../code-review/SKILL.md). Keep the author available for fixes. Queue overlapping edits behind their contract owner.
- Run the [worktree checks](../../../docs/environment.md) for each worker’s test groups before starting builds. Allow parallel local compilation with separate targets. Use `./scripts/with-resources build ./scripts/with-sccache cargo …` for direct Cargo builds. Run benchmarks under `./scripts/with-resources timing` before launching expensive jobs. Let active jobs finish without suspending their processes. Schedule CPU-heavy simulations away from timed workloads. The archive and pressure launchers serialize container use across checkouts. Wrap other competing container commands with `./scripts/with-resources container`.
- The coordinator owns [durable verification](../../../docs/environment.md#keep-checks-running-across-handoffs)
  in each worker checkout. Record IDs, revision, selection and seed. Share
  these with the author to prevent duplicate launches. Follow the [PR skill](../pr/SKILL.md)
  for quick and publication checks. Start complementary groups together on
  one stable snapshot. Collect failures while other workers continue. Reuse
  combined verification only for the same base, ordered heads and workload settings.

## Implement and integrate

1. Before each launch, fetch origin, verify the issue is still open and ready, and start an isolated worktree at the latest origin/main. Give each requested worker its issue, base SHA, ownership boundaries, integration case and publication scope. Assign the entire remaining acceptance test. Continue through implementation and focused verification until every criterion passes on the proposed head or a named blocker prevents further progress. Finish independent work before stopping. Keep related commits together for one publication review. Track queued, active and merged issues separately.
2. As commits arrive, run `git merge-tree --write-tree HEAD_A HEAD_B` with the actual commit IDs for overlapping branches and against current origin/main. Exit 1 indicates conflicts. Inspect the reported paths and coordinate fixes with their owners. For shared behavior, trial merge in landing order in a disposable detached worktree and run the combined regression there. Keep trial commits local.
3. Use the [PR skill](../pr/SKILL.md) for each pull request. Follow its issue linkage and partial publication rules. After each observed merge, refresh origin/main and the backlog, reconcile affected criteria and [close verified issues](#close-verified-issues), recheck every remaining head against main and update the queue. For authorized conflict fixes, preserve both behaviors, rerun combined tests and repeat review on the revised head.
4. Finish when each requested issue has a verified outcome or a named blocker. Lead with completed issues, closure candidates and unresolved blockers. Refresh acceptance notes and report every selected issue with its status, PR links and scope, outstanding criteria or blockers, and passing evidence for closure candidates. Include tested combinations, pending checks and the base used for the last conflict check.
