---
name: parallel-work
description: Identify unblocked VEDB issues, schedule parallel implementation, or reconcile a batch of overlapping PRs.
---

## Plan

1. Run `./scripts/backlog --json` from the repository root. Check warnings affecting the requested scope. Verify closed prerequisites against main. Check open PRs for omitted links. The planner matches a line starting with `For #75` or explicit links like `Refs #75` in main-targeting PR titles and bodies. Resolve unknown relationships before scheduling those issues.
2. Reconcile [acceptance evidence](#acceptance-evidence) for selected issues. Schedule ready issues and outstanding work on partially implemented issues. Locate shared implementation areas with targeted searches such as `rg -n -C 3 'symbol' src tests`. Read the relevant function or ADR section around each hit. Expand only where a caller, invariant or failure path needs tracing. Share paths and line ranges with workers so they can open the same evidence.
3. Refine the suggested batches. Group changes touching the same parser rules, persisted formats, transaction paths or fixtures. Assign each shared contract an owner, a landing order and a combined regression case. Queue overlapping edits behind the owning change. Allow independent preparation up to the stopping point in the [issue relationships](../issue-writing/SKILL.md).
4. Report issue numbers, implementation areas, outstanding blockers, landing order and evidence for exceptions. For planning requests, finish here.

## Acceptance evidence

Compare the goal, acceptance test and parallel work sections with merged PRs and current main. Record local notes in `$(git rev-parse --git-common-dir)/backlog-evidence.json` keyed by issue number. Preserve unrelated entries. Use `--evidence PATH` for an alternate file. Copy `main` and the issue’s `updated_at` from the JSON plan.

```json
{
  "75": {
    "main": "<full tested SHA>",
    "updated_at": "<issue timestamp>",
    "passed": "Crash schedules passed with cargo test …",
    "outstanding": "Measure short-write p99 under sustained load"
  }
}
```

Record commands and results in `passed`. Keep every unmet or unverified criterion in `outstanding`. Clear it only after all criteria pass on main. Recheck stale notes before scheduling. Refresh the plan after recording evidence. Surface closure candidates for explicit authorization before closing issues.

## Implement and integrate

1. Before each launch, fetch origin, verify the issue is still open and ready, and start an isolated worktree at the latest origin/main. Give each requested worker its issue, base SHA, ownership boundaries, integration case and publication scope. Track queued, active and merged issues separately.
2. As commits arrive, run `git merge-tree --write-tree HEAD_A HEAD_B` with the actual commit IDs for overlapping branches and against current origin/main. Exit 1 indicates conflicts. Inspect the reported paths and coordinate fixes with their owners. For shared behavior, trial merge in landing order in a disposable detached worktree and run the combined regression there. Keep trial commits local.
3. Use the [PR skill](../pr/SKILL.md) for each pull request. Link the issue with `For #N` in the summary. After each observed merge, refresh origin/main and the backlog, recheck every remaining head against main and update the queue. For authorized conflict fixes, preserve both behaviors, rerun combined tests and repeat review on the revised head.
4. Finish when each requested issue has a verified outcome or a named blocker. Refresh acceptance notes and report every selected issue with its status, PR links and scope, outstanding criteria or blockers, and passing evidence for closure candidates. Include tested combinations, pending checks and the base used for the last conflict check.
