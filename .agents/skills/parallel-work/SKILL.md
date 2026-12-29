---
name: parallel-work
description: Identify unblocked VEDB issues, schedule parallel implementation, or reconcile a batch of overlapping PRs.
---

## Plan

1. Run `./scripts/backlog --json` from the repository root. Check warnings affecting the requested scope. Verify closed prerequisites against main and check for work already underway. Resolve unknown relationships before scheduling those issues.
2. Read the goal, acceptance test and parallel work sections for candidates. Locate shared implementation areas with targeted searches such as `rg -n -C 3 'symbol' src tests`. Read the relevant function or ADR section around each hit. Expand only where a caller, invariant or failure path needs tracing. Share paths and line ranges with workers so they can open the same evidence.
3. Refine the suggested batches. Group changes touching the same parser rules, persisted formats, transaction paths or fixtures. Assign each shared contract an owner, a landing order and a combined regression case. Queue overlapping edits behind the owning change. Allow independent preparation up to the stopping point in the [issue relationships](../issue-writing/SKILL.md).
4. Report issue numbers, implementation areas, outstanding blockers, landing order and evidence for exceptions. For planning requests, finish here.

## Implement and integrate

1. Before each launch, fetch origin, verify the issue is still open and ready, and start an isolated worktree at the latest origin/main. Give each requested worker its issue, base SHA, ownership boundaries, integration case and publication scope. Track queued, active and merged issues separately.
2. As commits arrive, run `git merge-tree --write-tree HEAD_A HEAD_B` with the actual commit IDs for overlapping branches and against current origin/main. Exit 1 indicates conflicts. Inspect the reported paths and coordinate fixes with their owners. For shared behavior, trial merge in landing order in a disposable detached worktree and run the combined regression there. Keep trial commits local.
3. Use the [PR skill](../pr/SKILL.md) for each pull request. After each observed merge, refresh origin/main and the backlog, recheck every remaining head against main and update the queue. For authorized conflict fixes, preserve both behaviors, rerun combined tests and repeat review on the revised head.
4. Finish when each requested issue has a verified outcome or a named blocker. Report PR links, tested combinations, pending checks and the base used for the last conflict check.
