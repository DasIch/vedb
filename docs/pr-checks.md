# Verify published PRs

Run from the repository root with an authenticated GitHub CLI.

```sh
./scripts/pr-checks 252
./scripts/pr-checks 249 250 251 252 --watch
```

The watcher prints a JSON array on each change and tracks the PR head across
pushes. It expects quality, test, visibility, coverage and every shard in the
[mutation workflow](../.github/workflows/mutations.yml). Only GitHub Actions
jobs in the PR repository count toward these requirements. Routine jobs must
belong to `CI` and shards to `Mutation testing`. Missing jobs stay pending. A skipped or neutral required job fails verification. For a historical
workflow use one `--require NAME` per expected job to replace the current list.

| Exit | Meaning |
|---|---|
| 0 | All required jobs passed and other checks finished successfully or were neutral or skipped |
| 1 | At least one failure |
| 2 | Lookup, file or usage error |
| 8 | Pending or missing checks |

Watch mode listens for GitHub check suite, PR state and head changes via
`gh event listen`. It refreshes individual shards every 30 seconds, including
when events are unavailable. The default deadline is two hours. Override
with `--timeout SECONDS`. The deadline covers all PRs, log lookups and retries.
The watcher reports completed failures while sibling jobs continue.

Inspect `infrastructure` for runner shutdowns and lost communication,
`limit` for local resource failures, and `groups` for surviving or timed out
mutations. GitHub may expose only check annotations after a lost runner.
`last_mutation` identifies the last observed trial, which may have finished
before the interruption. `prior_jobs_by_location` counts earlier jobs on the
same PR with the same file and line. Check the actual diff before assuming
a repeated cause. A `log_error` means GitHub could not supply diagnostics.

## Merge a reviewed head

Ordinary watches are read-only. When explicitly authorized to squash merge
one reviewed PR after all checks pass, supply both full commit IDs. Use
the reviewed tip of main for `TARGET_SHA`, even when the merge base differs.

```sh
./scripts/pr-checks "$PR" --watch --merge-head "$HEAD_SHA" --target-sha "$TARGET_SHA"
```

This mode requires the full default matrix and successful checks. It
rejects changed revisions, drafts, conflicts, skipped checks and incomplete
results. It refreshes the PR and main immediately before requesting a
squash merge and verifies the returned commit. GitHub enforces the head
SHA atomically. The target check is a separate read, so use branch
protection to require an up-to-date branch when main can advance during
the merge request. On an uncertain result inspect GitHub before retrying.

## Replay a failure

Each completed mutation job gets a structured report at
`target/pr-checks/JOB.json`. Use `--reports PATH` on all commands to keep
reports across worktrees and Cargo cleanups. The watcher requests each
finished job directly while siblings run. It keeps mutation names and
metadata, never a copy of the console log.

The summary groups faults by file, function and line. Review the property
shared by the reported sites. A list of variants at a single arithmetic
expression often needs one independent boundary assertion. The report
records `first_failure_at` from the first missed or timed out mutation in
the log and `completed_at` when the job finished. GitHub may withhold the
log until completion.

On a trusted revision, use the printed `replay` command with the saved job
report. For example, a subset can be selected by source path.

```sh
./scripts/mutations replay --report target/pr-checks/163386013468.json --group src/core/secondary
```

The report contains the tested merge, base, PR head, shard, seed, case count
and complete survivor and timeout lists. Obtain the tested Git objects
locally before replay. Keep the report with the revision it describes.

## Track verification over time

```sh
./scripts/pr-checks --history
./scripts/pr-checks --classify 163386013468 1 test-gap --reason 'Stale learner admitted in the negative control'
```

These commands work offline. History prints one JSON record per observed
job, including reruns. Compare outcomes for the same scope using the run,
revision, shard and timestamps. Sum counts across the shards of each run.
Use the earliest start and latest completion for elapsed time. Missing
outcome counts on a cancelled or interrupted job are unknown.

Number findings from one, survivors first and then timeouts in report order.
Record `test-gap` when the assertion is missing, `defect` for incorrect
production behavior or `equivalent` when independent review established
equivalence. Include the evidence in `--reason`. History retains unclassified
counts. Labels only describe findings and never change the CI verdict.
