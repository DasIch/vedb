---
name: pr
description: Prepare, write or open a pull request, including drafts.
---

Adapted from [Matt Pocock's PR workflow](https://github.com/mattpocock/skills/blob/main/skills/engineering/pr/SKILL.md), crediting [Dex Horthy's show-me](https://github.com/humanlayer/skills/blob/main/plugins/show-me/skills/show-me/SKILL.md).

## 1. Establish scope

Resolve the target branch and exact commits to publish. Record the remote head or branch absence. Check for an existing PR for the proposed branch and target. Reuse an existing PR for authorized updates. Inspect the proposed diff for unrelated files and secrets.

Check the diff against the [ubiquitous language](../../../docs/domain.md).
For added, renamed, redefined or retired concepts and changed relationships,
verify that both the glossary and UML diagram reflect the change.

For issue work, compare the proposed head with the full goal and acceptance test. Complete all independently achievable requirements before publication. Keep related commits in one PR. A partial PR requires a concrete reason for separate delivery, such as a prerequisite rollout or an explicitly requested split.

For Rust production changes, start [durable verification](../../../docs/environment.md#keep-checks-running-across-handoffs)
when the change compiles. Use the quick mutation sample during development.
On the proposed head run `./scripts/verify start publication` against the
intended target. Require a successful adaptive [mutation campaign](../../../docs/testing.md#mutation-testing)
and coverage on unchanged inputs. Resolve failing checks before publishing.
If coverage cannot run locally, record the command, concrete environment
blocker and remaining CI check. In that case run
`./scripts/verify start mutations --publication` separately if needed.

Give reviewers the run IDs, coverage totals, selection report, evidence for
any omitted risks and earlier failed jobs. Use `--group` or `--all` for gaps.

## 2. Review

Run the [code review](../code-review/SKILL.md) on the intended target and
committed head, including for drafts. Resolve findings within scope. For
follow-ups apply its [incremental review criteria](../code-review/SKILL.md#incremental-review).
Publish only when both passes are Ready on the proposed head.

## 3. Write

Prepare a concise title describing the outcome and a body using the format below. For a writing-only request, return the draft here.

## 4. Publish

Push and create or update a PR only when authorized. A push to an existing PR publishes immediately.

1. Before pushing, refresh the target and verify the proposed head and merge base still match the review. Check the remote branch against the recorded state. Resolve unexpected remote changes before proceeding.
2. Push the reviewed commit if needed. Confirm the remote head matches it.
3. Immediately before creating or updating the PR, repeat the target, merge base and head checks against the published branch.

At any check, if the proposed head or merge base changed, stop publication, repeat the review and refresh the body. Resolve remote discrepancies before proceeding.

Verify the published target, head SHA, draft status and body. Share the PR link.
Use [the watcher](../../../docs/pr-checks.md) on published heads while other
work continues. Investigate completed failures as they arrive. Collect
remaining diagnostics before replacing a head when a push would cancel
them. Recheck the head after updates. Respect explicit requests to stop
at publication. Only when the user explicitly authorizes a squash merge
after green checks, use the [pinned merge](../../../docs/pr-checks.md#merge-a-reviewed-head)
with the reviewed head and target SHAs. Reassess the next PR after each merge.

Report the highest supported stage and any remaining checks.

- **Implementation complete** means the proposed changes are committed and acceptance evidence is recorded.
- **Verification incomplete** means required local evidence or a review outcome is missing. Identify the gap before publishing.
- **Ready for publication** requires both review passes to be Ready on the committed head. After publication name pending or failed CI checks.
- **CI verified** requires every required job to pass on that published head. Merging requires authorization.

## Body format

### Summary

For each implementing issue, start a separate line with `Closes #N` when the PR targets the default branch and every acceptance criterion is verified on the proposed head. This closes the issue on merge without separate approval. Otherwise use `For #N` and explain what remains. For partial work, list remaining criteria, why they require separate delivery, and the next step that will finish them. Recheck linkage on updates. If the issue remains open after merge, [verify and close it on main](../parallel-work/SKILL.md#close-verified-issues).

Explain the problem and resulting behavior. Include a Mermaid diagram when the change affects component relationships, state transitions or the order of interactions. Use a UML class diagram for relationships, a UML state diagram for transitions or a sequence diagram for interactions. Limit the diagram to the changed behavior and the context needed to read it.

### New domain definitions

Include this section only when introducing definitions. List each **term**
with its meaning in VEDB and link to the updated glossary. Apply this to
drafts and refresh the list when updating a PR.

### Evidence

Use the PR's CI checks as the source for routine validation and its results. Include evidence reviewers cannot get from those checks, such as concrete before and after results, manual verification with exact commands, or a regression test that explains the behavior being protected. Include the reviewed revisions, Standards and Spec outcomes, remaining risks and material verification gaps.

### Merge Danger

Classify reversibility as one-way or two-way. Identify affected components and users, potential failure modes and rollback steps. Check whether old binaries can read persisted data and interoperate with upgraded peers before calling a revert safe.
