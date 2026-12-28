---
name: pr
description: Prepare, write or open a vedb pull request, including draft PRs. Requires code review before creation.
---

Adapted from [Matt Pocock's PR workflow](https://github.com/mattpocock/skills/blob/main/skills/engineering/pr/SKILL.md), crediting [Dex Horthy's show-me](https://github.com/humanlayer/skills/blob/main/plugins/show-me/skills/show-me/SKILL.md).

## Required review

1. Identify the target branch and exact commits to publish. Check the diff for unrelated files and secrets.
2. Before every PR, run the sibling [code-review skill](../code-review/SKILL.md) on that target and committed head. Read and follow it fully. A green build alone cannot satisfy this step.
3. Resolve blocking findings within scope, run relevant checks and repeat the review after changes. If review cannot run or blockers remain, report them and stop before opening the PR.
4. Immediately before creation verify the reviewed merge base and head still match the proposed diff and remote branch. Repeat review if changed. Only push or open a PR when authorized. Check for an existing PR first.

## Write the body

Use a concise title describing the outcome. Include these headings.

### Summary

Explain the problem and resulting behavior. Use a small before/after flow, diff sketch or file tree when it clarifies the change.

### Evidence

Show concrete before and after results, exact commands and relevant regression tests. Include the reviewed revisions, Standards and Spec outcomes, remaining risks and checks skipped. Label unavailable evidence honestly.

### Merge Danger

Classify reversibility as one-way or two-way. Identify affected components and users, potential failure modes and rollback steps. Check whether old binaries can read persisted data and interoperate with upgraded peers before calling a revert safe.
