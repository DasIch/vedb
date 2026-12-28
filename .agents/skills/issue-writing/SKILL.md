---
name: issue-writing
description: Draft, create, and revise GitHub issues for VEDB, including acceptance tests, dependencies, and parallel work.
---

## Prepare an issue

1. Search open and closed VEDB issues and relevant PRs for the behavior and its likely aliases. Reuse an existing issue when it covers the same outcome. Review current main, tests or fixtures, and the [ADR index](../../../docs/adr/README.md). Follow closed prerequisites through their merged changes and verify that the capability is present.
2. Write a title and goal around an observable result. Preserve end-to-end feature scope by default. Split shared work only if it has an independently verifiable outcome.
3. Give the acceptance test a setup, actions, and expected results. For SQL compatibility, name the libpq path and the PostgreSQL 18 comparison, including the relevant rows, types, SQLSTATEs, or allowed concurrent outcomes. For durable or distributed changes, identify relevant crash or interruption boundaries, expected state after recovery, and old reader, rollout, and downgrade behavior. Link the governing ADR sections and identify unresolved decisions with an issue owner.
4. Trace effects through behavior, interfaces, invariants, persisted formats, and shared fixtures. Use file overlap to find those interactions. Give each relationship an explicit `None.` if empty.

| Relationship | What to write |
| --- | --- |
| Blocked by | Directional link to the open issue and the capability that must land for completion. |
| Conflicts with | Reciprocal links, the behavior or invariant that would require reconciliation, and a proposed landing order or common owner. |
| Shares interface with | Reciprocal links, the minimum contract, which issue proposes it, and an integration check. For many consumers, link to one owning issue or ADR. |
| Parallel work | What can start now, which evidence can be collected, and where to stop until a prerequisite or agreement is ready. |

Reserve blockers for required behavior. Label sequencing preferences as proposals. Verify that links resolve and that blockers have no stale closed targets or unexplained cycles.

## Draft or publish

For a draft request, return the proposed text and any related changes for review. Create or edit GitHub issues only when authorized. Before creating, repeat the duplicate search. Before revising, re-read the live body, update its existing section in place, and preserve the goal, acceptance test, history, and unrelated edits. After publication, re-read the bodies and check reciprocal links and blocker status. Reapplying the same change should leave the body identical and reuse the existing issue. Keep the live dependency graph in GitHub.

## Template

```markdown
### Goal
<Observable result and scope>

### Acceptance test
<Setup, actions, expected results, and relevant compatibility, failure or recovery cases>

### Dependencies and parallel work
- **Blocked by** — None.
- **Conflicts with** — None.
- **Shares interface with** — None.
- **Parallel work** — <Work that can start now and its stopping point>

### Governing decisions
<Links to the applicable ADRs or decision issues>
```

## Worked example

A hypothetical regression issue titled **Keep a suspended portal on its original snapshot across cache eviction**.

### Goal

Make repeated Execute messages on the same portal return rows from the scan snapshot established at its first execution, even while other sessions commit inserts and evict its heap pages.

### Acceptance test

Populate a table with unique integers spanning several pages and configure a cache smaller than the table. Use libpq to connect and the wire fixture in `tests/diff_extended.py` to send a bounded Execute and pause at PortalSuspended. Commit new rows to the same table from another connection and force eviction. Resume the portal through EOF and compare the complete result multiset with the original rows and the same schedule on PostgreSQL 18. A fresh query must see the new rows. In a separate run, cancel during a resumed fetch and verify SQLSTATE `57014`, Sync recovery, and successful rollback.

### Dependencies and parallel work

- **Blocked by** — None.
- **Conflicts with** — None.
- **Shares interface with** — #68 proposes the typed result descriptor and pull contract. Use suspend, eviction, and resume with a nullable row to verify the descriptor, snapshot, and EOF behavior across both changes. If this issue is filed, add the reciprocal link to #68.
- **Parallel work** — Develop the int4 protocol and eviction regression on main. Adapt the fixture to nullable rows once the descriptor is agreed.

### Governing decisions

[ADR 001](../../../docs/adr/001-compatibility-boundary.md), [ADR 012](../../../docs/adr/012-buffer-management.md), [ADR 017](../../../docs/adr/017-session-scheduling.md).
