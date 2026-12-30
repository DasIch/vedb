"""Offline checks for the GitHub backlog planner."""
from pathlib import Path
import runpy

import pytest

plan = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/backlog"))["plan"]


def issue(number, blocked="None.", conflicts="None.", shared="None.", state="open"):
    return dict(number=number, title=str(number), state=state, body=f"""
### Dependencies and parallel work
- **Blocked by** — {blocked}
- **Conflicts with** — {conflicts}
- **Shares interface with** — {shared}
- **Parallel work** — Compare with #999.
""")


def test_batches():
    issues = [issue(1, conflicts="#2. Coordinate with #3."),
              issue(2, conflicts="#1.", shared="#3. #2 owns the format."),
              issue(3, shared="#2."), issue(4, "#1 and #3 for lookup.")]
    data = plan(issues)
    assert data == plan(reversed(issues))
    assert data["batches"] == [[1, 3], [2]]
    assert data["blockers"] == {4: [1, 3]}
    assert data["warnings"] == []


def test_repeated_and_one_sided_links():
    data = plan([issue(1, conflicts="#2.\n- **Conflicts with** — #3."),
                 issue(2, conflicts="#1."), issue(3)])
    assert data["batches"] == [[1], [2, 3]]
    assert data["warnings"] == ["#3 missing reciprocal Conflicts with link to #1"]


def test_closed_unknown_and_malformed():
    missing = issue(5)
    missing["body"] = None
    data = plan([issue(1, state="closed"), issue(2, "#1."), issue(3, "#99."),
                 issue(4, "pending"), missing, issue(6, shared="#6.")])
    assert data["unblocked"] == [2]
    assert data["unresolved"] == [3, 4, 5, 6]
    assert "#2 references closed blocker #1" in data["warnings"]


def test_cycle():
    data = plan([issue(1, "#2"), issue(2, "#1")])
    assert data["batches"] == []
    assert any("cycle" in w for w in data["warnings"])


def pull(number, body, state="open", merged=False):
    return dict(number=number, body=body, title="Add scans", state=state,
                merged_at="yesterday" if merged else None)


def test_progress_distinguishes_scope_from_incidental_mentions():
    pulls = [pull(10, "Refs #1 and #2. Compare with #3.", "closed", True),
             pull(11, "### Summary\n\nFor #2, add scans"), pull(12, "Fixes #3", "closed"),
             pull(13, "Found five merged PRs for #3.")]
    data = plan([issue(1), issue(2), issue(3), issue(4, "#1")], pulls)
    assert data["unblocked"] == [1, 2, 3]
    assert data["batches"] == [[1, 3]]
    rows = data["progress"]
    assert [r["status"] for r in rows.values()] == [
        "partially implemented", "in progress", "ready", "blocked"]
    assert rows[1]["merged_prs"] == rows[2]["merged_prs"] == [10]
    assert rows[1]["outstanding"]
    assert rows[2]["open_prs"] == [dict(number=11, scope="Add scans")]


def test_closure_requires_current_acceptance_and_no_pending_work():
    issues = [dict(issue(n), updated_at="today") for n in range(1, 6)]
    note = dict(main="abc", updated_at="today", outstanding="", passed="all scenarios passed")
    notes = {"1": note, "2": dict(note, outstanding="check restart"),
             "3": dict(note, main="old"), "4": dict(note, updated_at="old"), "5": note}
    data = plan(issues, [pull(9, "For #5")], notes, "abc")
    rows = data["progress"]
    assert rows[1]["status"] == "closure candidate"
    assert rows[1]["passed"] == note["passed"]
    assert rows[2]["outstanding"] == "check restart"
    assert rows[2]["status"] == "partially implemented"
    assert rows[3]["passed"] == rows[4]["passed"] == ""
    assert len(data["warnings"]) == 2
    assert rows[5]["status"] == "in progress"
    assert data["batches"] == [[2, 3, 4]]


def test_closure_requires_explicit_account_of_remaining_criteria():
    note = dict(main="abc", updated_at="today", passed="first scenario passed")
    with pytest.raises(ValueError, match="Invalid evidence for #1"):
        plan([dict(issue(1), updated_at="today")], evidence={"1": note}, main="abc")


def tracked(criteria, **fields):
    note = dict(main="abc", updated_at="today", criteria=criteria,
                change="Restart now passes", **fields)
    pulls = [pull(n, "For #1\nRefs #1", "closed", True) for n in range(10, 13)]
    return plan([dict(issue(1), updated_at="today")], pulls, {"1": note}, "abc")


def test_repeated_merges_need_a_current_plan_until_complete():
    criteria = {"restart": dict(status="passed", evidence="recovered", prs=[10]),
                "load": dict(status="pending", evidence="unmeasured", prs=[])}
    data = tracked(criteria)
    row = data["progress"][1]
    assert row["merged_count"] == 3
    assert row["status"] == "needs completion plan"
    assert row["passed"] == "restart"
    assert row["outstanding"] == "load"
    assert row["change"] == "Restart now passes"
    assert data["warnings"] and not data["batches"]
    assert tracked(criteria, completion_plan="Measure p99")["batches"] == [[1]]
    criteria["load"].update(status="blocked", blocker="waiting for hardware")
    blocked = tracked(criteria, completion_plan="Measure p99")
    assert not blocked["batches"]
    assert blocked["progress"][1]["acceptance_blockers"] == ["load — waiting for hardware"]
    criteria["load"] = dict(status="passed", evidence="p99 25ms", prs=[11, 12])
    assert tracked(criteria)["progress"][1]["status"] == "closure candidate"


@pytest.mark.parametrize("field", ["main", "updated_at"])
def test_stale_results_cannot_close_or_resume_repeated_work(field):
    note = dict(main="abc", updated_at="today", change="verified",
                criteria={"restart": dict(status="passed", evidence="ok", prs=[10])},
                completion_plan="old plan")
    note[field] = "old"
    pulls = [pull(n, "Closes #1", "closed", True) for n in range(10, 13)]
    data = plan([dict(issue(1), updated_at="today")], pulls, {"1": note}, "abc")
    row = data["progress"][1]
    assert not data["batches"]
    assert not row["passed"] and not row["completion_plan"]
    assert row["outstanding"] == "restart"


@pytest.mark.parametrize("changes", [dict(status="unknown"), dict(status="blocked"),
                                     dict(blocker="waiting"), dict(evidence=" "), dict(prs=["10"])])
def test_invalid_criterion_cannot_close(changes):
    item = dict(status="passed", evidence="verified", prs=[10])
    with pytest.raises(ValueError, match="Invalid evidence for #1"):
        tracked({"restart": {**item, **changes}})


def test_finish_actionable_criteria_alongside_a_blocker():
    criteria = {"restore": dict(status="blocked", evidence="needs format decision",
                                blocker="ADR pending", prs=[]),
                "restart": dict(status="pending", evidence="missing test", prs=[11])}
    data = tracked(criteria, completion_plan="Test restart while awaiting ADR")
    assert data["batches"] == [[1]]
    assert data["progress"][1]["acceptance_blockers"] == ["restore — ADR pending"]


def test_shared_paths_schedule_owners_before_followers():
    issues = [issue(78), issue(87), issue(107), issue(110), issue(111)]
    areas = {"78": ["src/locks"], "87": ["src/core/bind.rs"],
             "107": ["src/core/bind.rs"], "110": ["src/locks/graph.rs", "src/core/bind.rs"],
             "111": ["src/locks.rs"]}
    data = plan(issues, areas=areas)
    assert data["batches"] == [[78, 87, 111], [107], [110]]
    assert data["overlaps"][0] == dict(issues=[78, 110], paths=["src/locks/graph.rs"])
    active = plan(issues, [pull(260, "Closes #78")], areas=areas, active=[107])
    assert active["batches"] == [[111]]
    assert active["progress"][110]["waiting_for"] == [78, 107]
    assert active["progress"][87]["status"] == "queued"
    assert active["unblocked"] == [78, 87, 107, 110, 111]


def test_active_work_reserves_declared_relationships_too():
    data = plan([issue(1, shared="#2."), issue(2, shared="#1.")], active=[2])
    assert not data["batches"]
    assert data["progress"][1]["waiting_for"] == [2]


@pytest.mark.parametrize("areas", [[], {"1": "src"}, {"1": ["../src"]}, {"1": ["/src"]}])
def test_bad_area_input(areas):
    with pytest.raises(ValueError):
        plan([issue(1)], areas=areas)
