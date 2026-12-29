"""Offline checks for the GitHub backlog planner."""
from pathlib import Path
import runpy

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
