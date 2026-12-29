"""Offline checks for the GitHub backlog planner."""
from pathlib import Path
import runpy
import unittest

plan = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/backlog"))["plan"]


def issue(number, blocked="None.", conflicts="None.", shared="None.", state="open"):
    return dict(number=number, title=str(number), state=state, body=f"""
### Dependencies and parallel work
- **Blocked by** — {blocked}
- **Conflicts with** — {conflicts}
- **Shares interface with** — {shared}
- **Parallel work** — Compare with #999.
""")


class Backlog(unittest.TestCase):
    def test_batches(self):
        issues = [issue(1, conflicts="#2. Coordinate with #3."),
                  issue(2, conflicts="#1.", shared="#3. #2 owns the format."),
                  issue(3, shared="#2."), issue(4, "#1 and #3 for lookup.")]
        data = plan(issues)
        self.assertEqual(data, plan(reversed(issues)))
        self.assertEqual(data["batches"], [[1, 3], [2]])
        self.assertEqual(data["blockers"], {4: [1, 3]})
        self.assertEqual(data["warnings"], [])

    def test_repeated_and_one_sided_links(self):
        data = plan([issue(1, conflicts="#2.\n- **Conflicts with** — #3."),
                     issue(2, conflicts="#1."), issue(3)])
        self.assertEqual(data["batches"], [[1], [2, 3]])
        self.assertEqual(data["warnings"], ["#3 missing reciprocal Conflicts with link to #1"])

    def test_closed_unknown_and_malformed(self):
        missing = issue(5)
        missing["body"] = None
        data = plan([issue(1, state="closed"), issue(2, "#1."), issue(3, "#99."),
                     issue(4, "pending"), missing, issue(6, shared="#6.")])
        self.assertEqual(data["unblocked"], [2])
        self.assertEqual(data["unresolved"], [3, 4, 5, 6])
        self.assertIn("#2 references closed blocker #1", data["warnings"])

    def test_cycle(self):
        data = plan([issue(1, "#2"), issue(2, "#1")])
        self.assertEqual(data["batches"], [])
        self.assertTrue(any("cycle" in w for w in data["warnings"]))


if __name__ == "__main__":
    unittest.main()
