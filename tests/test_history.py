import unittest

from history import check


def transaction(*reads, ambiguous=True):
    events = []

    def step(who, sql, rows=(), lost=False):
        tick = 2 * len(events)
        events.append(dict(session=who, sql=sql, rows=rows, invoke=tick, complete=tick+1,
                           sqlstate=None, ambiguous=lost))

    step(0, "BEGIN")
    step(0, "INSERT INTO t VALUES (1)")
    step(1, "SELECT v FROM t")
    step(0, "INSERT INTO t VALUES (2)")
    step(0, "COMMIT", lost=ambiguous)
    for rows in reads:
        step(1, "SELECT v FROM t", rows)
    return dict(isolation="READ COMMITTED", events=events)


class HistoryTest(unittest.TestCase):
    def test_changing_snapshot(self):
        record = transaction([], ambiguous=False)
        record["isolation"] = "REPEATABLE READ"
        events = record["events"]
        events.insert(1, dict(events[0], session=1))
        for i, event in enumerate(events):
            event.update(invoke=2*i, complete=2*i+1)
        check(record)
        events[-1]["rows"] = [1, 2]
        with self.assertRaisesRegex(AssertionError, "impossible read"):
            check(record)

    def test_dirty_read(self):
        record = transaction()
        record["events"][2]["rows"] = [1]
        with self.assertRaisesRegex(AssertionError, "impossible read"):
            check(record)

    def test_atomic_and_stable(self):
        for rows in ([], [2, 1]):
            check(transaction(rows, rows))
        for reads in (([1],), ([], [1, 2]), ([1, 2], []), ([1, 1, 2],)):
            with self.assertRaisesRegex(AssertionError, "impossible read"):
                check(transaction(*reads))
        with self.assertRaisesRegex(AssertionError, "impossible read"):
            check(transaction([], ambiguous=False))


if __name__ == "__main__":
    unittest.main()
