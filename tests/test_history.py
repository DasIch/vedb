import pytest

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


def test_changing_snapshot():
    record = transaction([], ambiguous=False)
    record["isolation"] = "REPEATABLE READ"
    events = record["events"]
    events.insert(1, dict(events[0], session=1))
    for i, event in enumerate(events):
        event.update(invoke=2*i, complete=2*i+1)
    check(record)
    events[-1]["rows"] = [1, 2]
    with pytest.raises(AssertionError, match="impossible read"):
        check(record)


def test_dirty_read():
    record = transaction()
    record["events"][2]["rows"] = [1]
    with pytest.raises(AssertionError, match="impossible read"):
        check(record)


@pytest.mark.parametrize("rows", [[], [2, 1]], ids=["aborted", "committed"])
def test_ambiguous_commit_is_atomic(rows):
    check(transaction(rows, rows))


@pytest.mark.parametrize("reads", [([1],), ([], [1, 2]), ([1, 2], []), ([1, 1, 2],)],
                         ids=["partial", "appears", "disappears", "duplicate"])
def test_impossible_commit_observations(reads):
    with pytest.raises(AssertionError, match="impossible read"):
        check(transaction(*reads))


def test_acknowledged_commit_is_visible():
    with pytest.raises(AssertionError, match="impossible read"):
        check(transaction([], ambiguous=False))
