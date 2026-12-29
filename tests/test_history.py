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


def registers(isolation, *reads, lost=False):
    events = []

    def step(who, sql, rows=(), ambiguous=False):
        tick = 3 * len(events)
        events.append(dict(session=who, sql=sql, rows=list(rows), invoke=tick,
                           complete=tick+1, sqlstate=None, ambiguous=ambiguous))

    begin = f"BEGIN ISOLATION LEVEL {isolation}"
    read = "SELECT v FROM registers WHERE k=0"
    step(0, begin)
    step(0, "UPDATE registers SET v=1 WHERE k=0")
    step(0, "UPDATE registers SET v=2 WHERE k=1")
    step(1, begin)
    step(1, read, [0])
    step(0, "COMMIT", ambiguous=lost)
    step(1, read, [reads[0]])
    events[5]["complete"] = events[6]["complete"] + 1
    step(1, "COMMIT")
    for who, pair in enumerate(reads[1:], 2):
        step(who, begin)
        step(who, read, [pair[0]])
        step(who, "SELECT v FROM registers WHERE k=1", [pair[1]])
        step(who, "COMMIT")
    return dict(target="three-voter-registers", isolation=isolation, events=events)


def test_overlapping_register_read():
    for value in (0, 1):
        check(registers("READ COMMITTED", value, [1, 2]))
    check(registers("REPEATABLE READ", 0, [1, 2]))
    with pytest.raises(AssertionError, match="impossible register"):
        check(registers("REPEATABLE READ", 1, [1, 2]))


@pytest.mark.parametrize("pair", [[0, 0], [1, 2]])
def test_lost_register_commit(pair):
    check(registers("REPEATABLE READ", 0, pair, pair, lost=True))
    for other in ([1, 0], [0, 2], [1-pair[0], 2-pair[1]]):
        with pytest.raises(AssertionError, match="impossible register"):
            check(registers("REPEATABLE READ", 0, pair, other, lost=True))
