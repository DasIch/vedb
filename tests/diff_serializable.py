"""ADR 030 prototype gates. No SQL SERIALIZABLE support is advertised."""
from concurrent.futures import ThreadPoolExecutor
from itertools import permutations, product
from threading import Barrier

import pytest

from serializable import Primary
from ssi_watchdog import supervised
from sessions import run, session


def serial_order(committed, observed, final):
    # Independent replay. A transaction observes one point then inserts
    # its own key exactly once. Compare results, row counts and final keys.
    for order in permutations(committed):
        rows = []
        for tx in order:
            key, result, affected = observed[tx]
            if result != rows.count(key) or affected != 1:
                break
            rows.append(tx)
        else:
            if sorted(rows) == sorted(final):
                return order
    return None


def finish(primary, tx):
    outcome = primary.reserve(tx)
    if outcome == b"COMMIT":
        primary.publish(tx, lambda: b"COMMIT")
    return outcome


def test_serial_orders():
    assert serial_order([0, 1], [(1, 0, 1), (0, 0, 1)], [0, 1]) is None
    assert serial_order([0], [(1, 1, 1)], [0]) is None
    # All 90 start/finish interleavings x 27 predicates, including cycles
    # through a predecessor that committed before the final reader began.
    for schedule in permutations(range(6)):
        if any(schedule.index(i) > schedule.index(i + 3) for i in range(3)):
            continue
        for keys in product(range(3), repeat=3):
            primary = Primary()
            txs, observations, committed, rows = {}, {}, [], []
            for event in schedule:
                i = event % 3
                if event < 3:
                    tx = txs[i] = primary.begin()
                    key = keys[i]
                    tx.reads.add("r", (key, key))
                    observations[i] = (key, rows.count(key), 1)
                    tx.writes.add("r", (i, i))
                elif finish(primary, txs[i]) == b"COMMIT":
                    committed.append(i)
                    rows.append(i)
            assert committed and serial_order(committed, observations, rows), (schedule, keys)


def test_late_invisible_write():
    primary = Primary()
    a, b = primary.begin(), primary.begin()
    homes = {42: 9}
    empty = (0, 5)
    assert not any(empty[0] <= key <= empty[1] for key in homes.values())
    a.reads.add("r", empty)
    a.writes.add("r", (6, 6))
    assert finish(primary, a) == b"COMMIT"
    # The physical home can now change. b's older snapshot misses key 6.
    b.reads.add("r", (6, 7))
    del homes[42]
    homes[42] = 5
    b.writes.add("r", (homes[42], homes[42]))
    assert finish(primary, b) == b"40001"


def test_deferrable_waits_for_writers():
    primary = Primary()
    writer = primary.begin()
    assert primary.begin(deferrable=True) is None
    assert finish(primary, writer) == b"COMMIT"
    safe = primary.begin(deferrable=True)
    safe.writes.add("r")
    with pytest.raises(ValueError):
        primary.reserve(safe)


def test_pressure_and_safe_snapshot():
    primary = Primary(capacity=2)
    a, b = primary.begin(), primary.begin()
    for i in range(9):
        a.reads.add("r", (i, i))
    assert a.reads.spans == {("r", None)}
    a.writes.add("s", (1, 1))
    b.reads.add("s")
    b.writes.add("r", (100, 100))
    assert finish(primary, a) == b"COMMIT"
    assert primary.begin() is None
    assert primary.begin(deferrable=True) is None
    assert finish(primary, b) == b"40001"
    safe = primary.begin(deferrable=True)
    assert safe.safe
    writer = primary.begin()
    assert primary.begin(deferrable=True) is None
    for i in range(9):
        writer.writes.add(i, (10, 10))
    safe.reads.add(20)
    assert writer.writes.intersects(safe.reads)
    assert finish(primary, writer) == finish(primary, safe) == b"COMMIT"
    assert not primary.history


@pytest.mark.parametrize("mode, expected", [("ssi", b"COMMIT"), ("commit-order", b"40001")])
def test_one_way_conflict(mode, expected):
    primary = Primary(mode)
    a, b = primary.begin(), primary.begin()
    a.reads.add("r", (1, 10))
    b.writes.add("r", (2, 2))
    assert finish(primary, b) == b"COMMIT"
    assert finish(primary, a) == expected


def test_atomic_reservations(request):
    if supervised(request):
        return
    primary = Primary()
    a, b = primary.begin(), primary.begin()
    for i, tx in enumerate([a, b]):
        tx.reads.add("r")
        tx.writes.add("r", (i, i))
    barrier = Barrier(2, timeout=5)

    def reserve(tx):
        barrier.wait()
        return primary.reserve(tx)

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(reserve, [a, b])) == [b"40001", b"COMMIT"]
    assert len(primary.pending) == 1
    assert primary.begin() is None
    winner = primary.pending[0]
    primary.lose_leadership()
    with pytest.raises(ConnectionError):
        primary.publish(winner, lambda: pytest.fail("stale commit"))
    successor = Primary()
    with pytest.raises(ConnectionError):
        successor.reserve(winner)
    assert finish(successor, successor.begin()) == b"COMMIT"


def test_publication_order():
    primary = Primary()
    a, b = primary.begin(), primary.begin()
    assert primary.reserve(a) == primary.reserve(b) == b"COMMIT"
    with pytest.raises(ConnectionError):
        primary.publish(b, lambda: pytest.fail("out of order"))
    primary.publish(a, lambda: b"COMMIT")
    with pytest.raises(ConnectionError):
        primary.publish(b, lambda: b"ROLLBACK")
    with pytest.raises(ConnectionError):
        primary.begin()


@pytest.mark.parametrize("empty", [True, False])
def test_write_skew(request, empty):
    if supervised(request):
        return
    targets = request.getfixturevalue("targets")
    pg, vedb = targets
    for target in targets:
        primary = Primary()
        with session(target) as a, session(target) as b:
            if target == vedb:
                assert run(a, "BEGIN ISOLATION LEVEL SERIALIZABLE") == b"0A000"
            assert run(a, "CREATE TABLE t(k int,v int)") == b"CREATE TABLE"
            if not empty:
                for i in (0, 1):
                    assert run(a, f"INSERT INTO t VALUES ({i},1)") == b"INSERT 0 1"
            txs = []
            for conn in (a, b):
                mode = "SERIALIZABLE" if target == pg else "REPEATABLE READ"
                assert run(conn, f"BEGIN ISOLATION LEVEL {mode}") == b"BEGIN"
                tx = primary.begin()
                txs.append(tx)
                tx.reads.add("t", (0, 2**31 - 1))
                assert run(conn, "SELECT v FROM t WHERE k>=0") == (b"SELECT 0" if empty else b"1")
            for i, conn in enumerate((a, b)):
                if empty:
                    assert run(conn, f"INSERT INTO t VALUES ({i},0)") == b"INSERT 0 1"
                else:
                    assert run(conn, f"UPDATE t SET v=0 WHERE k={i}") == b"UPDATE 1"
                txs[i].writes.add("t", (i, i))
            outcomes = []
            for conn, tx in zip((a, b), txs):
                if target == pg:
                    outcomes.append(run(conn, "COMMIT"))
                else:
                    outcomes.append(primary.reserve(tx))
                    if outcomes[-1] == b"COMMIT":
                        primary.publish(tx, lambda: run(conn, "COMMIT"))
                    else:
                        assert run(conn, "ROLLBACK") == b"ROLLBACK"
            assert sorted(outcomes) == [b"40001", b"COMMIT"]
            result = a.exec_(b"SELECT k FROM t WHERE v=0")
            assert result.ntuples == 1, result.error_message


def test_empty_predicate_survives_home_reuse(request):
    if supervised(request):
        return
    _, vedb = request.getfixturevalue("targets")
    primary = Primary("commit-order")
    with session(vedb) as conn:
        assert run(conn, "CREATE TABLE t(k integer PRIMARY KEY)") == b"CREATE TABLE"
        assert run(conn, "INSERT INTO t VALUES(1)") == b"INSERT 0 1"
        reader = primary.begin()
        reader.reads.add("t", (2, 2))
        assert run(conn, "SELECT k FROM t WHERE k=2") == b"SELECT 0"
        # The prototype retains the logical predicate independently of
        # the completed SQL statement and its physical snapshot.
        for sql, key, tag in [
            ("DELETE FROM t", 1, b"DELETE 1"),
            ("INSERT INTO t VALUES(2)", 2, b"INSERT 0 1"),
        ]:
            tx = primary.begin()
            tx.writes.add("t", (key, key))
            assert run(conn, sql) == tag
            assert finish(primary, tx) == b"COMMIT"
        assert b"reused_homes=1" in run(conn, "SHOW vedb_heap").split()
        assert finish(primary, reader) == b"40001"
