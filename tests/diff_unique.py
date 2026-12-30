"""Unique writes must wait outside the proposal gate and recheck the winner."""
import pytest

from ssi_watchdog import supervised
from sessions import finish, run, send, session, wait_for


def compete(target, pg, constraint, end, extended):
    with session(target) as a, session(target) as b, session(target) as observer:
        assert run(a, f"CREATE TABLE t(k int {constraint}, v int)") == b"CREATE TABLE"
        for key in range(80):
            assert run(a, f"INSERT INTO t VALUES ({key},0)") == b"INSERT 0 1"
        assert run(a, "BEGIN") == b"BEGIN"
        assert run(b, "BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
        assert run(b, "SELECT k FROM t WHERE k=0") == b"0"
        assert run(a, "INSERT INTO t VALUES (88,1)") == b"INSERT 0 1"
        send(b, "INSERT INTO t VALUES (88,2)", extended)
        wait_for(observer, b, a, pg)
        assert run(observer, "INSERT INTO t VALUES (89,3)") == b"INSERT 0 1"
        assert run(a, end) == end.encode()
        result = finish(b)
        tag = run(b, "COMMIT")
        rows = observer.exec_(b"SELECT v FROM t WHERE k=88")
        assert rows.ntuples == 1, rows.error_message
        return result, tag, rows.get_value(0, 0)


@pytest.mark.parametrize("constraint, extended", [("PRIMARY KEY", False), ("UNIQUE", True)])
@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_unique_wait(request, constraint, end, extended):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    expected = compete(pg, True, constraint, end, extended)
    assert compete(vedb, False, constraint, end, extended) == expected
    assert expected == ((b"23505", b"ROLLBACK", b"1") if end == "COMMIT"
                        else (b"INSERT 0 1", b"COMMIT", b"2"))


def nulls(target):
    with session(target) as c:
        return [run(c, sql) for sql in [
            "CREATE TABLE p(k int PRIMARY KEY)",
            "INSERT INTO p VALUES (NULL)",
            "INSERT INTO p VALUES (1)",
            "UPDATE p SET k=NULL",
            "CREATE TABLE u(k bigint UNIQUE)",
            "INSERT INTO u VALUES (NULL)",
            "INSERT INTO u VALUES (NULL)",
            "INSERT INTO u VALUES (1)",
            "INSERT INTO u VALUES (2)",
            "UPDATE u SET k=1 WHERE k=2",
            "UPDATE u SET k=3",
            "UPDATE u SET k=NULL WHERE k=1",
            "INSERT INTO u VALUES (1)",
            "DELETE FROM u WHERE k=2",
            "INSERT INTO u VALUES (2)",
        ]]


def test_unique_nulls(request):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    expected = nulls(pg)
    assert nulls(vedb) == expected
    assert expected[1:4:2] == [b"23502"] * 2
    assert expected[5:9] == [b"INSERT 0 1"] * 4
    assert expected[9:11] == [b"23505"] * 2


def failed_owner(target, pg, extended, waiting):
    with session(target) as a, session(target) as b, session(target) as observer:
        assert run(a, "CREATE TABLE t(k int PRIMARY KEY)") == b"CREATE TABLE"
        assert run(a, "BEGIN", extended) == b"BEGIN"
        insert = "INSERT INTO t VALUES (1)"
        assert run(a, insert, extended) == b"INSERT 0 1"
        if waiting:
            send(b, insert, extended)
            wait_for(observer, b, a, pg)
        assert run(a, insert, extended) == b"23505"
        if not waiting:
            send(b, insert, extended)
        result = finish(b)
        failed = run(a, "SELECT 1", extended)
        end = run(a, "COMMIT", extended)
        rows = observer.exec_(b"SELECT k FROM t WHERE k=1")
        assert rows.ntuples == 1, rows.error_message
        return result, failed, end, rows.get_value(0, 0)


@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("waiting", [False, True])
def test_unique_failed_owner(request, extended, waiting):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    expected = failed_owner(pg, True, extended, waiting)
    assert expected == (b"INSERT 0 1", b"25P02", b"ROLLBACK", b"1")
    assert failed_owner(vedb, False, extended, waiting) == expected
