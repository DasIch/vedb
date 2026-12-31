"""Nested savepoint and lock lifetimes over both libpq query protocols."""
import pytest

from diff_heap import server
from sessions import finish, run, send, session, wait_for
from ssi_watchdog import supervised


def nested(target, pg, extended):
    with session(target) as a, session(target) as b, session(target) as observer:
        def execute(sql):
            return run(a, sql, extended)

        assert run(a, "SELECT 1; SAVEPOINT x") == b"25P01"
        assert execute("SAVEPOINT s") == b"25P01"
        assert execute("CREATE TABLE t(k int PRIMARY KEY)") == b"CREATE TABLE"
        assert execute("BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
        assert execute("INSERT INTO t VALUES (1)") == b"INSERT 0 1"
        assert execute("SAVEPOINT s") == b"SAVEPOINT"
        assert execute("INSERT INTO t VALUES (2)") == b"INSERT 0 1"
        assert execute("SAVEPOINT S") == b"SAVEPOINT"
        assert execute("UPDATE t SET k=3 WHERE k=2") == b"UPDATE 1"
        send(b, "INSERT INTO t VALUES (3)", extended)
        wait_for(observer, b, a, pg)
        assert execute("INSERT INTO t VALUES (1)") == b"23505"
        assert finish(b) == b"INSERT 0 1"
        assert execute("SELECT 1") == b"25P02"
        assert execute("ROLLBACK TO SAVEPOINT s") == b"ROLLBACK"
        assert execute("SELECT k FROM t WHERE k=2") == b"2"
        assert execute("SELECT k FROM t WHERE k=3") == b"SELECT 0"
        assert execute("RELEASE SAVEPOINT s") == b"RELEASE"
        send(b, "INSERT INTO t VALUES (2)", extended)
        wait_for(observer, b, a, pg)
        assert execute("ROLLBACK TO s") == b"ROLLBACK"
        assert finish(b) == b"INSERT 0 1"
        assert execute("SELECT k FROM t WHERE k=2") == b"SELECT 0"
        assert execute("DELETE FROM t WHERE k=1") == b"DELETE 1"
        assert execute("ROLLBACK TO s") == b"ROLLBACK"
        assert execute("INSERT INTO t VALUES (4)") == b"INSERT 0 1"
        assert execute("RELEASE s") == b"RELEASE"
        send(b, "INSERT INTO t VALUES (1)", extended)
        wait_for(observer, b, a, pg)
        assert execute("COMMIT") == b"COMMIT"
        assert finish(b) == b"23505"
        rows = observer.exec_(b"SELECT k FROM t ORDER BY k")
        return [rows.get_value(i, 0) for i in range(rows.ntuples)]


@pytest.mark.parametrize("extended", [False, True])
def test_savepoint(request, extended):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    assert nested(pg, True, extended) == nested(vedb, False, extended) == [b"1", b"2", b"3", b"4"]
    with session(vedb) as a, session(vedb) as b:
        assert run(a, "BEGIN", extended) == b"BEGIN"
        assert run(a, "INSERT INTO t VALUES (5)", extended) == b"INSERT 0 1"
        assert run(a, "SAVEPOINT s", extended) == b"SAVEPOINT"
        assert run(a, "PREPARE TRANSACTION 'x'", extended) == b"0A000"
        assert run(a, "ROLLBACK", extended) == b"ROLLBACK"
        assert run(b, "INSERT INTO t VALUES (5)", extended) == b"INSERT 0 1"


def test_savepoint_pressure_releases_waiter(request, monkeypatch, tmp_path):
    if supervised(request):
        return
    monkeypatch.setenv("VEDB_WAL_BYTES", "22000")
    with server(tmp_path) as (a, b, observer):
        assert run(a, "CREATE TABLE t(k int PRIMARY KEY)") == b"CREATE TABLE"
        assert run(a, "BEGIN") == b"BEGIN"
        assert run(a, "SAVEPOINT s") == b"SAVEPOINT"
        insert = "INSERT INTO t VALUES (1)"
        assert run(a, insert) == b"INSERT 0 1"
        send(b, insert, False)
        wait_for(observer, b, a, False)
        # Fill the journal with bounded markers while the waiter is queued.
        for _ in range(256):
            result = run(a, "SAVEPOINT nested")
            if result == b"53100":
                break
            assert result == b"SAVEPOINT"
            assert run(a, "RELEASE nested") == b"RELEASE"
        else:
            pytest.fail("journal never stopped admitting markers")
        # The waiter must wake before the failed block ends. Releasing
        # one outcome reservation cannot pay for another full page.
        assert finish(b) == b"53100"
        assert run(a, "SELECT 1") == b"25P02"
        assert run(a, "COMMIT") == b"ROLLBACK"
        assert run(observer, "SELECT k FROM t") == b"SELECT 0"
    monkeypatch.delenv("VEDB_WAL_BYTES")
    with server(tmp_path) as (_, b, observer):
        assert run(b, insert) == b"INSERT 0 1"
        assert run(observer, "SELECT k FROM t") == b"1"
