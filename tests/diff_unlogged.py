"""Cross-session staging with a permanent destination on PG18 and VEDB."""
import pytest

from sessions import finish, run, send, session, wait_for
from ssi_watchdog import supervised


@pytest.mark.parametrize("extended", [False, True])
def test_unlogged(request, extended):
    if supervised(request):
        return
    for target in request.getfixturevalue("targets"):
        with session(target) as writer, session(target) as reader:
            def check(sql, expected, conn=writer):
                assert run(conn, sql, extended) == expected, sql

            check("CREATE UNLOGGED TABLE stage(k int PRIMARY KEY)", b"CREATE TABLE")
            check("CREATE TABLE sink(k int PRIMARY KEY)", b"CREATE TABLE")
            check("BEGIN", b"BEGIN")
            check("INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check("SAVEPOINT s", b"SAVEPOINT")
            check("UPDATE stage SET k=2", b"UPDATE 1")
            check("INSERT INTO sink SELECT * FROM stage", b"INSERT 0 1")
            check("INSERT INTO stage VALUES(2)", b"23505")
            check("ROLLBACK TO s", b"ROLLBACK")
            check("SELECT k FROM stage", b"1")
            check("SELECT k FROM sink", b"SELECT 0")
            check("INSERT INTO sink SELECT * FROM stage", b"INSERT 0 1")
            check("SELECT k FROM stage", b"SELECT 0", reader)
            check("SELECT k FROM sink", b"SELECT 0", reader)
            check("COMMIT", b"COMMIT")
            check("BEGIN ISOLATION LEVEL REPEATABLE READ", b"BEGIN", reader)
            check("SELECT k FROM sink", b"1", reader)
            check("UPDATE stage SET k=3", b"UPDATE 1")
            check("SELECT k FROM stage", b"1", reader)
            check("COMMIT", b"COMMIT", reader)
            check("SELECT k FROM stage", b"3", reader)
            check("BEGIN", b"BEGIN")
            check("DELETE FROM stage", b"DELETE 1")
            check("DELETE FROM sink", b"DELETE 1")
            check("ROLLBACK", b"ROLLBACK")
            check("SELECT k FROM stage", b"3", reader)
            check("SELECT k FROM sink", b"1", reader)


def test_unlogged_restart(request, tmp_path):
    if supervised(request):
        return
    from unlogged_staging import server

    with server(tmp_path, clean=True) as conn:
        for sql, tag in [
            ("CREATE UNLOGGED TABLE stage(k int)", b"CREATE TABLE"),
            ("CREATE TABLE sink(k int)", b"CREATE TABLE"),
            ("CREATE UNLOGGED TABLE times(lo timestamptz, hi timestamptz)", b"CREATE TABLE"),
            ("INSERT INTO times VALUES('0001-01-01 00:00:00+01', "
             "'9999-12-31 23:30-01')", b"INSERT 0 1"),
            ("BEGIN", b"BEGIN"),
            ("INSERT INTO stage VALUES(1)", b"INSERT 0 1"),
            ("INSERT INTO sink SELECT * FROM stage", b"INSERT 0 1"),
            ("COMMIT", b"COMMIT"),
        ]:
            assert run(conn, sql) == tag
        scans = ["SELECT lo FROM times", "SELECT hi FROM times"]
        expected = [run(conn, sql) for sql in scans]
        assert expected[0].startswith(b"0000-")
        assert expected[1].startswith(b"+10000-")
    with server(tmp_path, clean=False) as conn:
        assert [run(conn, sql) for sql in scans] == expected
        assert run(conn, "SELECT k FROM stage") == b"1"
        assert run(conn, "UPDATE stage SET k=2") == b"UPDATE 1"
    with server(tmp_path, clean=True) as conn:
        assert run(conn, "SELECT k FROM stage") == b"SELECT 0"
        assert run(conn, "SELECT k FROM sink") == b"1"


def test_unlogged_restart_with_smaller_pool(request, tmp_path, monkeypatch):
    if supervised(request):
        return
    from unlogged_staging import server

    with server(tmp_path, clean=True) as conn:
        assert run(conn, "CREATE UNLOGGED TABLE stage(k int)") == b"CREATE TABLE"
        assert run(conn, "INSERT INTO stage VALUES(17)") == b"INSERT 0 1"
        assert run(conn, "CREATE TABLE sink(k int)") == b"CREATE TABLE"
        assert run(conn, "INSERT INTO sink SELECT * FROM stage") == b"INSERT 0 1"
    assert (tmp_path / "unlogged.clean").exists()
    monkeypatch.setenv("VEDB_FOREGROUND_BYTES", "1MiB")
    with server(tmp_path, clean=True) as conn:
        assert run(conn, "SELECT k FROM sink") == b"17"
        assert run(conn, "DROP TABLE stage") == b"DROP TABLE"


@pytest.mark.parametrize("extended", [False, True])
def test_unlogged_copy_source_locks(request, extended):
    if supervised(request):
        return
    for target in request.getfixturevalue("targets"):
        with session(target) as ddl, session(target) as copier:
            def check(conn, sql, expected):
                assert run(conn, sql, extended) == expected, sql

            check(ddl, "CREATE UNLOGGED TABLE stage(k int)", b"CREATE TABLE")
            check(ddl, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check(ddl, "CREATE TABLE sink(k int)", b"CREATE TABLE")
            for conn in (ddl, copier):
                check(conn, "SET lock_timeout='100ms'", b"SET")
            copy = "INSERT INTO sink SELECT * FROM stage"
            check(ddl, "BEGIN", b"BEGIN")
            check(ddl, "LOCK TABLE stage IN ACCESS EXCLUSIVE MODE", b"LOCK TABLE")
            check(copier, copy, b"55P03")
            # A private shadow must never wait for the public table.
            check(copier, "CREATE TEMP TABLE stage(k int)", b"CREATE TABLE")
            check(copier, "INSERT INTO stage VALUES(2)", b"INSERT 0 1")
            check(copier, copy, b"INSERT 0 1")
            check(copier, "INSERT INTO sink SELECT * FROM public.stage", b"55P03")
            check(copier, "DROP TABLE stage", b"DROP TABLE")
            check(ddl, "ROLLBACK", b"ROLLBACK")
            check(copier, "BEGIN", b"BEGIN")
            check(copier, copy, b"INSERT 0 1")
            check(ddl, "DROP TABLE stage", b"55P03")
            check(copier, "COMMIT", b"COMMIT")
            check(ddl, "DROP TABLE stage", b"DROP TABLE")
            for value in (1, 2):
                check(ddl, f"SELECT k FROM sink WHERE k={value}", str(value).encode())


def keys(conn, extended):
    query = b"SELECT k FROM stage ORDER BY k"
    result = conn.exec_params(query, []) if extended else conn.exec_(query)
    assert not result.error_message, result.error_message
    return [int(result.get_value(i, 0)) for i in range(result.ntuples)]


@pytest.mark.parametrize("extended", [False, True])
def test_unlogged_snapshot_and_waiters(request, extended):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    for target in (pg, vedb):
        with session(target) as a, session(target) as b, session(target) as observer:
            def check(conn, sql, expected):
                assert run(conn, sql, extended) == expected, sql

            begin_rr = "BEGIN ISOLATION LEVEL REPEATABLE READ"
            check(a, "CREATE UNLOGGED TABLE stage(k int)", b"CREATE TABLE")
            check(a, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check(a, "INSERT INTO stage VALUES(4)", b"INSERT 0 1")
            check(a, begin_rr, b"BEGIN")
            assert keys(a, extended) == [1, 4]
            check(b, "UPDATE stage SET k=2 WHERE k=1", b"UPDATE 1")
            check(b, "INSERT INTO stage VALUES(8)", b"INSERT 0 1")
            check(a, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check(a, "UPDATE stage SET k=5 WHERE k=4", b"UPDATE 1")
            assert keys(a, extended) == [1, 1, 5]
            check(a, "COMMIT", b"COMMIT")
            assert keys(observer, extended) == [1, 2, 5, 8]

            check(a, begin_rr, b"BEGIN")
            assert keys(a, extended) == [1, 2, 5, 8]
            check(b, "UPDATE stage SET k=2 WHERE k=2", b"UPDATE 1")
            check(a, "DELETE FROM stage WHERE k=2", b"40001")
            check(a, "ROLLBACK", b"ROLLBACK")

            for statement, tag, expected in [
                ("DELETE FROM stage", b"DELETE 1", [3]),
                ("UPDATE stage SET k=k+10", b"UPDATE 1", [3, 12]),
                ("UPDATE stage SET k=4 WHERE k=1", b"UPDATE 0", [2, 3]),
            ]:
                assert run(a, "DELETE FROM stage", extended).startswith(b"DELETE ")
                check(a, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
                check(a, "BEGIN", b"BEGIN")
                check(a, "UPDATE stage SET k=2", b"UPDATE 1")
                check(a, "INSERT INTO stage VALUES(3)", b"INSERT 0 1")
                send(b, statement, extended)
                wait_for(observer, b, a, target == pg)
                check(a, "COMMIT", b"COMMIT")
                assert finish(b) == tag
                assert keys(observer, extended) == expected

            check(a, "DROP TABLE stage", b"DROP TABLE")
            check(a, "CREATE UNLOGGED TABLE stage(k int PRIMARY KEY)", b"CREATE TABLE")
            check(a, begin_rr, b"BEGIN")
            assert keys(a, extended) == []
            check(b, "INSERT INTO stage VALUES(7)", b"INSERT 0 1")
            check(a, "INSERT INTO stage VALUES(7)", b"23505")
            check(a, "ROLLBACK", b"ROLLBACK")
            assert keys(observer, extended) == [7]
            check(a, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check(a, begin_rr, b"BEGIN")
            assert keys(a, extended) == [1, 7]
            check(b, "UPDATE stage SET k=8 WHERE k=7", b"UPDATE 1")
            check(a, "UPDATE stage SET k=7 WHERE k=1", b"UPDATE 1")
            assert keys(a, extended) == [7, 7]
            check(a, "COMMIT", b"COMMIT")
            assert keys(observer, extended) == [7, 8]

            check(a, "DELETE FROM stage", b"DELETE 2")
            check(a, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check(a, "INSERT INTO stage VALUES(2)", b"INSERT 0 1")
            check(a, begin_rr, b"BEGIN")
            assert keys(a, extended) == [1, 2]
            check(b, "UPDATE stage SET k=3 WHERE k=1", b"UPDATE 1")
            check(a, "UPDATE stage SET k=2 WHERE k=1", b"40001")
            check(a, "ROLLBACK", b"ROLLBACK")
            assert keys(observer, extended) == [2, 3]

            check(a, "CREATE TABLE sink(k int)", b"CREATE TABLE")
            check(b, "BEGIN", b"BEGIN")
            check(b, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check(a, begin_rr, b"BEGIN")
            send(a, "INSERT INTO stage VALUES(1)", extended)
            wait_for(observer, a, b, target == pg)
            check(observer, "INSERT INTO sink VALUES(2)", b"INSERT 0 1")
            check(b, "ROLLBACK", b"ROLLBACK")
            assert finish(a) == b"INSERT 0 1"
            check(a, "SELECT k FROM sink", b"SELECT 0")
            check(a, "COMMIT", b"COMMIT")
            check(a, "SELECT k FROM sink", b"2")
            assert keys(observer, extended) == [1, 2, 3]


@pytest.mark.parametrize("extended", [False, True])
def test_unlogged_copy_first_key_wait(request, extended):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    for target in (pg, vedb):
        with session(target) as a, session(target) as b, session(target) as c:
            def check(conn, sql, expected):
                assert run(conn, sql, extended) == expected, sql

            check(a, "CREATE UNLOGGED TABLE stage(k int)", b"CREATE TABLE")
            check(a, "INSERT INTO stage VALUES(1)", b"INSERT 0 1")
            check(a, "CREATE TABLE sink(k int PRIMARY KEY)", b"CREATE TABLE")
            check(a, "BEGIN", b"BEGIN")
            check(a, "INSERT INTO sink VALUES(1)", b"INSERT 0 1")
            copy = "INSERT INTO sink SELECT * FROM stage"
            send(b, copy, extended)
            wait_for(c, b, a, target == pg)
            check(c, "UPDATE stage SET k=2", b"UPDATE 1")
            check(a, "ROLLBACK", b"ROLLBACK")
            assert finish(b) == b"INSERT 0 1"
            check(b, "SELECT k FROM sink", b"1")
            check(b, copy, b"INSERT 0 1")
            check(b, copy, b"23505")
            check(c, "UPDATE stage SET k=3", b"UPDATE 1")
            check(b, copy, b"INSERT 0 1")
            check(b, "SELECT k FROM sink WHERE k=3", b"3")


@pytest.mark.parametrize("extended", [False, True])
def test_unlogged_creation_namespace(request, extended):
    if supervised(request):
        return
    for target in request.getfixturevalue("targets"):
        with session(target) as writer, session(target) as peer:
            def check(sql, expected, conn=writer):
                assert run(conn, sql, extended) == expected, sql

            check("SET search_path=pg_temp,public", b"SET")
            check("CREATE UNLOGGED TABLE stage(k int)", b"42P16")
            check("SELECT k FROM public.stage", b"42P01", peer)
            check("CREATE UNLOGGED TABLE pg_temp.x(k int)", b"42P16")
            check("CREATE UNLOGGED TABLE public.y(k int)", b"CREATE TABLE")
            check("SELECT k FROM public.y", b"SELECT 0", peer)
