"""Cross-session staging with a permanent destination on PG18 and VEDB."""
import pytest

from sessions import run, session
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
            ("BEGIN", b"BEGIN"),
            ("INSERT INTO stage VALUES(1)", b"INSERT 0 1"),
            ("INSERT INTO sink SELECT * FROM stage", b"INSERT 0 1"),
            ("COMMIT", b"COMMIT"),
        ]:
            assert run(conn, sql) == tag
    with server(tmp_path, clean=False) as conn:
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
