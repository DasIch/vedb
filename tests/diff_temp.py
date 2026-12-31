"""Private names, end actions and copying through both libpq protocols."""
import pytest

from sessions import run, session
from ssi_watchdog import supervised


def exercise(target, extended):
    with session(target) as owner, session(target) as peer:
        def check(sql, expected, conn=owner):
            assert run(conn, sql, extended) == expected, sql

        check("CREATE TABLE staging(k int)", b"CREATE TABLE")
        check("INSERT INTO staging VALUES (99)", b"INSERT 0 1")
        check("CREATE TABLE published(k int PRIMARY KEY)", b"CREATE TABLE")
        check("CREATE TEMP TABLE staging(k int PRIMARY KEY) ON COMMIT PRESERVE ROWS", b"CREATE TABLE")
        check("INSERT INTO staging VALUES (1)", b"INSERT 0 1")
        check("SELECT k FROM staging", b"99", peer)
        check("CREATE TEMPORARY TABLE staging(k int)", b"CREATE TABLE", peer)
        check("INSERT INTO staging VALUES (7)", b"INSERT 0 1", peer)
        check("SELECT k FROM staging", b"7", peer)
        check("SELECT k FROM public.staging", b"99")
        check("SELECT k FROM pg_temp.staging", b"1")
        check("CREATE TABLE shared(k int)", b"CREATE TABLE")
        check("BEGIN ISOLATION LEVEL REPEATABLE READ", b"BEGIN")
        check("SELECT k FROM staging", b"1")
        check("INSERT INTO shared VALUES (9)", b"INSERT 0 1", peer)
        check("SELECT k FROM shared", b"SELECT 0")
        check("COMMIT", b"COMMIT")
        check("SELECT k FROM shared", b"9")
        check("BEGIN", b"BEGIN")
        check("INSERT INTO staging VALUES (2)", b"INSERT 0 1")
        check("SAVEPOINT duplicate", b"SAVEPOINT")
        check("UPDATE staging SET k=k+1", b"23505")
        check("ROLLBACK TO duplicate", b"ROLLBACK")
        check("SELECT k FROM staging WHERE k=1", b"1")
        check("SELECT k FROM staging WHERE k=2", b"2")
        check("CREATE TEMP TABLE source(k int)", b"CREATE TABLE")
        check("INSERT INTO source VALUES (8)", b"INSERT 0 1")
        check("SET search_path=public,pg_temp", b"SET")
        check("SELECT k FROM staging", b"99")
        check("UPDATE staging SET k=98", b"UPDATE 1")
        check("INSERT INTO staging SELECT * FROM source", b"INSERT 0 1")
        check("SELECT k FROM public.staging WHERE k=8", b"8")
        check("SET search_path=pg_temp,public", b"SET")
        check("UPDATE staging SET k=5 WHERE k=1", b"UPDATE 1")
        check("SELECT k FROM staging WHERE k=5", b"5")
        check("INSERT INTO published SELECT * FROM staging", b"INSERT 0 2")
        check("SELECT k FROM published WHERE k=5", b"5")
        check("ROLLBACK", b"ROLLBACK")
        check("BEGIN", b"BEGIN")
        check("CREATE TEMP TABLE cleared(k int) ON COMMIT DELETE ROWS", b"CREATE TABLE")
        check("CREATE TEMP TABLE gone(k int) ON COMMIT DROP", b"CREATE TABLE")
        check("INSERT INTO cleared VALUES (11)", b"INSERT 0 1")
        check("INSERT INTO gone VALUES (22)", b"INSERT 0 1")
        check("SAVEPOINT outermost", b"SAVEPOINT")
        check("UPDATE staging SET k=2", b"UPDATE 1")
        check("SAVEPOINT innermost", b"SAVEPOINT")
        check("DROP TABLE gone", b"DROP TABLE")
        check("INSERT INTO staging VALUES (2)", b"23505")
        check("ROLLBACK TO innermost", b"ROLLBACK")
        check("SELECT k FROM gone", b"22")
        check("SELECT k FROM staging", b"2")
        check("INSERT INTO published SELECT * FROM staging", b"INSERT 0 1")
        check("ROLLBACK TO outermost", b"ROLLBACK")
        check("SELECT k FROM staging", b"1")
        check("SELECT k FROM cleared", b"11")
        check("INSERT INTO staging VALUES (3)", b"INSERT 0 1")
        check("INSERT INTO published SELECT * FROM staging", b"INSERT 0 2")
        check("SELECT k FROM published", b"SELECT 0", peer)
        check("COMMIT", b"COMMIT")
        check("SELECT k FROM gone", b"42P01")
        check("SELECT k FROM cleared", b"SELECT 0")
        check("SELECT k FROM staging WHERE k=3", b"3")
        check("SELECT k FROM staging", b"7", peer)
        check("SELECT k FROM published WHERE k=2", b"SELECT 0", peer)
        check("SELECT k FROM published WHERE k=1", b"1", peer)
        check("SELECT k FROM published WHERE k=3", b"3", peer)
        check("DELETE FROM staging", b"DELETE 2")
        check("INSERT INTO staging VALUES (4)", b"INSERT 0 1")
        check("INSERT INTO staging VALUES (1)", b"INSERT 0 1")
        check("INSERT INTO published SELECT * FROM staging", b"23505")
        check("SELECT k FROM published WHERE k=4", b"SELECT 0")
        check("BEGIN", b"BEGIN")
        check("DROP TABLE staging", b"DROP TABLE")
        check("SELECT k FROM staging", b"99")
        check("ROLLBACK", b"ROLLBACK")
        check("SELECT k FROM staging WHERE k=4", b"4")
    with session(target) as fresh:
        assert run(fresh, "SELECT k FROM staging", extended) == b"99"


@pytest.mark.parametrize("extended", [False, True])
def test_temp(request, extended):
    if supervised(request):
        return
    for target in request.getfixturevalue("targets"):
        exercise(target, extended)
