"""Synchronize real row lock waits through libpq in both query protocols."""
import pytest

from sessions import finish, run, send, session, wait_for
from ssi_watchdog import supervised


def schedule(target, pg, extended):
    with session(target) as a, session(target) as b, session(target) as observer:
        def execute(c, sql):
            return run(c, sql, extended)

        def share(c, key):
            return execute(c, f"SELECT v FROM t WHERE k={key} FOR KEY SHARE")

        assert execute(a, "CREATE TABLE t(label text,k int PRIMARY KEY,v int)") == b"CREATE TABLE"
        for key in (1, 2):
            assert execute(a, f"INSERT INTO t VALUES ('a',{key},0)") == b"INSERT 0 1"
        assert execute(a, "BEGIN") == b"BEGIN"
        assert share(a, 1) == b"0"
        assert execute(b, "SET lock_timeout='2s'") == b"SET"
        assert execute(b, "UPDATE t SET label='b' WHERE k=1") == b"UPDATE 1"
        assert execute(b, "UPDATE t SET v=7 WHERE k=1") == b"UPDATE 1"
        assert share(b, 1) == b"7"
        # Relocation did not invalidate the original lock. Cancel a key change.
        assert execute(b, "BEGIN") == b"BEGIN"
        send(b, "UPDATE t SET k=3 WHERE k=1", extended)
        wait_for(observer, b, a, pg)
        cancel = b.cancel_conn()
        cancel.blocking()
        cancel.finish()
        assert finish(b) == b"57014"
        assert execute(b, "ROLLBACK") == b"ROLLBACK"
        assert execute(b, "BEGIN") == b"BEGIN"
        send(b, "DELETE FROM t WHERE k=1", extended)
        wait_for(observer, b, a, pg)
        assert execute(a, "COMMIT") == b"COMMIT"
        assert finish(b) == b"DELETE 1"
        assert execute(b, "ROLLBACK") == b"ROLLBACK"

        # A waiter must not include a new home inserted behind its snapshot.
        assert execute(a, "BEGIN") == b"BEGIN"
        assert execute(a, "DELETE FROM t WHERE k=1") == b"DELETE 1"
        send(b, "SELECT v FROM t WHERE k=1 FOR KEY SHARE", extended)
        wait_for(observer, b, a, pg)
        assert execute(a, "INSERT INTO t VALUES ('a',1,8)") == b"INSERT 0 1"
        assert execute(a, "COMMIT") == b"COMMIT"
        assert finish(b) == b"SELECT 0"

        # Two compatible readers on different homes each request the other
        # home exclusively. PostgreSQL may choose either victim.
        for c, key, expected in ((a, 1, b"8"), (b, 2, b"0")):
            assert execute(c, "BEGIN") == b"BEGIN"
            assert share(c, key) == expected
            assert execute(c, f"INSERT INTO t VALUES ('a',{key + 2},9)") == b"INSERT 0 1"
        send(a, "DELETE FROM t WHERE k=2", extended)
        wait_for(observer, a, b, pg)
        send(b, "DELETE FROM t WHERE k=1", extended)
        outcomes = [finish(a), finish(b)]
        assert sorted(outcomes) == [b"40P01", b"DELETE 1"]
        for c, code in zip((a, b), outcomes):
            if code == b"40P01":
                assert execute(c, "SELECT 1") == b"25P02"
            assert execute(c, "ROLLBACK") == b"ROLLBACK"
        assert share(observer, 1) == b"8"
        assert share(observer, 2) == b"0"
        assert execute(b, "DELETE FROM t") == b"DELETE 2"


@pytest.mark.parametrize("extended", [False, True])
def test_key_share(request, extended):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    schedule(pg, True, extended)
    schedule(vedb, False, extended)


@pytest.mark.parametrize("extended", [False, True])
def test_collated_key_share(request, extended):
    if supervised(request):
        return
    _, target = request.getfixturevalue("targets")
    with session(target) as a, session(target) as b, session(target) as observer:
        def execute(sql):
            return run(a, sql, extended)

        assert execute("CREATE TABLE t(k text COLLATE vedb_ascii UNIQUE)") == b"CREATE TABLE"
        assert execute("INSERT INTO t VALUES ('A')") == b"INSERT 0 1"
        assert execute("ALTER TABLE t UPGRADE COLLATION") == b"ALTER TABLE"
        assert execute("ALTER TABLE t VALIDATE COLLATION") == b"ALTER TABLE"
        assert execute("BEGIN") == b"BEGIN"
        assert execute("SELECT * FROM t WHERE k='a' FOR KEY SHARE") == b"A"
        send(b, "UPDATE t SET k='B' WHERE k='A'", extended)
        wait_for(observer, b, a, False)
        assert execute("ROLLBACK") == b"ROLLBACK"
        assert finish(b) == b"UPDATE 1"
