"""Transactional ALTER and table-level waits over both libpq protocols."""
from comparison import extended_result
from sessions import finish, run, send, session, wait_for


ADD = "ALTER TABLE t ADD COLUMN v integer DEFAULT -7"
REWRITE = "ALTER TABLE t ALTER COLUMN k TYPE bigint"


def schedule(target, extended, pg):
    with session(target) as ddl, session(target) as peer, session(target) as observer:
        def execute(c, sql):
            return run(c, sql, extended)

        def rows(conn):
            sql = b"SELECT * FROM t ORDER BY k"
            result = conn.exec_params(sql, []) if extended else conn.exec_(sql)
            return extended_result(conn, result)

        assert execute(ddl, "CREATE TABLE t(k integer primary key)") == b"CREATE TABLE"
        assert execute(ddl, "INSERT INTO t VALUES(1)") == b"INSERT 0 1"
        for change in (ADD, REWRITE):
            for blocker in ("SELECT * FROM t", "INSERT INTO t VALUES(2)"):
                assert execute(peer, "BEGIN") == b"BEGIN"
                assert execute(peer, blocker) in (b"1", b"INSERT 0 1")
                assert execute(ddl, "SET lock_timeout='30ms'") == b"SET"
                assert execute(ddl, change) == b"55P03"
                assert execute(ddl, "RESET lock_timeout") == b"RESET"
                assert execute(ddl, "BEGIN") == b"BEGIN"
                send(ddl, change, extended)
                wait_for(observer, ddl, peer, pg)
                assert execute(peer, "ROLLBACK") == b"ROLLBACK"
                assert finish(ddl) == b"ALTER TABLE"
                yield rows(ddl)
                assert execute(peer, "SET lock_timeout='30ms'") == b"SET"
                assert execute(peer, blocker) == b"55P03"
                assert execute(peer, "RESET lock_timeout") == b"RESET"
                send(peer, blocker, extended)
                wait_for(observer, peer, ddl, pg)
                assert execute(ddl, "ROLLBACK") == b"ROLLBACK"
                assert finish(peer) in (b"1", b"INSERT 0 1")
                yield rows(peer)
                if blocker.startswith("INSERT"):
                    assert execute(peer, "DELETE FROM t WHERE k=2") == b"DELETE 1"
            assert execute(ddl, "BEGIN") == b"BEGIN"
            assert execute(ddl, change) == b"ALTER TABLE"
            assert execute(ddl, "COMMIT") == b"COMMIT"
            yield rows(peer)
        assert execute(ddl, "INSERT INTO t(k) VALUES(3)") == b"INSERT 0 1"
        assert execute(ddl, "INSERT INTO t VALUES(4,NULL)") == b"INSERT 0 1"
        assert execute(ddl, "INSERT INTO t VALUES(1,DEFAULT)") == b"23505"
        assert execute(ddl, "UPDATE t SET v=8 WHERE k=1") == b"UPDATE 1"
        assert execute(ddl, "BEGIN") == b"BEGIN"
        assert execute(ddl, "INSERT INTO t VALUES(40000,5)") == b"INSERT 0 1"
        assert execute(ddl, "SAVEPOINT s") == b"SAVEPOINT"
        assert execute(ddl, "ALTER TABLE t ALTER k TYPE smallint") == b"22003"
        assert execute(ddl, "ROLLBACK TO s") == b"ROLLBACK"
        assert execute(ddl, "COMMIT") == b"COMMIT"
        assert execute(peer, "SELECT v FROM t WHERE k=40000") == b"5"
        yield rows(peer)


def test_alter(targets, extended):
    for pg, vedb in zip(*(schedule(t, extended, i == 0)
                          for i, t in enumerate(targets)), strict=True):
        assert pg == vedb
