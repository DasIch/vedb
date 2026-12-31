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


def test_rewrite_after_snapshot(targets, extended):
    for target in targets:
        with session(target) as reader, session(target) as writer:
            for sql in ("create table t(k integer primary key)", "insert into t values(40000)",
                        "create table u(a integer)", "insert into u values(40000)"):
                assert run(writer, sql) in (b"CREATE TABLE", b"INSERT 0 1")
            assert run(reader, "begin isolation level repeatable read") == b"BEGIN"
            assert run(reader, "select a from u") == b"40000"
            assert run(writer, "update t set k=1") == b"UPDATE 1"
            assert run(writer, "alter table t alter k type smallint") == b"ALTER TABLE"
            assert run(writer, ADD) == b"ALTER TABLE"
            for query in (b"select * from t", b"select k from t where k=40000",
                          b"select t.k from t join u on t.k=u.a"):
                result = reader.exec_params(query, [], result_format=int(extended))
                assert result.command_status == b"SELECT 0"
                assert result.ftype(0) == 21
            assert run(reader, "insert into t(k) values(2)") == b"INSERT 0 1"
            assert run(reader, "select k from t") == b"2"
            assert run(reader, "rollback") == b"ROLLBACK"
            assert run(reader, "select k from t") == b"1"


def test_own_rewrite_uses_current_rows(targets, extended):
    for target in targets:
        with session(target) as reader, session(target) as writer:
            for sql in ("create table t(k integer primary key)", "insert into t values(40000)",
                        "create table u(a integer)", "insert into u values(2)"):
                assert run(writer, sql) in (b"CREATE TABLE", b"INSERT 0 1")
            assert run(reader, "begin isolation level repeatable read") == b"BEGIN"
            assert run(reader, "select a from u") == b"2"
            assert run(writer, "insert into u values(3)") == b"INSERT 0 1"
            assert run(writer, "delete from t") == b"DELETE 1"
            assert run(writer, "insert into t values(2)") == b"INSERT 0 1"
            assert run(reader, "alter table t alter k type smallint") == b"ALTER TABLE"
            for query in (b"select k from t", b"select k from t where k=2",
                          b"select t.k from t join u on t.k=u.a"):
                result = reader.exec_params(query, [], result_format=int(extended))
                assert result.command_status == b"SELECT 1"
                assert result.ftype(0) == 21
                assert result.get_value(0, 0) == (b"\x00\x02" if extended else b"2")
            assert run(reader, "select a from u where a=3") == b"SELECT 0"
            assert run(reader, "update t set k=4 where k=2") == b"UPDATE 1"
            assert run(reader, "commit") == b"COMMIT"
            assert run(writer, "select k from t") == b"4"


def test_rewrite_after_rollback_to_first_savepoint(targets, extended):
    for target in targets:
        with session(target) as conn:
            for sql, tag in [
                ("create table t(k integer primary key)", b"CREATE TABLE"),
                ("begin", b"BEGIN"),
                ("savepoint s", b"SAVEPOINT"),
                ("rollback to s", b"ROLLBACK"),
                (ADD, b"ALTER TABLE"),
                ("insert into t values(1)", b"INSERT 0 1"),
                (REWRITE, b"ALTER TABLE"),
                ("commit", b"COMMIT"),
                ("select v from t where k=1", b"-7"),
            ]:
                assert run(conn, sql, extended) == tag


def test_alter_same_name_reservation(targets, extended):
    for target in targets:
        with session(target) as ddl, session(target) as peer:
            assert run(ddl, "create schema other") == b"CREATE SCHEMA"
            for public, private in [("public", "other"), ("other", "public")]:
                table = f"{public}.t"
                assert run(ddl, f"create table {table}(k integer)") == b"CREATE TABLE"
                for op in ("add v integer default 7", "alter k type smallint"):
                    for first in ("reader", "ddl"):
                        assert run(ddl, "begin") == b"BEGIN"
                        assert run(ddl, f"create table {private}.t(k integer)") == b"CREATE TABLE"
                        assert run(ddl, "set local lock_timeout='30ms'") == b"SET"
                        assert run(peer, "begin") == b"BEGIN"
                        assert run(peer, "set local lock_timeout='30ms'") == b"SET"
                        select = f"select k from {table}"
                        alter = f"alter table {table} {op}"
                        if first == "reader":
                            assert run(peer, select, extended) == b"SELECT 0"
                            assert run(ddl, f"alter table {private}.t {op}", extended) == b"ALTER TABLE"
                            assert run(ddl, alter, extended) == b"55P03"
                        else:
                            assert run(ddl, alter, extended) == b"ALTER TABLE"
                            assert run(peer, select, extended) == b"55P03"
                        assert run(ddl, "rollback") == b"ROLLBACK"
                        assert run(peer, "rollback") == b"ROLLBACK"
                assert run(ddl, f"drop table {table}") == b"DROP TABLE"
