"""Finite integer range partitions through simple and extended libpq."""
from ssi_watchdog import supervised
from comparison import observe
from sessions import session, run


def test_partition(request, extended):
    if supervised(request):
        return
    targets = request.getfixturevalue("targets")
    with session(targets[0]) as pg, session(targets[1]) as vedb:
        for query, expected in (
            ("create table invalid(k int unique, v int) partition by range(v)", b"0A000"),
            ("create table other(k int primary key, v int) partition by range(v)", b"0A000"),
            ("create table t(k int primary key, v int) partition by range(k)", b"CREATE TABLE"),
            ("create table a partition of t for values from (-10) to (0)", b"CREATE TABLE"),
            ("create table b partition of t for values from (0) to (10)", b"CREATE TABLE"),
            ("create table c partition of t for values from (-1) to (1)", b"42P17"),
            ("insert into t values(-10,1)", b"INSERT 0 1"),
            ("insert into t values(-1,2)", b"INSERT 0 1"),
            ("insert into t values(9,3)", b"INSERT 0 1"),
            ("insert into t values(9,4)", b"23505"),
            ("insert into t values(10,4)", b"23514"),
            ("update t set k=10 where k=-1", b"23514"),
            ("update t set k=9 where k=-1", b"23505"),
            ("update t set k=0 where k=-1", b"UPDATE 1"),
        ):
            assert run(pg, query, extended) == expected, query
            assert run(vedb, query, extended) == expected, query
        for table in ("a", "b", "t"):
            for predicate in ("k<0", "k<=0", "k>=0", "k>0", "k=0", "0>k", "k<10"):
                query = f"select k,v from {table} where {predicate} order by k".encode()
                def result(c):
                    return observe(c.exec_params(query, []) if extended else c.exec_(query))
                assert result(pg) == result(vedb), query


def test_partition_ddl_holds_parent_lock(request, extended):
    if supervised(request):
        return
    targets = request.getfixturevalue("targets")
    for target in targets:
        with session(target) as ddl, session(target) as writer:
            def execute(c, sql):
                return run(c, sql, extended)

            assert execute(ddl, "create table t(k int) partition by range(k)") == b"CREATE TABLE"
            assert execute(ddl, "begin") == b"BEGIN"
            create = "create table a partition of t for values from (0) to (10)"
            assert execute(ddl, create) == b"CREATE TABLE"
            assert execute(writer, "set lock_timeout='30ms'") == b"SET"
            assert execute(writer, "insert into t values(0)") == b"55P03"
            assert execute(ddl, "rollback") == b"ROLLBACK"
            assert execute(writer, "insert into t values(0)") == b"23514"
            assert execute(ddl, create) == b"CREATE TABLE"
            assert execute(writer, "insert into t values(0)") == b"INSERT 0 1"


def test_partition_explicit_lock_boundary(request, extended):
    if supervised(request):
        return
    for pg, target in zip((True, False), request.getfixturevalue("targets"), strict=True):
        with session(target) as holder, session(target) as peer:
            def execute(c, sql):
                return run(c, sql, extended)

            assert execute(holder, "create table t(k int) partition by range(k)") == b"CREATE TABLE"
            create = "create table a partition of t for values from (0) to (10)"
            assert execute(holder, create) == b"CREATE TABLE"
            for c in (holder, peer):
                assert execute(c, "set lock_timeout='100ms'") == b"SET"
            for table, conflict in (("a", "insert into t values(1)"), ("t", "select k from a")):
                lock = f"lock table {table} in access exclusive mode"
                assert execute(holder, "begin") == b"BEGIN"
                assert execute(holder, lock) == (b"LOCK TABLE" if pg else b"0A000")
                if pg:
                    assert execute(peer, conflict) == b"55P03"
                assert execute(holder, "rollback") == b"ROLLBACK"
                assert execute(peer, "begin") == b"BEGIN"
                assert execute(peer, conflict) in (b"INSERT 0 1", b"SELECT 0")
                assert execute(holder, "begin") == b"BEGIN"
                assert execute(holder, lock) == (b"55P03" if pg else b"0A000")
                assert execute(holder, "rollback") == b"ROLLBACK"
                assert execute(peer, "rollback") == b"ROLLBACK"
