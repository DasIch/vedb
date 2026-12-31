"""Large values through libpq, a pinned snapshot and journal recovery."""

from diff_heap import server
from sessions import run, session


def stats(conn):
    raw = run(conn, "SHOW vedb_heap")
    values = dict(item.split("=") for item in raw.decode().split())
    return {k: int(v) for k, v in values.items() if k.startswith("overflow_")}


def test_overflow(targets, extended):
    text = "aλ" * 1700
    data = r"\x" + "00ff80" * 1700
    for target in targets:
        with session(target) as reader, session(target) as writer:
            def execute(sql):
                return run(writer, sql, extended)

            assert execute("create table t(k int primary key,v text,b bytea)") == b"CREATE TABLE"
            assert execute(f"insert into t values(0,'{text}','{data}')") == b"INSERT 0 1"
            assert execute("update t set k=1 where k=0") == b"UPDATE 1"
            if target == targets[1]:
                assert stats(writer) == dict(overflow_bytes=10200, overflow_reads=0,
                                             overflow_written=10200)
            assert run(reader, "begin isolation level repeatable read") == b"BEGIN"
            for _ in range(2):
                assert run(reader, "select b from t where k=1", extended) == data.encode()
                assert run(reader, "select v from t", extended) == text.encode()
                assert execute("update t set b='new',v='other'") == b"UPDATE 1"
                assert execute("select v from t") == b"other"
                assert execute("select b from t where k=1") == b"\\x6e6577"
            assert run(reader, "commit") == b"COMMIT"
            assert execute("update t set k=2") == b"UPDATE 1"
            if target == targets[1]:
                assert stats(writer)["overflow_bytes"] == 0


def test_overflow_crash(tmp_path):
    old = "a" * 6000
    new = "b" * 6000
    with server(tmp_path) as (writer, reader, _):
        assert run(writer, "create table t(k int,v text)") == b"CREATE TABLE"
        assert run(writer, f"insert into t values(1,'{old}')") == b"INSERT 0 1"
        assert run(reader, "begin isolation level repeatable read") == b"BEGIN"
        assert run(reader, "select v from t") == old.encode()
        assert run(writer, f"update t set v='{new}'") == b"UPDATE 1"
        assert run(writer, "begin") == b"BEGIN"
        assert run(writer, f"update t set v='{old}'") == b"UPDATE 1"
        assert run(reader, "select v from t") == old.encode()
        assert stats(writer)["overflow_bytes"] == 18000
    with server(tmp_path) as (writer, _, _):
        assert run(writer, "select v from t") == new.encode()
        assert run(writer, "update t set k=2") == b"UPDATE 1"
        assert stats(writer)["overflow_bytes"] == 6000
        assert run(writer, "select v from t") == new.encode()


def test_unprojected_overflow_sort(targets, extended):
    for target in targets:
        with session(target) as conn:
            assert run(conn, "create table t(k int,v text)", extended) == b"CREATE TABLE"
            for k, v in [(1, "z"), (2, "a")]:
                sql = f"insert into t values({k},'{v * 5000}')"
                assert run(conn, sql, extended) == b"INSERT 0 1"
            assert run(conn, "select k from t order by v", extended) == b"2"
            assert run(conn, "select k from t order by v desc", extended) == b"1"
