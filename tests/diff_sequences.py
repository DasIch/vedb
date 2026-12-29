"""Compare two-session sequence and identity schedules with PostgreSQL 18."""
from time import perf_counter

from psycopg import pq
from comparison import observe


def smallint_limits(conn):
    for case, step, values in [
            ("up", 1, [32765, 32766, 32767]),
            ("down", -1, [-32766, -32767, -32768]),
            ("skip", 2, [32764, 32766])]:
        for cache in [1, 2]:
            name = f"edge_{case}_{cache}"
            create = (f"create sequence {name} as smallint start {values[0]} "
                      f"increment by {step} cache {cache} no cycle")
            yield create, observe(conn.exec_(create.encode()))
            nxt = f"select nextval('{name}')"
            cur = f"select currval('{name}')"
            for query, expected in [(nxt, v) for v in values] + [(nxt, None), (cur, values[-1])]:
                result = observe(conn.exec_(query.encode()))
                status, _, sqlstate, fields, rows = result
                if expected is None:
                    assert (status, sqlstate) == (pq.ExecStatus.FATAL_ERROR, b"2200H"), (query, result)
                else:
                    assert status == pq.ExecStatus.TUPLES_OK, (query, result)
                    assert [field[1] for field in fields] == [20], (query, result)  # bigint
                    assert rows == [[str(expected).encode()]], (query, result)
                yield query, result


def run(target):
    dsn = f"{target} user=postgres dbname=postgres sslmode=disable".encode()
    a, b = pq.PGconn.connect(dsn), pq.PGconn.connect(dsn)
    try:
        assert a.server_version // 10000 == 18
        yield from smallint_limits(a)
        for sign in [1, -1]:
            for cache in [1, 4]:
                name = f"s{cache}_{'up' if sign > 0 else 'down'}"
                options = f"increment by {sign * 2} start with {sign * 5} cache {cache}"
                nxt = f"select nextval('{name}')"
                cur = f"select currval('{name}')"
                for conn, query in [
                        (a, f"create sequence {name} {options}"),
                        (b, cur), (a, "begin"), (a, nxt), (a, cur),
                        (b, nxt), (a, "rollback"), (a, cur), (b, cur),
                        (a, nxt), (b, nxt), (b, "begin"), (b, nxt),
                        (b, "rollback"), (b, cur), (a, nxt), (a, nxt), (a, nxt)]:
                    yield query, observe(conn.exec_(query.encode()))
                yield nxt, observe(a.exec_params(nxt.encode(), [], result_format=1))
                table = f"t{name}"
                curr = f"select currval('{table}_id_seq')"
                for conn, query in [
                        (a, f"create table {table}(id bigint generated always as identity ({options}), v int)"),
                        (a, "begin"), (a, f"insert into {table}(v) values(1)"),
                        (a, "rollback"), (a, curr), (b, curr),
                        (b, f"insert into {table} values(default,2)"),
                        (a, f"insert into {table} default values"),
                        (a, curr), (b, curr), (a, f"select * from {table}")]:
                    yield query, observe(conn.exec_(query.encode()))
    finally:
        a.finish()
        b.finish()


def benchmark(target, count):
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        assert conn.exec_(b"create table bench(id bigint generated always as identity)").status == pq.ExecStatus.COMMAND_OK
        start = perf_counter()
        for _ in range(count):
            assert conn.exec_(b"insert into bench default values").status == pq.ExecStatus.COMMAND_OK
        elapsed = perf_counter() - start
        result = conn.exec_(b"select id from bench")
        assert [int(result.get_value(i, 0)) for i in range(result.ntuples)] == list(range(1, count+1))
        print(f"VEDB CACHE 1, {count} autocommit identity inserts in {elapsed:.3f}s, {count / elapsed:.1f} inserts/s")
    finally:
        conn.finish()


def test_sequences(targets):
    for i, (pg, vedb) in enumerate(zip(*(run(t) for t in targets), strict=True)):
        assert pg == vedb, f"step={i} PostgreSQL={pg} VEDB={vedb}"
    benchmark(targets[1], 500)
