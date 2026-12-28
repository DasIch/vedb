"""Compare complete text and binary rows, error and cache behavior via libpq."""
import random
import sys
from psycopg import pq
from visibility import servers


def observe(result):
    fields = [(result.fname(i), result.ftype(i), result.fsize(i), result.fmod(i),
               result.fformat(i)) for i in range(result.nfields)]
    return (result.status, result.command_status, result.error_field(pq.DiagnosticField.SQLSTATE),
            fields, [[result.get_value(i, j) for j in range(result.nfields)]
                     for i in range(result.ntuples)])


def run(target, seed, postgres):
    rng = random.Random(seed)
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        assert conn.server_version // 10000 == 18

        def sql(query):
            return query, observe(conn.exec_(query.encode()))

        yield sql("create table t(a smallint,b int,c bigint,d text,e bytea,f bool)")
        yield sql("select 32768::int2 from t")
        yield sql("select 32768::int2 where false")
        for row in [
                r"-32768,-2147483648,-9223372036854775808,'Καλημέρα','\x00abff',true",
                "32767,2147483647,9223372036854775807,'','',false",
                "NULL,NULL,NULL,NULL,NULL,NULL"]:
            yield sql(f"insert into t values({row})")
        for _ in range(20):
            n = rng.randint(-2**15, 2**15-1)
            flag = rng.choice(["true", "false", "null"])
            data = rng.randbytes(rng.randint(0, 64)).hex()
            yield sql(f"insert into t(f,d,e,a) values({flag},'{n}','\\x{data}',{n})")
        for q in ["select * from t",
                  "select a::int as v,d,e,b is null as missing from t where not f or f is null",
                  "select f, f and null, f or null, not f from t where f or not f",
                  "select d,cast(f as text) as flag from t where f is not true",
                  "select a,b,c from t where (a > 0 and b is null) or c < 0",
                  "select f, a = null as x from t where a <> 0",
                  "select -2::int4, +3::int8, null::boolean is unknown, false is not unknown",
                  'select -2147483648 "Min"', "select -(2147483648) as x",
                  'select -(2147483649) "Big"', "select -9223372036854775808",
                  "select 2147483648 as big", "select (2147483648)",
                  "select false and (32768::int2 = 1)", "select true or (32768::int2 = 1)",
                  "select f and false and (32768::int2 = 1) from t",
                  "select f or true or (32768::int2 = 1) from t",
                  "select 1 where true or 'bad'::text::bool",
                  "select 1 where false and 'bad'::text::bool",
                  "select null, true, 'yes'::bool, '123'::int2, '42'::bigint",
                  "select cast(null as bytea), 'null'::text, false::int4"]:
            yield sql(q)
            yield q, observe(conn.exec_params(q.encode(), [], result_format=1))
        for q in ["insert into t(a) values(32768)", "insert into t(b) values(2147483648)",
                  "insert into t(f) values('abc')", "select d::int from t",
                  "select a from t where a", "select d = 42 from t",
                  "select 'bad'::int", "select 32768::int2", "select '42'::text::int",
                  "select a,b,missing from t", "select true and null, false or null",
                  "create table old(v int)", "insert into old values(1)",
                  "insert into old values(null)", "insert into old values(2)",
                  "select * from old", "select v from old where v is null"]:
            yield sql(q)
        for table, ty, literal in [
                ("words", "text", "π" * 1976 + "a"),
                ("payloads", "bytea", "\\x" + "f0" * 3953)]:
            yield sql(f"create table {table}(v {ty})")
            yield sql(f"insert into {table} values('{literal}')")
            query = f"select * from {table}"
            yield sql(query)
            yield query, observe(conn.exec_params(query.encode(), [], result_format=1))
        yield sql("create table digits(v text)")
        for oid in [None, [0], [23]]:
            result = conn.exec_params(b"insert into digits values($1)", [b"0012"], param_types=oid)
            if oid == [23]:
                yield "explicit int4", observe(result)
            elif postgres:
                assert result.status == pq.ExecStatus.COMMAND_OK
                assert observe(conn.exec_(b"select * from digits"))[-1][-1] == [b"0012"]
            else:
                assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"0A000"
                assert observe(conn.exec_(b"select * from digits"))[-1] == []
        assert observe(conn.exec_(b"select * from digits"))[-1][-1] == [b"12"]
        yield "NULL", observe(conn.exec_params(b"SELECT $1::int4", [None], result_format=1))
        yield "prepare", observe(conn.prepare(b"scan", b"select * from t"))
        for finish in ["rollback", "commit"]:
            yield sql("begin")
            yield sql("alter table t rename to u")
            yield sql(finish)
            yield "prepared", observe(conn.exec_prepared(b"scan", []))
        yield sql("create table t(a smallint,b int,c bigint,d bytea,e bytea,f bool)")
        yield "changed type", observe(conn.exec_prepared(b"scan", []))
    finally:
        conn.finish()


if __name__ == "__main__":
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 68
    with servers() as targets:
        streams = [run(t, seed, i == 0) for i, t in enumerate(targets)]
        for i, (pg, vedb) in enumerate(zip(*streams, strict=True)):
            assert pg == vedb, f"seed={seed} step={i} PostgreSQL={pg} VEDB={vedb}"
