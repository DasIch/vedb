"""Compare ORDER BY, LIMIT and a suspended portal with PostgreSQL 18."""
import random
import socket
import struct
import sys

from psycopg import pq
from diff_typed import observe
from visibility import servers
from wire import packet


def portal(conn, query):
    assert conn.prepare(b"scan", query).status == pq.ExecStatus.COMMAND_OK
    assert conn.exec_(b"begin").command_status == b"BEGIN"
    with socket.fromfd(conn.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(4)
        execute = packet(b"E", b"p\0" + struct.pack("!i", 1))
        sock.sendall(packet(b"B", b"p\0scan\0" + bytes(6)) + execute * 4 + packet(b"S"))
        with sock.makefile("rb") as stream:
            for expected in b"2DsDsDsCZ":
                tag = stream.read(1)
                assert tag == bytes([expected]), tag
                yield tag, stream.read(struct.unpack("!I", stream.read(4))[0] - 4)
    assert conn.exec_(b"rollback").command_status == b"ROLLBACK"


def run(target, seed):
    rng = random.Random(seed)
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        assert conn.server_version // 10000 == 18

        def sql(query):
            return query, observe(conn.exec_(query.encode()))

        yield sql("create table t(v int, id int)")
        query = "select v from t order by v asc nulls last limit 3"
        yield sql(query)
        for i, v in enumerate([5, "null", 1, 3, 2]):
            yield sql(f"insert into t values({v},{i})")
        result = sql(query)
        assert result[1][-1] == [[b"1"], [b"2"], [b"3"]], result
        yield result
        yield sql("select v from t order by v desc limit 3")
        yield sql("select v from t order by v nulls first limit 3")
        yield from portal(conn, query.encode())
        for i in range(5, 65):
            v = rng.choice(["null", rng.randrange(-8, 8)])
            yield sql(f"insert into t values({v},{i})")
        for _ in range(48):
            direction = rng.choice(["", "asc", "desc"])
            nulls = rng.choice(["", "nulls first", "nulls last"])
            limit = rng.choice(["", "limit all", "limit null", f"limit {rng.randrange(70)}"])
            q = f"select id,v as k from t where id>=1 order by k {direction} {nulls}, id desc {limit}"
            yield sql(q)
            yield q, observe(conn.exec_params(q.encode(), [], result_format=1))
        for q in ["select v,v from t order by v", "select v,v from t group by v order by v",
                  "select v from t order by t.v", "select v from t order by missing.v",
                  "select t.v,t.v from t group by t.v order by t.v",
                  "select v,id as v from t order by v",
                  "select count(*),count(*) from t group by v order by count",
                  "select count(v),count(*) from t group by v order by count"]:
            yield sql(q)
        for suffix in ["limit -9223372036854775808", "limit -9223372036854775809", "limit -1", "limit", "order by missing", "order by v nulls bad",
                       "order by v asc desc", "limit 9223372036854775808"]:
            yield sql(f"select v from t {suffix}")
        yield sql("create table prices(amount numeric, id int)")
        for i, v in enumerate(["NULL", "'NaN'", "1.20", "1.2", "-0.003", "100.0", "0.001"]):
            yield sql(f"insert into prices values({v},{i})")
        for order in ["asc nulls last", "desc", "desc nulls last", "asc nulls first"]:
            q = f"select amount,id from prices order by amount {order}, id limit 6"
            yield sql(q)
            yield q, observe(conn.exec_params(q.encode(), [], result_format=1))
        # During the New York fold 01:45 EDT precedes 01:15 EST.
        yield sql("create table events(wall timestamp, instant timestamptz, id int)")
        for i, (wall, offset) in enumerate([("01:15", "-05"), ("01:45", "-04"), ("01:15", "-04")]):
            stamp = f"2024-11-03 {wall}"
            yield sql(f"insert into events values('{stamp}', '{stamp}{offset}', {i})")
        yield sql("insert into events values(null,null,3)")
        for zone in ["America/New_York", "Asia/Kathmandu", "UTC"]:
            yield sql(f"set time zone '{zone}'")
            for key, ids in [("instant", [2, 1, 0]), ("wall", [0, 2, 1])]:
                q = f"select id,wall,instant from events order by {key},id limit 3"
                result = sql(q)
                assert [row[0] for row in result[1][-1]] == [str(i).encode() for i in ids], result
                yield result
                yield q, observe(conn.exec_params(q.encode(), [], result_format=1))
        # Force multiple sorted runs and check every row via both protocols.
        yield sql("create table wide(id int, v text)")
        for i in range(72):
            value = "null" if i % 11 == 0 else "'" + str(i % 7) * 3500 + "'"
            yield sql(f"insert into wide values({i},{value})")
        for suffix in ["", " limit 3"]:
            q = f"select id,v from wide order by v desc nulls last,id{suffix}"
            for mode in [conn.exec_, lambda q: conn.exec_params(q, [])]:
                result = observe(mode(q.encode()))
                assert len(result[-1]) == (3 if suffix else 72), result
                yield q, result
    finally:
        conn.finish()


if __name__ == "__main__":
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 102
    with servers() as targets:
        streams = [run(t, seed) for t in targets]
        for i, (pg, vedb) in enumerate(zip(*streams, strict=True)):
            assert pg == vedb, f"seed={seed} step={i} PostgreSQL={pg} VEDB={vedb}"
