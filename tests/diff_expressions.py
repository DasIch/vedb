"""Generated simple-query expressions checked against PostgreSQL 18 via libpq."""
import random
import sys

from psycopg import pq
from visibility import servers


def observe(conn, sql):
    result = conn.exec_(sql.encode())
    fields = [(result.fname(i), result.ftype(i), result.fsize(i), result.fmod(i),
               result.fformat(i)) for i in range(result.nfields)]
    return (result.status, result.command_status, result.error_field(pq.DiagnosticField.SQLSTATE),
            result.error_field(pq.DiagnosticField.STATEMENT_POSITION), fields,
            [[result.get_value(i, j) for j in range(result.nfields)] for i in range(result.ntuples)])


def expressions(seed):
    rng = random.Random(seed)
    for _ in range(32):
        a, b, c = [rng.randrange(-5000, 5000) for _ in range(3)]
        op, other = rng.choices("+-*/%", k=2)
        alias = rng.choice(['"Ü;名"', '"π""mixed"', '"𐍈"', '"MixedCase"'])
        left = f"{a} {op} {b}"
        if rng.randrange(2):
            left = f"({left})"
        yield f"SELECT {left} {other} {c} AS {alias}"
        flag = rng.choice(["true", "false", "NULL"])
        ty = rng.choice(["int2", "int4", "int8"])
        predicate = f"NOT ({a}::{ty} < {b}) AND {flag} OR false"
        yield f"SELECT {predicate} AS {alias}"
        yield rng.choice([
            f"SELECT 'π'::text, {predicate} AND )",
            f"SELECT '名', CAST({a} AS {ty}",
            f"SELECT {predicate} AS {alias}, ",
            f"SELECT 'π'::text, ({a}::{ty} = )",
        ])
        tag = rng.choice(["$$", "$tag$", "$π_2$"])
        value = rng.choice(["a;bc", "π;'😃' --", "1; SELECT 2", 'a"b', ""])
        quoted = f"{tag}{value}{tag}"
        yield f"SELECT {quoted} AS {alias};"
        yield rng.choice([
            f"SELECT {quoted} AS {alias} )", f"SELECT {quoted} AS ",
            f"SELECT {a} + /* é;π */ {op} )", f"SELECT {a} * ( {b} + ;",
            f"SELECT {a} AS {alias[:-1]}", f"SELECT {tag}{value}",
            f"SELECT {a} AS {alias} + {b}", f"SELECT {quoted} AS \"\"",
            f"SELECT {a} + π", f"SELECT {a} + -- 名\n",
        ])


def check(conns, sql, seed):
    def compare(candidate):
        return [observe(c, candidate) for c in conns]

    pg, vedb = compare(sql)
    if pg == vedb:
        return
    original = sql
    # Delete one code point at a time, retaining the SELECT prefix and the
    # mismatch class (including SQLSTATEs for position-only mismatches).
    for i in reversed(range(len("SELECT "), len(sql))):
        candidate = sql[:i] + sql[i+1:]
        p, v = compare(candidate)
        if p != v and (p[2], v[2]) == (pg[2], vedb[2]):
            sql, pg, vedb = candidate, p, v
    raise AssertionError(f"seed={seed} original={original!r} shrunk={sql!r} PG={pg} VEDB={vedb}")


def extensions(conn):
    # No extension catalog exists yet. Check the user relation namespace,
    # transaction state, and rollback of an independent write.
    assert observe(conn, "CREATE TABLE sentinel(v int)")[1] == b"CREATE TABLE"
    for clause in ("", "IF NOT EXISTS "):
        assert observe(conn, "BEGIN")[1] == b"BEGIN"
        assert observe(conn, "INSERT INTO sentinel VALUES (1)")[1] == b"INSERT 0 1"
        assert observe(conn, f"CREATE EXTENSION {clause}hstore")[2] == b"0A000"
        assert conn.transaction_status == pq.TransactionStatus.INERROR
        assert observe(conn, "ROLLBACK")[1] == b"ROLLBACK"
        assert observe(conn, "SELECT * FROM hstore")[2] == b"42P01"
        assert observe(conn, "SELECT * FROM sentinel")[5] == []


if __name__ == "__main__":
    with servers() as targets:
        connections = [pq.PGconn.connect(f"{t} user=postgres dbname=postgres sslmode=disable".encode())
                       for t in targets]
        try:
            assert connections[0].server_version // 10000 == 18
            for key, value in [(b"standard_conforming_strings", b"on"),
                               (b"client_encoding", b"UTF8"), (b"server_encoding", b"UTF8")]:
                assert all(c.parameter_status(key) == value for c in connections)
                check(connections, "SHOW " + key.decode(), "settings")
            for sql in ['SELECT 2+3*4 AS "MixedCase"', "SELECT $$a;b$$",
                        r"SELECT 'a\b''c;d'", "SELECT 1 / 0", "SELECT 2147483647 + 1",
                        "SELECT -2147483648", "SELECT -2147483648 % -1", "SELECT 3 +",
                        "SELECT 1 /* nested /* ; */ comment */ + 2 -- ;", "SELECT 1 + 2 AS Answer"]:
                check(connections, sql, "fixed")
            for seed in map(int, sys.argv[1:]) if len(sys.argv) > 1 else range(8):
                for query in expressions(seed):
                    check(connections, query, seed)
            extensions(connections[1])
        finally:
            for connection in connections:
                connection.finish()
