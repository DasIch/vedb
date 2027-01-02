"""Generated simple-query expressions checked against PostgreSQL 18 via libpq."""
import random

import pytest
from hypothesis import example, given, strategies as st
from psycopg import pq
from comparison import check, query_result as observe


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


def extensions(conn):
    inventory = "SELECT extname FROM pg_extension ORDER BY extname"
    before = observe(conn, inventory)
    assert before[2] is None
    assert observe(conn, "CREATE TABLE sentinel(v int)")[1] == b"CREATE TABLE"
    for clause in ("", "IF NOT EXISTS "):
        assert observe(conn, "BEGIN")[1] == b"BEGIN"
        assert observe(conn, "INSERT INTO sentinel VALUES (1)")[1] == b"INSERT 0 1"
        assert observe(conn, f"CREATE EXTENSION {clause}third_party_fixture")[2] == b"0A000"
        assert conn.transaction_status == pq.TransactionStatus.INERROR
        assert observe(conn, "ROLLBACK")[1] == b"ROLLBACK"
        assert observe(conn, inventory) == before
        assert observe(conn, "SELECT * FROM third_party_fixture")[2] == b"42P01"
        assert observe(conn, "SELECT * FROM sentinel")[5] == []


@pytest.fixture(scope="module")
def connections(shared_targets):
    clients = []
    try:
        for target in shared_targets:
            clients.append(pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode()))
        yield clients
    finally:
        for client in clients:
            client.finish()


def test_settings(connections):
    assert connections[0].server_version // 10000 == 18
    for key, value in [(b"standard_conforming_strings", b"on"),
                       (b"client_encoding", b"UTF8"), (b"server_encoding", b"UTF8")]:
        assert all(c.parameter_status(key) == value for c in connections)
        check(connections, "SHOW " + key.decode(), "settings")


@pytest.mark.parametrize("sql", ['SELECT 2+3*4 AS "MixedCase"', "SELECT $$a;b$$",
            r"SELECT 'a\b''c;d'", "SELECT 1 / 0", "SELECT 2147483647 + 1",
            "SELECT -2147483648", "SELECT -2147483648 % -1", "SELECT 3 +",
            "SELECT 1 /* nested /* ; */ comment */ + 2 -- ;", "SELECT 1 + 2 AS Answer"])
def test_fixed_expression(connections, sql):
    check(connections, sql, "fixed")


@pytest.mark.seeds(*range(8))
def test_generated_expressions(connections, seed):
    for query in expressions(seed):
        check(connections, query, seed)


@example(a=-(2**31), op="/", b=-1)
@example(a=2**31 - 1, op="+", b=1)
@example(a=1, op="%", b=0)
@given(a=st.integers(-(2**31), 2**31 - 1), op=st.sampled_from("+-*/%"),
       b=st.integers(-(2**31), 2**31 - 1))
def test_integer_arithmetic(connections, a, op, b):
    sql = f"SELECT ({a})::int4 {op} ({b})::int4"
    pg, vedb = connections
    assert observe(vedb, sql) == observe(pg, sql)


def test_extension_rollback(connections):
    extensions(connections[1])
