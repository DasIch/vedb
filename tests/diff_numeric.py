"""Compare numeric descriptors, values, predicates and SQLSTATEs with PG18."""
import os
import random
import subprocess
import tempfile
from contextlib import contextmanager

from psycopg import pq
from diff_typed import observe
from diff_expressions import check
from visibility import servers


@contextmanager
def connection(target):
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        assert conn.server_version // 10000 == 18, conn.error_message
        yield conn
    finally:
        conn.finish()


@contextmanager
def vedb(data):
    with subprocess.Popen(["target/debug/vedb"], stdout=subprocess.PIPE, text=True,
                          env=dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=data)) as db:
        try:
            port = int(db.stdout.readline().split(":")[-1])
            with connection(f"host=127.0.0.1 port={port}") as conn:
                yield conn
        finally:
            db.terminate()


def compare(pg, db, sql, binary=False):
    def execute(conn):
        return observe(conn.exec_params(sql.encode(), [], result_format=1) if binary
                       else conn.exec_(sql.encode()))
    expected, actual = execute(pg), execute(db)
    assert expected == actual, (sql, binary, expected, actual)
    return expected[2]


def run(pg, data):
    with vedb(data) as db:
        assert compare(pg, db, "create table n(x numeric)") is None
        for value in ["0.1+0.2", "123456789012345678901234567890123456789.012345678900",
                      "round(-1.235,2)", "round(15.00,-1)", "0.000", "'NaN'::numeric",
                      "1.20e-8", "1.0/3", "NULL"]:
            assert compare(pg, db, f"insert into n values({value})") is None
        rng = random.Random(69)
        for _ in range(50):
            a, b = [f"{rng.randrange(-10**30, 10**30)}e-{rng.randrange(40)}" for _ in range(2)]
            check([pg, db], f"SELECT {a} + )", 69)
            for op in ["+", "-", "*", "/", "%", "<", "="]:
                check([pg, db], f"SELECT {a} {op} {b}", 69)
        # Keep each minimal error independent of table setup and transaction state.
        for expr, code in [("1.0/0", b"22012"), ("32767.5::int2", b"22003"),
                           ("'bad'::numeric", b"22P02"), ("'NaN'::numeric::int", b"0A000"),
                           ("1e131072", b"22003")]:
            check([pg, db], "SELECT " + expr, 69)
            assert compare(pg, db, "select " + expr) == code
    with vedb(data) as db:
        for query in ["select * from n", "select 9223372036854775808", "select x from n where x=0.30",
                      "select x from n where x='NaN'::numeric",
                      "select x from n where x>1", "select x from n where x=0",
                      "select x::text, x+1, x*0.25, round(x) from n",
                      "select cast(1 as decimal), (-1.5)::int, .5 + .5",
                      "select 'NaN'::numeric = 'NaN'::numeric"]:
            for binary in [False, True]:
                assert compare(pg, db, query, binary) is None


if __name__ == "__main__":
    with servers() as (target, _), connection(target) as pg, tempfile.TemporaryDirectory() as data:
        run(pg, data)
