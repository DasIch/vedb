"""Compare Berlin civil time, instants and restart behavior with PG18."""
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
        for query in ["set time zone 'Europe/Berlin'", "show timezone",
                      "begin", "set local timezone to 'UTC'", "show timezone",
                      "commit", "show timezone", "begin", "reset timezone",
                      "rollback", "show timezone",
                      "create table moments (wall timestamp without time zone, instant timestamp with time zone)"]:
            assert compare(pg, db, query) is None
        for stamp in ["2024-03-31 02:30", "2024-10-27 02:30", "2024-10-27 02:30+02",
                      "2024-10-27 02:30:01.123456+01:00", "1999-12-31 23:59:59.9Z"]:
            assert compare(pg, db, f"insert into moments values(timestamp '{stamp}', timestamptz '{stamp}')") is None
        rng = random.Random(108)
        for day in ["2024-03-31", "2024-10-27"]:
            for _ in range(32):
                stamp = f"{day} {rng.randrange(5):02}:{rng.randrange(60):02}:30.{rng.randrange(1000000):06}"
                check([pg, db], f'SELECT timestamp $t${stamp}$t$::timestamptz AS "π"', 108)
                check([pg, db], f"SELECT CAST('{stamp}' AS timestamp with time zone)", 108)
                check([pg, db], f"SELECT 'π', CAST('{stamp}' AS timestamp with time )", 108)
        verify(pg, db)

    with vedb(data) as db:
        assert compare(pg, db, "set timezone = 'UTC'") is None
        verify(pg, db)
        assert compare(pg, db, "set time zone 'Europe/Berlin'") is None
        verify(pg, db)


def verify(pg, db):
    for query in ["select * from moments",
                  "select instant::timestamp,wall::timestamptz,instant::text from moments",
                  "select instant from moments where instant='2024-10-27 01:30+00'",
                  "select timestamp '2024-01-02', timestamptz '2024-10-27 02:30 Europe/Berlin'",
                  "select '2024-03-31 02:30'::text::timestamptz, null::timestamp"]:
        for binary in [False, True]:
            assert compare(pg, db, query, binary) is None
    for sql, code in [("select timestamp 'oops'", b"22007"),
                      ("select '2024-02-30'::timestamptz", b"22008"),
                      ("select '2024-10-27 25:00'::timestamp", b"22008"),
                      ("select '2024-10-27 02:30+16'::timestamptz", b"22009"),
                      ("select 1::timestamp", b"42846"),
                      ("set time zone 'No/Zone'", b"22023")]:
        assert compare(pg, db, sql) == code


if __name__ == "__main__":
    with servers() as (target, _), connection(target) as pg, tempfile.TemporaryDirectory() as data:
        run(pg, data)
