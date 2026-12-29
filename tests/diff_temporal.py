"""Compare IANA civil time, instants and restart behavior with PG18."""
import os
import random
import subprocess
import tempfile
from contextlib import contextmanager
from datetime import datetime, timedelta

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


def transitions(pg):
    # Ask the reference server for the local interval skipped or repeated.
    # Narrow each UTC day containing a change to the first changed minute.
    query = b"""
        WITH days AS (
            SELECT t, extract(timezone FROM t) AS off
            FROM generate_series(timestamptz '2019-12-31 00:00+00',
                                 timestamptz '2021-01-01 00:00+00', interval '24 hours') t
        ), changes AS (
            SELECT t, off, lag(off) OVER (ORDER BY t) AS prev FROM days
        )
        SELECT (first_change AT TIME ZONE 'UTC') + least(off, prev) * interval '1 second',
               abs(off - prev)::integer
        FROM changes CROSS JOIN LATERAL (
            SELECT min(v) AS first_change
            FROM generate_series(t - interval '24 hours', t, interval '1 minute') v
            WHERE extract(timezone FROM v) = off
        ) edge
        WHERE off <> prev ORDER BY t
    """
    result = pg.exec_(query)
    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
    for i in range(result.ntuples):
        yield (datetime.fromisoformat(result.get_value(i, 0).decode()),
               int(result.get_value(i, 1)))


def zone_properties(pg, db, seed):
    rng = random.Random(seed)
    names = pg.exec_(b"select name from pg_timezone_names where name like '%/%' and name !~ '^(posix|right)/' order by name")
    zones = [names.get_value(i, 0).decode() for i in range(names.ntuples)]
    # Fixed witnesses cover non-hour offsets and the southern half-hour fold.
    selected = ["Asia/Kathmandu", "Australia/Lord_Howe", "Pacific/Chatham",
                "America/St_Johns", "America/New_York", "Etc/GMT+5"]
    selected.extend(rng.sample(zones, 64))
    for zone in selected:
        try:
            assert compare(pg, db, f"set time zone '{zone}'") is None
            assert compare(pg, db, "show timezone") is None
            times = [datetime(2020, 1, 1) + timedelta(seconds=rng.randrange(366*86400))]
            for start, width in transitions(pg):
                times.extend([start - timedelta(seconds=1),
                              start + timedelta(seconds=rng.randrange(width)),
                              start + timedelta(seconds=width)])
            for t in times:
                stamp = t.replace(microsecond=rng.randrange(1000000)).isoformat(" ")
                sql = (f"SELECT timestamp '{stamp}'::timestamptz, "
                       f"timestamptz '{stamp}Z'::timestamp, "
                       f"timestamptz '{stamp} {zone}'::text, "
                       f"timestamptz '{stamp}Z'")
                check([pg, db], sql, seed)
                assert compare(pg, db, sql, binary=True) is None
        except AssertionError as exc:
            raise AssertionError(f"seed={seed} zone={zone}: {exc}") from exc
    assert compare(pg, db, "set time zone 'Asia/Kathmandu'") is None
    assert compare(pg, db, "select timestamptz '1900-01-01 00:00Z', timestamptz '1900-01-01 00:00Z'::text::timestamptz") is None
    assert compare(pg, db, "set time zone 'UTC'") is None
    assert compare(pg, db, "select timestamptz '2020-06-02 12:00 Australia/Eucla'") is None


def run(pg, data):
    with vedb(data) as db:
        zone_properties(pg, db, int(os.environ.get("VEDB_ZONE_SEED", "108")))
        for query in ["set time zone 'Europe/Berlin'", "show timezone",
                      "begin", "set local timezone to 'UTC'", "show timezone",
                      "commit", "show timezone", "begin", "reset timezone",
                      "rollback", "show timezone",
                      "create table moments (wall timestamp without time zone, instant timestamp with time zone)"]:
            assert compare(pg, db, query) is None
        for stamp in ["2024-03-31 02:30", "2024-10-27 02:30", "2024-10-27 02:30+02",
                      "2024-10-27 02:30:01.123456+01:00", "1999-12-31 23:59:59.9Z"]:
            assert compare(pg, db, f"insert into moments values(timestamp '{stamp}', timestamptz '{stamp}')") is None
        # UPDATE must use the same session zone for matching and assignment.
        for query in ["create table changed (wall timestamp, instant timestamptz, amount numeric)",
                      "insert into changed values ('2024-10-27 02:30', '2024-03-31 02:30', 0.1)",
                      "update changed set amount=amount+0.2, instant=wall::timestamptz where instant='2024-03-31 02:30'"]:
            assert compare(pg, db, query) is None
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
    for query in ["select * from moments", "select * from changed",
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
                      ("select 'no'::numeric", b"22P02"),
                      ("select 1::numeric::timestamp", b"42846"),
                      ("select timestamp '2024-01-01'::numeric", b"42846"),
                      ("set time zone 'No/Zone'", b"22023")]:
        assert compare(pg, db, sql) == code


if __name__ == "__main__":
    with servers() as (target, _), connection(target) as pg, tempfile.TemporaryDirectory() as data:
        run(pg, data)
