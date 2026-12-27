"""Differential READ COMMITTED schedules using libpq's simple query protocol."""

import random
import subprocess
import sys
import tempfile
import os
from contextlib import contextmanager
from pathlib import Path

from psycopg import pq


@contextmanager
def servers():
    with tempfile.TemporaryDirectory() as tmp:
        data = Path(tmp) / "pg"
        subprocess.run(["initdb", "-D", data, "-A", "trust", "-U", "postgres",
                        "--no-locale", "-E", "UTF8"], check=True, stdout=subprocess.DEVNULL)
        subprocess.run(["pg_ctl", "-D", data, "-l", Path(tmp) / "log",
                        "-o", f"-k {tmp} -h '' -p 5432", "-w", "start"], check=True)
        try:
            with subprocess.Popen(["target/debug/vedb"], stdout=subprocess.PIPE, text=True,
                                  env=dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=tmp+"/vedb")) as db:
                try:
                    port = int(db.stdout.readline().split(":")[-1])
                    yield f"host={tmp} port=5432", f"host=127.0.0.1 port={port}"
                finally:
                    db.terminate()
        finally:
            subprocess.run(["pg_ctl", "-D", data, "-m", "immediate", "stop"], check=True)


BEGIN = "BEGIN ISOLATION LEVEL READ COMMITTED"
READ = "SELECT v FROM {}"


def schedule(seed):
    rng = random.Random(seed)
    for outcome in rng.sample(["COMMIT", "ROLLBACK"], 2):
        a = rng.randrange(2)
        b = 1 - a
        yield a, BEGIN
        yield b, BEGIN
        for _ in range(rng.randint(1, 5)):
            writer = rng.choice([a, b])
            yield writer, "INSERT INTO {} VALUES (%d)" % rng.randint(-1000, 1000)
            yield rng.randrange(2), READ
        yield a, "INSERT INTO {} VALUES (%d)" % rng.randint(1001, 2000)
        yield a, READ
        yield b, READ
        yield a, outcome
        yield b, READ
        yield b, rng.choice(["ROLLBACK", "COMMIT"])
        yield a, READ
        yield b, READ
    yield a, BEGIN
    yield a, "INSERT INTO {} VALUES (3000)"
    yield a, "SELECT missing FROM {}"
    yield a, READ
    yield a, "COMMIT"
    yield b, READ


def execute(conn, sql):
    result = conn.exec_(sql.encode())
    # No ORDER BY, so compare multisets.
    rows = sorted(result.get_value(i, 0) for i in range(result.ntuples))
    code = result.error_field(pq.DiagnosticField.SQLSTATE)
    position = (result.error_field(pq.DiagnosticField.STATEMENT_POSITION)
                if code in (b"42P01", b"42703") else None)
    return (result.command_status, code, position,
            rows, pq.TransactionStatus(conn.transaction_status))


def compare(targets, trace, table):
    connections = []
    try:
        for target in targets:
            for _ in range(2):
                conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
                connections.append(conn)
                assert conn.status == pq.ConnStatus.OK, conn.error_message
            assert execute(conn, f"CREATE TABLE {table} (v int)")[0] == b"CREATE TABLE"
        assert connections[0].server_version // 10000 == 18
        for i, (who, query) in enumerate(trace):
            pg, vedb = [execute(connections[j + who], query.format(table)) for j in (0, 2)]
            if pg != vedb:
                return i, pg, vedb
    finally:
        for conn in connections:
            conn.finish()


def check_relation_errors(targets):
    trace = [(0, "SELECT missing FROM {}")]
    for query in ("  \tSeLeCt MiSsInG FrOm ExIsTiNg", "\n InSeRt InTo ExIsTiNg (BaD) VALUES (1)",
                  "   SeLeCt MiSsInG FROM AbSeNt", "  INSERT INTO AbSeNt VALUES (1)"):
        trace.extend([
            (0, query),
            (0, READ),
            (0, "BEGIN"),
            (0, query),
            (0, READ),
            (0, "ROLLBACK"),
            (0, READ),
        ])
    failure = compare(targets, trace, "existing")
    if failure:
        i, pg, vedb = failure
        raise AssertionError(f"step={i} query={trace[i][1]} PostgreSQL={pg} VEDB={vedb}")


def check(targets, seed):
    trace = list(schedule(seed))
    failure = compare(targets, trace, f"t{seed}")
    if failure:
        trace = trace[:failure[0]+1]
        # Delete commands while preserving the original failing observation.
        for i in reversed(range(len(trace)-1)):
            candidate = trace[:i] + trace[i+1:]
            diff = compare(targets, candidate, f"s{seed}_{i}")
            if diff and diff[0] == len(candidate)-1 and diff[1:] == failure[1:]:
                trace = candidate
        for who, query in trace:
            print("AB"[who], query.format("t"))
        raise AssertionError(f"seed={seed} PostgreSQL={failure[1]} VEDB={failure[2]}")


if __name__ == "__main__":
    with servers() as targets:
        check_relation_errors(targets)
        for seed in map(int, sys.argv[1:]) if sys.argv[1:] else range(32):
            print(f"seed={seed}", flush=True)
            check(targets, seed)
