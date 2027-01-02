"""Run stock pgJDBC on two disposable servers and replay its PostgreSQL log."""
from difflib import unified_diff
from pathlib import Path
import hashlib
import os
import re
import subprocess
import sys
import tempfile

from psycopg import pq

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE.parent / "debezium")]
from compare import postgres
from comparison import observe
from voters import exchange, voters


DRIVER = Path(sys.argv[1]).resolve()
BUILD = Path("target/jdbc")
DDL = [
    "create table visible (i int primary key)",
    "grant select on visible to cdc",
    "create schema east", "create schema west",
    "create table east.a_b (id int primary key)",
    "alter table east.a_b add column v int default 5",
    "create table east.axb (other int)",
    "create table west.a_b (name text, k int primary key)",
]


def run(root, port, password, user, mode, tls):
    options = f"verify-full&sslrootcert={root}/sql.pem" if tls else "disable"
    url = f"jdbc:postgresql://127.0.0.1:{port}/postgres?sslmode={options}"
    return subprocess.check_output(
        ["java", "-cp", str(DRIVER) + os.pathsep + str(BUILD), "Metadata", url, user, mode],
        env=dict(os.environ, JDBC_PASSWORD=password), timeout=60, text=True)


def replay(pg, db, log):
    queries = {}
    lines = log.splitlines()
    for i, line in enumerate(lines):
        match = re.search(r"LOG:  execute [^:]+: (SELECT .*)", line, re.I)
        if not match:
            continue
        sql = match[1].strip()
        binds = ()
        if "$1" in sql:
            value = re.search(r"Parameters: \$1 = '([^']+)'$", lines[i+1])
            assert value, lines[i:i+2]
            binds = (value[1].encode(),)
        queries[sql] = binds
    assert queries and any(queries.values())
    for name in ("columns", "tables", "keys", "indexes"):
        sql = (HERE.parent / "catalog" / f"jdbc_{name}.sql").read_text().strip()
        assert sql in queries, name
    (BUILD / "statements.txt").write_text("".join(f"{sql}\n{binds!r}\n" for sql, binds in queries.items()))
    for sql, binds in queries.items():
        expected = pg.pgconn.exec_params(sql.encode(), binds)
        actual = exchange(db.db, db.db.send_query_params, sql.encode(), binds)
        assert expected.status == pq.ExecStatus.TUPLES_OK, expected.error_message
        left, right = observe(expected), observe(actual)
        if "ORDER BY" not in sql.upper():
            left[-1].sort(key=repr)
            right[-1].sort(key=repr)
        assert left == right, (sql, actual.error_message, left, right)
    print(f"Matched {len(queries)} statements including bound type lookup")


def check(root):
    with postgres(root) as (pg, port, cdc), voters(root, pg) as db:
        for sql in DDL:
            pg.execute(sql)
            db.execute(sql)
        pg.execute("alter role postgres set log_statement='all'")
        for mode, user in [("before", "postgres"), ("ddl", "postgres"),
                           ("reconnect", "postgres"), ("restricted", "cdc")]:
            admin = user == "postgres"
            expected = run(root, port, (root / "password").read_text() if admin else cdc,
                           user, mode, False)
            if mode == "before":
                replay(pg, db, (root / "postgres.log").read_text())
            actual = run(root, db.port, db.admin if admin else db.password, user, mode, True)
            if not admin:
                # ADR 022 hides ungranted tables even from catalog queries.
                assert "|postgres|west|a_b|" in expected and "|postgres|public|visible|" in expected
                expected = "".join(line for line in expected.splitlines(keepends=True)
                                   if not line.startswith(("|postgres|east|", "|postgres|west|")))
            assert expected == actual, "\n".join(unified_diff(expected.splitlines(), actual.splitlines()))
            print(f"{mode} matched {len(expected.splitlines())} lines")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("comparison requires assertions")
    assert hashlib.sha256(DRIVER.read_bytes()).hexdigest() == (
        "157963d60ae66d607e09466e8c0cdf8087e9cb20d0159899ffca96bca2528460")
    BUILD.mkdir(parents=True, exist_ok=True)
    subprocess.run(["javac", "-cp", DRIVER, "-d", BUILD, HERE / "Metadata.java"],
                   check=True, timeout=60)
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
