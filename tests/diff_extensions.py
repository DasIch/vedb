"""ADR 003 covers the complete distribution, including optional builds."""
import json
from pathlib import Path
import re
import subprocess
import sys

import psycopg
from psycopg import sql
import pytest

from diff_pg_regress import REPORT, extract_release

INVENTORY = Path(__file__).with_name("catalog") / "extensions.tsv"
VERSIONS = {name: version for name, version, path in
            (line.split("\t") for line in INVENTORY.read_text().splitlines())}


EXCLUDED = frozenset("""
    amcheck pageinspect pg_buffercache pg_freespacemap pg_logicalinspect
    pg_prewarm pg_surgery pg_visibility pg_walinspect pgrowlocks pgstattuple
""".split())


def test_shipped_inventory(tmp_path):
    assert len(EXCLUDED) == 11 and EXCLUDED < VERSIONS.keys()
    assert len(VERSIONS.keys() - EXCLUDED) == 49
    adr = Path("docs/adr/003-extension-boundary.md").read_text()
    exclusions = adr.split("### Storage exclusions")[1].split("Keep all 60")[0]
    assert set(re.findall(r"`(\w+)`", exclusions)) == EXCLUDED
    root = extract_release(tmp_path)
    rows = []
    for directory in ("contrib", "src/pl"):
        for control in (root / directory).rglob("*.control"):
            version = re.search(r"^default_version\s*=\s*'([^']+)'", control.read_text(), re.M)
            assert version, control
            rows.append(f"{control.stem}\t{version[1]}\t{control.relative_to(root)}")
    assert len(VERSIONS) == len(rows) == 60
    assert sorted(rows) == INVENTORY.read_text().splitlines()


def lifecycle(conn, name, version):
    query = sql.SQL("SELECT extversion FROM pg_extension WHERE extname = {}").format(
        sql.Literal(name))
    initial = [(version,)] if name == "plpgsql" else []
    assert conn.execute(query).fetchall() == initial
    with conn.transaction(force_rollback=True):
        identifier = sql.Identifier(name)
        create = sql.SQL("CREATE EXTENSION {} CASCADE").format(identifier)
        if not initial:
            conn.execute(create)
            assert conn.execute(query).fetchall() == [(version,)]
        conn.execute(sql.SQL("CREATE EXTENSION IF NOT EXISTS {} CASCADE").format(identifier))
        assert conn.execute(query).fetchall() == [(version,)]
        try:
            with conn.transaction():
                conn.execute(create)
        except psycopg.Error as error:
            assert error.sqlstate == "42710"
        else:
            raise AssertionError("duplicate installation succeeded")
        conn.execute(sql.SQL("DROP EXTENSION {}").format(identifier))
        assert conn.execute(query).fetchall() == []
    assert conn.execute(query).fetchall() == initial


def rejection(conn, name):
    catalog = "SELECT extname, extversion FROM pg_extension ORDER BY extname"
    before = conn.execute(catalog).fetchall()
    assert name not in {row[0] for row in before}
    for clause in ("", "IF NOT EXISTS "):
        with conn.transaction(force_rollback=True):
            with pytest.raises(psycopg.Error) as caught:
                conn.execute(sql.SQL("CREATE EXTENSION " + clause + "{}").format(sql.Identifier(name)))
            assert caught.value.sqlstate == "0A000"
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.INERROR
        assert conn.execute(catalog).fetchall() == before


def probe(target, db):
    results = {}
    with psycopg.connect(target, user="postgres", dbname="postgres",
                         autocommit=True, connect_timeout=5) as conn:
        if db == "pg":
            assert conn.info.server_version == 180007
        for name, version in VERSIONS.items():
            case = {"version": version, "contract": "excluded" if name in EXCLUDED else "required"}
            if name in EXCLUDED:
                case.update(adr="003 § Storage exclusions", reason="PostgreSQL storage, cache or log internals",
                            check="0A000 with and without IF NOT EXISTS, unchanged catalog after rollback")
            results[name] = case
            try:
                if name in EXCLUDED and db == "vedb":
                    rejection(conn, name)
                    case.update(status="excluded", boundary="verified", state="0A000")
                else:
                    lifecycle(conn, name, version)
                    case["status"] = "passed"
            except (AssertionError, psycopg.Error, pytest.fail.Exception) as exc:
                case.update(status="failed", error=str(exc), state=getattr(exc, "sqlstate", None))
    (REPORT / f"{db}-extensions.json").write_text(json.dumps(results, indent=2))


def worker(target, db, timeout=90):
    subprocess.run([sys.executable, __file__, target, db], check=True, timeout=timeout)


@pytest.mark.parametrize("db", ["pg", "vedb"])
def test_installation(shared_targets, db):
    REPORT.mkdir(parents=True, exist_ok=True)
    path = REPORT / f"{db}-extensions.json"
    path.unlink(missing_ok=True)
    worker(shared_targets[db == "vedb"], db)
    results = json.loads(path.read_text())
    assert results.keys() == VERSIONS.keys()
    for name in EXCLUDED:
        if db == "vedb":
            assert results[name].get("boundary") == "verified", results[name]
    failures = [name for name, case in results.items() if case["status"] == "failed"]
    assert not failures, failures


def test_stalled_server_is_bounded():
    import socket
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        with pytest.raises(subprocess.TimeoutExpired):
            worker(f"host=127.0.0.1 port={listener.getsockname()[1]}", "vedb", timeout=2)


def test_external_transactions_and_c_functions(targets):
    # Check the documented rejection independently from upstream scripts
    # that depend on PostgreSQL's native backend or two-phase state.
    subprocess.run([sys.executable, __file__, targets[1], "boundaries"], timeout=30, check=True)


def boundaries(target):
    from sessions import run, session
    from psycopg import pq

    with session(target) as db:
        assert run(db, "CREATE TABLE ordinary (v integer)") == b"CREATE TABLE"
        assert run(db, "BEGIN") == b"BEGIN"
        assert run(db, "INSERT INTO ordinary VALUES (1)") == b"INSERT 0 1"
        assert run(db, "PREPARE TRANSACTION 'external'") == b"0A000"
        assert run(db, "ROLLBACK") == b"ROLLBACK"
        for command in ["COMMIT", "ROLLBACK"]:
            assert run(db, f"{command} PREPARED 'external'") == b"0A000"
        assert run(db, "SELECT v FROM ordinary") == b"SELECT 0"
        assert db.prepare(b"ordinary_read", b"SELECT $1", [23]).status == pq.ExecStatus.COMMAND_OK
        assert db.exec_prepared(b"ordinary_read", [b"42"]).get_value(0, 0) == b"42"
        query = "SELECT proname FROM pg_proc WHERE proname='external_fixture'"
        assert run(db, query) == b"SELECT 0"
        ddl = "CREATE FUNCTION external_fixture() RETURNS integer AS 'fixture' LANGUAGE C"
        assert run(db, ddl) == b"0A000"
        assert run(db, query) == b"SELECT 0"


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("extension verification requires assertions")
    if sys.argv[2] == "boundaries":
        boundaries(sys.argv[1])
    else:
        probe(*sys.argv[1:])
