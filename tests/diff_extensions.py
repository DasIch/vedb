"""ADR 003 covers the complete distribution, including optional builds."""
import json
from pathlib import Path
import re

import psycopg
from psycopg import sql
import pytest

from diff_pg_regress import REPORT, extract_release

INVENTORY = Path(__file__).with_name("catalog") / "extensions.tsv"
VERSIONS = {name: version for name, version, path in
            (line.split("\t") for line in INVENTORY.read_text().splitlines())}


def test_shipped_inventory(tmp_path):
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


@pytest.mark.parametrize("db", ["pg", "vedb"])
def test_installation(shared_targets, db):
    results = {}
    with psycopg.connect(shared_targets[db == "vedb"], user="postgres", dbname="postgres",
                         autocommit=True) as conn:
        if db == "pg":
            assert conn.info.server_version == 180007
        for name, version in VERSIONS.items():
            try:
                lifecycle(conn, name, version)
            except (AssertionError, psycopg.Error) as exc:
                results[name] = dict(error=str(exc), state=getattr(exc, "sqlstate", None))
            else:
                results[name] = "passed"
    REPORT.mkdir(parents=True, exist_ok=True)
    (REPORT / f"{db}-extensions.json").write_text(json.dumps(results, indent=2))
    failures = [name for name, result in results.items() if result != "passed"]
    assert not failures, failures
