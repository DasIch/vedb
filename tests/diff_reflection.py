"""Pinned SQLAlchemy PostgreSQL reflection suite and supported Inspector contract."""
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tarfile
import tempfile
from urllib.request import urlopen

import psycopg
import pytest
import sqlalchemy as sa

from servers import servers
from reflection.report import replay


REPORT = Path("target/reflection").resolve()
PLUGIN = Path(__file__).with_name("reflection").resolve()
ARCHIVE = "sqlalchemy-2.0.59.tar.gz"
DIGEST = "9dd42e979a9ca2a71cf827b9bda61a8322ab4e3be28ec68a6166a9c839064784"
MODULE = "test/dialect/postgresql/test_reflection.py"
OID = "test_get_table_oid"


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch):
    # Explicit socket addresses must never be overridden by a libpq service
    # or inherited TCP address. Bound setup and Inspector work as well.
    for key in list(os.environ):
        if key.startswith(("PG", "VEDB_", "PYTEST_")):
            monkeypatch.delenv(key)

    def timeout(*_):
        raise TimeoutError("SQLAlchemy reflection deadline exceeded")

    previous = signal.signal(signal.SIGALRM, timeout)
    signal.alarm(300)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


def source(tmp):
    archive = REPORT / ARCHIVE
    if not archive.exists():
        with urlopen(f"https://files.pythonhosted.org/packages/source/s/sqlalchemy/{ARCHIVE}",
                     timeout=30) as response:
            data = response.read(16 * 1024 * 1024)
        assert sha256(data).hexdigest() == DIGEST
        archive.write_bytes(data)
    assert sha256(archive.read_bytes()).hexdigest() == DIGEST
    with tarfile.open(archive) as release:
        release.extractall(tmp, filter="data")
    return Path(tmp) / "sqlalchemy-2.0.59"


def url(target):
    return sa.URL.create("postgresql+psycopg", "postgres", database="postgres",
                         query=psycopg.conninfo.conninfo_to_dict(target))


def setup(target, db, phase):
    with psycopg.connect(target, user="postgres", dbname="postgres", autocommit=True) as conn:
        if db == "pg":
            assert conn.info.server_version == 180007
        for schema in ("test_schema", "test_schema_2"):
            conn.execute(f"create schema {schema}")
        provision = {}
        for extension in ("btree_gist", "citext", "hstore"):
            sql = f"create extension if not exists {extension}"
            try:
                conn.execute(sql)
                provision[extension] = "installed"
            except psycopg.Error as error:
                provision[extension] = dict(state=error.sqlstate, sql=sql, reason=str(error))
        (REPORT / f"{db}-{phase}-setup.json").write_text(json.dumps(provision, indent=2))
        return provision["btree_gist"] == "installed"


def suite(root, target, db, required):
    label = db + ("-required" if required else "-full")
    report = REPORT / f"{label}.json"
    report.unlink(missing_ok=True)
    env = dict(os.environ, PYTHONPATH=str(PLUGIN), REFLECTION_DB=db,
               REFLECTION_DSN=target,
               REFLECTION_REPORT=str(report))
    cmd = [sys.executable, "-m", "pytest", "--dburi", str(url(target)), MODULE,
           "-p", "report", "--tb=short"]
    if required:
        cmd.extend(["-k", OID])
    with (REPORT / f"{label}.log").open("w") as log:
        proc = subprocess.run(cmd, cwd=root, env=env, stdout=log,
                              stderr=subprocess.STDOUT, timeout=120)
    assert proc.returncode in (0, 1) and report.exists(), f"provisioning failed: {log.name}"
    return json.loads(report.read_text()), proc.returncode


def check(cases, code, db, required, gist):
    assert len(cases) == (1 if required else 140)
    expected = f"{MODULE}::ReflectionTest_postgresql+psycopg_18_{7 if db == 'pg' else 0}::"
    assert cases[expected + OID]["status"] == "passed"
    allowed = set() if gist or db == "vedb" else {expected + name for name in (
        "test_reflection_with_exclude_constraint", "test_reflect_temporal_foreign_key")}
    skipped = {node for node, case in cases.items() if case["status"] == "skipped"}
    assert skipped <= allowed
    failed = {node for node, case in cases.items() if case["status"] == "failed"}
    assert code == int(bool(failed))
    for node in failed:
        case = cases[node]
        assert case["category"] != "provisioning", case
        if case["category"] != "wrong result":
            error = case["first_error"]
            assert error["state"] and error["replay"], case
    assert not failed, f"{len(failed)} failures on {db}, see {REPORT}"
    assert all(case["status"] in {"passed", "skipped"} for case in cases.values())


def test_upstream():
    assert (sa.__version__, psycopg.__version__) == ("2.0.59", "3.3.11")
    REPORT.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        root = source(tmp)
        outcomes = []
        for required in (True, False):
            with servers() as targets:
                for db, target in zip(("pg", "vedb"), targets):
                    gist = setup(target, db, "required" if required else "full")
                    outcomes.append((*suite(root, target, db, required), db, required, gist))
        for args in outcomes:
            check(*args)
        reference, candidate = outcomes[-2][0], outcomes[-1][0]
        assert {node.replace("psycopg_18_7", "psycopg_18_0") for node in reference} == set(candidate)


def inspect_fixture(target, db):
    engine = sa.create_engine(url(target), isolation_level="AUTOCOMMIT")
    trace = []
    observed = {}

    @sa.event.listens_for(engine, "after_cursor_execute")
    def record(conn, cursor, statement, params, ctx, many):
        trace.append(dict(sql=cursor._query.query.decode(), types=cursor._query.types))

    @sa.event.listens_for(engine, "handle_error")
    def capture(ctx):
        if ctx.execution_context and isinstance(ctx.original_exception, psycopg.Error):
            trace.append(replay(target, ctx.execution_context.cursor, ctx.original_exception))

    try:
        with engine.connect() as conn:
            inspector = sa.inspect(conn)
            observed["fresh"] = inspector.get_schema_names()
            for schema in ("test_schema", "test_schema_2"):
                conn.exec_driver_sql(f"create schema {schema}")
            inspector.clear_cache()
            observed["schemas"] = inspector.get_schema_names()
            for ddl in ("create table sample(label text, n smallint unique)",
                        "create table keyed(id integer primary key)",
                        "create table autoid(id integer generated always as identity)"):
                conn.exec_driver_sql(ddl)
            observed["names"] = sorted(inspector.get_table_names())
            observed["exists"] = [inspector.has_table(t) for t in ("sample", "absent")]
            observed["columns"] = inspector.get_columns("sample")
            observed["primary"] = inspector.get_pk_constraint("keyed")
            observed["indexes"] = inspector.get_indexes("sample")
            observed["unique"] = inspector.get_unique_constraints("sample")
            observed["identity"] = inspector.get_columns("autoid")
    finally:
        engine.dispose()
        (REPORT / f"{db}-inspector.json").write_text(json.dumps(
            dict(observed=observed, trace=trace), default=str, indent=2))
    sql = " ".join(entry["sql"] for entry in trace)
    for token in ("pg_am", "pg_opclass", "unnest", "generate_subscripts",
                  "pg_get_serial_sequence", "json_build_object"):
        assert token in sql
    return json.loads(json.dumps(observed, default=str))


def test_inspector(targets):
    REPORT.mkdir(parents=True, exist_ok=True)
    reference = inspect_fixture(targets[0], "pg")
    assert reference["fresh"] == ["information_schema", "public"]
    assert reference["schemas"] == reference["fresh"] + ["test_schema", "test_schema_2"]
    assert reference["exists"] == [True, False]
    assert [c["name"] for c in reference["columns"]] == ["label", "n"]
    assert all("identity" not in c for c in reference["columns"])
    assert reference["primary"]["constrained_columns"] == ["id"]
    assert reference["identity"][0]["identity"]["always"]
    index, = reference["indexes"]
    constraint, = reference["unique"]
    assert index["name"] == index["duplicates_constraint"] == constraint["name"] == "sample_n_key"
    assert index["column_names"] == constraint["column_names"] == ["n"]
    assert inspect_fixture(targets[1], "vedb") == reference


@pytest.mark.parametrize("fault", ["initialization", "empty", "skip", "regression"])
def test_gate_rejects(fault):
    node = f"{MODULE}::ReflectionTest_postgresql+psycopg_18_0::{OID}"
    cases = {node: {"status": "passed"}}
    if fault == "empty":
        cases.clear()
    elif fault == "skip":
        cases[node]["status"] = "skipped"
    elif fault == "regression":
        cases[node]["status"] = "failed"
    with pytest.raises(AssertionError):
        check(cases, int(fault in ("initialization", "regression")), "vedb", True, False)


def test_nonrequired_skip_fails_full_gate():
    cases = {str(i): {"status": "passed"} for i in range(139)}
    cases[f"{MODULE}::ReflectionTest_postgresql+psycopg_18_0::{OID}"] = {"status": "passed"}
    check(cases, 0, "vedb", False, False)
    cases["3"]["status"] = "skipped"
    with pytest.raises(AssertionError):
        check(cases, 0, "vedb", False, False)
