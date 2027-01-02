"""SQLAlchemy bootstrap is its own compatibility boundary, before reflection."""
import faulthandler
import random
import subprocess
import sys
import re

import psycopg
from psycopg import pq
import pytest
import sqlalchemy

from comparison import observe
from sessions import run, session


def bootstrap(target):
    # Capture the commands psycopg issues around Cursor.execute as well as
    # dialect SQL. In particular TypeInfo.fetch uses a nested transaction.
    transcript = []
    command = psycopg.Connection._exec_command
    execute = psycopg.Cursor.execute

    def trace_command(conn, sql, *args, **kwargs):
        result = yield from command(conn, sql, *args, **kwargs)
        if isinstance(sql, psycopg.sql.Composable):
            sql = sql.as_bytes(conn)
        transcript.append((sql.encode() if isinstance(sql, str) else sql, []))
        return result

    def trace_query(cursor, *args, **kwargs):
        result = execute(cursor, *args, **kwargs)
        query = cursor._query
        transcript.append((query.query, list(query.params or [])))
        return result

    engine = sqlalchemy.create_engine(
        "postgresql+psycopg://postgres@/postgres",
        connect_args=psycopg.conninfo.conninfo_to_dict(target),
    )
    try:
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(psycopg.Connection, "_exec_command", trace_command)
            patch.setattr(psycopg.Cursor, "execute", trace_query)
            first = engine.connect()
        with first:
            assert first.dialect.server_version_info[0] == 18
            assert first.dialect.default_schema_name == "public"
            assert first.default_isolation_level == "READ COMMITTED"
            raw = first.connection.driver_connection
            assert raw.info.transaction_status == pq.TransactionStatus.IDLE
            assert first.exec_driver_sql("SELECT 1").scalar_one() == 1
            first.exec_driver_sql("SET search_path = missing")
        with engine.connect() as second:
            assert second.connection.driver_connection is raw
            assert raw.info.transaction_status == pq.TransactionStatus.IDLE
            assert second.exec_driver_sql("SELECT current_schema()").scalar_one() == "public"
        engine.dispose()
        assert raw.closed
        with engine.connect() as third:
            assert third.connection.driver_connection is not raw
            assert third.exec_driver_sql("SELECT 1").scalar_one() == 1
    finally:
        engine.dispose()
    return transcript


def replay(conn, statement, params, extended):
    if extended:
        result = conn.exec_params(statement, params)
    else:
        if params:
            assert params == [b"hstore"]
            statement = statement.replace(b"$1", b"'hstore'")
        result = conn.exec_(statement)
    status, tag, error, fields, rows = observe(result)
    for i, field in enumerate(fields):
        if field[0] == b"version":
            assert re.match(rb"PostgreSQL 18\.\d+ ", rows[0][i])
            rows[0][i] = b"PostgreSQL 18"
    if error == b"42601":
        assert int(result.error_field(pq.DiagnosticField.STATEMENT_POSITION)) == len(statement) + 1
    return status, tag, error, fields, rows, conn.transaction_status


def engine_initialization(targets, extended):
    pg, vedb = (bootstrap(target) for target in targets)
    assert pg == vedb
    assert [b" ".join(sql.split()) for sql, _ in pg] == [
        b"BEGIN", b"select pg_catalog.version()", b"select current_schema()",
        b"show transaction isolation level", b"show standard_conforming_strings",
        b'SAVEPOINT "_pg3_1"',
        b"SELECT typname AS name, oid, typarray AS array_oid, oid::regtype::text AS regtype, "
        b"typdelim AS delimiter FROM pg_type t WHERE t.oid = to_regtype($1) ORDER BY t.oid",
        b'RELEASE "_pg3_1"', b"ROLLBACK",
    ]
    assert pg[6][1] == [b"hstore"]
    with session(targets[0]) as ref, session(targets[1]) as db:
        for sql, params in pg:
            expected = replay(ref, sql, params, extended)
            assert expected[2] is None
            assert replay(db, sql, params, extended) == expected, (sql, extended)


def schema_and_shadowing(targets, extended):
    with session(targets[0]) as ref, session(targets[1]) as db:
        # A same-named relation and its row type must not hide a function.
        for sql in [
            b"CREATE SCHEMA postgres", b"SELECT current_schema()",
            b"SET search_path = public", b"SELECT current_schema()",
            b"SET search_path = DEFAULT", b"SELECT current_schema()",
            b"CREATE SCHEMA app", b"CREATE TABLE app.version(i int)",
            b"SET search_path = missing, app, pg_catalog",
            b"SELECT pg_catalog.version(), current_database(), current_schema",
            b"SELECT version(), pg_catalog.current_schema()",
            b"SELECT app.version()", b"SELECT missing.version()",
            b"SELECT typname FROM pg_type WHERE oid = to_regtype('version')",
            b"SET search_path = missing", b"SELECT current_schema()",
            b"SET search_path = pg_catalog, public", b"SELECT current_schema()",
            b"RESET search_path", b"SELECT current_schema()",
            b"BEGIN", b'SAVEPOINT "_a""B"', b"SET search_path = app",
            b"SELECT current_schema()", b"SELECT missing.version()",
            b'ROLLBACK TO "_a""B"', b"SELECT current_schema()",
            b'RELEASE "_a""B"', b"ROLLBACK",
        ]:
            expected = replay(ref, sql, [], extended)
            assert replay(db, sql, [], extended) == expected, sql


def isolation_reports_snapshot_semantics(targets, extended):
    for target in targets:
        with session(target) as reader, session(target) as writer:
            def read(sql):
                return run(reader, sql, extended)

            def visible():
                status, _, error, _, rows, _ = replay(reader, b"SELECT i FROM visible", [], extended)
                assert status == pq.ExecStatus.TUPLES_OK and error is None
                return rows

            assert read("CREATE TABLE visible(i int)") == b"CREATE TABLE"
            for i, level in enumerate(("read committed", "read uncommitted", "repeatable read")):
                assert read("BEGIN ISOLATION LEVEL " + level) == b"BEGIN"
                assert read("SHOW TRANSACTION ISOLATION LEVEL") == level.encode()
                assert visible() == [[b"1"]] * i
                assert run(writer, "BEGIN", extended) == b"BEGIN"
                assert run(writer, "INSERT INTO visible VALUES (1)", extended) == b"INSERT 0 1"
                assert visible() == [[b"1"]] * i
                assert run(writer, "COMMIT", extended) == b"COMMIT"
                assert visible() == [[b"1"]] * (i if level == "repeatable read" else i + 1)
                assert read("ROLLBACK") == b"ROLLBACK"
                assert read("SHOW transaction_isolation") == b"read committed"
            # SHOW is a utility command. A session SELECT, even without
            # FROM, fixes the snapshot before the first table access.
            for i, select_schema in enumerate((True, False), start=3):
                assert read("BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
                assert read("SHOW TRANSACTION ISOLATION LEVEL") == b"repeatable read"
                if select_schema:
                    assert read("SELECT current_schema()") == b"public"
                assert run(writer, "INSERT INTO visible VALUES (1)", extended) == b"INSERT 0 1"
                assert visible() == [[b"1"]] * (i if select_schema else i + 1)
                assert read("ROLLBACK") == b"ROLLBACK"


def generated_session_projections(targets, extended):
    rng = random.Random(285)
    with session(targets[0]) as ref, session(targets[1]) as db:
        for _ in range(32):
            names = rng.choices(["version", "current_schema", "current_database"], k=rng.randint(1, 6))
            projection = ", ".join(rng.choice(["", "pg_catalog."]) + name + "()" for name in names)
            sql = ("SELECT " + projection).encode()
            for statement in [sql, sql[:-1]]:
                expected = replay(ref, statement, [], extended)
                assert expected[2] == (None if statement == sql else b"42601")
                assert replay(db, statement, [], extended) == expected, statement


def default_path_locks_public_relation(targets, extended):
    for target in targets:
        with session(target) as reader, session(target) as ddl:
            assert run(reader, "CREATE TABLE public.locked(i int)", extended) == b"CREATE TABLE"
            assert run(reader, "BEGIN", extended) == b"BEGIN"
            assert run(reader, "SELECT i FROM locked", extended) == b"SELECT 0"
            assert run(ddl, "SET lock_timeout = '50ms'", extended) == b"SET"
            assert run(ddl, "ALTER TABLE public.locked ADD j int DEFAULT 7", extended) == b"55P03"
            assert run(reader, "ROLLBACK", extended) == b"ROLLBACK"


def commit_policy(targets, extended):
    with session(targets[0]) as ref, session(targets[1]) as db:
        for sql in (b"SHOW synchronous_commit", b"SET synchronous_commit = on",
                    b"BEGIN", b"SET LOCAL synchronous_commit TO 'ON'",
                    b"SHOW synchronous_commit", b"ROLLBACK",
                    b"SET SESSION synchronous_commit = DEFAULT",
                    b"RESET synchronous_commit", b"SHOW synchronous_commit"):
            expected = replay(ref, sql, [], extended)
            assert expected[2] is None
            assert replay(db, sql, [], extended) == expected
        assert replay(db, b"SET synchronous_commit = off", [], extended)[2] == b"0A000"
        assert replay(db, b"SHOW synchronous_commit", [], extended) == expected


SCENARIOS = {case.__name__: case for case in (
    commit_policy,
    engine_initialization, schema_and_shadowing, isolation_reports_snapshot_semantics,
    generated_session_projections, default_path_locks_public_relation,
)}


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_startup(targets, extended, scenario):
    # A libpq call can block inside C. Keep both disposable servers in the
    # parent fixture so even killing the client leaves teardown intact.
    protocol = "extended" if extended else "simple"
    subprocess.run([sys.executable, __file__, scenario, protocol, *targets], timeout=60, check=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("The startup comparison requires Python assertions")
    faulthandler.dump_traceback_later(55)
    SCENARIOS[sys.argv[1]](sys.argv[3:], sys.argv[2] == "extended")
