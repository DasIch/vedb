"""SQLAlchemy bootstrap is its own compatibility boundary, before reflection."""
import re

import psycopg
from psycopg import pq
import sqlalchemy

from comparison import observe
from sessions import run, session


def bootstrap(target, monkeypatch):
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
        with monkeypatch.context() as patch:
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
    return status, tag, error, fields, rows, conn.transaction_status


def test_engine_initialization(targets, monkeypatch):
    pg, vedb = (bootstrap(target, monkeypatch) for target in targets)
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
    for extended in (False, True):
        with session(targets[0]) as ref, session(targets[1]) as db:
            for sql, params in pg:
                expected = replay(ref, sql, params, extended)
                assert expected[2] is None
                assert replay(db, sql, params, extended) == expected, (sql, extended)


def test_schema_and_shadowing(targets, extended):
    with session(targets[0]) as ref, session(targets[1]) as db:
        # A same-named relation and its row type must not hide a function.
        for sql in [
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


def test_isolation_reports_snapshot_semantics(targets, extended):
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
