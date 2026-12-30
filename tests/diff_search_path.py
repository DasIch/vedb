"""Small PG18 oracle for relation shadowing, casts and overload ambiguity."""
from discovery import DRIVER
from sessions import session
from psycopg import pq


def observe(conn, sql):
    result = conn.exec_(sql.encode())
    code = result.error_field(pq.DiagnosticField.SQLSTATE)
    if code:
        return code, result.error_field(pq.DiagnosticField.STATEMENT_POSITION)
    return (tuple(result.ftype(i) for i in range(result.nfields)),
            [tuple(result.get_value(r, i) for i in range(result.nfields))
             for r in range(result.ntuples)])


def quoted_overloads(conn, value):
    for prefix in ("", "pg_catalog.", '"pg_catalog".'):
        for ty, oid in (("int2", 21), ("int4", 23), ("int8", 20), ("numeric", 1700)):
            sql = (f'select {prefix}"abs"(v::{prefix}"{ty}"), '
                   f'cast({prefix}"abs"(cast(v as {prefix}"{ty}")) as "int8") from t')
            result = conn.exec_(sql.encode())
            assert (result.nfields, result.ntuples) == (2, 1), (sql, result.error_message)
            for col, expected in enumerate((oid, 20)):
                assert (result.fname(col), result.ftype(col), result.get_value(0, col)) == (
                    b"abs", expected, str(value).encode()), sql
        for expr, code in (('"generate_series"(null,null)', b"42725"),
                           ('"ABS"(1)', b"42883"), ('"abs"()', b"42883")):
            sql = f"select {prefix}{expr}"
            assert observe(conn, sql) == (code, b"8"), sql
        for ty in ("INT2", "integer"):
            sql = f'select 1::{prefix}"{ty}"'
            assert observe(conn, sql) == (b"42704", b"11"), sql
    assert observe(conn, 'select 1::"public"."int2"') == (b"42704", b"11")
    assert observe(conn, 'select "abs"(1)') == ((23,), [(b"1",)])
    assert observe(conn, 'select "round"(1.25, 1)') == ((1700,), [(b"1.3",)])


def run(target):
    with session(target) as conn:
        for i, schema in enumerate(("east", "west")):
            for stmt in (f"create schema {schema}", f"create table {schema}.t(v integer)",
                         f"insert into {schema}.t values ({i})"):
                assert observe(conn, stmt) == ((), []), (target, stmt)
        for i, path in enumerate(("east, west", "missing, west, east")):
            assert observe(conn, f"set search_path = {path}") == ((), [])
            assert observe(conn, "select v from t") == ((23,), [(str(i).encode(),)])
            quoted_overloads(conn, i)
            qualified_names(conn, "public", True)
            qualified_names(conn, "missing", False)
            assert observe(conn, 'select "PG_CATALOG".abs(1)') == (b"3F000", b"8")
            assert observe(conn, 'select 1::"PG_CATALOG".int2') == (b"3F000", b"11")
            assert observe(conn, "select 1::public.") == (b"42601", b"18")
            assert observe(conn, "select v from east.t") == ((23,), [(b"0",)])
            result = conn.exec_(b"select cast(pg_catalog.ABS(v::smallint) as bigint), "
                                b"round(v::numeric,1)::numeric::integer from t")
            assert (result.nfields, result.ntuples) == (2, 1), result.error_message
            for col, name, oid in ((0, b"abs", 20), (1, b"round", 23)):
                assert (result.fname(col), result.ftype(col), result.get_value(0, col)) == (
                    name, oid, str(i).encode())
            for ty, oid in (("int2", 21), ("int4", 23), ("int8", 20), ("numeric", 1700)):
                sql = (f"select abs(v::pg_catalog.{ty}), "
                       f"pg_catalog.abs(cast(v as PG_CATALOG . {ty})) from t")
                assert observe(conn, sql) == ((oid, oid), [(str(i).encode(),) * 2]), sql
            for ty, oid in (("text", 25), ("bytea", 17), ("bool", 16),
                            ("timestamp", 1114), ("timestamptz", 1184)):
                assert observe(conn, f"select null::pg_catalog.{ty}") == ((oid,), [(None,)])
            for alias in ("smallint", "int", "integer", "bigint", "decimal", "boolean", "missing"):
                sql = f"select abs(v::pg_catalog.{alias}) from t"
                assert observe(conn, sql) == (b"42704", b"15"), sql
            assert observe(conn, "select 1::pg_catalog.") == (b"42601", b"22")
            for prefix in ("", "pg_catalog."):
                for function in ("abs", "round", "generate_series"):
                    call = f"select {prefix}{function}"
                    assert observe(conn, call + "()") == (b"42883", b"8"), call
                    assert observe(conn, call + "(1,)") == (
                        b"42601", str(len(call) + 4).encode()), call
            assert observe(conn, "select abs(-1::integer), abs(-1::numeric)") == (
                (23, 1700), [(b"1", b"1")])
            assert observe(conn, "select abs(cast(-7 as smallint)), abs(-9::bigint)") == (
                (21, 20), [(b"7", b"9")])
            assert observe(conn, "select round(null, null)") == ((1700,), [(None,)])
            assert observe(conn, "select pg_catalog.abs(-2::smallint), "
                           "PG_CATALOG . ABS(-3::bigint), pg_catalog.round(1.25::numeric, 1)") == (
                (21, 20, 1700), [(b"2", b"3", b"1.3")])
            assert observe(conn, "select pg_catalog.generate_series(null, null)") == (b"42725", b"8")
            for args in ("1.25::numeric,1.5::numeric", "true,1", "1,2::bigint"):
                assert observe(conn, f"select pg_catalog.round({args})") == (b"42883", b"8")
            assert observe(conn, "select pg_catalog.round(1.25::numeric,1::smallint)") == (
                (1700,), [(b"1.3",)])
            assert observe(conn, "select pg_catalog.abs(true)") == (b"42883", b"8")
            assert observe(conn, "select generate_series(null, null)") == (b"42725", b"8")


def qualified_names(conn, schema, visible):
    # A qualified reference cannot fall back to the pg_catalog overload.
    for prefix in (schema.upper(), f'"{schema}"'):
        for call in ("abs(1)", '"round"(1.2,1)', "generate_series(null,null)"):
            sql = f"select 'π', {prefix} . {call}"
            assert observe(conn, sql) == (b"42883" if visible else b"3F000", b"13"), sql
        for sql, pos in ((f"select 1::{prefix}.int2", b"11"),
                         (f'select cast(1 as {prefix}."int4")', b"18")):
            assert observe(conn, sql) == (b"42704" if visible else b"3F000", pos), sql


def transactional(target):
    with session(target) as writer, session(target) as reader:
        for conn in (writer, reader):
            assert observe(conn, "set search_path = fresh, west") == ((), [])
        # A diagnostic aborts the writer transaction. Keep this probe
        # separate from both ordinary DDL outcomes below.
        for sql in ("begin", "create schema fresh"):
            assert observe(writer, sql) == ((), [])
        assert observe(writer, "select fresh.abs(1)") == (b"42883", b"8")
        assert observe(writer, "rollback") == ((), [])
        for outcome in ("rollback", "commit"):
            for sql in ("begin", "create schema fresh", "create table t(v int)",
                        "insert into t values(42)"):
                assert observe(writer, sql) == ((), []), sql
            assert observe(writer, "select v from t") == ((23,), [(b"42",)])
            assert observe(reader, "select v from t") == ((23,), [(b"1",)])
            qualified_names(reader, "fresh", False)
            assert observe(writer, outcome) == ((), [])
            qualified_names(reader, "fresh", outcome == "commit")
            expected = b"42" if outcome == "commit" else b"1"
            assert observe(reader, "select v from t") == ((23,), [(expected,)])
        for sql in ("begin", "set search_path to east"):
            assert observe(reader, sql) == ((), [])
        assert observe(reader, "select v from t") == ((23,), [(b"0",)])
        assert observe(reader, "rollback") == ((), [])
        assert observe(reader, "select v from t") == ((23,), [(b"42",)])


def discovery(target):
    with session(target) as conn:
        identities = {}
        for schema in ("east", "west", "east"):
            assert observe(conn, f"set search_path = {schema}") == ((), [])
            result = conn.exec_params(DRIVER.encode(), [b"t"])
            assert result.ntuples == 1, result.error_message
            oid = result.get_value(0, 1)
            assert oid and identities.setdefault(schema, oid) == oid
            assert result.get_value(0, 0) == b"t"
            assert result.get_value(0, 3) == b"t"
        shadowed = conn.exec_params(DRIVER.encode(), [b"west.t"])
        assert shadowed.ntuples == 1, shadowed.error_message
        assert shadowed.get_value(0, 1) == identities["west"]
        assert shadowed.get_value(0, 3) == b"west.t"
        assert identities["east"] != identities["west"]
        query = ("select table_schema,table_name from information_schema.tables "
                 "where table_name='t' order by table_schema")
        assert observe(conn, query)[1] == [(s, b"t") for s in (b"east", b"fresh", b"west")]


def test_search_path(targets):
    for target in targets:
        run(target)
        transactional(target)
        discovery(target)
