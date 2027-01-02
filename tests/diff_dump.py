"""PostgreSQL controls for the logical migration release checks."""
import random

import pytest
from psycopg import pq

from comparison import observe
from diff_auth import authenticated_servers, endpoints, isolated_environment, login, query
from logical_dump import OWNER, execute, isolate, round_trip, tool, transfer
from servers import servers
from ssi_watchdog import supervised
from sessions import session


@pytest.mark.parametrize("archive", [False, True], ids=["plain", "custom"])
@pytest.mark.parametrize("contents", ["schema", "data", "full"])
def test_postgres_round_trip(tmp_path, request, monkeypatch, archive, contents):
    if supervised(request):
        return
    isolate(monkeypatch)
    round_trip(tmp_path, "postgres", archive, contents)


@pytest.mark.parametrize("archive", [False, True], ids=["plain", "custom"])
def test_minimal_schema_restore(tmp_path, request, monkeypatch, archive):
    """Use the release transfer path without requiring COPY support."""
    if supervised(request):
        return
    isolate(monkeypatch)
    with authenticated_servers() as (pg, vedb):
        with login(pg, **OWNER) as source:
            execute(source, "CREATE TABLE sample (id int)")
            expected = observe(execute(source, "SELECT id FROM sample"))
            execute(source, "INSERT INTO sample VALUES (42)")
        transfer(tmp_path, pg, vedb, archive, "schema")
        with login(vedb, **OWNER) as restored:
            assert observe(execute(restored, "SELECT id FROM sample")) == expected
        for endpoint in (pg, vedb):
            with login(endpoint) as reader:
                assert observe(query(reader, b"SELECT id FROM sample"))[2] == b"42501"


def test_psql_restore_input(tmp_path, request, monkeypatch):
    """Check stock psql file loading independently of dump startup and role DDL."""
    if supervised(request):
        return
    isolate(monkeypatch)
    path = tmp_path / "input.sql"
    path.write_text(r"""
        CREATE SCHEMA inventory;
        CREATE TABLE inventory.item (id bigint, payload bytea);
        INSERT INTO inventory.item VALUES (1,'\x00ff27');
        INSERT INTO inventory.item VALUES (2,NULL);
        INSERT INTO inventory.item VALUES (2,NULL);
        INSERT INTO inventory.item VALUES (3,'\x');
    """)

    def restore(target):
        tool("psql", target, "-X", "-v", "ON_ERROR_STOP=1", "--file", path)
        with login(target, **OWNER) as conn:
            return observe(execute(conn, "SELECT * FROM inventory.item ORDER BY id"))

    with authenticated_servers() as (pg, vedb):
        expected = restore(pg)
        assert expected[-1] == [[b"1", b"\\x00ff27"], [b"2", None],
                                [b"2", None], [b"3", b"\\x"]]
        assert restore(vedb) == expected


@pytest.mark.parametrize("extended", [False, True])
def test_dump_session_settings(request, monkeypatch, extended):
    """Compare dump startup, path visibility, and rollback through stock libpq."""
    if supervised(request):
        return
    isolate(monkeypatch)
    clear = "SELECT pg_catalog.set_config('search_path', '', false)"

    def replay(conn, sql):
        result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
        return observe(result)

    with servers() as (pg, vedb), session(pg) as ref, session(vedb) as db:
        for sql in [
            "SET DateStyle = ISO", "SET IntervalStyle = postgres",
            "SET extra_float_digits TO 3", "SET synchronize_seqscans TO off",
            "SHOW DateStyle", "SHOW IntervalStyle", "SHOW extra_float_digits",
            "SHOW synchronize_seqscans", "BEGIN", "SET row_security = off",
            "SAVEPOINT s", "RESET row_security", "SHOW row_security", "ROLLBACK TO s",
            "SHOW row_security", "COMMIT", "SHOW row_security",
            "SET check_function_bodies = false", "SET xmloption = content",
            "SET client_min_messages = warning", "SET default_tablespace = ''",
            "SET default_table_access_method = heap", "SHOW check_function_bodies",
            "SHOW xmloption", "SHOW client_min_messages", "SHOW default_tablespace",
            "SHOW default_table_access_method",
            "SET statement_timeout = 0", "SET lock_timeout = 0",
            "SET idle_in_transaction_session_timeout = 0", "SET transaction_timeout = 0",
            "SET client_encoding = 'UTF8'", "SET standard_conforming_strings = on",
            "SHOW statement_timeout", "SHOW idle_in_transaction_session_timeout",
            "SHOW transaction_timeout", "SHOW client_encoding", "SHOW standard_conforming_strings",
            "CREATE TABLE sample(id int)", "INSERT INTO sample VALUES (42)",
            "BEGIN", "SAVEPOINT s", clear, "SELECT current_schema()",
            "SELECT id FROM public.sample", "ROLLBACK TO s", "SELECT id FROM sample",
            "COMMIT", "SET search_path = ''", "SELECT current_schema()",
            "SELECT id FROM sample", "RESET search_path", "SELECT id FROM sample",
            clear, "CREATE TABLE other(id int)", "SELECT id FROM public.sample",
            "SELECT pg_catalog.set_config('search_path','public',false)", "SELECT id FROM sample",
        ]:
            expected = replay(ref, sql)
            assert replay(db, sql) == expected, sql


def generated_parameters(seed):
    rng = random.Random(seed)
    values = [
        ("client_encoding", "UTF8"), ("row_security", "off"),
        ("extra_float_digits", "3"), ("statement_timeout", "0"),
        ("client_min_messages", "warning"), ("check_function_bodies", "false"),
        ("standard_conforming_strings", "on"), ("default_table_access_method", "heap"),
    ]
    rng.shuffle(values)
    for i, (name, value) in enumerate(values):
        key = f'"{name}"' if i % 2 else name.upper()
        sign = rng.choice(["TO", "="])
        prefix = rng.choice(["/* π */", "/* 名 */", "/* é /* ; */ */"])
        start = f"SET SESSION {prefix} {key} {sign} "
        quote = ["'", "$tag$", "$$", "$π$"][i % 4]
        yield start + quote + value + quote, None
        yield f"SHOW {key}", None
        yield start + "DEFAULT", None
        yield f"SHOW {key}", None
        for bad in [quote + value, "1x", ")", ";", value + " trailing"]:
            yield start + bad, b"42601"
        path = rng.choice(["", "public", f"missing{i}"])
        call = f"SELECT {prefix} pg_catalog.set_config('search_path', {quote}{path}{quote}, "
        yield call + "false)", None
        yield "SELECT current_schema()", None
        for bad in ["false", ")", ""]:
            yield call + bad, b"42601"


def test_generated_dump_parameters(request, monkeypatch, extended):
    if supervised(request):
        return
    isolate(monkeypatch)

    def replay(conn, sql):
        result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
        return observe(result), result.error_field(pq.DiagnosticField.STATEMENT_POSITION)

    seed = 336
    with servers() as (pg, vedb), session(pg) as ref, session(vedb) as db:
        for sql, state in generated_parameters(seed):
            expected = replay(ref, sql)
            assert expected[0][2] == state, (seed, sql, expected)
            if state:
                assert expected[1] is not None, (seed, sql)
            assert replay(db, sql) == expected, (seed, sql)


@pytest.mark.parametrize("archive", [False, True], ids=["plain", "custom"])
def test_authenticated_restore(tmp_path, endpoints, archive):
    """Restore PostgreSQL table ownership, ACLs and rows with provisioned logins."""
    pg, vedb = endpoints
    table = "public.custom_item" if archive else "public.plain_item"
    owned = table + "_owned"
    with login(pg, **OWNER) as conn:
        checked(conn, f"CREATE TABLE {table} (id bigint, payload bytea)")
        checked(conn, rf"INSERT INTO {table} VALUES (1,'\x00ff27'),(2,NULL),(2,NULL),(3,'\x')")
        checked(conn, f"GRANT SELECT ON TABLE {table} TO reader")
        checked(conn, f"CREATE TABLE {owned} (id bigint)")
        checked(conn, f"ALTER TABLE {owned} OWNER TO reader")

    path = tmp_path / "dump"
    tool("pg_dump", pg, "--table", table, "--table", owned, "--inserts", "--file", path,
         "--format", "custom" if archive else "plain")
    if archive:
        tool("pg_restore", vedb, "--exit-on-error", path)
    else:
        tool("psql", vedb, "-X", "-v", "ON_ERROR_STOP=1", "--file", path)

    def verify(endpoint):
        with login(endpoint) as reader:
            rows = observe(checked(reader, f"SELECT * FROM {table} ORDER BY id"))
            for sql in [f"INSERT INTO {table} VALUES (4,NULL)", f"DROP TABLE {table}"]:
                assert observe(query(reader, sql.encode()))[2] == b"42501"
            checked(reader, f"DROP TABLE {owned}")
            return rows

    expected = verify(pg)
    assert expected[-1] == [[b"1", b"\\x00ff27"], [b"2", None],
                            [b"2", None], [b"3", b"\\x"]]
    assert verify(vedb) == expected


def checked(conn, sql):
    result = query(conn, sql.encode())
    assert result.status in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK), (
        sql, result.error_message)
    return result


def test_qualified_grants(endpoints):
    seed = 336
    rng = random.Random(seed)
    pg, vedb = endpoints
    with login(pg, **OWNER) as ref, login(vedb, **OWNER) as db, \
            login(pg) as pg_reader, login(vedb) as reader:
        for conn in (ref, db):
            checked(conn, "CREATE SCHEMA shadow")
            checked(conn, "SET search_path = shadow")
        for i in range(3):
            name = f"item{rng.randrange(100000)}"
            for conn in (ref, db):
                for schema in ("public", "shadow"):
                    checked(conn, f"CREATE TABLE {schema}.{name} (id int)")
                    checked(conn, f"INSERT INTO {schema}.{name} VALUES ({i})")
            for verb, prep, state in [("GRANT SELECT ON TABLE", "TO", None),
                                      ("REVOKE SELECT ON", "FROM", b"42501"),
                                      ("ALTER TABLE", "OWNER TO", None)]:
                dot = rng.choice([" /* π . */ . ", ". /* 名 */ ", "."])
                target = f"Public{dot}{name.upper()}"
                sql = f'{verb} {target} {prep} "reader"'
                malformed = f"{verb} {target} /*"
                for conn in (ref, db):
                    error = query(conn, malformed.encode())
                    assert observe(error)[2] == b"42601", (seed, malformed, error.error_message)
                    assert int(error.error_field(pq.DiagnosticField.STATEMENT_POSITION)) == len(malformed) - 1
                assert observe(checked(ref, sql)) == observe(checked(db, sql)), (seed, sql)
                scan = f"SELECT * FROM public.{name}".encode()
                expected = observe(query(pg_reader, scan))
                assert expected[2] == state, (seed, sql)
                assert observe(query(reader, scan)) == expected, (seed, sql)
