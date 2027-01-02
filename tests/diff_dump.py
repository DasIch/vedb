"""PostgreSQL controls for the logical migration release checks."""
import pytest

from comparison import observe
from logical_dump import execute, isolate, round_trip, tool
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
        with session(target) as conn:
            return observe(execute(conn, "SELECT * FROM inventory.item ORDER BY id"))

    with servers() as (pg, vedb):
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
