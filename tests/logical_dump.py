"""ADR 001 release checks. Run pytest tests/logical_dump.py for both directions."""
import os
import subprocess

import pytest
from psycopg import pq
from psycopg.conninfo import make_conninfo

from comparison import observe
from diff_auth import authenticated_servers, login
from ssi_watchdog import supervised


OWNER = dict(user="postgres", password="owner-pass")

SCHEMA = (
    "CREATE EXTENSION citext",
    "CREATE SCHEMA inventory AUTHORIZATION proprietor",
    "CREATE SCHEMA audit",
    "CREATE SEQUENCE inventory.ticket START 41 INCREMENT 3",
    """CREATE TABLE inventory.item (
        id bigint PRIMARY KEY DEFAULT nextval('inventory.ticket'),
        label text NOT NULL DEFAULT 'pending', payload bytea,
        CONSTRAINT nonempty CHECK (label <> ''))""",
    "ALTER TABLE inventory.item OWNER TO proprietor",
    "CREATE TABLE audit.event (item bigint REFERENCES inventory.item, note text)",
    "GRANT USAGE ON SCHEMA inventory TO viewer",
    "GRANT SELECT ON inventory.item TO viewer",
)
DATA = (
    r"""INSERT INTO inventory.item(payload) VALUES ('\x00ff27'), (NULL), ('\x')""",
    "INSERT INTO audit.event VALUES (41,NULL), (41,NULL), (44,'line' || chr(10) || 'two')",
)

# Resolve catalog identifiers on each server. Never compare allocated OIDs.
PROBES = (
    """SELECT nspname, pg_get_userbyid(nspowner),
              has_schema_privilege('viewer', oid, 'USAGE')
       FROM pg_namespace WHERE nspname IN ('inventory','audit') ORDER BY 1""",
    """SELECT n.nspname, c.relname, c.relkind, pg_get_userbyid(c.relowner),
              has_table_privilege('viewer', c.oid, 'SELECT'),
              has_table_privilege('viewer', c.oid, 'INSERT')
       FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
       WHERE n.nspname IN ('inventory','audit') AND c.relkind IN ('r','S')
       ORDER BY 1,2""",
    """SELECT table_schema, table_name, ordinal_position, column_name, data_type,
              column_default, is_nullable FROM information_schema.columns
       WHERE table_schema IN ('inventory','audit') ORDER BY 1,2,3""",
    """SELECT conrelid::regclass::text, conname, pg_get_constraintdef(oid)
       FROM pg_constraint WHERE connamespace IN ('inventory'::regnamespace,
                                                 'audit'::regnamespace)
       ORDER BY 1,2""",
    """SELECT extname, extversion, extnamespace::regnamespace::text,
              'A'::citext = 'a'::citext FROM pg_extension WHERE extname='citext'""",
    "SELECT * FROM inventory.item ORDER BY id",
    "SELECT * FROM audit.event ORDER BY item,note",
    "SELECT nextval('inventory.ticket')",
    "INSERT INTO inventory.item DEFAULT VALUES RETURNING *",
)
INVALID = (
    ("INSERT INTO inventory.item(id,label) VALUES (9,'')", b"23514"),
    ("INSERT INTO inventory.item(id,label) VALUES (9,NULL)", b"23502"),
    ("INSERT INTO audit.event VALUES (-1,NULL)", b"23503"),
    ("INSERT INTO inventory.item SELECT * FROM inventory.item", b"23505"),
)


def execute(conn, sql):
    result = conn.exec_(sql.encode())
    assert result.status in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK), (
        sql, result.error_field(pq.DiagnosticField.SQLSTATE), result.error_message)
    return result


def provision(target, statements):
    with login(target, **OWNER) as conn:
        for role in ("proprietor", "viewer"):
            execute(conn, f"CREATE ROLE {role}")
        for sql in statements:
            execute(conn, sql)


def inspect_database(target):
    with login(target, **OWNER) as conn:
        observations = {}
        for sql in PROBES:
            observations[sql] = observe(execute(conn, sql))
        for sql, state in INVALID:
            result = conn.exec_(sql.encode())
            assert result.status == pq.ExecStatus.FATAL_ERROR, sql
            assert result.error_field(pq.DiagnosticField.SQLSTATE) == state, (
                sql, result.error_field(pq.DiagnosticField.SQLSTATE), result.error_message)
        return observations


def tool(name, target, *args):
    options = dict(target, **OWNER)
    env = dict(os.environ, PGPASSWORD=options.pop("password"))
    subprocess.run([name, "--no-password", "--dbname", make_conninfo(**options), *args],
                   env=env, check=True, timeout=60)


def isolate(monkeypatch):
    # A libpq service or PGHOSTADDR could redirect a disposable restore.
    for key in list(os.environ):
        if key.startswith(("PG", "VEDB_")):
            monkeypatch.delenv(key)
    monkeypatch.setenv("PGCONNECT_TIMEOUT", "5")


def transfer(tmp_path, source, destination, archive, contents):
    path = tmp_path / "dump"
    options = [] if contents == "full" else [f"--{contents}-only"]
    tool("pg_dump", source, "--format", "custom" if archive else "plain",
         "--file", path, *options)
    if archive:
        tool("pg_restore", destination, "--exit-on-error", path)
    else:
        tool("psql", destination, "-X", "-v", "ON_ERROR_STOP=1", "--file", path)


def round_trip(tmp_path, direction, archive, contents):
    assert direction in ("postgres", "to-vedb", "from-vedb")
    for name in ("pg_dump", "pg_restore" if archive else "psql"):
        version = subprocess.check_output([name, "--version"], text=True, timeout=5)
        assert "(PostgreSQL) 18." in version, version

    with authenticated_servers() as (reference, vedb), authenticated_servers() as (fresh, _):
        source = vedb if direction == "from-vedb" else reference
        destination = vedb if direction == "to-vedb" else fresh
        provision(reference, SCHEMA + DATA)
        if source != reference:
            provision(source, SCHEMA + DATA)
        provision(destination, SCHEMA if contents == "data" else ())
        transfer(tmp_path, source, destination, archive, contents)
        if contents == "schema":
            with login(reference, **OWNER) as conn:
                execute(conn, "TRUNCATE inventory.item, audit.event")
                execute(conn, "ALTER SEQUENCE inventory.ticket RESTART")
        expected = inspect_database(reference)
        actual = inspect_database(destination)
        for sql in PROBES:
            assert actual[sql] == expected[sql], sql


@pytest.mark.parametrize("direction", ["to-vedb", "from-vedb"])
@pytest.mark.parametrize("archive", [False, True], ids=["plain", "custom"])
@pytest.mark.parametrize("contents", ["schema", "data", "full"])
def test_migration(tmp_path, request, monkeypatch, direction, archive, contents):
    if supervised(request):
        return
    isolate(monkeypatch)
    round_trip(tmp_path, direction, archive, contents)


@pytest.mark.parametrize("direction", ["to-vedb", "from-vedb"])
@pytest.mark.parametrize("archive", [False, True], ids=["plain", "custom"])
def test_minimal_dump(tmp_path, request, monkeypatch, direction, archive):
    """Expose tool failures even when the richer fixture cannot be provisioned."""
    if supervised(request):
        return
    isolate(monkeypatch)
    with authenticated_servers() as (pg, vedb):
        source, destination = (pg, vedb) if direction == "to-vedb" else (vedb, pg)
        with login(source, **OWNER) as conn:
            execute(conn, "CREATE TABLE sample (id int)")
            execute(conn, "INSERT INTO sample VALUES (42)")
            expected = observe(execute(conn, "SELECT id FROM sample"))
            assert expected[-1] == [[b"42"]]
        transfer(tmp_path, source, destination, archive, "full")
        with login(destination, **OWNER) as conn:
            result = execute(conn, "SELECT id FROM sample")
            assert observe(result) == expected
