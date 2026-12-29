"""Replay psycopg TypeInfo.fetch and pg_dump -t public.discovery against both servers."""
from diff_locks import run, session
from psycopg import pq
from visibility import servers


# Captured from PostgreSQL 18.7 statement logging. Only the relation name varies.
DRIVER = """SELECT typname AS name, oid, typarray AS array_oid,
    oid::regtype::text AS regtype, typdelim AS delimiter
FROM pg_type t WHERE t.oid = to_regtype($1) ORDER BY t.oid"""
DUMP = """SELECT c.oid
FROM pg_catalog.pg_class c
LEFT JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE c.relkind OPERATOR(pg_catalog.=) ANY (array['r', 'S', 'v', 'm', 'f', 'p'])
AND c.relname OPERATOR(pg_catalog.~) '^({})$' COLLATE pg_catalog.default
AND n.nspname OPERATOR(pg_catalog.~) '^(public)$' COLLATE pg_catalog.default"""


def schedule(target, driver):
    with session(target) as writer, session(target) as peer:
        assert run(writer, "CREATE TABLE discovery(v integer)") == b"CREATE TABLE"
        identities = {}
        if driver:
            qualified = peer.exec_params(DRIVER.encode(), [b"PUBLIC.Discovery"])
            assert qualified.ntuples == 1 and qualified.get_value(0, 0) == b"discovery"

        # Quoted OIDs use octal for leading zeros. Resolve each server's
        # own OID so this comparison also works after other allocations.
        oid = int(run(peer, "SELECT oid FROM pg_class WHERE relname='discovery'"))
        for literal in (f"0{oid:o}", hex(oid)):
            assert run(peer, f"SELECT relname FROM pg_class WHERE oid='{literal}'") == b"discovery"
        for condition, state in (
            ("oid='bogus'", b"22P02"),
            ("oid='016384'", b"22P02"),
            ("oid='4294967296'", b"22003"),
            ("oid ~ '^(bad)$'", b"42883"),
            ("oid=ANY(array['3'])", b"42883"),
        ):
            assert run(peer, f"SELECT relname FROM pg_class WHERE {condition}") == state
        assert run(peer, "SELECT column_name FROM information_schema.columns "
                         "WHERE table_name='discovery' AND ordinal_position='01'") == b"v"

        def check(conn, visible):
            for name in ("discovery", "renamed"):
                result = (conn.exec_params(DRIVER.encode(), [name.encode()]) if driver else
                          conn.exec_(DUMP.format(name).encode()))
                assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                yield [(result.fname(i), result.ftype(i)) for i in range(result.nfields)]
                assert result.ntuples == int(name == visible)
                if result.ntuples:
                    for i in range(result.nfields):
                        value = result.get_value(0, i)
                        if result.ftype(i) == 26:
                            assert value and int(value) > 0
                            assert identities.setdefault(i, value) == value
                        else:
                            yield value

        assert run(peer, "CREATE TABLE a(v integer)") == b"CREATE TABLE"
        query = "SELECT relname AS oid FROM pg_class c WHERE relnamespace=2200 ORDER BY "
        for key, names in (("oid", [b"a", b"discovery"]), ("c.oid", [b"discovery", b"a"])):
            result = peer.exec_((query + key).encode())
            assert [result.get_value(i, 0) for i in range(result.ntuples)] == names
        yield from check(peer, "discovery")
        for end in ("ROLLBACK", "COMMIT"):
            assert run(writer, "BEGIN") == b"BEGIN"
            assert run(writer, "ALTER TABLE discovery RENAME TO renamed") == b"ALTER TABLE"
            yield from check(writer, "renamed")
            yield from check(peer, "discovery")
            assert run(writer, end) == end.encode()
            yield from check(peer, "renamed" if end == "COMMIT" else "discovery")


def shadowed_rename(target):
    """The driver follows shadowing while pg_dump selects a specific namespace."""
    with session(target) as writer, session(target) as peer:
        for schema in ("east", "west"):
            assert run(writer, f"create schema {schema}") == b"CREATE SCHEMA"
            assert run(writer, f"create table {schema}.t(v int)") == b"CREATE TABLE"
        for conn in (writer, peer):
            assert run(conn, "set search_path = east, west") == b"SET"

        def identity(conn, schema, name):
            dump = DUMP.replace("^(public)$", f"^({schema})$").format(name)
            relation = conn.exec_(dump.encode())
            composite = conn.exec_params(DRIVER.encode(), [f"{schema}.{name}".encode()])
            for result in (relation, composite):
                assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                assert result.ntuples == 1, (schema, name)
            return relation.get_value(0, 0), composite.get_value(0, 1)

        east, west = (identity(peer, schema, "t") for schema in ("east", "west"))
        assert len(set(east + west)) == 4

        def check(conn, renamed):
            name = "renamed" if renamed else "t"
            assert identity(conn, "east", name) == east
            assert identity(conn, "west", "t") == west
            visible = conn.exec_params(DRIVER.encode(), [b"t"])
            assert visible.ntuples == 1 and visible.get_value(0, 1) == (west if renamed else east)[1]
            hidden = "t" if renamed else "renamed"
            dump = DUMP.replace("^(public)$", "^(east)$").format(hidden)
            result = conn.exec_(dump.encode())
            assert result.status == pq.ExecStatus.TUPLES_OK and result.ntuples == 0

        for end in ("rollback", "commit"):
            assert run(writer, "begin") == b"BEGIN"
            r = writer.exec_(b"alter table east.t rename to renamed")
            assert r.command_status == b"ALTER TABLE", (target, r.error_message)
            check(writer, True)
            check(peer, False)
            assert run(writer, end) == end.upper().encode()
            check(peer, end == "commit")


if __name__ == "__main__":
    with servers() as targets:
        for target in targets:
            shadowed_rename(target)
    failed = False
    for driver in (True, False):
        with servers() as (pg, vedb):
            expected = list(schedule(pg, driver))
            label = "TypeInfo.fetch" if driver else "pg_dump"
            try:
                assert list(schedule(vedb, driver)) == expected
            except AssertionError as error:
                print(label, "failed", error)
                failed = True
            else:
                print(label, "passed")
    raise SystemExit(int(failed))
