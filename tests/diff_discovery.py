"""Replay psycopg TypeInfo.fetch and pg_dump -t public.discovery against both servers."""
import pytest
from psycopg import pq

from discovery import DRIVER, DUMP, information_schema_mapping
from sessions import run, session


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


def test_shadowed_rename(targets):
    for target in targets:
        shadowed_rename(target)


@pytest.mark.parametrize("driver", [True, False], ids=["TypeInfo.fetch", "pg_dump"])
def test_relation_discovery(targets, driver):
    pg, vedb = targets
    expected = list(schedule(pg, driver))
    assert list(schedule(vedb, driver)) == expected


def relation_details(target, extended):
    from comparison import observe

    with session(target) as writer, session(target) as peer:
        for sql in (
            "create schema east",
            "create table east.sample(id int primary key,note text)",
            "create table public.sample(id int)",
            "alter table east.sample add column score int default -7",
            "create unlogged table scratch(v int)",
            "create table parts(v int) partition by range(v)",
            "create table first_part partition of parts for values from (0) to (10)",
            "create table generated(id int generated always as identity)",
        ):
            result = writer.exec_(sql.encode())
            assert result.status == pq.ExecStatus.COMMAND_OK, (sql, result.error_message)
        assert run(peer, "create temp table local_only(v int)") == b"CREATE TABLE"
        assert run(peer, "set search_path = east,public") == b"SET"
        for sql in (
            """select to_regclass('sample'),to_regclass('public.sample'),
               to_regclass('"east"."sample"'),to_regclass('absent')""",
            """select c.relname,c.relkind,c.relpersistence,c.relnatts,c.relispartition,
               pg_table_is_visible(c.oid) from pg_class c
               where c.relname in ('sample','parts','first_part','scratch','local_only')
               and c.relkind in ('p','r') order by c.relname,c.oid""",
            """select a.attnum,a.attname,a.atttypid,a.atttypmod,a.attnotnull,
               a.atthasdef,a.attidentity,a.attgenerated,a.attisdropped,a.attcollation,
               pg_get_expr(d.adbin,d.adrelid)
               from pg_attribute a left join pg_attrdef d
               on a.attrelid=d.adrelid and a.attnum=d.adnum
               where a.attrelid='east.sample'::regclass and a.attnum>0 order by a.attnum""",
            """select column_name,ordinal_position,data_type,is_nullable,column_default,
               is_identity,identity_generation,udt_name from information_schema.columns
               where table_name='sample' and table_schema='east' order by ordinal_position""",
            """select column_name,is_identity,identity_generation,is_nullable
               from information_schema.columns where table_name='generated'""",
            "select oid,relname from pg_class where oid=1259",
            "select attname,atttypid from pg_attribute where attrelid=1259 and attname='oid'",
        ):
            if extended:
                result = peer.prepare(b"", sql.encode())
                assert result.status == pq.ExecStatus.COMMAND_OK, (sql, result.error_message)
                description = observe(peer.describe_prepared(b""))[3]
                result = peer.exec_prepared(b"", [])
                assert description == observe(result)[3]
            else:
                result = peer.exec_(sql.encode())
            assert result.ntuples, (sql, result.error_message)
            yield sql, observe(result)

        assert run(peer, "select 'absent'::regclass", extended) == b"42P01"
        lookup = b"select to_regclass($1)::oid"
        assert peer.prepare(b"lookup", lookup).status == pq.ExecStatus.COMMAND_OK

        def oid(name):
            result = peer.exec_prepared(b"lookup", [name])
            assert result.ntuples == 1, result.error_message
            return result.get_value(0, 0)

        original = oid(b"east.sample")
        assert original and oid(b"sample") == original
        for end in ("rollback", "commit"):
            assert run(writer, "begin") == b"BEGIN"
            assert run(writer, "alter table east.sample rename to renamed") == b"ALTER TABLE"
            assert oid(b"east.sample") == original
            assert run(writer, end) == end.upper().encode()
            assert oid(b"east.sample" if end == "rollback" else b"east.renamed") == original
        assert run(writer, "drop table east.renamed") == b"DROP TABLE"
        assert oid(b"east.renamed") is None
        assert run(writer, "create table east.renamed(v int)") == b"CREATE TABLE"
        assert oid(b"east.renamed") not in (None, original)


def test_relation_details(targets, extended):
    pg, vedb = targets
    for reference, actual in zip(relation_details(pg, extended),
                                 relation_details(vedb, extended), strict=True):
        assert reference == actual


def test_system_relation_links(targets):
    with session(targets[1]) as conn, session(targets[0]) as pg:
        def rows(sql, client=conn):
            result = client.exec_(sql.encode())
            assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
            return [tuple(result.get_value(i, j) for j in range(result.nfields))
                    for i in range(result.ntuples)]

        classes = ("select oid,relname,relnamespace,relnatts,relkind,reltype,relreplident,"
                   "relowner,relpersistence,relispartition,relam,reloptions from pg_class")
        relations = rows(classes)
        mapping = information_schema_mapping(conn, pg)

        def normalize(row, positions):
            return tuple(mapping.get(value, value) if i in positions else value
                         for i, value in enumerate(row))

        normalized = [normalize(row, (0, 2, 5)) for row in relations]
        ids = ",".join(str(int(row[0])) for row in normalized)
        assert sorted(normalized) == sorted(rows(f"{classes} where oid in ({ids})", pg))
        namespaces = dict(rows("select oid,nspname from pg_namespace"))
        expected = set(b"pg_type pg_attribute pg_proc pg_class pg_auth_members pg_database "
                       b"pg_attrdef pg_cast pg_description pg_namespace pg_operator pg_collation "
                       b"pg_index pg_constraint pg_opclass pg_am pg_inherits pg_partitioned_table "
                       b"pg_sequence pg_sequences pg_depend key_column_usage table_constraints pg_class_oid_index "
                       b"pg_enum pg_range pg_publication pg_roles pg_locks pg_stat_activity pg_replication_slots columns tables".split())
        assert {name for _, name, *_ in relations} == expected
        for oid, name, ns, count, *_ in relations:
            assert namespaces[ns] == (b"pg_catalog" if name.startswith(b"pg_")
                                      else b"information_schema")
            query = ("select attnum,attname,atttypid,attcollation,attndims,attlen,atttypmod,attnotnull "
                     "from pg_attribute where attrelid=")
            linked = rows(query + str(int(oid)))
            assert linked and len(linked) == len({n for n, *_ in linked})
            assert all(1 <= int(n) <= int(count) for n, *_ in linked)
            reference = rows(query + f"{int(mapping.get(oid, oid))} and attnum>0", pg)
            assert len(reference) == int(count)
            assert {normalize(row, (2,)) for row in linked} <= set(reference)
            if name in (b"pg_locks", b"pg_stat_activity"):
                assert len(linked) == len(reference)
            if name == b"pg_class":
                assert count == b"34"
                assert (b"1", b"oid", b"26") in [r[:3] for r in linked]
                assert (b"18", b"relkind", b"18") in [r[:3] for r in linked]


def test_catalog_visibility_and_defaults(targets, extended):
    from comparison import observe

    def execute(target):
        with session(target) as conn:
            def snapshot(sql):
                result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
                assert result.ntuples, (sql, result.error_message)
                return observe(result)

            yield snapshot("select 0::regclass,to_regclass('-'),to_regclass('-')::oid")
            yield snapshot("select to_regclass('pg_catalog.pg_locks'),"
                           "to_regclass('pg_catalog.pg_stat_activity')")
            visibility = ("select pg_type_is_visible('information_schema.columns'::regtype),"
                          "to_regtype('columns')")
            yield snapshot(visibility)
            assert run(conn, "set search_path=information_schema,public") == b"SET"
            yield snapshot(visibility)
            yield snapshot("select attname,attcollation from pg_attribute "
                           "where attrelid='information_schema.columns'::regclass "
                           "and attname in ('is_nullable','is_identity') order by attname")
            yield snapshot("select relnatts from pg_class where oid=1259")
            assert run(conn, "set search_path=public") == b"SET"
            assert run(conn, "create table defaults(v int)") == b"CREATE TABLE"
            assert run(conn, "alter table defaults add column n int default 7") == b"ALTER TABLE"
            yield snapshot("select pg_get_expr(adbin,999999),pg_get_expr(adbin,0) from pg_attrdef "
                           "where adrelid='defaults'::regclass")
            assert run(conn, "select pg_table_is_visible(1259) or 'unknown_relation'::regclass=1",
                       extended) == b"42P01"
            assert run(conn, "create temp table pg_class(k int)") == b"CREATE TABLE"
            assert run(conn, "set search_path=pg_catalog,pg_temp,public") == b"SET"
            yield snapshot("select to_regclass('pg_class')::oid,pg_table_is_visible(1259)")

    assert list(execute(targets[0])) == list(execute(targets[1]))
