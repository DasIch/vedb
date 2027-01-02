"""Catalog expression probes, independent of future index and sequence providers."""
import struct

import psycopg
from psycopg import pq
import sqlalchemy

from comparison import observe
from sessions import session, run, suspended_column


def test_inspector(targets):
    for target in targets:
        engine = sqlalchemy.create_engine(
            "postgresql+psycopg://postgres@/postgres",
            connect_args=psycopg.conninfo.conninfo_to_dict(target),
        )
        with engine.begin() as conn:
            conn.exec_driver_sql("create table public.sample(id integer)")
            conn.exec_driver_sql("create schema pgx")
            inspector = sqlalchemy.inspect(conn)
            expected = conn.exec_driver_sql(
                "select oid from pg_class where relname = 'sample'"
            ).scalar_one()
            assert inspector.get_table_oid("sample") == expected
            assert inspector.get_schema_names() == ["information_schema", "pgx", "public"]
        engine.dispose()


def test_projections(targets, extended):
    with session(targets[0]) as pg, session(targets[1]) as db:
        for conn in [pg, db]:
            for ddl in ["create schema east", "create schema west",
                        "create table east.sample(x integer,y integer)",
                        "create table west.sample(z integer)"]:
                assert run(conn, ddl).startswith(b"CREATE")
        for sql in [
            "select bool_and(true)",
            "select json_build_object('a',1)",
            "select unnest(array[1,2]), generate_subscripts(array[1,2],1)",
            """select n.nspname, c.relname, a.attname from pg_class c
               join pg_namespace n on c.relnamespace=n.oid
               join pg_attribute a on a.attrelid=c.oid and a.attnum>0
               where c.relname='sample' order by n.nspname,a.attnum""",
            """select t.relname, a.attname from pg_class as t left outer join
               pg_attribute a on t.oid=a.attrelid and a.attnum>5
               where t.relname='sample'""",
            """select ns.nspname, array(select a.attname from pg_attribute a
               where a.attrelid=c.oid and a.attnum>0 order by a.attnum),
               array_position(array(select a.attname from pg_attribute a
               where a.attrelid=c.oid and a.attnum>0 order by a.attnum),'y'::name)
               from pg_namespace ns inner join pg_class c on ns.oid=c.relnamespace
               where c.relname='sample' order by ns.nspname""",
            """select c.relname, exists(select 1 from pg_attribute a where
               a.attrelid=c.oid and a.attnum>5), array(select a.attname
               from pg_attribute a where a.attrelid=c.oid and a.attnum>5)
               from pg_class c where c.relname='sample'""",
            """select (select json_build_object('always',t.identity='a','start',1)
               where t.identity!='') as identity_options from
               (select '' as identity) as t""",
            """select array_agg(v.attnum order by v.ord) as nums,
               array_agg(v.opclass order by v.ord) as classes, min(v.ord),
               bool_and(v.attnum>0) from
               (select unnest(i.indkey) as attnum, unnest(i.indclass) as opclass,
               generate_subscripts(i.indkey,1) as ord from
               (select '2 1'::int2vector as indkey,'1980 1978'::oidvector as indclass) i) v""",
            """select array_agg(v.name order by v.num) as cols from
               (select case when a.attnum=1 then a.attname else null end as name,
               a.attnum as num from pg_attribute a join pg_class c on a.attrelid=c.oid
               join pg_namespace n on n.oid=c.relnamespace where c.relname='sample'
               and n.nspname='east' and a.attnum>0) as v""",
            """select array_agg(c.relname order by c.oid) from pg_class c where
               c.relname='missing'""",
        ]:
            def execute(conn):
                result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
                assert result.status == pq.ExecStatus.TUPLES_OK, (sql, result.error_message)
                return observe(result)
            assert execute(pg) == execute(db), sql


def test_regclass_bind(targets):
    sql = b"SELECT relname FROM pg_class WHERE oid=$1::regclass"
    for target in targets:
        with session(target) as conn:
            for fmt, value in [(0, b"pg_class"), (1, struct.pack("!I", 1259))]:
                result = conn.exec_params(sql, [value], [2205], [fmt])
                assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                assert result.ntuples == 1
                assert result.get_value(0, 0) == b"pg_class"


def test_mixed_bind(targets):
    query = (b"select c.relname from pg_class c join pg_namespace n on n.oid=c.relnamespace "
             b"where n.oid=$1::oid and c.relname=$2::text and $3::int=any($4::int[])")
    for target in targets:
        with session(target) as conn:
            assert run(conn, "create table sample(a integer)") == b"CREATE TABLE"
            assert conn.prepare(b"q", query).status == pq.ExecStatus.COMMAND_OK
            desc = conn.describe_prepared(b"q")
            assert [desc.param_type(i) for i in range(desc.nparams)] == [26,25,23,1007]
            args = [b"2200", b"sample", b"1", b"{1,2}"]
            assert conn.exec_prepared(b"q", args).get_value(0,0) == b"sample"
            args[2] = None
            assert conn.exec_prepared(b"q", args).ntuples == 0
            args[2] = b"invalid"
            assert conn.exec_prepared(b"q", args).error_field(pq.DiagnosticField.SQLSTATE) == b"22P02"
            binary = [struct.pack("!I",2200), b"sample", struct.pack("!i",2),
                      struct.pack("!9i",1,0,23,2,1,4,1,4,2)]
            assert conn.exec_prepared(b"q",binary,[1,0,1,1]).get_value(0,0) == b"sample"
            assert run(conn, "select 1") == b"1"


def test_portal_rename(targets):
    query = (b"select c.relname from pg_class c join pg_namespace n on c.relnamespace=n.oid "
             b"where n.nspname='public' order by c.relname")
    for target in targets:
        with session(target) as conn, session(target) as ddl:
            for name in ("alpha","beta"):
                assert run(ddl, f"create table {name}(v int)") == b"CREATE TABLE"
            with suspended_column(conn, query) as rows:
                assert rows == [b"alpha"]
                assert run(ddl,"alter table beta rename to gamma") == b"ALTER TABLE"
            assert rows == [b"alpha", b"beta"]


def test_errors(targets, extended):
    with session(targets[0]) as pg, session(targets[1]) as db:
        for projection in [b"oid", b"'bad'::integer", b"cast('oops' as oid)"]:
            sql = (b"select " + projection +
                   b" from pg_class c join pg_namespace n on n.oid=c.relnamespace")
            def diagnostics(conn):
                result = conn.exec_params(sql, []) if extended else conn.exec_(sql)
                assert result.status == pq.ExecStatus.FATAL_ERROR
                return (result.error_field(pq.DiagnosticField.SQLSTATE),
                        result.error_field(pq.DiagnosticField.STATEMENT_POSITION))
            assert diagnostics(pg) == diagnostics(db)
            assert run(db, "select 1") == b"1"


def test_jdbc_type_predicate(targets, extended):
    # pgJDBC 42.7.7 DatabaseMetaData.getTypeInfo, restricted to the same user
    # row type because VEDB does not yet expose every PostgreSQL base type.
    sql = b"""SELECT t.typname,t.oid FROM pg_catalog.pg_type t
        JOIN pg_catalog.pg_namespace n ON (t.typnamespace = n.oid)
        WHERE n.nspname != 'pg_toast' AND
        (t.typrelid = 0 OR (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c
        WHERE c.oid = t.typrelid)) AND t.typname='sample'"""
    for target in targets:
        with session(target) as conn:
            assert run(conn, "create table sample(a integer)") == b"CREATE TABLE"
            result = conn.exec_params(sql, []) if extended else conn.exec_(sql)
            assert result.status == pq.ExecStatus.TUPLES_OK
            assert result.ntuples == 0
            assert [result.ftype(i) for i in range(result.nfields)] == [19,26]


def test_generated_binding(targets, extended):
    with session(targets[0]) as pg, session(targets[1]) as db:
        queries = [
            "select bool_and(true) is null",
            "select 'int4'::pg_catalog.regtype",
            "select json_build_object('a',array[1,2])",
            "select array[1,'x']",
            "select (select a.relname from pg_namespace a where a.nspname='public') "
            "from pg_class a where a.relname='absent'",
            "select 'int4'::pg_catalog.regtype from pg_class a join pg_namespace n "
            "on a.relnamespace=n.oid where a.relname='missing'",
        ]
        for vector, typ in [("int2vector", "smallint"), ("oidvector", "oid")]:
            for n in (1, 2, 3):
                queries.append(f"select array_position('2 1'::{vector},{n}::{typ})")
        for alias in ("v", "s1", "tab"):
            for n in (1, 42):
                source = f" from (select {n} as x) {alias}"
                for condition in ("true", "false"):
                    queries.append(f"select {alias}.x,min({alias}.x){source} where {condition}")
                queries.extend([
                    f"select {alias}.x{source} where {alias}.x='{n}'",
                    f"select {alias}.x{source} where {alias}.x",
                    f"select {alias}.missing{source}",
                    f"select {alias}.x{source} where {alias}.x=",
                ])
        for sql in queries:
            def outcome(conn):
                result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
                return observe(result), result.error_field(pq.DiagnosticField.STATEMENT_POSITION)
            assert outcome(pg) == outcome(db), sql


def test_parse_types(targets):
    for target in targets:
        with session(target) as conn:
            for sql, types, expected, arg in [
                (b"select $1 from (select 1 as x) t", [23], 23, b"42"),
                (b"select v.indrelid from (select 16384::oid as indrelid) v "
                 b"where v.indrelid in ($1)", [21], 21, b"16384"),
                (b"select v.indrelid from (select 16384::oid as indrelid) v "
                 b"where v.indrelid in ($1)", [], 26, b"16384"),
            ]:
                assert conn.prepare(b"", sql, types).status == pq.ExecStatus.COMMAND_OK
                desc = conn.describe_prepared(b"")
                assert desc.param_type(0) == expected
                assert desc.ftype(0) == (23 if expected == 23 else 26)
                assert conn.exec_prepared(b"", [arg]).get_value(0, 0) == arg


def test_joined_session_functions(targets, extended):
    for target in targets:
        with session(target) as conn:
            assert run(conn, "create table sample(a integer)") == b"CREATE TABLE"
            sql = (b"select pg_catalog.version(), current_database(), 'int4'::pg_catalog.regtype "
                   b"from pg_class c join pg_namespace n on c.relnamespace=n.oid "
                   b"where c.relname='sample'")
            result = conn.exec_params(sql, []) if extended else conn.exec_(sql)
            assert result.status == pq.ExecStatus.TUPLES_OK
            assert [result.ftype(i) for i in range(3)] == [25, 19, 2206]
            assert result.get_value(0, 0).startswith(b"PostgreSQL 18.")
            assert result.get_value(0, 1) == b"postgres"
            assert result.get_value(0, 2) == b"integer"


def test_derived_bind_and_grouping(targets):
    for target in targets:
        with session(target) as conn:
            sql = b"select v.x from (select $1 as x) v"
            assert conn.prepare(b"", sql, [21]).status == pq.ExecStatus.COMMAND_OK
            assert conn.describe_prepared(b"").ftype(0) == 21
            result = conn.exec_prepared(b"", [b"42"], result_format=1)
            assert result.get_value(0, 0) == struct.pack("!h", 42)
            for sql, code in [
                (b"select cast(v.a as text), bool_and(true) from (select 1 as a) v", b"42803"),
                (b"select v.x+1,min(v.x) from (select 1 as x) v", b"42803"),
                (b"select v.x from (select 1 as x) v where v.x=true", b"42883"),
            ]:
                result = conn.exec_params(sql, [])
                assert result.error_field(pq.DiagnosticField.SQLSTATE) == code


def test_explicit_types_and_outer_grouping(targets):
    for target in targets:
        with session(target) as conn:
            for typ in ("text", "varchar"):
                for predicate in (f"v.x='1'::{typ}", f"cast('1' as {typ})=v.x"):
                    sql = f"select v.x from (select 1 as x) v where {predicate}"
                    for result in (conn.exec_(sql.encode()), conn.exec_params(sql.encode(), [])):
                        assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"42883", sql
            for sub in ("select v.x", "select (select v.x)", "select 1 where v.x=1"):
                sql = f"select ({sub}), min(v.x) from (select 1 as x) v".encode()
                result = conn.exec_params(sql, [])
                assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"42803"
                assert conn.exec_(sql + b" group by v.x").ntuples == 1
            for predicate in (b"v.x", b"v.x=true", b"true=v.x"):
                sql = b"select v.x from (select $1 as x) v where " + predicate
                assert conn.prepare(b"", sql, [16]).status == pq.ExecStatus.COMMAND_OK
                assert conn.describe_prepared(b"").ftype(0) == 16
                assert conn.exec_prepared(b"", [b"t"]).get_value(0, 0) == b"t"
                assert conn.exec_prepared(b"", [b"f"]).ntuples == 0
            sql = (b"select relname from pg_class c join pg_namespace n on n.oid=c.relnamespace "
                   b"where c.relname=$2 and n.nspname=$1")
            assert conn.prepare(b"", sql, [1043, 0]).status == pq.ExecStatus.COMMAND_OK
            desc = conn.describe_prepared(b"")
            assert [desc.param_type(i) for i in range(2)] == [1043, 19]
