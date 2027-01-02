"""PostgreSQL 18 type-discovery contracts, including the stock CDC client queries."""
from pathlib import Path
import subprocess
import sys

from psycopg import pq

from comparison import observe
from discovery import DRIVER, information_schema_mapping
from sessions import run, session


# pgJDBC and Debezium 3.3.2.Final after checkLoginReplicationRoles.
QUERIES = Path(__file__).with_name("catalog")
JDBC = (QUERIES / "jdbc_types.sql").read_text()
ENUMS = (QUERIES / "enums_types.sql").read_text()


def fetch(conn, sql, extended):
    result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
    assert result.status == pq.ExecStatus.TUPLES_OK, (sql, result.error_message)
    return observe(result)


def probe_type_projections(shared_targets, extended):
    with session(shared_targets[0]) as pg, session(shared_targets[1]) as db:
        for sql in [
            """select t.oid,typname,typarray,typelem,nspname,typinput,typoutput,
               typtype,typcategory,typcollation,typtypmod from pg_type t
               join pg_namespace n on n.oid=t.typnamespace
               where t.oid in (23,1007,25,1114,1184) order by t.oid""",
            "select oid,typname from pg_type where typname='int4'",
            "select oid,typname from pg_type where typname='absent'",
            "select typbasetype,typtypmod,typnotnull,typdefault,typcollation from pg_type where typtype='d' and typnamespace=11",
            "select enumlabel,enumsortorder from pg_enum",
            "select 1 from pg_extension where extname='pageinspect' order by count(*)",
            "select oid from pg_type where oid=23 group by 1",
            "select oid as n, oid as n from pg_type where oid=23 group by n",
            "select count(*) from pg_type where oid in (23,25)",
            "select oid,reltype from pg_class where relname='pg_extension'",
            "select oid,extname,extowner,extnamespace,extrelocatable,extversion,extconfig,extcondition from pg_extension where extname='citext'",
            "select count(*) from pg_extension where extname='btree_gist'",
            "select rngtypid,rngsubtype,rngcanonical,rngsubdiff from pg_range where rngtypid=23",
            "select oid,proname,proargtypes,prorettype from pg_proc where proname='abs' and prorettype in (20,21,23,1700) order by oid",
            "select o.oid,o.oprleft,o.oprright,o.oprresult,o.oprcode,p.oid,p.proname,p.proargtypes,p.prorettype from pg_operator o join pg_proc p on o.oprcode=p.oid where o.oprname='%' and o.oprleft in (20,21,23,1700) order by o.oid",
            "select oid,proname,proargtypes,prorettype from pg_proc where oid in (1574,1575,1729,2706) order by oid",
            "select oid,proname,proargtypes,prorettype from pg_proc where proname in ('pg_has_role','has_database_privilege') order by oid",
            "select oid,typname,typarray,typelem from pg_type where oid in (2205,2210) order by oid",
            "select to_regtype('\"_int4\"'),to_regtype('pg_catalog.\"_int4\"')",
            "select oid,oprname,oprcode,oprleft,oprright,oprresult from pg_operator where oprleft=23 and oprright=23 and oprname in ('=','<>','<','>','<=','>=','+','-','*','/') order by oid",
            "select p.proname,p.proargtypes from pg_operator o join pg_proc p on o.oprcode=p.oid where o.oid=96",
            "select p.proname from pg_type t join pg_proc p on p.oid=t.typinput where t.oid=23",
            "select castsource,casttarget,castfunc,castmethod,castcontext from pg_cast where castsource=23 and casttarget=20",
            "select oid,collname,collprovider,collisdeterministic from pg_collation where oid in (100,950,951) order by oid",
            "select 'int4'::regtype, 'pg_catalog.int4in'::regproc, 'integer[]'::regtype, to_regtype('absent')",
            "select format_type(1043,3),format_type(1700,3),format_type(1700,65539),format_type(1114,-1)",
            "select format_type(23,null),format_type(1007,-1),format_type(1184,2),format_type(1043,13),format_type(1700,655366)",
            "select pg_type_is_visible(23), pg_type_is_visible(9999999), pg_type_is_visible(null)",
            "select to_regtype('decimal[]'),to_regtype('varchar(42)'),to_regtype('timestamp(3) with time zone'),to_regtype('numeric(8,-2)[]')",
            "select 'int4'::regtype::int4, 'int4in'::regproc::int4, to_regtype('\"int4\"'), to_regtype('int4[][]')",
            "select to_regtype('\"integer\"'),to_regtype('\"int4\"'),'\"int4in\"'::regproc",
            "select typname from pg_type where typinput='int4in'::regproc and typoutput='int4out'::regproc",
            "select 1397::regproc,2331::regproc,2557::regproc,1402::regproc",
            "select to_regtype('pg_catalog.int[]'), to_regtype('\"int\"[]'), to_regtype('pg_catalog . int4'), to_regtype('timestamp  with time zone')",
            "select to_regtype('int4 [ ]'), to_regtype('int4[5]'),to_regtype('int4 ARRAY'),to_regtype('int4 ARRAY[3]'),to_regtype('\"pg_catalog\" . \"int4\" [5]')",
            "select oid,proargtypes,prorettype from pg_proc where proname='array_agg' order by oid",
            "select oid,proargtypes from pg_proc where proname='generate_series' and prorettype in (20,23,1700) order by oid",
            "select oid from pg_type where oid in ('int4'::regtype)",
            "select oid from pg_type where typinput=any(array[42::oid,null])",
            "select typinput in (42,null),typinput not in (0,null),typinput=any(array[0::oid,null]) from pg_type where oid=23",
            "select to_regtype('\"char\"')::oid, to_regtype('pg_catalog.char')::oid",
            "select oid,typname,typarray,typelem,typinput,typoutput from pg_type where oid in (3220,3221) order by oid",
            DRIVER.replace("$1", "'int4'"), DRIVER.replace("$1", "'hstore'"),
        ]:
            assert fetch(pg, sql, extended) == fetch(db, sql, extended), sql
        for sql, code in [("select count(*) from pg_extension where count(*)=0", b"42803"),
                          ("select count(*) from pg_extension group by count(*)", b"42803"),
                          ("select oid from pg_type where oid=23 order by count(*)", b"42803"),
                          ("select count(*) from pg_extension group by 1", b"42803"),
                          ("select count(*) as n from pg_extension group by n", b"42803"),
                          ("select oid as n, count(*) as n from pg_type where oid=23 group by n", b"42702"),
                          ("select min(count(*)) from pg_extension", b"42803"),
                          ("select e.oid from pg_extension e join pg_type t on count(*)=0", b"42803"),
                          ("select 'abs'::regproc", b"42725"),
                          ("select 'absent'::regproc", b"42883"),
                          ("select 'array_agg'::regproc", b"42725"),
                          ("select 'pg_has_role'::regproc", b"42725"),
                          ("select 'has_database_privilege'::regproc", b"42725"),
                          ("select typname from pg_type where typinput='int4in'", b"22P02"),
                          ("select 'int4'::regtype='int4'", b"22P02"),
                          ("select 'unnest'::regproc", b"42725"),
                          ("select 'pg_catalog.unnest'::regproc", b"42725"),
                          ("select 'bool'::regproc", b"42725"),
                          ("select 'pg_catalog.bool'::regproc", b"42725"),
                          ("select true::regtype", b"42846"),
                          ("select 'generate_series'::regproc", b"42725"),
                          ("select to_regtype('array')", b"42601"),
                          ("select to_regtype('varchar(bad)')", b"42601"),
                          ("select to_regtype('varchar(0)')", b"22023"),
                          ("select to_regtype('int4(2)')", b"42601"),
                          ("select to_regtype('numeric(1001,8)')", b"22023"),
                          ("select current_schemas(1)", b"42883"),
                          ("select format_type(true,null)", b"42883"),
                          ("select format_type(23,false)", b"42883"),
                          ("select pg_type_is_visible(false)", b"42883"),
                          ("select to_regtype(1)", b"42883"),
                          ("select array_lower(1,1)", b"42883"),
                          ("select 'absent'::regtype", b"42704")]:
            for conn in [pg, db]:
                result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
                assert result.error_field(pq.DiagnosticField.SQLSTATE) == code, result.error_message


def probe_driver_queries(shared_targets, extended):
    with session(shared_targets[0]) as pg, session(shared_targets[1]) as db:
        routine_sql = "select oid,oid::regproc from pg_proc"
        reference = dict(fetch(pg, routine_sql, extended)[4])
        routines = fetch(db, routine_sql, extended)[4]
        assert len(routines) >= 421
        for oid, spelling in routines:
            assert reference[oid] == spelling, oid
        mapping = information_schema_mapping(db, pg)
        for sql in [JDBC, ENUMS]:
            ref = fetch(pg, sql, extended)
            actual = fetch(db, sql, extended)
            assert ref[3] == actual[3]
            # PG also advertises thousands of objects outside VEDB's SQL surface.
            index = 0 if sql == ENUMS else 4
            by_oid = {row[index]: row for row in ref[4]}
            assert {b"23", b"1007", b"25", b"1114", b"1184"} <= {row[index] for row in actual[4]}
            for row in actual[4]:
                normalized = list(row)
                for pos in ([0, 2, 3] if sql == ENUMS else [4]):
                    normalized[pos] = mapping.get(row[pos], row[pos])
                assert normalized == by_oid[normalized[index]]
        for conn in [pg, db]:
            result = conn.prepare(b"", b"select $1::regtype, $2::regproc")
            assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message
            description = conn.describe_prepared(b"")
            assert [description.param_type(i) for i in range(description.nparams)] == [2206, 24]
            for values, formats in [([b"int4", b'"int4in"'], [0, 0]),
                                    ([n.to_bytes(4, "big") for n in [23, 42]], [1, 1])]:
                result = conn.exec_prepared(b"", values, formats)
                assert observe(result)[4] == [[b"integer", b"int4in"]], result.error_message
            result = conn.prepare(b"", b"select format_type($1,$1)")
            assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"42P08", result.error_message
            sql = b"select format_type($1,$2),current_schemas($3),pg_type_is_visible($4)"
            result = conn.prepare(b"", sql)
            assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message
            description = conn.describe_prepared(b"")
            assert [description.param_type(i) for i in range(description.nparams)] == [26, 23, 16, 26]
            result = conn.exec_prepared(b"", [b"1184", b"2", b"false", b"23"])
            assert observe(result)[4] == [[b"timestamp(2) with time zone", b"{public}", b"t"]]
        for sql, parameters in [(DRIVER, [b"hstore", b"int4", b"hstore", b"23", b"varchar(42)", b"decimal[]",
                                  b"pg_catalog.int[]", b'"int"[]', b"pg_catalog . int4",
                                  b"timestamp  with time zone", b"int4 [ ]", b"int4[5]", b"int4 ARRAY", b'"_int4"', b'pg_catalog."_int4"']), (ENUMS + " AND t.oid=$1", [b"23"])]:
            for conn in [pg, db]:
                result = conn.prepare(b"", sql.encode())
                assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message
            for value in parameters:
                results = []
                for conn in [pg, db]:
                    result = conn.exec_prepared(b"", [value])
                    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                    results.append(observe(result))
                assert results[0] == results[1]


def probe_composite_links(targets, extended):
    with session(targets[0]) as pg, session(targets[1]) as db:
        for conn in [pg, db]:
            for schema in ["east", "west"]:
                assert run(conn, f"create schema {schema}") == b"CREATE SCHEMA"
                assert run(conn, f"create table {schema}.sample (a integer)") == b"CREATE TABLE"
        for path in ["east, west", "west, east"]:
            for conn in [pg, db]:
                assert run(conn, f"set search_path = {path}") == b"SET"
            for sql in [
                """select t.typname, a.typname, t.typtype, a.typtype, t.typinput, a.typinput,
                    pg_type_is_visible(t.oid), format_type(t.oid,null),format_type(a.oid,null)
                    from pg_type t join pg_type a on t.typarray=a.oid
                    where t.typname='sample' and a.typelem=t.oid order by format_type(t.oid,null)""",
                "select to_regtype('\"_sample\"'), to_regtype('east.\"_sample\"'), to_regtype('west.\"_sample\"')",
                "select to_regtype('sample'),to_regtype('west.sample[]'),to_regtype('east.sample[]')",
            ]:
                ref = fetch(pg, sql, extended)
                assert ref[4] and ref == fetch(db, sql, extended)
        for conn in [pg, db]:
            old = fetch(conn, "select 'east.sample'::regtype::oid, 'east.sample[]'::regtype::oid", extended)[4]
            assert run(conn, "alter table east.sample rename to renamed") == b"ALTER TABLE"
            new = fetch(conn, "select 'east.renamed'::regtype::oid, 'east.renamed[]'::regtype::oid", extended)[4]
            assert old == new and old[0][0] != old[0][1]


def probe_wire_identities(shared_targets):
    with session(shared_targets[0]) as pg, session(shared_targets[1]) as db:
        for query in [
            b"select typinput,typoutput,oid::regtype,typarray from pg_type where oid=23",
            b"select proargtypes,procost from pg_proc where oid=42",
        ]:
            expected = pg.exec_params(query, [], result_format=1)
            assert expected.ntuples == 1
            assert observe(expected) == observe(db.exec_params(query, [], result_format=1))


def probe_explicit_catalog_position(targets):
    with session(targets[0]) as pg, session(targets[1]) as db:
        for conn in [pg, db]:
            assert run(conn, "create schema east") == b"CREATE SCHEMA"
            assert run(conn, "create table east.int4(v int)") == b"CREATE TABLE"
            assert run(conn, "create table east.text(v int)") == b"CREATE TABLE"
        for path in ["east,pg_catalog", "pg_catalog,east"]:
            for conn in [pg, db]:
                assert run(conn, f"set search_path={path}") == b"SET"
            for query in [
                "select pg_type_is_visible(23), pg_type_is_visible(25), format_type(23,null),format_type(25,null),'pg_catalog.text'::regtype,'int4'::regtype",
                "select typtype from pg_type where oid=to_regtype('int4')",
                "select format_type(1009,null), to_regtype('pg_catalog.text[]')",
                DRIVER.replace("::text", "::pg_catalog.text").replace("$1", "'pg_catalog.text[]'"),
                "select to_regtype('int4[]'),to_regtype('integer[]'),to_regtype('east.int4[]')",
                "select typname from pg_type where oid=to_regtype('int4[]')",
            ]:
                assert fetch(pg, query, True) == fetch(db, query, True)
            # The stock cast itself binds to the user composite on the first path.
            for conn in [pg, db]:
                result = conn.exec_params(DRIVER.encode(), [b"pg_catalog.text[]"])
                if path.startswith("east"):
                    assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"42846"
                else:
                    assert result.get_value(0, 3) == b"text[]"


def probe_point_lookup(targets):
    for target in targets:
        with session(target) as conn:
            for i in range(55):
                assert run(conn, f"create table t{i}(v integer)") == b"CREATE TABLE"
                if i in (29, 54):
                    for name in [b"hstore", b"t0", b"int4"]:
                        result = conn.exec_params(DRIVER.encode(), [name])
                        assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                        assert result.ntuples == int(name != b"hstore")
                        if result.ntuples:
                            assert result.get_value(0, 0) == name
                    assert run(conn, "select oid from pg_type where oid=23") == b"23"


def bounded(targets, probe, *args):
    # All blocking libpq exchanges run in the child. pytest owns both servers.
    subprocess.run([sys.executable, __file__, probe, *targets, *args], check=True, timeout=60)


def test_driver_discovery(shared_targets):
    bounded(shared_targets, "discovery")


def test_composite_links(targets, extended):
    bounded(targets, "composites", str(int(extended)))


def test_catalog_position(targets):
    bounded(targets, "path")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("catalog verification requires assertions")
    probe, pg, db, *args = sys.argv[1:]
    if probe == "discovery":
        for extended in [False, True]:
            probe_type_projections((pg, db), extended)
            probe_driver_queries((pg, db), extended)
        probe_wire_identities((pg, db))
        probe_point_lookup((pg, db))
    elif probe == "composites":
        probe_composite_links((pg, db), bool(int(args[0])))
    else:
        assert probe == "path"
        probe_explicit_catalog_position((pg, db))
