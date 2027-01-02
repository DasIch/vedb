"""Compare logical object links after resolving each server's own OIDs."""
from psycopg import pq

from sessions import run, session


DDL = (
    "create table keyed(id int primary key)",
    "create table uniq(label text, n smallint unique)",
    "create table plain(x int)",
    "create table autoid(id int generated always as identity)",
    "create sequence ticket start 11 increment 3 cache 4",
    "create table parent(k bigint primary key) partition by range(k)",
    "create table leaf partition of parent for values from (0) to (10)",
)


def objects(target, extended):
    with session(target) as writer, session(target) as peer:
        def query(sql, conn=peer):
            result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
            assert result.status == pq.ExecStatus.TUPLES_OK, (sql, result.error_message)
            fields = tuple((result.fname(i), result.ftype(i), result.fmod(i)) for i in range(result.nfields))
            rows = [tuple(result.get_value(j, i) for i in range(result.nfields))
                    for j in range(result.ntuples)]
            return fields, sorted(rows)

        def oid(name, conn=peer):
            _, rows = query(f"select oid from pg_class where relname='{name}'", conn)
            assert len(rows) == 1, (name, rows)
            return int(rows[0][0])

        for sql in DDL:
            assert run(writer, sql, extended).startswith(b"CREATE"), sql
        names = ("keyed", "uniq", "plain", "parent", "leaf", "ticket", "autoid",
                 "autoid_id_seq", "keyed_pkey", "uniq_n_key", "parent_pkey", "leaf_pkey")
        ids = {name: oid(name) for name in names}
        assert len(set(ids.values())) == len(names)
        for name in names:
            yield query(f"select relname,relkind,relam,reloptions,relispartition from pg_class "
                        f"where oid={ids[name]}")
        for name, index in [("keyed", "keyed_pkey"), ("uniq", "uniq_n_key"),
                            ("parent", "parent_pkey"), ("leaf", "leaf_pkey")]:
            table, idx = ids[name], ids[index]
            _, rows = query(f"select indexrelid from pg_index where indrelid={table}")
            assert rows == [(str(idx).encode(),)]
            _, rows = query(f"select oid from pg_constraint where conrelid={table} and conindid={idx}")
            assert len(rows) == 1
            con = int(rows[0][0])
            yield query(f"select conname,contype,conkey,pg_get_constraintdef(oid) "
                        f"from pg_constraint where conrelid={table}")
            yield query(f"select indkey,indclass,indoption,indnkeyatts,indnullsnotdistinct,"
                        f"indisunique,indisprimary,indpred,indexprs,array_lower(indkey,1),"
                        f"array_upper(indclass,1),array_lower(indoption,1),"
                        f"pg_get_indexdef(indexrelid),pg_get_indexdef(indexrelid,1,true) "
                        f"from pg_index where indexrelid={idx}")
            yield query("select amname,opcname,opcdefault from pg_index i "
                        "join pg_class c on c.oid=i.indexrelid join pg_am a on a.oid=c.relam "
                        "join pg_opclass o on o.oid=i.indclass[0] "
                        f"where i.indrelid={table}")
            yield query("select deptype from pg_depend where classid=1259 and refclassid=2606 "
                        f"and objid={idx} and refobjid={con}")
            yield query("select constraint_name,constraint_type,nulls_distinct "
                        f"from information_schema.table_constraints where table_name='{name}'")
            yield query("select constraint_name,column_name,ordinal_position,position_in_unique_constraint "
                        f"from information_schema.key_column_usage where table_name='{name}'")
        yield query("select oid,amname from pg_am where amname='btree'")
        yield query("select oid,opcname,opcmethod,opcdefault from pg_opclass "
                    "where opcname='int4_ops' and opcmethod=403")
        yield query(f"select indkey from pg_index where indrelid={ids['plain']}")
        yield query(f"select partstrat,partattrs,partclass,partexprs from pg_partitioned_table "
                    f"where partrelid={ids['parent']}")
        for suffix in ("", "_pkey"):
            yield query(f"select inhseqno,inhdetachpending from pg_inherits "
                        f"where inhrelid={ids['leaf'+suffix]} and inhparent={ids['parent'+suffix]}")
        for name in ("autoid_id_seq", "ticket"):
            yield query(f"select seqtypid,seqstart,seqincrement,seqmax,seqmin,seqcache,seqcycle "
                        f"from pg_sequence where seqrelid={ids[name]}")
            yield query("select schemaname,sequencename,sequenceowner,data_type,start_value,"
                        "min_value,max_value,increment_by,cache_size,cycle,last_value "
                        f"from pg_sequences where sequencename='{name}'")
        yield query(f"select refobjsubid,deptype from pg_depend where classid=1259 and refclassid=1259 "
                    f"and objid={ids['autoid_id_seq']} and refobjid={ids['autoid']}")
        yield query("select pg_get_serial_sequence('public.autoid','id'),"
                    "pg_get_serial_sequence('plain','x'),pg_get_constraintdef(0),pg_get_indexdef(0)")
        for sql in ("select pg_get_serial_sequence('absent','id')",
                    "select pg_get_serial_sequence('plain','absent')"):
            yield run(peer, sql, extended)
        for end in ("rollback", "commit"):
            assert run(writer, "begin") == b"BEGIN"
            assert run(writer, "alter table keyed rename to moved") == b"ALTER TABLE"
            assert oid("moved", writer) == oid("keyed") == ids["keyed"]
            assert oid("keyed_pkey", writer) == ids["keyed_pkey"]
            yield query(f"select pg_get_indexdef({ids['keyed_pkey']})", writer)
            assert run(writer, end) == end.upper().encode()
            yield query(f"select pg_get_indexdef({ids['keyed_pkey']})")
            assert oid("keyed" if end == "rollback" else "moved") == ids["keyed"]
        assert run(writer, "drop table moved") == b"DROP TABLE"
        assert run(writer, DDL[0]) == b"CREATE TABLE"
        assert oid("keyed") != ids["keyed"] and oid("keyed_pkey") != ids["keyed_pkey"]
        yield query(f"select pg_get_indexdef({ids['keyed_pkey']})")


def test_key_catalog(targets, extended):
    expected = list(objects(targets[0], extended))
    assert list(objects(targets[1], extended)) == expected


def generated_objects(target, extended):
    with session(target) as conn:
        def query(sql):
            result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
            assert result.status == pq.ExecStatus.TUPLES_OK, (sql, result.error_message)
            assert result.ntuples, sql
            return [tuple(result.get_value(j, i) for i in range(result.nfields))
                    for j in range(result.ntuples)]

        for sql in ("create table t$x(k$y int generated always as identity primary key)",
                    "create table quoted(label text, between int unique)",
                    "create schema east",
                    "create table east.quoted(between int unique)"):
            assert run(conn, sql, extended).startswith(b"CREATE"), sql
        yield query("select pg_get_serial_sequence('t$x','k$y'), to_regclass('t$x_pkey')")
        yield query("select pg_get_constraintdef(oid) from pg_constraint "
                    "where conrelid='t$x'::regclass order by contype")
        for name in ("t$x_pkey", "quoted_between_key"):
            yield query(f"select pg_get_indexdef('{name}'::regclass)")
        for name in ("t$x_pkey", "t$x_k$y_seq", "quoted_between_key"):
            yield query("select attname,attnum,attnotnull,atttypid from pg_attribute "
                        f"where attrelid='{name}'::regclass and attnum>0 order by attnum")
        assert run(conn, "create table east.t(k int primary key)") == b"CREATE TABLE"
        assert run(conn, "create table public.t_pkey(x int)") == b"CREATE TABLE"
        for path in ("public,east", "east,public"):
            assert run(conn, f"set search_path = {path}") == b"SET"
            yield query("select relkind,pg_table_is_visible(oid) from pg_class "
                        "where relname='t_pkey' order by relkind")
            yield query("select relkind from pg_class where oid='t_pkey'::regclass")
            yield query("select n.nspname,pg_table_is_visible(c.oid) from pg_class c "
                        "join pg_namespace n on c.relnamespace=n.oid "
                        "where c.relname='quoted_between_key' order by n.nspname")
        assert run(conn, "create temp table quoted(between int unique)") == b"CREATE TABLE"
        for path in ("pg_temp,east,public", "east,public,pg_temp"):
            assert run(conn, f"set search_path = {path}") == b"SET"
            yield sorted(query("select relpersistence,pg_table_is_visible(oid) from pg_class "
                               "where relname='quoted_between_key'"))
        assert run(conn, "alter table east.quoted rename to changed") == b"ALTER TABLE"
        yield query("select pg_get_indexdef('quoted_between_key'::regclass)")
        assert run(conn, "create sequence public.pg_class") == b"CREATE SEQUENCE"
        for path in ("public", "public,pg_catalog", "pg_catalog,public"):
            assert run(conn, f"set search_path = {path}") == b"SET"
            yield query("select relkind,pg_table_is_visible(oid) from pg_catalog.pg_class "
                        "where relname='pg_class' order by relkind")


def test_generated_objects(targets, extended):
    assert list(generated_objects(targets[0], extended)) == list(generated_objects(targets[1], extended))
