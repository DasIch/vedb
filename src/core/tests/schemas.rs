use super::*;

#[test]
fn schema_visibility_and_path_follow_transaction_outcomes_across_restore() {
    let mut core = Core::default();
    let mut owner = Session::default();
    let mut other = Session::default();
    for sql in [
        "create table t(v integer)",
        "insert into t values(1)",
        "set search_path = east,public",
    ] {
        step(&mut core, &mut other, sql).unwrap();
    }
    for outcome in ["rollback", "commit"] {
        for sql in [
            "begin",
            "create schema east",
            "set search_path = east,public",
            "create table t(v integer)",
            "insert into t values(2)",
        ] {
            step(&mut core, &mut owner, sql).unwrap();
        }
        assert_eq!(rows(&core, &owner), [2]);
        assert_eq!(rows(&core, &other), [1]);
        step(&mut core, &mut owner, outcome).unwrap();
        let checkpoint = core.checkpoint(u64::MAX).unwrap();
        core = Core::restore(core.applied, &checkpoint).unwrap();
        for session in [&owner, &other] {
            assert_eq!(
                rows(&core, session),
                [if outcome == "rollback" { 1 } else { 2 }]
            );
        }
    }
    step(&mut core, &mut owner, "begin").unwrap();
    step(&mut core, &mut owner, "set search_path = public").unwrap();
    assert_eq!(rows(&core, &owner), [1]);
    step(&mut core, &mut owner, "rollback").unwrap();
    assert_eq!(rows(&core, &owner), [2]);
}

#[test]
fn schema_path_orders_identity_and_standalone_sequences_together() {
    let mut core = Core::default();
    let mut s = Session::default();
    for sql in [
        "create schema east",
        "create sequence public.t_v_seq start 81",
        "create table east /* . */ . /* . */ t(v int generated always as identity (start 41))",
        "set search_path = east,public",
    ] {
        step(&mut core, &mut s, sql).unwrap();
    }
    let next = "select nextval('t_v_seq')";
    for (path, value) in [
        ("east,public", 41),
        ("public,east", 81),
        ("east,public", 42),
    ] {
        step(&mut core, &mut s, &format!("set search_path = {path}")).unwrap();
        let first = step(&mut core, &mut s, next).unwrap();
        let result = if first.tag.is_empty() {
            step(&mut core, &mut s, next).unwrap()
        } else {
            first
        };
        assert_eq!(result.collect_rows(), [value]);
    }
    let query = "select t.v from east /* . */ . /* . */ t";
    assert!(
        matches!(sql::Query::from(query).lock_action(false),Some(sql::Action::Acquire(name,_,_)) if name=="east.t")
    );
    assert!(
        step(&mut core, &mut s, query)
            .unwrap()
            .collect_rows()
            .is_empty()
    );
}

// Keep the heap live across commands. Each reader remembers only the rows
// committed at its first query and its own subsequent inserts.
#[hegel::test]
fn live_snapshot_histories(tc: TestCase) {
    let actions = tc.draw(
        gs::vecs(gs::integers::<u8>().max_value(7))
            .min_size(2)
            .max_size(32),
    );
    let mut core = Core::default();
    let mut writer = Session::default();
    step(&mut core, &mut writer, "create table t(v int)").unwrap();
    let mut committed = vec![];
    let mut readers = [(Session::default(), vec![]), (Session::default(), vec![])];
    let begin = "begin isolation level repeatable read";
    for (reader, _) in &mut readers {
        step(&mut core, reader, begin).unwrap();
    }
    // Stagger the first queries, even though both transactions began together.
    step(&mut core, &mut readers[0].0, "select * from t").unwrap();
    for (i, action) in actions.into_iter().enumerate() {
        let v = i as i32;
        let insert = format!("insert into t values({v})");
        match action {
            0 | 1 => {
                step(&mut core, &mut writer, &insert).unwrap();
                committed.push(v);
            }
            2 | 3 => {
                step(&mut core, &mut writer, "begin").unwrap();
                step(&mut core, &mut writer, &insert).unwrap();
                let end = if action == 2 {
                    committed.push(v);
                    "commit"
                } else {
                    "rollback"
                };
                step(&mut core, &mut writer, end).unwrap();
            }
            4 => {
                step(&mut core, &mut writer, "delete from t").unwrap();
                committed.clear();
            }
            5 => {
                step(&mut core, &mut writer, &format!("update t set v={v}")).unwrap();
                committed.fill(v);
            }
            _ => {
                let (reader, expected) = &mut readers[usize::from(action - 6)];
                step(&mut core, reader, &insert).unwrap();
                expected.push(v);
            }
        }
        assert_eq!(rows(&core, &writer), committed);
        for (id, (reader, expected)) in readers.iter_mut().enumerate() {
            if i == 0 && id == 1 {
                expected.extend_from_slice(&committed);
            }
            let mut actual = step(&mut core, reader, "select * from t")
                .unwrap()
                .collect_rows();
            actual.sort_unstable();
            assert_eq!(&actual, expected, "reader {id} after action {i}");
        }
    }
}

#[test]
fn repeatable_read_retains_old_versions_and_own_commands() {
    let mut core = Core::default();
    let mut r = Session::default();
    let mut w = Session::default();
    step(&mut core, &mut w, "create table t(v int)").unwrap();
    step(&mut core, &mut r, "begin isolation level repeatable read").unwrap();
    step(&mut core, &mut w, "insert into t values(1)").unwrap();
    step(&mut core, &mut w, "begin").unwrap();
    step(&mut core, &mut w, "insert into t values(2)").unwrap();
    let select = "select * from t";
    assert_eq!(step(&mut core, &mut r, select).unwrap().collect_rows(), [1]);
    let pin = Arc::downgrade(r.transaction.snapshot.as_ref().unwrap());
    step(&mut core, &mut w, "commit").unwrap();
    step(&mut core, &mut w, "insert into t values(3)").unwrap();
    step(&mut core, &mut w, "update t set v=5 where v=1").unwrap();
    step(&mut core, &mut r, "insert into t values(4)").unwrap();
    let portal = step(&mut core, &mut r, select).unwrap();
    step(&mut core, &mut r, "update t set v=6 where v=4").unwrap();
    assert_eq!(portal.collect_rows(), [1, 4]);
    assert_eq!(rows(&core, &r), [1, 6]);
    assert_eq!(
        step(&mut core, &mut r, "update t set v=7 where v=1")
            .err()
            .unwrap()
            .code,
        "40001"
    );
    assert!(pin.upgrade().is_none());
    step(&mut core, &mut r, "rollback").unwrap();
    assert_eq!(rows(&core, &r), [2, 3, 5]);
}

#[test]
fn repeatable_snapshot_budget_returns_on_disconnect() {
    let mut core = Core::default();
    let mut readers = Vec::new();
    for _ in 0..128 {
        let mut reader = Session::default();
        step(
            &mut core,
            &mut reader,
            "begin isolation level repeatable read",
        )
        .unwrap();
        step(&mut core, &mut reader, "select 1").unwrap();
        readers.push(reader);
    }
    let mut next = Session::default();
    step(
        &mut core,
        &mut next,
        "begin isolation level repeatable read",
    )
    .unwrap();
    assert_eq!(
        step(&mut core, &mut next, "select 1").err().unwrap().code,
        "53300"
    );
    step(&mut core, &mut next, "rollback").unwrap();
    readers.pop();
    step(
        &mut core,
        &mut next,
        "begin isolation level repeatable read",
    )
    .unwrap();
    step(&mut core, &mut next, "select 1").unwrap();
}

#[test]
fn schema_ddl_errors_and_qualified_rename() {
    let mut core = Core::default();
    let mut s = Session::default();
    assert!(
        matches!(sql::Query::from("create schema east").lock_action(false),Some(sql::Action::Reserve(None, name)) if name==".east")
    );
    for sql in [
        "create schema east",
        "set search_path = east",
        "create table t(v int)",
        "insert into t values(3)",
    ] {
        step(&mut core, &mut s, sql).unwrap();
    }
    let long = "a".repeat(63);
    for (query, code) in [
        ("create schema east", "42P06"),
        ("create schema pg_reserved", "42939"),
        (&format!("create schema {long}"), "54000"),
        (&format!("create table {long}(v int)"), "54000"),
        (&format!("alter table t rename to {long}"), "54000"),
        ("create table absent.t(v int)", "3F000"),
        ("grant select on absent to public", "42P01"),
        ("set search_path = east,", "42601"),
    ] {
        assert_eq!(
            step(&mut core, &mut s, query).err().unwrap().code,
            code,
            "{query}"
        );
    }
    step(&mut core, &mut s, "alter table t rename to renamed").unwrap();
    step(&mut core, &mut s, "set search_path = missing").unwrap();
    assert_eq!(
        step(&mut core, &mut s, "create table t(v int)")
            .err()
            .unwrap()
            .code,
        "3F000"
    );
    assert_eq!(
        step(&mut core, &mut s, "set search_path = default")
            .unwrap()
            .tag,
        "SET"
    );
    step(&mut core, &mut s, "create table renamed(v int)").unwrap();
    step(&mut core, &mut s, "insert into renamed values(7)").unwrap();
    step(&mut core, &mut s, "set search_path = east").unwrap();
    assert_eq!(
        step(&mut core, &mut s, "/* reset */ RESET search_path")
            .unwrap()
            .tag,
        "RESET"
    );
    assert_eq!(
        step(&mut core, &mut s, "select * from renamed")
            .unwrap()
            .collect_rows(),
        [7]
    );
    assert_eq!(
        step(&mut core, &mut s, "select * from east.renamed")
            .unwrap()
            .collect_rows(),
        [3]
    );
    step(&mut core, &mut s, "drop table east.renamed").unwrap();
    assert_eq!(
        step(&mut core, &mut s, "select * from east.renamed")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
}

#[test]
fn schema_redo_rejects_bad_names_and_missing_parents() {
    let mut core = Core::default();
    let mut change = Change {
        edit: None,
        relation: Relation(DatabaseId::default(), 0),
        expected_version: 0,
        before: String::new(),
        after: "east..t".into(),
        descriptor: "v".into(),
    };
    let mut bytes = Vec::new();
    change.encode(&mut bytes);
    assert!(Change::decode(&bytes).is_err());
    change.after = "east.t".into();
    let redo = Command::Catalog(change, None).encode();
    assert_eq!(core.apply_committed(1, &redo), Err("unknown schema"));
    assert_eq!(core.applied, 0);
}

#[test]
fn function_arguments_count_toward_expression_depth() {
    let core = Core::default();
    let session = Session::default();
    let nested = |n| {
        let sql = format!("select {}1{}", "abs(".repeat(n), ")".repeat(n));
        core.decide(&session, sql.as_str(), 1).reply
    };
    assert!(nested(31).is_ok());
    assert_eq!(nested(32).err().unwrap().code, "54001");
}

#[test]
fn qualified_cast_names_select_catalog_overloads() {
    let mut core = Core::default();
    let mut session = Session::default();
    let result = step(
        &mut core,
        &mut session,
        "select abs(2::pg_catalog.int2), abs(cast(null as pg_catalog.int8))",
    )
    .unwrap();
    assert_eq!(result.fields[0].ty, sql::Type::Int2);
    assert_eq!(result.fields[1].ty, sql::Type::Int8);
    for (sql, code) in [
        ("select abs(2::pg_catalog.integer)", "42704"),
        ("select 1::pg_catalog.", "42601"),
    ] {
        assert_eq!(step(&mut core, &mut session, sql).err().unwrap().code, code);
    }
}

#[test]
fn quoted_catalog_calls_preserve_case_and_labels() {
    let mut core = Core::default();
    let mut session = Session::default();
    let result = step(
        &mut core,
        &mut session,
        r#"select "pg_catalog"."abs"(2::"pg_catalog"."int2")::"int8", "round"(1.25, 1)"#,
    )
    .unwrap();
    assert_eq!(result.fields[0].name, "abs");
    assert_eq!(result.fields[0].ty, sql::Type::Int8);
    assert_eq!(result.fields[1].name, "round");
    assert_eq!(result.fields[1].ty, sql::Type::Numeric);
    for (sql, code) in [
        (r#"select "ABS"(1)"#, "42883"),
        (r#"select 1::"INT2""#, "42704"),
        (r#"select 1::"public"."int2""#, "42704"),
        (r#"select "generate_series"(null,null)"#, "42725"),
    ] {
        assert_eq!(step(&mut core, &mut session, sql).err().unwrap().code, code);
    }
}

#[test]
fn explicit_schema_never_falls_back_to_builtin_names() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create schema east").unwrap();
    for (sql, code) in [
        ("select east.abs(-1)", "42883"),
        (r#"select "east".generate_series(null,null)"#, "42883"),
        (r#"select "EAST".abs(-1)"#, "3F000"),
        ("select cast(1 as east.int4)", "42704"),
        (r#"select 1::"east"."int4""#, "42704"),
        ("select 1::missing.int4", "3F000"),
        ("select 1::east.", "42601"),
        ("select missing.abs(1,)", "42601"),
    ] {
        let diagnostic = step(&mut core, &mut session, sql).err().unwrap();
        assert_eq!(diagnostic.code, code, "{sql}");
    }
}

#[test]
fn schema_numeric_overloads_respect_types_nulls_and_ambiguity() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut result = step(
        &mut core,
        &mut session,
        "select abs(-7::integer), abs(-3.25::numeric)::text, abs(null::bigint)",
    )
    .unwrap();
    assert_eq!(result.fields[0].name, "abs");
    assert_eq!(result.fields[1].name, "abs");
    let mut buf = [vec![]];
    assert_eq!(result.pull_rows(&mut buf).unwrap(), Some(1));
    assert_eq!(
        buf[0],
        [
            sql::Scalar::Integer(7),
            sql::Scalar::Text("3.25".into()),
            sql::Scalar::Null
        ]
    );
    for (query, code) in [
        ("select pg_catalog.round()", "42883"),
        ("select abs(true)", "42883"),
        ("select abs(1,2)", "42883"),
        ("select abs(null)", "0A000"),
        ("select generate_series(null,null)", "42725"),
        ("select generate_series(1,2)", "0A000"),
        ("select abs('-9223372036854775808'::bigint)", "22003"),
    ] {
        assert_eq!(
            step(&mut core, &mut session, query).err().unwrap().code,
            code,
            "{query}"
        );
    }
}

#[test]
fn expired_snapshot_discards_uncommitted_search_path() {
    let mut core = Core::default();
    let mut s = Session::default();
    for q in [
        "create schema east",
        "set search_path = east",
        "create table t(v int)",
        "insert into t values(7)",
        "begin isolation level repeatable read",
        "select v from t",
        "set search_path = public",
    ] {
        step(&mut core, &mut s, q).unwrap();
    }
    let bytes = core.checkpoint(core.checkpoint_size()).unwrap();
    let mut restarted = Core::restore(core.applied, &bytes).unwrap();
    assert_eq!(
        step(&mut restarted, &mut s, "select v from t")
            .err()
            .unwrap()
            .code,
        "08003"
    );
    assert_eq!(
        step(&mut restarted, &mut s, "select v from t")
            .unwrap()
            .collect_rows(),
        [7]
    );
}

#[test]
fn dump_settings_only_accept_enforced_values() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (name, value, unsupported) in [
        ("statement_timeout", "0", "1"),
        ("idle_in_transaction_session_timeout", "0", "1"),
        ("transaction_timeout", "0", "1"),
        ("client_encoding", "UTF8", "LATIN1"),
        ("standard_conforming_strings", "on", "off"),
    ] {
        for (command, tag) in [
            (format!("SET {name} = {value}"), "SET"),
            (format!("SET SESSION {name} TO '{value}'"), "SET"),
            (format!("SET {name} TO DEFAULT"), "SET"),
            (format!("RESET {name}"), "RESET"),
        ] {
            assert_eq!(step(&mut core, &mut session, &command).unwrap().tag, tag);
        }
        let show = step(&mut core, &mut session, &format!("SHOW {name}")).unwrap();
        assert_eq!(show.text.as_deref(), Some(value));
        for sql in [
            format!("SET {name} = {unsupported}"),
            format!("SET {name} TO '{unsupported}'"),
        ] {
            assert_eq!(
                step(&mut core, &mut session, &sql).err().unwrap().code,
                "0A000"
            );
        }
    }
}

#[test]
fn set_config_respects_empty_path_and_transaction_outcome() {
    let mut core = Core::default();
    let mut s = Session::default();
    for sql in [
        "SET default_table_access_method = 'HEAP'",
        "SET default_table_access_method = 'default'",
        "SET statement_timeout = 'default'",
    ] {
        assert_eq!(step(&mut core, &mut s, sql).err().unwrap().code, "0A000");
    }
    step(&mut core, &mut s, "SET default_table_access_method = HEAP").unwrap();
    step(&mut core, &mut s, "SET SESSION search_path = ''").unwrap();
    assert_eq!(s.path(&core.heap.lock().unwrap()).next(), None);
    step(&mut core, &mut s, "RESET search_path").unwrap();
    let clear = "SELECT pg_catalog.set_config('search_path', '', false)";
    for sql in [
        "create schema t",
        "create table t(v int)",
        "begin isolation level repeatable read",
    ] {
        step(&mut core, &mut s, sql).unwrap();
    }
    let result = step(&mut core, &mut s, clear).unwrap();
    assert!(s.transaction.snapshot.is_some());
    assert_eq!(result.tag, "SELECT 1");
    assert_eq!(result.text.as_deref(), Some(""));
    assert_eq!(
        step(&mut core, &mut s, "select * from t")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    step(&mut core, &mut s, "rollback").unwrap();
    step(&mut core, &mut s, "select * from t").unwrap();
    for sql in ["begin", clear, "commit", "select * from public.t"] {
        step(&mut core, &mut s, sql).unwrap();
    }
    assert_eq!(
        step(&mut core, &mut s, "create table u(v int)")
            .err()
            .unwrap()
            .code,
        "3F000"
    );
    step(
        &mut core,
        &mut s,
        "select pg_catalog.set_config('search_path','public',false)",
    )
    .unwrap();
    step(&mut core, &mut s, "select * from t").unwrap();
    for sql in [
        "select pg_catalog.set_config('search_path',public,false)",
        "select pg_catalog.set_config('search_path','public',true)",
        "select pg_catalog.set_config('other','public',false)",
    ] {
        assert!(sql::parse(sql).is_err());
    }
    for path in ["a b", "a''b", "public,", "MixedCase", "\"MixedCase\""] {
        let sql = format!("select pg_catalog.set_config('search_path','{path}',false)");
        assert_eq!(step(&mut core, &mut s, &sql).err().unwrap().code, "0A000");
    }
}

#[test]
fn dump_parameters_commit_and_restore_session_values() {
    let mut core = Core::default();
    let mut s = Session::default();
    for (name, value, default, expected) in [
        ("DateStyle", "ISO", "ISO, MDY", "ISO, MDY"),
        ("IntervalStyle", "postgres", "postgres", "postgres"),
        ("xmloption", "content", "content", "content"),
        ("default_tablespace", "''", "", ""),
        ("default_table_access_method", "heap", "heap", "heap"),
        ("check_function_bodies", "false", "on", "off"),
        ("row_security", "off", "on", "off"),
        ("synchronize_seqscans", "off", "on", "off"),
        ("client_min_messages", "warning", "notice", "warning"),
        ("extra_float_digits", "3", "1", "3"),
    ] {
        let show = format!("SHOW {name}");
        let set = format!("SET {name} TO {value}");
        let reset = format!("RESET {name}");
        let check = |core: &mut Core, s: &mut Session, expected| {
            let out = step(core, s, &show).unwrap();
            assert_eq!(out.fields[0].name, name);
            assert_eq!(out.text.as_deref(), Some(expected));
        };
        check(&mut core, &mut s, default);
        for cmd in ["begin", &set, "savepoint s", &reset, "rollback to s"] {
            step(&mut core, &mut s, cmd).unwrap();
        }
        check(&mut core, &mut s, expected);
        step(&mut core, &mut s, "commit").unwrap();
        check(&mut core, &mut s, expected);
        check(&mut core, &mut Session::default(), default);
        for cmd in ["begin", &reset, "rollback"] {
            step(&mut core, &mut s, cmd).unwrap();
        }
        check(&mut core, &mut s, expected);
        step(&mut core, &mut s, &reset).unwrap();
        check(&mut core, &mut s, default);
        step(&mut core, &mut s, &set).unwrap();
        check(&mut core, &mut s, expected);
        step(&mut core, &mut s, &format!("SET {name} = DEFAULT")).unwrap();
        check(&mut core, &mut s, default);
        assert_eq!(
            step(&mut core, &mut s, &format!("SET {name} TO 'unavailable'"))
                .err()
                .unwrap()
                .code,
            "0A000"
        );
    }
    for sql in [
        "SET row_security TO true",
        "SET check_function_bodies TO 'FALSE'",
        "SET DateStyle TO 'ISO'",
        "SET standard_conforming_strings TO TRUE",
    ] {
        step(&mut core, &mut s, sql).unwrap();
    }
}

#[test]
fn dump_settings_preserve_table_privileges() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    step(&mut core, &mut owner, "create table t(v int)").unwrap();
    step(&mut core, &mut reader, "SET row_security = off").unwrap();
    step(&mut core, &mut reader, "SET search_path = ''").unwrap();
    for sql in ["select * from public.t", "insert into public.t values(1)"] {
        assert_eq!(
            step(&mut core, &mut reader, sql).err().unwrap().code,
            "42501"
        );
    }
    access_step(&mut core, &mut owner, "grant select on t to reader", 2);
    step(&mut core, &mut reader, "select * from public.t").unwrap();
}

#[test]
fn dump_parameters_reject_bad_tokens_at_their_character_positions() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "SET SESSION \"client_encoding\" = $$UTF8$$",
        "SET default_table_access_method = $tag$heap$tag$",
        "SET row_security TO 'off'",
        "SET SESSION row_security TO DEFAULT",
        "SELECT pg_catalog.set_config('search_path',$π$public$π$,false)",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    assert_eq!(
        step(&mut core, &mut session, "SHOW \"row_security\"")
            .unwrap()
            .text
            .as_deref(),
        Some("on")
    );
    for (before, token) in [
        ("SET /* π */ statement_timeout = ", ""),
        ("SET SESSION row_security TO ", ";"),
        ("SET statement_timeout = ", ")"),
        ("SET row_security = on ", "junk"),
        ("SET SESSION client_encoding = 'UTF8' ", "junk"),
        ("SELECT pg_catalog.set_config('search_path', '', ", ""),
        ("SELECT pg_catalog.set_config('search_path', '', ", ")"),
        ("SELECT pg_catalog.set_config('search_path', '', false", ";"),
    ] {
        let error = sql::parse(&format!("{before}{token}")).err().unwrap();
        assert_eq!(
            (error.code, error.position),
            ("42601", before.chars().count() + 1)
        );
    }
    for sql in [
        "SET extra_float_digits TO -1",
        "SET DateStyle TO ISO, DMY",
        "SET SESSION row_security TO 'not-a-bool'",
        "SET SESSION client_encoding TO 'LATIN1'",
        "SET SESSION statement_timeout TO 7",
    ] {
        assert_eq!(sql::parse(sql).err().unwrap().code, "0A000", "{sql}");
    }
    for sql in [
        "SET row_security TO $1",
        "SET default_table_access_method = $tag$HEAP$tag$",
        "SET client_encoding TO 'UTF8''junk'",
        "SELECT pg_catalog.set_config('search_path',$1,false)",
        "SELECT pg_catalog.set_config('search_path','public',true)",
    ] {
        assert!(sql::parse(sql).is_err(), "{sql}");
    }
}
