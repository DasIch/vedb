use super::*;

#[hegel::test]
fn scalar_precedence_and_utf8_errors(tc: TestCase) {
    let [a, b, c] = std::array::from_fn(|_| i32::from(tc.draw(gs::integers::<i16>())));
    let mut core = Core::default();
    let mut session = Session::default();
    for (expr, value) in [
        (format!("{a} + {b} * {c}"), a + b * c),
        (format!("({a} - {b}) * {c}"), (a - b) * c),
        (format!("- ({a} / 2) % 7"), -(a / 2) % 7),
        (format!("{a} - {b} - {c}"), a - b - c),
    ] {
        let sql = format!("SELECT {expr} AS \"π\"\";界\"");
        let result = step(&mut core, &mut session, &sql).unwrap();
        assert_eq!(
            result.fields.first().map(|f| f.name.as_str()),
            Some("π\";界")
        );
        assert_eq!(result.collect_rows(), [value]);
        let error = step(&mut core, &mut session, &format!("{sql} )"))
            .err()
            .unwrap();
        assert_eq!(
            (error.code, error.position),
            ("42601", sql.chars().count() + 2)
        );
    }
}

#[test]
fn quoted_text_and_lexical_settings() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (sql, expected, name) in [
        ("SELECT $$a;π$$;", "a;π", "?column?"),
        ("SELECT $π_1$a;$$--$π_1$ AS Foo", "a;$$--", "foo"),
        (
            "SELECT 'can''t;\\n' \"X\" /* comment /* nested */ ; */ -- ;",
            "can't;\\n",
            "X",
        ),
        (
            "SHOW standard_conforming_strings",
            "on",
            "standard_conforming_strings",
        ),
        ("SHOW client_encoding", "UTF8", "client_encoding"),
        ("SHOW server_encoding", "UTF8", "server_encoding"),
    ] {
        let result = step(&mut core, &mut session, sql).unwrap();
        assert_eq!(result.text.as_deref(), Some(expected));
        assert_eq!(result.fields.first().map(|f| f.name.as_str()), Some(name));
    }
    let alias = "π".repeat(34);
    let result = step(&mut core, &mut session, &format!("select 1 as \"{alias}\"")).unwrap();
    assert_eq!(result.fields[0].name, "π".repeat(31));
}

#[test]
fn scalar_failures_and_limits() {
    let core = Core::default();
    let session = Session::default();
    for (sql, code) in [
        ("SELECT 1 / 0", "22012"),
        ("SELECT 2147483647 + 1", "22003"),
        ("SELECT -2147483648 / -1", "22003"),
        ("SELECT 1 + ;", "42601"),
        ("SELECT (1 + 2", "42601"),
        ("SELECT 42foo", "42601"),
        ("SELECT $tag$unterminated", "42601"),
        ("SELECT 1 AS \"a", "42601"),
        ("SELECT 1 AS \"\"", "42601"),
        ("SELECT 1 AS", "42601"),
        ("SELECT 1 /*", "42601"),
        ("SELECT 1 + π", "42703"),
        ("SELECT $$a;b$$; SELECT 2", "0A000"),
        ("SET standard_conforming_strings = off", "0A000"),
        (&format!("SELECT {}1", "(".repeat(40)), "54001"),
        (&format!("SELECT {}1", "1 + ".repeat(512)), "54000"),
    ] {
        let decision = core.decide(&session, sql, 1);
        assert!(decision.proposal.is_none());
        assert_eq!(decision.reply.err().unwrap().code, code, "{sql}");
    }
}

#[hegel::test]
fn format_epoch_and_commit_damage(tc: TestCase) {
    let value = tc.draw(gs::integers::<i32>());
    let mut core = Core::default();
    let mut s = Session::default();
    step(&mut core, &mut s, "create table t(v int)").unwrap();
    let insert = core
        .decide(&s, format!("insert into t values({value})").as_str(), 3)
        .proposal
        .unwrap();
    let mut checked = redo::stamp(insert.clone(), 0, 42, true);
    assert!(core.apply_committed(2, &checked).is_err());
    core.apply_committed(2, redo::ACTIVATE).unwrap();
    assert!(core.apply_committed(3, redo::ACTIVATE).is_err());
    assert!(
        core.apply_committed(3, &redo::stamp(insert, 0, 42, false))
            .is_err()
    );
    let i = tc.draw(
        gs::integers::<usize>()
            .min_value(9)
            .max_value(checked.len() - 1),
    );
    checked[i] ^= 1;
    assert!(core.apply_committed(3, &checked).is_err());
    checked[i] ^= 1;
    core.apply_committed(3, &checked).unwrap();
    core.apply_committed(4, &redo::fence(42)).unwrap();
    let image = core.checkpoint(core.checkpoint_size()).unwrap();
    assert!(image.starts_with(b"VEC4VEC3"));
    let restored = Core::restore(4, &image).unwrap();
    assert!(restored.activated);
    assert_eq!(restored.commit_floor(), 43);
    assert_eq!(rows(&restored, &s), [value]);
    assert!(Core::restore(0, b"VEC4VEC1").is_err());
}

#[test]
fn replica_rejects_strong_locks_without_waiting_for_a_grant() {
    let mut core = Core::default();
    step(&mut core, &mut Session::default(), "CREATE TABLE t(v int)").unwrap();
    let mut session = Session::replica();
    step(&mut core, &mut session, "BEGIN").unwrap();
    assert!(session.permits_table_lock(sql::Mode::RowShare));
    assert!(!session.permits_table_lock(sql::Mode::AccessExclusive));
    let err = step(&mut core, &mut session, "LOCK TABLE t").err().unwrap();
    assert_eq!(err.code, "25006");
    assert_eq!(session.status(), b'E');
}

#[test]
fn synchronous_commit_accepts_only_the_fixed_policy() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (sql, tag) in [
        ("SET synchronous_commit = on", "SET"),
        ("SET SESSION synchronous_commit TO 'ON'", "SET"),
        ("SET synchronous_commit = DEFAULT", "SET"),
        ("RESET synchronous_commit", "RESET"),
    ] {
        assert_eq!(step(&mut core, &mut session, sql).unwrap().tag, tag);
    }
    for sql in [
        "SET synchronous_commit = off",
        "SET synchronous_commit = 'local'",
        "COMMIT PREPARED 'x'",
        "ROLLBACK PREPARED 'x'",
    ] {
        assert_eq!(
            step(&mut core, &mut session, sql).err().unwrap().code,
            "0A000"
        );
    }
    let result = step(&mut core, &mut session, "SHOW synchronous_commit").unwrap();
    assert_eq!(result.text.as_deref(), Some("on"));
}
