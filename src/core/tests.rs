mod alter;
mod collation;
mod discovery;
mod partition;
mod secondary;
use super::*;
use crate::test_limits::query_steps;
use hegel::{TestCase, generators as gs};

fn step(core: &mut Core, session: &mut Session, sql: &str) -> Result<ResultSet, Diagnostic> {
    let index = core.applied + 1;
    let decision = core.decide(session, sql, index);
    if let Some(redo) = decision.proposal {
        assert!(decision.reply.is_ok());
        core.apply_committed(index, &redo).unwrap();
    }
    *session = decision.session;
    decision.reply
}

fn rows(core: &Core, session: &Session) -> Vec<i32> {
    let read = core.decide(session, "select * from t", core.applied + 1);
    assert!(read.proposal.is_none());
    let mut rows = read.reply.unwrap().collect_rows();
    rows.sort_unstable();
    rows
}

#[test]
fn legacy_literal_names_still_project_the_column() {
    for name in ["true", "false", "null"] {
        let mut core = Core::default();
        let mut session = Session::default();
        let sql = format!("create table t({name} int)");
        assert_eq!(
            step(&mut core, &mut session, &sql).err().unwrap().code,
            "42601"
        );
        // Replay an old autocommit CREATE image with a now-reserved name.
        let page = catalog::empty_page(1, "t", name);
        core.apply_committed(
            1,
            &redo::Command::Image(session.database, 0, &page, None).encode(),
        )
        .unwrap();
        step(&mut core, &mut session, "insert into t values(0)").unwrap();
        step(&mut core, &mut session, "insert into t values(NULL)").unwrap();
        let mut result = step(&mut core, &mut session, &format!("select {name} from t")).unwrap();
        assert_eq!(result.fields[0].name, name);
        let mut buf = [vec![], vec![]];
        for value in [sql::Scalar::Integer(0), sql::Scalar::Null] {
            assert_eq!(result.pull_rows(&mut buf).unwrap(), Some(1));
            assert_eq!(buf[0], [value]);
        }
    }
}

#[hegel::test]
fn proposed_changes_are_invisible_until_apply(tc: TestCase) {
    let value = tc.draw(gs::integers::<i32>());
    let mut core = Core::default();
    let mut writer = Session::default();
    let reader = Session::default();
    step(&mut core, &mut writer, "create table t (v int)").unwrap();
    step(&mut core, &mut writer, "begin").unwrap();
    let sql = format!("insert into t values ({value})");
    let insert = core.decide(&writer, &sql, 2);
    assert_eq!(insert.proposal, core.decide(&writer, &sql, 2).proposal);
    assert!(rows(&core, &writer).is_empty());
    let redo = insert.proposal.unwrap();
    assert!(core.apply_committed(3, &redo).is_err());
    assert_eq!(core.applied, 1);
    core.apply_committed(2, &redo).unwrap();
    assert_eq!(rows(&core, &insert.session), [value]);
    let commit = core.decide(&insert.session, "commit", 3);
    assert!(rows(&core, &reader).is_empty());
    core.apply_committed(3, &commit.proposal.unwrap()).unwrap();
    assert_eq!(rows(&core, &reader), [value]);
}

// Independent oracle: each session accumulates a private list of values.
// It knows nothing about pages, writer IDs, redo bytes or Raft.
#[derive(Default)]
struct Client {
    session: Session,
    private: Option<Vec<i32>>,
    failed: bool,
}

#[hegel::test]
fn two_session_histories(tc: TestCase) {
    let commands = tc.draw(
        gs::vecs(gs::integers::<u8>().max_value(11))
            .min_size(1)
            .max_size(80),
    );
    let mut core = Core::default();
    let mut clients = [Client::default(), Client::default()];
    let mut committed = Vec::new();
    step(&mut core, &mut Session::default(), "create table t (v int)").unwrap();
    for (i, code) in commands.into_iter().enumerate() {
        let client = &mut clients[usize::from(code % 2)];
        let value = i as i32;
        let insert = format!("insert into t values ({value})");
        let sql = [
            "begin",
            &insert,
            "commit",
            "rollback",
            "select missing from t",
            "select v from t",
        ][usize::from(code / 2)];
        let previous = core.checkpoint_size();
        let reply = step(&mut core, &mut client.session, sql);
        match sql {
            "commit" | "rollback" => {
                let commit = sql == "commit" && !client.failed;
                if let Some(writes) = client.private.take()
                    && commit
                {
                    committed.extend(writes);
                }
                client.failed = false;
                assert_eq!(
                    reply.unwrap().tag,
                    if commit { "COMMIT" } else { "ROLLBACK" }
                );
            }
            _ if client.failed => assert_eq!(reply.err().unwrap().code, "25P02"),
            "select missing from t" => {
                assert_eq!(reply.err().unwrap().code, "42703");
                client.failed = client.private.is_some();
            }
            "begin" => {
                reply.unwrap();
                client.private.get_or_insert_default();
            }
            "select v from t" => {
                reply.unwrap();
            }
            _ => {
                reply.unwrap();
                client
                    .private
                    .as_mut()
                    .unwrap_or(&mut committed)
                    .push(value);
            }
        }
        let image = core.checkpoint(u64::MAX).unwrap();
        assert_eq!(core.checkpoint_size(), image.len() as u64);
        assert!(core.checkpoint_size() <= previous + Core::MAX_CHECKPOINT_GROWTH);
        core = Core::restore(core.applied, &image).unwrap();
        for client in &clients {
            if client.failed {
                assert_eq!(client.session.status(), b'E');
                continue;
            }
            assert_eq!(
                client.session.status(),
                if client.private.is_some() { b'T' } else { b'I' }
            );
            let mut expected = committed.clone();
            expected.extend(client.private.iter().flatten());
            expected.sort_unstable();
            assert_eq!(rows(&core, &client.session), expected);
        }
    }
}

#[test]
fn visibility_survives_page_rollover_and_later_full_images() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    step(&mut core, &mut a, "create table t (v int)").unwrap();
    step(&mut core, &mut a, "begin").unwrap();
    // Fill the first page with provisional rows and spill onto the second.
    for _ in 0..=(SIZE - HEADER) / 6 {
        step(&mut core, &mut a, "insert into t values (1)").unwrap();
    }
    assert_eq!(core.heap.lock().unwrap().pages.len(), 2);
    step(&mut core, &mut b, "insert into t values (2)").unwrap();
    assert_eq!(rows(&core, &b), [2]);
    step(&mut core, &mut a, "rollback").unwrap();
    step(&mut core, &mut b, "insert into t values (3)").unwrap();
    assert_eq!(rows(&core, &a), [2, 3]);
}

#[test]
fn same_named_tables_are_isolated_across_replay() {
    let mut core = Core::default();
    let mut recovered = Core::default();
    let mut sessions = [Session::default(), Session::new(DatabaseId(1))];
    for (db, sql) in [
        (0, "create table t(v int)"),
        (1, "create table t(v int)"),
        (1, "begin"),
        (1, "insert into t values (22)"),
        (0, "insert into t values (11)"),
        (1, "commit"),
    ] {
        let index = core.applied + 1;
        let decision = core.decide(&sessions[db], sql, index);
        decision.reply.unwrap();
        sessions[db] = decision.session;
        if let Some(redo) = decision.proposal {
            core.apply_committed(index, &redo).unwrap();
            // Replay the first CREATE in the legacy format without a database prefix.
            let record = if index == 1 {
                let legacy = [&redo[10..18], &redo[19..], b"COMMIT"].concat();
                redo::upgrade(&legacy).unwrap()
            } else {
                redo
            };
            recovered.apply_committed(index, &record).unwrap();
        }
    }
    for db in [&core, &recovered] {
        assert_eq!(rows(db, &sessions[0]), [11]);
        assert_eq!(rows(db, &sessions[1]), [22]);
    }
}

#[test]
fn failed_binding_preserves_writer_until_rollback() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t (v int)").unwrap();
    step(&mut core, &mut session, "begin").unwrap();
    step(&mut core, &mut session, "insert into t values (1)").unwrap();
    let query = "  InSeRt InTo T (MiSsInG) values (2)";
    let failed = core.decide(&session, query, core.applied + 1);
    assert!(failed.proposal.is_none());
    let error = failed.reply.err().unwrap();
    assert_eq!((error.code, error.position), ("42703", 18));
    session = failed.session;
    assert_eq!(session.status(), b'E');
    let blocked = core.decide(&session, "select * from absent", core.applied + 1);
    assert!(blocked.proposal.is_none());
    assert_eq!(blocked.reply.err().unwrap().code, "25P02");
    assert_eq!(
        step(&mut core, &mut session, "commit").unwrap().tag,
        "ROLLBACK"
    );
    assert!(core.unfinished().is_empty());
    assert!(rows(&core, &session).is_empty());
}

#[test]
fn tiny_pulls_keep_one_snapshot_and_release_the_heap() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    step(&mut core, &mut a, "create table t (v int)").unwrap();
    step(&mut core, &mut a, "begin").unwrap();
    for i in 0..700 {
        step(&mut core, &mut a, &format!("insert into t values ({i})")).unwrap();
    }
    step(&mut core, &mut b, "begin").unwrap();
    step(&mut core, &mut b, "insert into t values (700)").unwrap();
    let mut scan = step(&mut core, &mut a, "select * from t").unwrap();
    let mut batch = [0; 3];
    assert_eq!(scan.pull(&mut batch).unwrap(), 3);
    assert_eq!(batch, [0, 1, 2]);
    step(&mut core, &mut b, "commit").unwrap();
    step(&mut core, &mut b, "insert into t values (701)").unwrap();
    let mut expected = 3..700;
    loop {
        let n = scan.pull(&mut batch).unwrap();
        if n == 0 {
            break;
        }
        for &value in &batch[..n] {
            assert_eq!(expected.next(), Some(value));
        }
    }
    assert_eq!(expected.next(), None);
    assert_eq!(scan.pull_step(&mut batch).unwrap(), Some(0));
    assert_eq!(scan.tag, "SELECT 700");
    assert_eq!(Arc::strong_count(&core.heap), 1);
    assert_eq!(rows(&core, &a), (0..702).collect::<Vec<_>>());

    let mut interrupted = step(&mut core, &mut a, "select * from t").unwrap();
    assert_eq!(interrupted.pull(&mut batch).unwrap(), 3);
    assert!(core.heap.try_lock().is_ok());
    drop(interrupted);
    assert_eq!(Arc::strong_count(&core.heap), 1);
}

#[test]
fn checkpoint_preserves_mixed_slot_owners() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t (v int)").unwrap();
    for (value, outcome) in [(1, "commit"), (2, "rollback"), (10, "")] {
        step(&mut core, &mut session, "begin").unwrap();
        step(
            &mut core,
            &mut session,
            &format!("insert into t values ({value})"),
        )
        .unwrap();
        if !outcome.is_empty() {
            step(&mut core, &mut session, outcome).unwrap();
        }
    }
    let bytes = core.checkpoint(u64::MAX).unwrap();
    assert!(core.checkpoint(bytes.len() as u64 - 1).is_err());
    let position = core.applied;
    drop(core);
    for outcome in ["commit", "rollback"] {
        let mut restored = Core::restore(position, &bytes).unwrap();
        assert_eq!(restored.checkpoint(bytes.len() as u64).unwrap(), bytes);
        let mut writer = Session {
            state: State::Active(restored.first_open()),
            ..Session::default()
        };
        step(&mut restored, &mut writer, "insert into t values (20)").unwrap();
        assert_eq!(rows(&restored, &Session::default()), [1]);
        step(&mut restored, &mut writer, outcome).unwrap();
        let expected = if outcome == "commit" {
            vec![1, 10, 20]
        } else {
            vec![1]
        };
        assert_eq!(rows(&restored, &Session::default()), expected);
    }
}

#[test]
fn checkpoint_validates_page_order_and_slot_references() {
    let mut core = Core::default();
    for db in [2, 0, 1] {
        let mut writer = Session::new(DatabaseId(db));
        step(&mut core, &mut writer, "create table t (v int)").unwrap();
        step(&mut core, &mut writer, "begin").unwrap();
        step(
            &mut core,
            &mut writer,
            &format!("insert into t values ({db})"),
        )
        .unwrap();
        step(&mut core, &mut writer, "commit").unwrap();
    }
    let bytes = core.checkpoint(u64::MAX).unwrap();
    let restore = |image: &[u8]| Core::restore(core.applied, image);
    let restored = restore(&bytes).unwrap();
    for db in 0..3 {
        assert_eq!(rows(&restored, &Session::new(DatabaseId(db))), [db as i32]);
    }
    for end in [0, 35, 36 + SIZE, bytes.len() - 1] {
        assert!(restore(&bytes[..end]).is_err());
    }
    // Damage the version, first page ID, and each field of the final owner record.
    for offset in [
        3,
        36 + 10,
        bytes.len() - 24,
        bytes.len() - 16,
        bytes.len() - 8,
    ] {
        let mut bad = bytes.clone();
        bad[offset] = 255;
        assert!(restore(&bad).is_err());
    }
}

#[test]
fn checkpoint_preserves_time_floor_and_later_proof_is_validated() {
    let mut core = Core::default();
    let session = Session::default();
    let create = core
        .decide(&session, "create table t (v int)", 1)
        .proposal
        .unwrap();
    let timed = redo::stamp(create, 0, 100, false);
    core.apply_committed(1, &timed).unwrap();
    let floor = core.last_time;
    assert!(floor > 0);
    let mut restored = Core::restore(1, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(restored.last_time, floor);
    let insert = restored
        .decide(&session, "insert into t values (1)", 2)
        .proposal
        .unwrap();
    assert!(restored.apply_committed(2, &insert).is_err());
    let mut record = redo::stamp(insert, floor, 10, false);
    record[1..9].copy_from_slice(&(floor - 1).to_le_bytes());
    assert!(restored.apply_committed(2, &record).is_err());
    let unknown = redo::stamp(outcome(1, true), floor, floor + 1, false);
    assert!(restored.apply_through(2, &unknown, Some(floor)).is_err());
    record[1..9].copy_from_slice(&(floor + 1).to_le_bytes());
    assert!(!restored.apply_through(2, &record, Some(floor)).unwrap());
    assert_eq!(restored.applied, 1);
    assert_eq!(restored.last_time, floor);
    assert!(rows(&restored, &session).is_empty());
}

#[test]
fn legacy_base_accepts_first_timed_write() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t (v int)").unwrap();
    let image = core.checkpoint(u64::MAX).unwrap();
    let legacy = [b"VEC1".as_slice(), &image[12..]].concat();
    let mut restored = Core::restore(1, &legacy).unwrap();
    assert_eq!(restored.last_time, 0);
    let insert = restored
        .decide(&session, "insert into t values (1)", 2)
        .proposal
        .unwrap();
    restored
        .apply_committed(2, &redo::stamp(insert, 0, 42, false))
        .unwrap();
    assert_eq!(restored.last_time, 42);
    assert_eq!(rows(&restored, &session), [1]);
}

#[test]
fn reject_invalid_fence_labels_and_lengths() {
    let mut core = Core::default();
    let mut image = core.checkpoint(u64::MAX).unwrap();
    image[..4].copy_from_slice(b"VEC3");
    for time in [0, u64::MAX] {
        assert!(core.apply_committed(1, &redo::fence(time)).is_err());
        image[4..12].copy_from_slice(&time.to_le_bytes());
        assert!(Core::restore(0, &image).is_err());
    }
    let mut record = redo::fence(1);
    assert!(core.apply_committed(1, &record[..8]).is_err());
    record.push(0);
    assert!(core.apply_committed(1, &record).is_err());
}

#[test]
fn rejected_extensions_leave_the_catalog_unchanged() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "CREATE TABLE t(v int)").unwrap();
    let before = core.heap.lock().unwrap().tables.clone();
    for sql in [
        "CREATE EXTENSION hstore",
        "CREATE EXTENSION IF NOT EXISTS hstore",
    ] {
        step(&mut core, &mut session, "BEGIN").unwrap();
        let decision = core.decide(&session, sql, core.applied + 1);
        assert!(decision.proposal.is_none());
        assert_eq!(decision.reply.err().unwrap().code, "0A000");
        session = decision.session;
        assert_eq!(session.status(), b'E');
        step(&mut core, &mut session, "ROLLBACK").unwrap();
        assert!(core.heap.lock().unwrap().tables == before);
    }
}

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
        (&format!("SELECT {}1", "1 + ".repeat(128)), "54000"),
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
fn catalog_versions_and_scans_survive_rename_and_name_reuse() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    let binding = |core: &Core, s: &Session, name: &str| {
        core.heap
            .lock()
            .unwrap()
            .lookup(s.database, name, s.state.writer())
            .cloned()
    };
    step(&mut core, &mut a, "begin").unwrap();
    step(&mut core, &mut a, "create table t(v int)").unwrap();
    step(&mut core, &mut a, "insert into t values(7)").unwrap();
    let original = binding(&core, &a, "t").unwrap();
    assert!(binding(&core, &b, "t").is_none());
    let mut old = step(&mut core, &mut a, "select * from t").unwrap();
    let mut batch = [0; 1];
    step(&mut core, &mut a, "commit").unwrap();
    for finish in ["rollback", "commit"] {
        step(&mut core, &mut a, "begin").unwrap();
        step(&mut core, &mut a, "alter table t rename to u").unwrap();
        step(&mut core, &mut a, "insert into u values (8)").unwrap();
        let renamed = binding(&core, &a, "u").unwrap();
        assert!(original.relation == renamed.relation && original.version < renamed.version);
        assert!(binding(&core, &a, "t").is_none());
        assert!(binding(&core, &b, "t").as_ref() == Some(&original));
        let image = core.checkpoint(core.checkpoint_size()).unwrap();
        assert!(image.starts_with(b"VEC5"));
        core = Core::restore(core.applied, &image).unwrap();
        assert_eq!(core.checkpoint(u64::MAX).unwrap(), image);
        assert!(binding(&core, &a, "u").as_ref() == Some(&renamed));
        step(&mut core, &mut a, finish).unwrap();
        if finish == "rollback" {
            assert_eq!(rows(&core, &b), [7]);
            assert!(binding(&core, &b, "t").as_ref() == Some(&original));
            assert!(binding(&core, &b, "u").is_none());
        }
    }
    assert_eq!(
        step(&mut core, &mut b, "select * from u")
            .unwrap()
            .collect_rows(),
        [7, 8]
    );
    let suspended = step(&mut core, &mut b, "select * from u").unwrap();
    step(&mut core, &mut a, "drop table u").unwrap();
    step(&mut core, &mut a, "create table u(x int)").unwrap();
    step(&mut core, &mut a, "insert into u values(99)").unwrap();
    assert!(binding(&core, &b, "u").unwrap().relation != original.relation);
    assert_eq!(suspended.collect_rows(), [7, 8]);
    assert_eq!(old.pull(&mut batch).unwrap(), 1);
    assert_eq!(batch, [7]);
    let image = core.checkpoint(u64::MAX).unwrap();
    let mut restored = Core::restore(core.applied, &image).unwrap();
    assert_eq!(
        step(&mut restored, &mut b, "select x from u")
            .unwrap()
            .collect_rows(),
        [99]
    );
    for offset in [4, 12, 20, 28, 29, 37, 45] {
        let mut bad = image.clone();
        bad[offset] = 255;
        assert!(Core::restore(core.applied, &bad).is_err());
    }
}

#[test]
fn stale_catalog_redo_cannot_rebind_after_a_rename_cycle() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(&mut core, &mut s, "create table t(v int)").unwrap();
    let stale = core.decide(&s, "drop table t", 2).proposal.unwrap();
    step(&mut core, &mut s, "alter table t rename to u").unwrap();
    step(&mut core, &mut s, "alter table u rename to t").unwrap();
    assert!(core.apply_committed(4, &stale).is_err());
    assert_eq!(core.applied, 3);
    assert!(rows(&core, &s).is_empty());
}

// A model with two possible names and at most one visible row. The model
// copies a transaction's entire private namespace on successful commit.
#[hegel::test]
fn catalog_histories_across_recovery(tc: TestCase) {
    let actions = tc.draw(
        gs::vecs(gs::integers::<u8>().max_value(7))
            .min_size(1)
            .max_size(32),
    );
    let mut core = Core::default();
    let mut writer = Session::default();
    let mut reader = Session::default();
    let mut committed = None;
    for (i, action) in actions.into_iter().enumerate() {
        let mut private = committed;
        step(&mut core, &mut writer, "begin").unwrap();
        if action & 1 == 0
            && let Some((name, _)) = private.take()
        {
            step(&mut core, &mut writer, &format!("drop table {name}")).unwrap();
        }
        let target = if action & 2 == 0 { "t" } else { "u" };
        match private {
            Some((name, value)) if name != target => {
                step(
                    &mut core,
                    &mut writer,
                    &format!("alter table {name} rename to {target}"),
                )
                .unwrap();
                private = Some((target, value));
            }
            None => {
                step(
                    &mut core,
                    &mut writer,
                    &format!("create table {target}(v int)"),
                )
                .unwrap();
                step(
                    &mut core,
                    &mut writer,
                    &format!("insert into {target} values({i})"),
                )
                .unwrap();
                private = Some((target, i as i32));
            }
            _ => {}
        }
        let bytes = core.checkpoint(core.checkpoint_size()).unwrap();
        core = Core::restore(core.applied, &bytes).unwrap();
        for (session, model) in [(&mut writer, private), (&mut reader, committed)] {
            if let Some((name, value)) = model {
                assert_eq!(
                    step(&mut core, session, &format!("select * from {name}"))
                        .unwrap()
                        .collect_rows(),
                    [value]
                );
            }
            for name in ["t", "u"] {
                assert_eq!(
                    core.heap
                        .lock()
                        .unwrap()
                        .lookup(session.database, name, session.state.writer())
                        .is_some(),
                    model.is_some_and(|(t, _)| t == name)
                );
            }
        }
        if action & 4 == 0 {
            step(&mut core, &mut writer, "commit").unwrap();
            committed = private;
        } else {
            step(&mut core, &mut writer, "rollback").unwrap();
        }
    }
}

#[test]
fn typed_base_preserves_boundaries_nulls_and_snapshot_across_page_growth() {
    use sql::Scalar::{Integer, Null, Text};
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table old(v int)",
        "insert into old values(1)",
        "insert into old values(null)",
        "insert into old values(3)",
        "create table typed(v text)",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    let full = "x".repeat(SIZE - slot(1) - 3);
    step(
        &mut core,
        &mut session,
        &format!("insert into typed values('{full}')"),
    )
    .unwrap();
    let mut scan = step(&mut core, &mut session, "select * from typed").unwrap();
    assert_eq!(
        step(
            &mut core,
            &mut session,
            &format!("insert into typed values('{}')", "x".repeat(12 * 1024 + 1))
        )
        .err()
        .unwrap()
        .code,
        "54000"
    );
    step(&mut core, &mut session, "insert into typed values(null)").unwrap();
    let mut batch = [vec![]];
    assert_eq!(scan.pull_rows(&mut batch).unwrap(), Some(1));
    assert_eq!(batch[0], [Text(full.clone())]);
    assert_eq!(scan.pull_rows(&mut batch).unwrap(), Some(0));
    let image = core.checkpoint(u64::MAX).unwrap();
    let mut restored = Core::restore(core.applied, &image).unwrap();
    assert!(restored.typed_active);
    assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
    for (name, expected) in [
        ("old", vec![Integer(1), Null, Integer(3)]),
        ("typed", vec![Text(full), Null]),
    ] {
        let mut set = step(
            &mut restored,
            &mut session,
            &format!("select * from {name}"),
        )
        .unwrap();
        let mut got = vec![];
        for _ in query_steps() {
            match set.pull_rows(&mut batch).unwrap() {
                Some(0) => break,
                None => continue,
                Some(1) => got.push(batch[0].pop().unwrap()),
                _ => unreachable!(),
            }
        }
        assert_eq!(got, expected);
    }
}

#[test]
fn malformed_typed_page_fails_before_publication() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(v text,b bool)").unwrap();
    let insert = core
        .decide(&session, "insert into t values('a',true)", 2)
        .proposal
        .unwrap();
    for (offset, invalid) in [
        (18, 1),
        (19 + HEADER, 0),
        (19 + SIZE - 1, 2),
        (19 + SIZE - 2, 0xff),
        (19 + SIZE - 3, 0xff),
    ] {
        let mut bad = insert.clone();
        bad[offset] = invalid;
        assert!(core.apply_committed(2, &bad).is_err());
        assert_eq!(core.applied, 1);
    }
    core.apply_committed(2, &insert).unwrap();
}

#[test]
fn typed_projections_and_predicates() {
    use sql::Scalar::{Bool, Bytea, Integer, Null, Text};
    let mut core = Core::default();
    let mut session = Session::default();
    step(
        &mut core,
        &mut session,
        "create table t(a smallint,b int,c bigint,d text,e bytea,f boolean)",
    )
    .unwrap();
    step(
        &mut core,
        &mut session,
        r"insert into t values(-12,23,2147483648,'9','\001\\',true)",
    )
    .unwrap();
    step(
        &mut core,
        &mut session,
        "insert into t(f,a) values('off',null)",
    )
    .unwrap();
    for (q, expected) in [
        (
            r#"select +2, CAST('yes' AS bool), FALSE::text, '3'::int2, NULL::int4, '45'::bigint, 'foo'::bytea AS "ABC""#,
            vec![
                Integer(2),
                Bool(true),
                Text("false".into()),
                Integer(3),
                Null,
                Integer(45),
                Bytea(b"foo".to_vec()),
            ],
        ),
        (
            "select b::bigint as v, cast(d as integer), f::int4, e::text from t where (a<=0 and b>=23) or f is null",
            vec![Integer(23), Integer(9), Integer(1), Text("\\x015c".into())],
        ),
        (
            "select not f, a is null, f and null, f or null, 0::bool from t where f is false",
            vec![Bool(true), Bool(true), Bool(false), Null, Bool(false)],
        ),
        (
            "select a<b,c>b,b<>a, d='9',e from t where f is not false and a!=0",
            vec![
                Bool(true),
                Bool(true),
                Bool(true),
                Bool(true),
                Bytea(vec![1, 92]),
            ],
        ),
        (
            "select null and false, null or true, true or null, not null, null=1, 'a'::text::bytea",
            vec![
                Bool(false),
                Bool(true),
                Bool(true),
                Null,
                Null,
                Bytea(vec![97]),
            ],
        ),
    ] {
        let mut set = step(&mut core, &mut session, q).unwrap();
        let mut batch = [vec![], vec![]];
        assert_eq!(set.pull_rows(&mut batch).unwrap(), Some(1), "{q}");
        assert_eq!(batch[0], expected);
    }
    for (q, code) in [
        ("insert into t(a,a) values(1,2)", "42701"),
        ("create table u(a int,a text)", "42701"),
        ("insert into t(a) values(1,2)", "42601"),
        ("select *", "42601"),
        ("select 'yes'::int", "22P02"),
        ("select 'o'::bool", "22P02"),
        ("select '99999999999999999999'::int8", "22003"),
        ("select 32768::int2", "22003"),
        ("select 2147483648::int4", "22003"),
        ("select 1::bytea", "42846"),
        ("select 1::xyz", "42704"),
        ("select b from t where a", "42804"),
        ("select d = 1 from t", "42883"),
        ("select missing from t", "42703"),
        ("select '1'::int,", "42601"),
        ("select * from t order by b offset 2", "0A000"),
        (r"select '\1234\a'::bytea", "22P02"),
        (r"select '\x0'::bytea", "22023"),
    ] {
        assert_eq!(
            step(&mut core, &mut session, q).err().unwrap().code,
            code,
            "{q}"
        );
    }
}

#[hegel::test]
fn nullable_row_codec_round_trip(tc: TestCase) {
    use sql::Scalar::{Bool, Bytea, Integer, Null, Text};
    let fields = tuple::fields("!sa,ib,lc,td,xe,bf,ig,th,bi").unwrap();
    assert_eq!(
        tuple::descriptor(&fields).unwrap(),
        "!sa,ib,lc,td,xe,bf,ig,th,bi"
    );
    let mut page = catalog::empty_page(1, "#0", "!sa,ib,lc,td,xe,bf,ig,th,bi");
    let mut out = vec![];
    for nulls in tc.draw(gs::vecs(gs::integers::<u16>()).min_size(1).max_size(10)) {
        let bytes = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(64));
        let mut row = vec![
            Integer(tc.draw(gs::integers::<i16>()).into()),
            Integer(tc.draw(gs::integers::<i32>()).into()),
            Integer(tc.draw(gs::integers::<i64>())),
            Text("Σπ".repeat(bytes.len())),
            Bytea(bytes),
            Bool(false),
            Integer(42),
            Text(String::new()),
            Bool(true),
        ];
        for (i, v) in row.iter_mut().enumerate() {
            if nulls & (1 << i) != 0 {
                *v = Null;
            }
        }
        assert!(
            !tuple::Encoded::new(&page, &fields, row.clone())
                .unwrap()
                .append(&mut page)
        );
        out.push(row);
    }
    tuple::validate(&page, 0).unwrap();
    for (i, row) in out.iter().enumerate() {
        assert_eq!(&tuple::inline_fields(&page, i, &fields).unwrap(), row);
    }
}

#[test]
fn filtered_page_yields_before_eof_and_invalid_descriptors_fail_closed() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(a int,b bool)").unwrap();
    for _ in 0..128 {
        step(&mut core, &mut session, "insert into t values(0,null)").unwrap();
    }
    step(&mut core, &mut session, "insert into t values(1,true)").unwrap();
    let mut set = step(
        &mut core,
        &mut session,
        "select -2::int4, +3::int8, b is not unknown from t where b",
    )
    .unwrap();
    let mut buffer = [vec![]];
    assert_eq!(set.pull_rows(&mut buffer).unwrap(), None);
    assert_eq!(set.pull_rows(&mut buffer).unwrap(), Some(1));
    assert_eq!(
        buffer[0],
        [
            sql::Scalar::Integer(-2),
            sql::Scalar::Integer(3),
            sql::Scalar::Bool(true)
        ]
    );
    assert_eq!(set.pull_rows(&mut buffer).unwrap(), Some(0));
    for malformed in ["!", "!zx", "!ia,ta", "!t1", "!ta,", "1"] {
        assert!(tuple::fields(malformed).is_err());
    }
    for (q, code) in [
        ("select -1::text", "42883"),
        ("select 1 is unknown", "42804"),
        ("select 1=2=3", "42601"),
        ("select a from t where a ! = 1", "42601"),
    ] {
        assert_eq!(step(&mut core, &mut session, q).err().unwrap().code, code);
    }
}

fn actor(id: u64) -> Session {
    Session::default().authenticated(RoleId::new(id).unwrap())
}

fn access_step(core: &mut Core, who: &mut Session, sql: &str, role: u64) {
    let request = sql::Query::from(sql).with_grantee(RoleId::new(role).unwrap());
    let index = core.applied + 1;
    let decision = core.decide(who, request, index);
    decision.reply.unwrap();
    core.apply_committed(index, &decision.proposal.unwrap())
        .unwrap();
    *who = decision.session;
}

#[hegel::test]
fn grant_histories_use_committed_access(tc: TestCase) {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    step(&mut core, &mut owner, "create table t(v int)").unwrap();
    let mut select = false;
    let mut insert = false;
    for op in tc.draw(
        gs::vecs(gs::integers::<u8>().max_value(15))
            .min_size(1)
            .max_size(32),
    ) {
        let permission = if op & 1 == 0 { "SELECT" } else { "INSERT" };
        let grant = op & 2 == 0;
        let commit = op & 4 == 0;
        let command = if grant {
            format!("grant {permission} on t to reader")
        } else {
            format!("revoke {permission} on table t from reader")
        };
        step(&mut core, &mut owner, "begin").unwrap();
        access_step(&mut core, &mut owner, &command, 2);
        if op & 8 == 0 {
            let base = core.checkpoint(u64::MAX).unwrap();
            core = Core::restore(core.applied, &base).unwrap();
            assert!(core.access_active);
            assert_eq!(core.checkpoint(u64::MAX).unwrap(), base);
        }
        assert_eq!(
            step(&mut core, &mut reader, "select v from t").is_ok(),
            select
        );
        step(
            &mut core,
            &mut owner,
            if commit { "commit" } else { "rollback" },
        )
        .unwrap();
        if commit {
            if permission == "SELECT" {
                select = grant
            } else {
                insert = grant
            }
        }
        for (sql, allowed) in [
            ("select * from t", select),
            ("insert into t values(19)", insert),
        ] {
            let result = step(&mut core, &mut reader, sql);
            assert_eq!(result.err().map(|e| e.code), (!allowed).then_some("42501"));
        }
    }
}

#[test]
fn access_follows_identity_and_owner() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut admin = Session::default().administrator(RoleId::new(9).unwrap());
    let mut reader = actor(2);
    let mut other = Session::new(DatabaseId(7)).authenticated(owner.role().unwrap());
    for client in [&mut owner, &mut other] {
        step(&mut core, client, "create table t(v int)").unwrap();
    }
    for sql in [
        "alter table t rename to u",
        "grant select on t to public",
        "drop table t",
    ] {
        assert_eq!(
            step(&mut core, &mut reader, sql).err().unwrap().code,
            "42501"
        );
    }
    let change =
        sql::Query::from("alter table t owner to other").with_grantee(reader.role().unwrap());
    assert_eq!(
        core.decide(&owner, change, core.applied + 1)
            .reply
            .err()
            .unwrap()
            .code,
        "42501"
    );
    access_step(
        &mut core,
        &mut owner,
        "grant select,insert on t to reader",
        2,
    );
    step(&mut core, &mut reader, "insert into t values(12)").unwrap();
    assert_eq!(rows(&core, &reader), [12]);
    reader.database = DatabaseId(7);
    assert_eq!(
        step(&mut core, &mut reader, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    reader.database = DatabaseId(0);
    step(&mut core, &mut owner, "alter table t rename to u").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from u")
            .unwrap()
            .collect_rows(),
        [12]
    );
    step(&mut core, &mut owner, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    access_step(&mut core, &mut admin, "alter table u owner to reader", 2);
    assert_eq!(
        step(&mut core, &mut owner, "select * from u")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    step(&mut core, &mut reader, "drop table u").unwrap();
    step(&mut core, &mut owner, "create table u(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from u")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    assert_eq!(
        step(&mut core, &mut owner, "grant all on u to missing")
            .err()
            .unwrap()
            .code,
        "42704"
    );
    step(&mut core, &mut owner, "grant all privileges on t to public").unwrap();
    assert!(rows(&core, &reader).is_empty());
    step(&mut core, &mut owner, "revoke select on t from public").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    step(&mut core, &mut reader, "insert into t values(1)").unwrap();
    let image = core.checkpoint(u64::MAX).unwrap();
    let recovered = Core::restore(core.applied, &image).unwrap();
    assert_eq!(rows(&recovered, &owner), [1]);
    assert_eq!(
        recovered
            .decide(&reader, "select * from t", core.applied + 1)
            .reply
            .err()
            .unwrap()
            .code,
        "42501"
    );
}

#[test]
fn legacy_requires_explicit_assignment_and_invalid_access_fails_closed() {
    let mut core = Core::default();
    let mut dev = Session::default();
    let mut owner = actor(1);
    let mut admin = Session::default().administrator(RoleId::new(9).unwrap());
    step(&mut core, &mut dev, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut dev, "grant insert on t to public")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    assert_eq!(
        step(&mut core, &mut owner, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    access_step(&mut core, &mut admin, "alter table t owner to app", 1);
    assert!(rows(&core, &owner).is_empty());
    assert_eq!(
        step(&mut core, &mut dev, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    for sql in [
        "grant insert on t to public",
        "revoke select on t from public",
        "create table newtable(v int)",
    ] {
        let redo = core.decide(&owner, sql, core.applied + 1).proposal.unwrap();
        for n in 1..redo.len() {
            assert!(
                redo::decode(&redo[..n]).is_err(),
                "accepted truncated {sql} at {n}"
            );
        }
        for (offset, byte) in [(10, 0), (10, 4), (9, 9)] {
            let mut damaged = redo.clone();
            damaged[redo.len() - offset] = byte;
            assert!(redo::decode(&damaged).is_err());
        }
    }
}

#[test]
fn database_incarnations_survive_checkpoints() {
    let mut core = Core::default();
    let mut admin = Session::default();
    step(&mut core, &mut admin, "create database app").unwrap();
    let (old, lease) = core.connect("app").unwrap();
    let mut stale = Session::new(old);
    step(&mut core, &mut stale, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut admin, "drop database app")
            .err()
            .unwrap()
            .code,
        "55006"
    );
    drop(lease);
    step(&mut core, &mut admin, "drop database app").unwrap();
    step(&mut core, &mut admin, "create database app").unwrap();
    let mut restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert!(restored.namespace_active);
    let (new, _lease) = restored.connect("app").unwrap();
    assert!(new != old);
    let mut fresh = Session::new(new);
    step(&mut restored, &mut fresh, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut restored, &mut stale, "insert into t values(3)")
            .err()
            .unwrap()
            .code,
        "08003"
    );
    assert!(rows(&restored, &fresh).is_empty());
}

#[test]
fn database_ddl_requires_idle_administrator_on_primary() {
    let mut core = Core::default();
    let role = RoleId::new(1).unwrap();
    let mut admin = Session::default().administrator(role);
    let mut user = Session::default().authenticated(role);
    let mut replica = Session::replica().administrator(role);
    let create = "create database sandbox";
    let drop = "drop database sandbox";
    for sql in [create, drop] {
        assert_eq!(step(&mut core, &mut user, sql).err().unwrap().code, "42501");
        assert_eq!(
            step(&mut core, &mut replica, sql).err().unwrap().code,
            "25006"
        );
        step(&mut core, &mut admin, "begin").unwrap();
        assert_eq!(
            step(&mut core, &mut admin, sql).err().unwrap().code,
            "25001"
        );
        step(&mut core, &mut admin, "rollback").unwrap();
        step(&mut core, &mut admin, sql).unwrap();
        let code = if sql == create { "42P04" } else { "3D000" };
        assert_eq!(step(&mut core, &mut admin, sql).err().unwrap().code, code);
    }
}

#[hegel::test]
fn update_history_matches_private_and_committed_values(tc: TestCase) {
    let mut core = Core::default();
    let mut writer = Session::default();
    let reader = Session::default();
    step(&mut core, &mut writer, "create table t(v int)").unwrap();
    step(&mut core, &mut writer, "insert into t values(0)").unwrap();
    let mut committed = 0;
    for value in tc.draw(gs::vecs(gs::integers::<i16>()).min_size(1).max_size(8)) {
        step(&mut core, &mut writer, "begin").unwrap();
        let old = step(&mut core, &mut writer, "select * from t").unwrap();
        let value = i32::from(value);
        let sql = format!("update t set v={value} where v={committed}");
        assert_eq!(step(&mut core, &mut writer, &sql).unwrap().tag, "UPDATE 1");
        assert_eq!(rows(&core, &writer), [value]);
        let own = step(&mut core, &mut writer, "select * from t").unwrap();
        step(&mut core, &mut writer, "update t set v=-v::int").unwrap();
        assert_eq!(old.collect_rows(), [committed]);
        assert_eq!(own.collect_rows(), [value]);
        assert_eq!(rows(&core, &reader), [committed]);
        let image = core.checkpoint(core.checkpoint_size()).unwrap();
        core = Core::restore(core.applied, &image).unwrap();
        assert_eq!(rows(&core, &writer), [-value]);
        let outcome = if tc.draw(gs::booleans()) {
            committed = -value;
            "commit"
        } else {
            "rollback"
        };
        step(&mut core, &mut writer, outcome).unwrap();
        assert_eq!(rows(&core, &reader), [committed]);
    }
}

#[test]
fn update_errors_and_corrupt_relocation_leave_the_home_unchanged() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table t(v int)",
        "insert into t values(1)",
        "insert into t values(2)",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    for (sql, code) in [
        ("update t set v=1,v=2", "42601"),
        ("update t set missing=1", "42703"),
        ("update t set v=1 where v", "42804"),
        ("update t set v=1 returning v", "0A000"),
    ] {
        assert_eq!(step(&mut core, &mut session, sql).err().unwrap().code, code);
    }
    let sql = "update t set v=null";
    assert_eq!(
        step(&mut core, &mut Session::replica(), sql)
            .err()
            .unwrap()
            .code,
        "25006"
    );
    let index = core.applied + 1;
    let data = core.decide(&session, sql, index).proposal.unwrap();
    for i in [1, 2, 19, 27, data.len() - 1] {
        let mut bad = data.clone();
        bad[i] = 255;
        assert!(core.apply_committed(index, &bad).is_err());
    }
    assert_eq!(rows(&core, &session), [1, 2]);
    core.apply_committed(index, &data).unwrap();
    assert_eq!(
        step(&mut core, &mut session, "select 1 from t where v is null")
            .unwrap()
            .collect_rows(),
        [1, 1]
    );
}

#[test]
fn batched_update_replays_relocations_under_one_outcome() {
    for outcome in ["commit", "rollback"] {
        let mut core = Core::default();
        let mut writer = Session::default();
        let mut other = Session::default();
        step(&mut core, &mut writer, "create table t(k int,v text)").unwrap();
        for k in 0..4 {
            step(
                &mut core,
                &mut writer,
                &format!("insert into t values({k},'old')"),
            )
            .unwrap();
        }
        let old_keys = |c: &Core| {
            let mut rows = c
                .decide(
                    &Session::default(),
                    "select k from t where v='old'",
                    c.applied + 1,
                )
                .reply
                .unwrap()
                .collect_rows();
            rows.sort_unstable();
            rows
        };
        let query = sql::Query::from(&format!("update t set v='{}' where k<3", "x".repeat(3000)));
        let Some(sql::Action::Update(_, probe)) = query.lock_action(false) else {
            panic!()
        };
        let mut batch = core.decide(&writer, probe, core.applied + 1).reply.unwrap();
        for page in 1..=3 {
            let index = core.applied + 1;
            let decision = core.decide(&writer, query.clone().update_batch(batch), index);
            // Only page two has both an applied writer and a remaining
            // locked home. Do not speculatively rebind pages one or three.
            let continuation = decision.update_continuation(query.clone(), index);
            assert_eq!(continuation.is_some(), page == 2);
            batch = decision.reply.unwrap();
            let redo = decision.proposal.unwrap();
            assert!(redo.len() < SIZE + 128);
            assert_eq!(batch.tag, format!("UPDATE {page}"));
            assert_eq!(batch.has_update_candidates(), page < 3);
            core.apply_committed(index, &redo).unwrap();
            writer = decision.session;
            assert_eq!(writer.status(), b'T');
            if page == 1 {
                // Commit an unrelated row on the same home page while the
                // first relocation is provisional.
                step(&mut core, &mut other, "update t set v='short' where k=3").unwrap();
            }
            core = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
            assert_eq!(old_keys(&core), [0, 1, 2]);
        }
        let index = core.applied + 1;
        let end = core.decide(&writer, outcome, index);
        assert!(end.reply.is_ok());
        assert_eq!(old_keys(&core), [0, 1, 2]);
        let record = redo::stamp(end.proposal.unwrap(), 0, 100, false);
        if outcome == "commit" {
            assert!(!core.apply_through(index, &record, Some(99)).unwrap());
            assert_eq!(old_keys(&core), [0, 1, 2]);
            let mut promoted =
                Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
            promoted.abort_open();
            assert!(promoted.unfinished().is_empty());
            assert_eq!(old_keys(&promoted), [0, 1, 2]);
        }
        assert!(core.apply_through(index, &record, Some(100)).unwrap());
        let restored = Core::restore(index, &core.checkpoint(u64::MAX).unwrap()).unwrap();
        assert_eq!(
            old_keys(&restored),
            if outcome == "commit" {
                vec![]
            } else {
                vec![0, 1, 2]
            }
        );
    }
}

#[test]
fn update_batch_limits_and_embedded_conflicts_are_atomic() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    step(&mut core, &mut a, "create table t(v int)").unwrap();
    for i in 0..65 {
        step(&mut core, &mut a, &format!("insert into t values({i})")).unwrap();
    }
    assert_eq!(
        step(&mut core, &mut a, "update t set v=0")
            .err()
            .unwrap()
            .code,
        "54000"
    );
    step(&mut core, &mut a, "begin").unwrap();
    let sql = "update t set v=9 where v<64";
    assert_eq!(step(&mut core, &mut a, sql).unwrap().tag, "UPDATE 64");
    assert_eq!(step(&mut core, &mut b, sql).err().unwrap().code, "55P03");
    step(&mut core, &mut a, "rollback").unwrap();
    assert_eq!(rows(&core, &b), (0..65).collect::<Vec<_>>());
    assert_eq!(step(&mut core, &mut b, sql).unwrap().tag, "UPDATE 64");
}

#[test]
fn update_rechecks_grants_and_restores_database_scoped_targets() {
    let mut core = Core::default();
    let mut admin = Session::default();
    step(&mut core, &mut admin, "create database app").unwrap();
    let (db, _lease) = core.connect("app").unwrap();
    let mut owner = Session::new(db).authenticated(RoleId::new(1).unwrap());
    let mut user = Session::new(db).authenticated(RoleId::new(2).unwrap());
    for sql in [
        "create table t(v int)",
        "insert into t values(1)",
        "grant select,insert on t to public",
    ] {
        step(&mut core, &mut owner, sql).unwrap();
    }
    let sql = "update t set v=2 where v=1";
    assert_eq!(step(&mut core, &mut user, sql).err().unwrap().code, "42501");
    step(&mut core, &mut owner, "grant all on t to public").unwrap();
    let query = sql::Query::from(sql);
    let Some(sql::Action::Update(_, probe)) = query.lock_action(false) else {
        panic!()
    };
    let homes = core.decide(&user, probe, core.applied + 1).reply.unwrap();
    step(&mut core, &mut owner, "revoke all on t from public").unwrap();
    let denied = core.decide(&user, query.recheck(homes), core.applied + 1);
    assert_eq!(denied.reply.err().unwrap().code, "42501");
    step(&mut core, &mut owner, sql).unwrap();
    let restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(rows(&restored, &owner), [2]);
    assert!(restored.namespace_active && restored.update_active);
}
#[test]
fn sort_limit_snapshot_and_budget() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut sql = |query: &str| step(&mut core, &mut session, query);
    sql("create table t(a int,b text)").unwrap();
    for x in ["5", "null", "1", "3", "2"] {
        sql(&format!("insert into t values({x},'{x}')")).unwrap();
    }
    let mut scan = sql("select a as k from t order by k asc nulls last limit 3").unwrap();
    assert_eq!(
        scan.ordering,
        [sql::SortKey {
            fold_ascii: false,
            slot: 0,
            descending: false,
            nulls_first: false
        }]
    );
    sql("insert into t values(0,'0')").unwrap();
    sql("update t set a=4 where a=1").unwrap();
    let mut buffer = [0; 4];
    assert_eq!(scan.pull(&mut buffer).unwrap(), 3);
    assert_eq!(&buffer[..3], &[1, 2, 3]);
    assert_eq!(scan.pull(&mut buffer).unwrap(), 0);
    assert_eq!(scan.tag, "SELECT 3");
    let scan = sql("select b::int from t order by a desc nulls last limit 2").unwrap();
    assert!(scan.ordering.is_empty());
    assert_eq!(scan.collect_rows(), [5, 1]);
    assert_eq!(sql("select a from t limit 1").unwrap().collect_rows(), [5]);
    assert!(sql("select 1 limit 0").unwrap().collect_rows().is_empty());
    assert!(
        sql("select a from t order by a limit 0")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    for q in [
        "select a,a from t order by a limit 1",
        "select a,a from t group by a order by a limit 1",
        "select t.a,a from t group by t.a order by T.a limit 1",
    ] {
        assert_eq!(
            grouped(sql(q).unwrap()).unwrap(),
            [vec![sql::Scalar::Integer(0); 2]]
        );
    }
    for (q, code) in [
        ("select * from t order by a nulls bad", "42601"),
        ("select * from t order by absent", "42703"),
        ("select a from t order by other.a", "42P01"),
        (
            "select count(*),count(a) from t group by a order by count",
            "42702",
        ),
        ("select * from t limit -9223372036854775808", "2201W"),
        ("select * from t limit -9223372036854775809", "22003"),
        ("select a,b as a from t order by a", "42702"),
        ("select a::text as k from t order by k", "0A000"),
        ("select * from t limit -1", "2201W"),
        ("select * from t limit", "42601"),
        ("select * from t limit 9223372036854775808", "22003"),
    ] {
        assert_eq!(sql(q).err().unwrap().code, code);
    }
    for i in 1..=35 {
        sql(&format!("insert into t values({i},'{}')", "a".repeat(3500))).unwrap();
    }
    let mut scan = sql("select a from t order by a limit 1").unwrap();
    let mut buffer = [vec![]];
    let outcome = (0..100)
        .map(|_| scan.pull_rows(&mut buffer))
        .find(|x| !matches!(x, Ok(None)))
        .expect("sort did not terminate");
    assert_eq!(outcome.unwrap(), Some(1));
    assert_eq!(buffer[0], [sql::Scalar::Integer(0)]);
    drop(scan);
    assert_eq!(
        sql("select a from t where a=0 order by a nulls first limit all")
            .unwrap()
            .collect_rows(),
        [0]
    );
}

#[hegel::test]
fn sequence_ranges_are_disjoint_and_end_at_cache_or_type_boundary(tc: TestCase) {
    let step = i64::from(tc.draw(gs::integers::<i16>())).clamp(-1000, 1000);
    let step = if step == 0 { 1 } else { step };
    let cache = i64::from(tc.draw(gs::integers::<u8>().min_value(1)));
    let start =
        i64::from(tc.draw(gs::integers::<u16>().min_value(1).max_value(32767))) * step.signum();
    let mut allocator =
        sequence::Allocator::new(&format!("!@0/{start}/{step}/{cache};!sv")).unwrap();
    let mut expected = start;
    for _ in 0..10 {
        if i16::try_from(expected).is_err() {
            assert!(allocator.reservation().is_none());
            break;
        }
        let (first, last) = allocator.reservation().unwrap();
        assert_eq!(first, expected);
        for _ in 0..cache {
            if i16::try_from(expected).is_err() {
                break;
            }
            expected += step;
        }
        assert_eq!(last, expected - step);
        allocator.last = Some(last);
    }
}

#[test]
fn sequence_replay_validates_ranges_and_checkpoint() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create sequence s as smallint start 32759 increment by 3 cache 4 no cycle",
    )
    .unwrap();
    step(&mut core, &mut s, "create sequence t").unwrap();
    let sql = "select nextval('s')";
    let pending = core.decide(&s, sql, 3);
    let bytes = pending.proposal.unwrap();
    for n in 1..bytes.len() {
        assert!(redo::decode(&bytes[..n]).is_err());
    }
    let mut damaged = bytes.clone();
    damaged[26] ^= 1;
    assert!(core.apply_committed(3, &damaged).is_err());
    let timed = redo::stamp(bytes, 0, 42, false);
    assert!(!core.apply_through(3, &timed, Some(41)).unwrap());
    core.apply_committed(3, &timed).unwrap();
    assert!(core.apply_committed(4, &timed).is_err());
    s = pending.session;
    for value in [32759, 32762, 32765] {
        assert_eq!(
            step(&mut core, &mut s, sql).unwrap().collect_rows(),
            [value]
        );
    }
    assert_eq!(step(&mut core, &mut s, sql).err().unwrap().code, "2200H");
    let checkpoint = core.checkpoint(core.checkpoint_size()).unwrap();
    assert_eq!(&checkpoint[..4], b"VES1");
    let restored = Core::restore(3, &checkpoint).unwrap();
    assert!(restored.sequence_active);
    assert_eq!(restored.checkpoint(u64::MAX).unwrap(), checkpoint);
    assert_eq!(
        restored.decide(&s, sql, 4).reply.err().unwrap().code,
        "2200H"
    );
    for i in [4, 12, 20, 28, 29] {
        let mut damaged = checkpoint.clone();
        damaged[i] ^= 1;
        assert!(Core::restore(3, &damaged).is_err());
    }
    assert!(Core::restore(3, &checkpoint[62..]).is_err());
}

#[test]
fn sequence_restore_requires_an_aligned_endpoint() {
    for start in [1, -1] {
        let descriptor = format!("!@0/{start}/{}/1;!sv", 5 * start);
        let mut valid = sequence::Allocator::new(&descriptor).unwrap();
        valid.restore(11 * start).unwrap();
        assert_eq!(valid.reservation(), Some((16 * start, 16 * start)));

        let mut fresh = sequence::Allocator::new(&descriptor).unwrap();
        assert!(fresh.restore(12 * start).is_err());
        assert_eq!(fresh.last, None);
        assert_eq!(fresh.reservation(), Some((start, start)));
    }
}

#[test]
fn sequence_and_update_checkpoints_restore_together() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create table t(id int generated by default as identity (cache 3),v int)",
    )
    .unwrap();
    // Two decisions, the independent reservation followed by the row.
    for _ in 0..2 {
        step(&mut core, &mut s, "insert into t(v) values(5)").unwrap();
    }
    step(&mut core, &mut s, "update t set v=6").unwrap();
    assert_eq!(
        step(&mut core, &mut s, "update t set id=null")
            .err()
            .unwrap()
            .code,
        "23502"
    );
    step(
        &mut core,
        &mut s,
        "create table u(id int generated always as identity)",
    )
    .unwrap();
    assert_eq!(
        step(&mut core, &mut s, "update u set id=2")
            .err()
            .unwrap()
            .code,
        "428C9"
    );
    let bytes = core.checkpoint(core.checkpoint_size()).unwrap();
    assert_eq!(&bytes[..8], b"VECUVES1");
    let mut restored = Core::restore(core.applied, &bytes).unwrap();
    assert!(restored.update_active && restored.sequence_active);
    assert_eq!(
        step(&mut restored, &mut s, "select v from t where id=1")
            .unwrap()
            .collect_rows(),
        [6]
    );
    let next = "select nextval('t_id_seq')";
    step(&mut restored, &mut s, next).unwrap();
    assert_eq!(
        step(&mut restored, &mut s, next).unwrap().collect_rows(),
        [4]
    );
}

#[test]
fn numeric_redo_rejects_noncanonical_values_before_publication() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table n(x numeric)").unwrap();
    let insert = core
        .decide(&session, "insert into n values(1.0)", 2)
        .proposal
        .unwrap();
    for payload in [b"01.", b"1e0", b"nan", b"1.x", b"1.\xff"] {
        let mut bad = insert.clone();
        bad[19 + SIZE - 3..19 + SIZE].copy_from_slice(payload);
        assert!(core.apply_committed(2, &bad).is_err());
        assert_eq!(core.applied, 1);
    }
    core.apply_committed(2, &insert).unwrap();
    let restored = Core::restore(2, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert!(restored.numeric_active);
}

#[test]
fn numeric_projection_arithmetic_and_wire_values() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (expr, expected) in [
        ("0.1+0.2", "0.3"),
        ("1.2e3 - .5", "1199.5"),
        ("1.23e-2 * 10", "0.1230"),
        ("1.0/3", "0.33333333333333333333"),
        ("-1.0/6", "-0.16666666666666666667"),
        ("15.5%2", "1.5"),
        ("round(-1.235,2)", "-1.24"),
        ("round(25.0,-1)", "30"),
        ("round(1.0,3)", "1.000"),
        ("round(1.5)", "2"),
        ("round('NaN'::numeric)", "NaN"),
        ("'NaN'::numeric+1", "NaN"),
        ("'NaN'::numeric='NaN'::numeric", "t"),
        ("'NaN'::numeric>100", "t"),
        ("0.00100=1e-3", "t"),
        ("-(1.2+2)", "-3.2"),
        ("(-1.5)::int", "-2"),
        ("cast(3 as decimal)", "3"),
        (
            "'123456789012345678901234567890.00'::numeric",
            "123456789012345678901234567890.00",
        ),
        (
            "1::int2 + 2::int4 * 3::int8 - 7::int / 2::int % 2::int",
            "6",
        ),
    ] {
        let mut set = step(&mut core, &mut session, &format!("select {expr}")).unwrap();
        let mut rows = [vec![]];
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(1), "{expr}");
        assert_eq!(rows[0][0].text(), expected, "{expr}");
    }
    for (expr, words) in [
        ("-12345.6700", vec![3u16, 1, 0x4000, 4, 1, 2345, 6700]),
        ("0.00", vec![0, 0, 0, 2]),
        ("'NaN'::numeric", vec![0, 0, 0xc000, 0]),
        ("0.00001", vec![1, 65534, 0, 5, 1000]),
    ] {
        let mut set = step(&mut core, &mut session, &format!("select {expr}")).unwrap();
        let mut rows = [vec![]];
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(1));
        assert_eq!(
            rows[0][0].binary(sql::Type::Numeric),
            words
                .into_iter()
                .flat_map(u16::to_be_bytes)
                .collect::<Vec<_>>(),
            "{expr}"
        );
    }
}

#[test]
fn numeric_errors_preserve_sqlstate() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (expr, code) in [
        ("1.0/0", "22012"),
        ("1.0%0", "22012"),
        ("1e+", "42601"),
        ("'NaN'::numeric::int", "0A000"),
        ("'x'::numeric", "22P02"),
        ("'1efoo'::numeric", "22P02"),
        ("'1e99999999999999'::numeric", "22003"),
        ("32767.5::int2", "22003"),
        ("1e131073", "22003"),
        ("1e131072", "22003"),
        ("true+true", "42883"),
        ("1::int/0", "22012"),
    ] {
        assert_eq!(
            step(&mut core, &mut session, &format!("select {expr}"))
                .err()
                .unwrap()
                .code,
            code,
            "{expr}"
        );
    }
}

#[test]
fn numeric_updates_keep_exact_values_across_checkpoint() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table n(x numeric)").unwrap();
    step(&mut core, &mut session, "insert into n values(0.10)").unwrap();
    let update = core
        .decide(&session, "update n set x=x+0.20 where x=0.1", 3)
        .proposal
        .unwrap();
    assert!(redo::decode(&update).unwrap().numeric());
    core.apply_committed(3, &update).unwrap();
    let mut restored = Core::restore(3, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert!(restored.numeric_active && restored.update_active);
    let mut result = step(&mut restored, &mut session, "select x from n where x=0.3").unwrap();
    let mut rows = [vec![]];
    assert_eq!(result.pull_rows(&mut rows).unwrap(), Some(1));
    assert_eq!(rows[0][0].text(), "0.30");
}

#[test]
fn civil_time_and_instants_survive_checkpoint_and_zone_changes() {
    let mut core = Core::default();
    let mut client = Session::default();
    for sql in [
        "create table moments (wall timestamp without time zone, moment timestamp with time zone)",
        "begin",
        "set time zone 'Europe/Berlin'",
        "set local timezone to UTC",
        "commit",
        "insert into moments values(timestamp '2024-03-31 02:30',timestamptz '2024-03-31 02:30')",
        "insert into moments values('2024-10-27 02:30:00.1', timestamp $$2024-10-27 02:30:00.1$$::timestamptz)",
        "begin",
        "reset timezone",
        "rollback",
    ] {
        step(&mut core, &mut client, sql).unwrap();
    }
    assert!(core.temporal_active);
    let mut core = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert!(core.temporal_active);
    let mut other = Session::default();
    for (session, zone, expected) in [
        (
            &mut client,
            "Europe/Berlin",
            ["2024-03-31 03:30:00+02", "2024-10-27 02:30:00.1+01"],
        ),
        (
            &mut other,
            "UTC",
            ["2024-03-31 01:30:00+00", "2024-10-27 01:30:00.1+00"],
        ),
    ] {
        assert_eq!(
            step(&mut core, session, "show timezone")
                .unwrap()
                .text
                .as_deref(),
            Some(zone)
        );
        let mut set = step(
            &mut core,
            session,
            "select wall,moment,moment::text,moment::timestamp from moments",
        )
        .unwrap();
        let mut rows = [vec![], vec![]];
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(2));
        for ((row, local), instant) in rows
            .iter()
            .zip(["2024-03-31 02:30:00", "2024-10-27 02:30:00.1"])
            .zip(expected)
        {
            assert_eq!(row[0].text(), local);
            assert_eq!(row[1].text(), instant);
            assert_eq!(row[2].text(), instant);
            assert_eq!(row[3].text(), &instant[..instant.len() - 3]);
        }
    }
}

#[test]
fn timestamp_input_and_diagnostics() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(&mut core, &mut s, "set timezone='UTC'").unwrap();
    for suffix in ["Z", " UTC", "+00", "+00:00", "+0000"] {
        let q = format!("select '2000-01-01 00:00{suffix}'::text::timestamptz");
        let mut set = step(&mut core, &mut s, &q).unwrap();
        let mut row = [vec![]];
        set.pull_rows(&mut row).unwrap();
        assert_eq!(row[0][0].binary(sql::Type::Timestamptz), [0; 8]);
    }
    for (sql, code) in [
        ("select timestamp '2024-02-30'", "22008"),
        ("select timestamptz 'bad'", "22007"),
        ("select timestamptz '2024-10-27 02:30+16'", "22009"),
        (
            "select timestamptz '2024-10-27 02:30 Europe/Nowhere'",
            "22007",
        ),
        ("select timestamptz '2024-10-27 02:30:00.1234567'", "0A000"),
        ("select timestamp '2024-10-27 02:30:00.x'", "22007"),
        ("select timestamp '0000-01-01'", "22008"),
        ("select timestamp with time zone 1", "42601"),
        ("set time zone 'No/Zone'", "22023"),
    ] {
        assert_eq!(
            step(&mut core, &mut s, sql).err().unwrap().code,
            code,
            "{sql}"
        );
    }
}

#[test]
fn numeric_first_column_with_identity_activates_both_formats() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create table t(amount numeric,id bigint generated always as identity)",
    )
    .unwrap();
    assert!(core.numeric_active && core.sequence_active);
    let insert = "insert into t(amount) values(0.30)";
    step(&mut core, &mut s, insert).unwrap();
    step(&mut core, &mut s, insert).unwrap();
    let mut restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert!(restored.numeric_active && restored.sequence_active);
    assert_eq!(
        step(&mut restored, &mut s, "select id from t where amount=0.3")
            .unwrap()
            .collect_rows(),
        [1]
    );
}

#[test]
fn timestamp_identity_reservation_preserves_session_zone() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create table t(moment timestamptz,id bigint generated always as identity)",
    )
    .unwrap();
    assert!(core.temporal_active && core.sequence_active);
    step(&mut core, &mut s, "set time zone 'Europe/Berlin'").unwrap();
    let insert = "insert into t(moment) values('2024-07-01 12:00:00')";
    step(&mut core, &mut s, insert).unwrap();
    step(&mut core, &mut s, insert).unwrap();
    let mut restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert!(restored.temporal_active && restored.sequence_active);
    assert_eq!(
        step(
            &mut restored,
            &mut Session::default(),
            "select id from t where moment='2024-07-01 10:00:00+00'"
        )
        .unwrap()
        .collect_rows(),
        [1]
    );
}

#[test]
fn join_restarts_only_the_inner_cursor_and_preserves_bind_bounds() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "create table a(k int,v text)",
        "create table b(v bigint,k smallint)",
        "insert into a values(1,'x')",
        "insert into a values(1,'y')",
        "insert into a values(null,'z')",
        "insert into b values(7,1)",
        "insert into b values(8,1)",
        "insert into b values(9,null)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    let sql = "select b.v::int from a inner join b on b.k=a.k";
    let query = sql::Query::from(sql);
    assert!(matches!(query.lock_action(false),Some(sql::Action::Join(names)) if names==["a","b"]));
    assert!(query.references_relation());
    let mut set = step(&mut core, &mut user, sql).unwrap();
    assert!(set.is_scan() && set.ordering.is_empty());
    assert_eq!(set.fields[0].name, "v");
    let mut buf = [0];
    assert_eq!(set.pull_step(&mut buf).unwrap(), None);
    assert_eq!(set.pull_step(&mut buf).unwrap(), Some(1));
    assert_eq!(buf, [7]);
    for q in [
        "insert into a values(1,'new')",
        "insert into b values(10,1)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    assert_eq!(set.collect_rows(), [8, 7, 8]);
    let query = "select b.v::int from a as l join b on l.k=b.k where l.v='x'";
    assert_eq!(
        step(&mut core, &mut user, query).unwrap().collect_rows(),
        [7, 8, 10]
    );

    // Larger left input forces the right side to become the physical outer.
    step(&mut core, &mut user, "insert into a values(2,'other')").unwrap();
    assert_eq!(
        step(&mut core, &mut user, query).unwrap().collect_rows(),
        [7, 8, 10]
    );
    let mut explain = step(&mut core, &mut user, &format!("explain analyze {sql}")).unwrap();
    let mut rows = vec![];
    let mut buf = [vec![]];
    for _ in query_steps() {
        match explain.pull_rows(&mut buf).unwrap() {
            None => continue,
            Some(0) => break,
            Some(1) => rows.push(buf[0][0].clone()),
            _ => panic!(),
        }
    }
    assert_eq!(explain.tag, "EXPLAIN");
    assert_eq!(
        rows,
        [
            "Nested Loop expansions=6 estimated rows=1 actual rows=9",
            "Outer Scan on b estimated rows=4 actual rows=4",
            "Inner Scan on a estimated rows=20 actual rows=15",
        ]
        .map(|s| sql::Scalar::Text(s.into()))
    );
    assert_eq!(explain.pull_rows(&mut buf).unwrap(), Some(0));
    let mut error = step(
        &mut core,
        &mut user,
        "select a.v::int from a join b on a.k=b.k",
    )
    .unwrap();
    assert_eq!(error.pull_rows(&mut buf).unwrap(), None);
    assert_eq!(error.pull_rows(&mut buf).unwrap_err().code, "22P02");
}

#[test]
fn join_checks_both_roots_and_rejects_illegal_keys() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    for q in [
        "create table a(k int,v text)",
        "create table b(k int)",
        "grant select on a to public",
    ] {
        step(&mut core, &mut owner, q).unwrap();
    }
    let sql = "select * from a join b on a.k=b.k";
    assert_eq!(
        step(&mut core, &mut reader, sql).err().unwrap().code,
        "42501"
    );
    step(&mut core, &mut owner, "grant select on b to public").unwrap();
    let (_, kind, _) = sql::Query::prepare(sql, None).unwrap();
    assert!(kind == sql::Kind::Read);
    let set = step(&mut core, &mut reader, sql).unwrap();
    assert_eq!(
        set.fields
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["k", "v", "k"]
    );
    step(&mut core, &mut owner, "drop table b").unwrap();
    step(&mut core, &mut owner, "create table b(k int)").unwrap();
    assert!(!set.same_relation(&step(&mut core, &mut owner, sql).unwrap()));
    for (q, state) in [
        ("select k from a join b on a.k=b.k", "42702"),
        ("select z.k from a join b on a.k=b.k", "42P01"),
        ("select * from a join b on a.v=b.k", "42883"),
        ("select * from a join a on a.k=a.k", "42712"),
        ("select * from a join b on a.k=a.k", "0A000"),
        ("select * from a join b on a.k=1", "0A000"),
        ("select * from a join b on a.k>b.k", "0A000"),
        ("explain analyze select * from a", "0A000"),
    ] {
        assert_eq!(
            step(&mut core, &mut owner, q).err().unwrap().code,
            state,
            "{q}"
        );
    }
    assert!(
        step(
            &mut core,
            &mut owner,
            "select x.k from a x join a y on x.k=y.k"
        )
        .unwrap()
        .collect_rows()
        .is_empty()
    );
}

#[hegel::test]
fn join_preserves_each_matching_pair(tc: TestCase) {
    use sql::Scalar::Integer;
    let mut core = Core::default();
    let mut session = Session::default();
    let [a, b] = ["a", "b"].map(|table| {
        step(
            &mut core,
            &mut session,
            &format!("create table {table}(k int,id int)"),
        )
        .unwrap();
        let keys = tc.draw(gs::vecs(gs::integers::<usize>().max_value(3)).max_size(8));
        for (i, &key) in keys.iter().enumerate() {
            let value = ["null", "-1", "0", "1"][key];
            step(
                &mut core,
                &mut session,
                &format!("insert into {table} values({value},{i})"),
            )
            .unwrap();
        }
        keys
    });
    let mut expected = vec![];
    for (i, x) in a.iter().enumerate() {
        for (j, y) in b.iter().enumerate() {
            if *x != 0 && x == y {
                expected.push(vec![Integer(i as i64), Integer(j as i64)]);
            }
        }
    }
    for order in ["a join b", "b join a"] {
        let sql = format!("select a.id,b.id from {order} on b.k=a.k");
        let mut set = step(&mut core, &mut session, &sql).unwrap();
        let mut actual = vec![];
        let mut buffer = [vec![]];
        // At most eight outer rows, eight candidates plus EOF per pass and final EOF.
        for _ in 0..=80 {
            match set.pull_rows(&mut buffer).unwrap() {
                None => continue,
                Some(0) => break,
                Some(1) => actual.push(std::mem::take(&mut buffer[0])),
                _ => unreachable!(),
            }
        }
        assert_eq!(set.tag, format!("SELECT {}", expected.len()));
        actual.sort();
        assert_eq!(actual, expected);
    }
}

#[test]
fn suspended_join_restarts_inner_at_old_version_after_update() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "create table a(k int)",
        "create table b(k int,v int)",
        "insert into a values(1)",
        "insert into a values(1)",
        "insert into b values(1,5)",
        "insert into b values(1,6)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    let sql = "select b.v from a join b on a.k=b.k";
    let mut old = step(&mut core, &mut user, sql).unwrap();
    let mut row = [0];
    assert_eq!(old.pull(&mut row).unwrap(), 1);
    assert_eq!(row, [5]);
    step(&mut core, &mut user, "update b set v=7 where v=6").unwrap();
    assert_eq!(old.collect_rows(), [6, 5, 6]);
    assert_eq!(
        step(&mut core, &mut user, sql).unwrap().collect_rows(),
        [5, 7, 5, 7]
    );
}

#[test]
fn joins_compare_exact_numeric_keys_without_rounding() {
    let mut core = Core::default();
    let mut session = Session::default();
    for q in [
        "create table n(k numeric)",
        "create table i(k bigint)",
        "insert into n values(1.00)",
        "insert into n values(1.01)",
        "insert into i values(1)",
        "insert into i values(2)",
    ] {
        step(&mut core, &mut session, q).unwrap();
    }
    for order in ["n join i", "i join n"] {
        let q = format!("select i.k from {order} on n.k=i.k");
        assert_eq!(
            step(&mut core, &mut session, &q).unwrap().collect_rows(),
            [1]
        );
    }
}

#[test]
fn temporal_joins_keep_the_bind_zone_through_a_clock_fold() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "set time zone 'Europe/Berlin'",
        "create table civil(k timestamp)",
        "create table moments(k timestamptz,id int)",
        "insert into civil values('2025-10-26 02:30:00')",
        "insert into civil values(null)",
        "insert into moments values('2025-10-26 00:30:00+00',1)",
        "insert into moments values('2025-10-26 01:30:00+00',2)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    for order in ["civil join moments", "moments join civil"] {
        let q = format!("select id from {order} on civil.k=moments.k");
        let old = step(&mut core, &mut user, &q).unwrap();
        step(&mut core, &mut user, "set time zone 'UTC'").unwrap();
        assert_eq!(old.collect_rows(), [2]);
        assert!(
            step(&mut core, &mut user, &q)
                .unwrap()
                .collect_rows()
                .is_empty()
        );
        step(&mut core, &mut user, "set time zone 'Europe/Berlin'").unwrap();
    }
}

#[test]
fn identity_descriptor_accepts_63_bytes_and_restores_the_reservation() {
    // A single int4 field is stored as its bare name. Catalog identifiers
    // are ASCII-only, so vary the name independently of the metadata.
    let prefix = "!@-1/7/3/2;";
    let definition = sql::Sequence {
        identity: Some((0, true)),
        start: 7,
        step: 3,
        cache: 2,
    };
    for bytes in [62, 63, 64] {
        let name = "x".repeat(bytes - prefix.len());
        let fields = [sql::Field {
            name: name.clone(),
            ty: sql::Type::Int4,
        }];
        let encoded = sequence::descriptor(&fields, Some(definition));
        if bytes == 64 {
            assert_eq!(encoded.unwrap_err().code, "54000");
            continue;
        }
        let text = encoded.unwrap_or_else(|err| panic!("{bytes}-byte descriptor rejected {err:?}"));
        assert_eq!(text, format!("{prefix}{name}"));
        let (decoded, seq) = sequence::decode(&text).unwrap();
        assert_eq!(decoded, fields);
        assert_eq!(seq.identity, definition.identity);
        assert_eq!((seq.start, seq.step, seq.cache), (7, 3, 2));

        let mut core = Core::default();
        let mut session = Session::default();
        let ddl = format!(
            "create table t({name} int generated always as identity (start 7 increment by 3 cache 2))"
        );
        step(&mut core, &mut session, &ddl).unwrap();
        let next = format!("select nextval('t_{name}_seq')");
        let allocate = |core: &mut Core| {
            let mut session = Session::default();
            // The first decision commits the reservation before issuing a value.
            assert!(step(core, &mut session, &next).unwrap().tag.is_empty());
            step(core, &mut session, &next).unwrap().collect_rows()
        };
        assert_eq!(allocate(&mut core), [7]);
        let checkpoint = core.checkpoint(core.checkpoint_size()).unwrap();
        let mut restored = Core::restore(core.applied, &checkpoint).unwrap();
        // The first reservation included 10, even though only 7 was issued.
        assert_eq!(allocate(&mut restored), [13]);
    }
}

#[test]
fn joins_read_identity_values_without_advancing_the_sequence() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "create table items(id bigint generated always as identity, v int)",
        "create table refs(k int)",
        "insert into refs values(1)",
        // The reservation commits independently before the row insert.
        "insert into items(v) values(42)",
        "insert into items(v) values(42)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    for order in ["items join refs", "refs join items"] {
        let q = format!("select items.v from {order} on items.id=refs.k");
        assert_eq!(step(&mut core, &mut user, &q).unwrap().collect_rows(), [42]);
    }
    assert_eq!(
        step(&mut core, &mut user, "select currval('items_id_seq')")
            .unwrap()
            .collect_rows(),
        [1]
    );
}

#[test]
fn join_diagnostics_mark_the_reference_or_invalid_alias() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in ["create table a(k int)", "create table b(k int)"] {
        step(&mut core, &mut user, q).unwrap();
    }
    for (q, code, position) in [
        ("select a.id from a join b on a.k=b.k", "42703", 8),
        ("select a.k from a join b on a.missing=b.k", "42703", 29),
        ("select * from a as left join b on left.k=b.k", "42601", 20),
        ("select * from a order join b on order.k=b.k", "42601", 23),
        ("select * from a user join b on user.k=b.k", "42601", 17),
    ] {
        let diagnostic = step(&mut core, &mut user, q).err().unwrap();
        assert_eq!(
            (diagnostic.code, diagnostic.position),
            (code, position),
            "{q}"
        );
    }
}

fn grouped(mut set: ResultSet) -> Result<Vec<sql::Row>, Diagnostic> {
    let mut rows = vec![];
    let mut buf = [vec![]];
    for _ in query_steps() {
        match set.pull_rows(&mut buf)? {
            Some(0) => break,
            Some(1) => rows.push(buf[0].clone()),
            None => continue,
            _ => unreachable!(),
        }
    }
    assert_eq!(set.tag, format!("SELECT {}", rows.len()));
    rows.sort();
    Ok(rows)
}

#[test]
fn dense_page_scans_bound_evaluations_across_filters_and_group_buffers() {
    use sql::Scalar::{Integer, Null};

    // The spill directory holds 128 keys. Even starting full, one step
    // can seal at most one directory if it visits at most 128 visible
    // rows on one page. Smaller evaluation budgets are safe too.
    const MAX_EVALUATIONS: usize = 128;
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k smallint)");
    for _ in 0..129 {
        run("insert into t values(null)");
        run("insert into t values(1)");
    }
    // A distinct final key exposes a dropped partial batch.
    run("insert into t values(2)");

    let mut trace = |query, width| {
        let mut result = run(query);
        let Rows::Scan(scan) = &result.rows else {
            panic!("expected heap scan");
        };
        assert_eq!((scan.pages, scan.last_count), (1, 259));
        let end = scan.last_count;
        let mut buffer = vec![vec![]; width];
        let mut yields = vec![];
        let mut rows = vec![];
        let mut previous = 0;
        let mut check_step = |next: usize| {
            assert!(
                next > previous && next - previous <= MAX_EVALUATIONS,
                "scan advanced from {previous} to {next}"
            );
            previous = next;
        };
        for _ in query_steps() {
            match result.pull_rows(&mut buffer).unwrap() {
                None => {
                    let Rows::Scan(scan) = &result.rows else {
                        panic!("expected heap scan");
                    };
                    // Every slot is visible and neither query uses index pruning,
                    // so the slot delta counts evaluations even with no output.
                    assert!(scan.candidates.is_none());
                    check_step(scan.slot);
                    yields.push(scan.slot);
                }
                Some(0) => break,
                Some(n) => rows.extend_from_slice(&buffer[..n]),
            }
        }
        check_step(end);
        rows.sort();
        (yields, rows)
    };

    let (_, rejected) = trace("select k from t where k+0<0", 1);
    assert!(rejected.is_empty());
    let query = "select k,count(*),count(k) from t group by k";
    let narrow = trace(query, 2);
    assert_eq!(narrow, trace(query, 128));
    assert_eq!(
        narrow.1,
        [
            vec![Null, Integer(129), Integer(0)],
            vec![Integer(1), Integer(129), Integer(129)],
            vec![Integer(2), Integer(1), Integer(1)],
        ]
    );
}

#[test]
fn filtered_projection_compacts_in_order_across_buffer_refills() {
    use sql::Scalar::{Bool, Integer};
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k int,v int)");
    for pair in ["1,null", "2,1", "3,2", "4,null", "5,2", "6,1", "7,2"] {
        run(&format!("insert into t values({pair})"));
    }
    let mut pull = |sql, width, batch| {
        let mut result = run(sql);
        let Rows::Scan(scan) = &result.rows else {
            panic!("expected scan");
        };
        assert_eq!(scan.plan.as_ref().unwrap().can_batch(), batch, "{sql}");
        let mut buffer = vec![vec![]; width];
        let mut rows = vec![];
        for _ in query_steps() {
            match result.pull_rows(&mut buffer).unwrap() {
                Some(0) => break,
                Some(n) => rows.extend_from_slice(&buffer[..n]),
                None => continue,
            }
        }
        rows
    };
    let expected = vec![
        vec![Bool(false), Integer(3)],
        vec![Bool(true), Integer(5)],
        vec![Bool(true), Integer(7)],
    ];
    for width in [1, 2, 3, 4, 5, 128] {
        assert_eq!(pull("select k>3,k from t where v>1", width, true), expected);
        assert_eq!(
            pull("select k>3,k from t where v+0>1", width, false),
            expected
        );
    }
    for sql in [
        "select k>3,k+0 from t where v>1",
        "select k>3,k from t where v>1 order by k",
    ] {
        assert_eq!(pull(sql, 2, false), expected);
    }
    assert_eq!(
        pull("select k>3,k from t where v>1 limit 2", 5, true),
        expected[..2]
    );
    assert_eq!(pull("select k from t", 5, false).len(), 7);
    // Keep the reporting workload in tests/batch_scan.py eligible.
    let report = "select k,count(*),count(v) from t where v > 1 or k is null group by k";
    assert_eq!(pull(report, 2, true).len(), 3);
}

#[test]
fn nullable_group_batches_flush_partial_buffers_without_early_yields() {
    use sql::Scalar::Integer;
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k int,v int)");
    for pair in ["1,null", "2,3", "1,4", "2,null", "1,5"] {
        run(&format!("insert into t values({pair})"));
    }
    let query = "select k,count(*) from t where v is not null group by k";
    let expected = vec![vec![Integer(1), Integer(2)], vec![Integer(2), Integer(1)]];
    // Two full buffers and one remaining row all fit in one page step.
    let mut result = run(query);
    let mut buffer = [vec![], vec![]];
    assert_eq!(result.pull_rows(&mut buffer).unwrap(), Some(2));
    buffer.sort();
    assert_eq!(buffer.as_slice(), expected);
    assert_eq!(result.pull_rows(&mut buffer).unwrap(), Some(0));
    assert_eq!(grouped(run(query)).unwrap(), expected);
    assert_eq!(
        grouped(run(
            "select k,count(*) from t where v>0 and (k=1 or k=2) group by k"
        ))
        .unwrap(),
        expected
    );
    assert_eq!(
        grouped(run("select k,count(*) from t where v+0>0 group by k")).unwrap(),
        expected
    );
}

#[hegel::test]
fn grouped_counts_match_filtered_multisets(tc: TestCase) {
    use sql::Scalar::{Integer, Null};
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k int,v int)");
    let mut rows = vec![];
    for value in tc.draw(gs::vecs(gs::integers::<u8>().max_value(15)).max_size(32)) {
        let k = match value % 4 {
            0 => "NULL".into(),
            n => n.to_string(),
        };
        let v = match value / 4 {
            0 => "NULL".into(),
            n => n.to_string(),
        };
        run(&format!("insert into t values({k},{v})"));
        rows.push((value % 4, value / 4));
    }
    let old = run(
        "select k as key,count(*),count(v) as n,count(k) from t where v is null or v > 1 group by k",
    );
    run("insert into t values(99,99)");
    let mut expected = vec![];
    for k in 0..4 {
        let matches = rows.iter().filter(|&&(key, v)| key == k && v != 1);
        let all = matches.clone().count() as i64;
        if all > 0 {
            let present = matches.filter(|&&(_, v)| v != 0).count() as i64;
            expected.push(vec![
                if k == 0 { Null } else { Integer(k.into()) },
                Integer(all),
                Integer(present),
                Integer(if k == 0 { 0 } else { all }),
            ]);
        }
    }
    assert_eq!(grouped(old).unwrap(), expected);
}

#[test]
fn grouping_spills_distinct_keys_and_combines_repeated_counts() {
    use sql::Scalar::{Integer, Text};
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql);
    run("create table t(k text, v int)").unwrap();
    for (q, code) in [
        ("select * from t group by k", "0A000"),
        ("select k::int from t group by k", "0A000"),
        ("select count(*) from t", "0A000"),
        ("select count(true) from t group by k", "0A000"),
        ("select v from t group by k", "42803"),
        ("select count(x) from t group by k", "42703"),
    ] {
        assert_eq!(run(q).err().unwrap().code, code);
    }
    let q = "select k,count(*) from t group by k";
    for n in (0..128).chain(std::iter::repeat_n(0, 256)) {
        run(&format!("insert into t values('{n:0256}',{n})")).unwrap();
    }
    let mut partial = run(q).unwrap();
    assert_eq!(partial.pull_rows(&mut [vec![]]).unwrap(), None);
    drop(partial);
    let rows = grouped(run(q).unwrap()).unwrap();
    assert_eq!(rows.len(), 128);
    assert_eq!(rows[0], [Text("0".repeat(256)), Integer(257)]);
    run("insert into t values('x',128)").unwrap();
    run(&format!("insert into t values('{:0256}',0)", 0)).unwrap();
    let rows = grouped(run(q).unwrap()).unwrap();
    assert_eq!(rows.len(), 129);
    assert_eq!(rows[0], [Text("0".repeat(256)), Integer(258)]);
    assert_eq!(
        grouped(run("select v from t group by v").unwrap())
            .unwrap()
            .len(),
        129
    );
    assert_eq!(
        grouped(run("select k from t where v=128 group by k").unwrap()).unwrap(),
        [vec![Text("x".into())]]
    );
}

#[test]
fn grouping_spills_excess_key_bytes_even_with_few_groups() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k bytea)");
    for n in 0..=16 {
        run(&format!("insert into t values('{n:02048}')"));
    }
    let q = "select count(*) from t group by k";
    assert_eq!(
        grouped(run(q)).unwrap(),
        vec![vec![sql::Scalar::Integer(1)]; 17]
    );
}

#[test]
fn grouping_numeric_keys_uses_value_equality_and_charges_text_length() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k numeric)");
    for key in ["1.00", "1.0", "1"] {
        run(&format!("insert into t values({key})"));
    }
    let q = "select count(*) from t group by k";
    assert_eq!(grouped(run(q)).unwrap(), [vec![sql::Scalar::Integer(3)]]);
    for n in 10..27 {
        run(&format!("insert into t values('{n}{}')", "0".repeat(2046)));
    }
    run("insert into t values(1.000)");
    let mut expected = vec![vec![sql::Scalar::Integer(1)]; 17];
    expected.push(vec![sql::Scalar::Integer(4)]);
    assert_eq!(grouped(run(q)).unwrap(), expected);
}

#[test]
fn aggregate_join_keeps_duplicate_pairs_and_skips_null_keys() {
    use sql::Scalar::Integer;
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql);
    run("create table a(k int)").unwrap();
    run("create table b(k int,v int)").unwrap();
    for (k, v) in [("1", "4"), ("1", "null"), ("2", "7"), ("null", "9")] {
        run(&format!("insert into a values({k})")).unwrap();
        run(&format!("insert into b values({k},{v})")).unwrap();
    }
    let query = "select x.k,count(*),count(y.v) from a x join b y on x.k=y.k group by x.k";
    assert_eq!(
        grouped(run(query).unwrap()).unwrap(),
        [
            vec![Integer(1), Integer(4), Integer(2)],
            vec![Integer(2), Integer(1), Integer(1)]
        ]
    );
    for (suffix, keys) in [
        ("order by x.k asc limit 2", vec![1, 2]),
        ("order by x.k desc limit 1", vec![2]),
        ("order by k", vec![1, 2]),
    ] {
        let mut result = run(&format!("{query} {suffix}")).unwrap();
        assert_eq!(result.ordering[0].slot, 0);
        let mut row = [vec![]];
        let mut actual = vec![];
        for _ in query_steps() {
            match result.pull_rows(&mut row).unwrap() {
                None => continue,
                Some(0) => break,
                Some(_) => actual.push(row[0][0].clone()),
            }
        }
        assert_eq!(actual, keys.into_iter().map(Integer).collect::<Vec<_>>());
    }
    assert_eq!(
        run(&format!("{query} order by y.v")).err().unwrap().code,
        "42803"
    );
    assert_eq!(
        run("select count(*) from a group by k order by k")
            .err()
            .unwrap()
            .code,
        "0A000"
    );
    assert_eq!(
        run("select x.k from a x join b y on x.k=y.k order by y.v desc nulls last limit 1")
            .unwrap()
            .collect_rows(),
        [2]
    );
    assert_eq!(
        run(&format!("explain analyze {query}")).err().unwrap().code,
        "0A000"
    );
    assert_eq!(
        run(&query.replace("count(y.v)", "count(k)"))
            .err()
            .unwrap()
            .code,
        "42702"
    );
}

#[test]
fn grouping_diagnostics_point_to_offending_token() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(k int,v int)").unwrap();
    for (query, code, position) in [
        ("select count( from t group by k", "42601", 15),
        ("select v,count(*) from t group by k", "42803", 8),
        ("select count(*) from t group by null", "42601", 33),
        ("select count(*) from t group by true", "42601", 33),
    ] {
        let diagnostic = step(&mut core, &mut session, query).err().unwrap();
        assert_eq!((diagnostic.code, diagnostic.position), (code, position));
    }
}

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
        assert!(core.schema_active);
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
    let pin = Arc::downgrade(r.snapshot.as_ref().unwrap());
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
fn deleted_home_respects_cursor_cutoff_recovery_and_rollback() {
    for outcome in ["commit", "rollback"] {
        let mut core = Core::default();
        let mut writer = Session::default();
        let mut reader = Session::default();
        for sql in [
            "create table t(v int)",
            "insert into t values(1)",
            "insert into t values(3)",
            "update t set v=2 where v=3",
        ] {
            step(&mut core, &mut writer, sql).unwrap();
        }
        let query = "select v from t where v>=1";
        let mut old = step(&mut core, &mut reader, query).unwrap();
        let mut buf = [0];
        assert_eq!(old.pull(&mut buf).unwrap(), 1);
        assert_eq!(buf, [1]);
        step(&mut core, &mut writer, "begin").unwrap();
        assert_eq!(
            step(&mut core, &mut writer, "delete from t where v=2")
                .unwrap()
                .tag,
            "DELETE 1"
        );
        assert_eq!(
            step(&mut core, &mut writer, "update t set v=7 where v=2")
                .unwrap()
                .tag,
            "UPDATE 0"
        );
        assert_eq!(
            step(&mut core, &mut writer, "delete from t where v=2")
                .unwrap()
                .tag,
            "DELETE 0"
        );
        assert_eq!(rows(&core, &writer), [1]);
        assert_eq!(rows(&core, &reader), [1, 2]);
        let seed = core.checkpoint(core.checkpoint_size()).unwrap();
        let mut replay = Core::restore(core.applied, &seed).unwrap();
        assert!(replay.delete_active);
        let mut promoted = Core::restore(core.applied, &seed).unwrap();
        promoted.abort_open();
        assert_eq!(rows(&promoted, &reader), [1, 2]);
        let lsn = core.applied + 1;
        let end = core.decide(&writer, outcome, lsn);
        let record = redo::stamp(end.proposal.unwrap(), 0, 100, false);
        if outcome == "commit" {
            assert!(!replay.apply_through(lsn, &record, Some(99)).unwrap());
            assert_eq!(rows(&replay, &reader), [1, 2]);
        }
        assert!(replay.apply_through(lsn, &record, Some(100)).unwrap());
        core.apply_committed(lsn, &record).unwrap();
        assert_eq!(old.collect_rows(), [2]);
        let expected = if outcome == "commit" {
            vec![1]
        } else {
            vec![1, 2]
        };
        for c in [&mut core, &mut replay] {
            assert_eq!(rows(c, &reader), expected);
            assert_eq!(
                step(c, &mut reader, query).unwrap().collect_rows(),
                expected
            );
        }
    }
}

#[test]
fn delete_conflict_and_invalid_tombstone() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    step(&mut core, &mut a, "create table t(v int)").unwrap();
    step(&mut core, &mut a, "insert into t values(1)").unwrap();
    step(&mut core, &mut a, "begin isolation level repeatable read").unwrap();
    step(&mut core, &mut a, "select v from t").unwrap();
    let lsn = core.applied + 1;
    let data = core.decide(&b, "delete from t", lsn).proposal.unwrap();
    for at in [1, 27 + 8, 27 + HEADER] {
        let mut bad = data.clone();
        bad[at] ^= if at == 1 { 2 } else { 1 };
        assert!(core.apply_committed(lsn, &bad).is_err());
    }
    assert_eq!(rows(&core, &a), [1]);
    step(&mut core, &mut b, "delete from t").unwrap();
    assert_eq!(rows(&core, &a), [1]);
    assert!(rows(&core, &b).is_empty());
    assert_eq!(
        step(&mut core, &mut a, "delete from t").err().unwrap().code,
        "40001"
    );
    assert_eq!(
        step(&mut core, &mut Session::replica(), "delete from t")
            .err()
            .unwrap()
            .code,
        "25006"
    );
}

#[test]
fn nested_loop_preserves_outer_order_and_limits_matches() {
    let mut core = Core::default();
    let mut session = Session::default();
    for table in ["a", "b", "c", "d"] {
        step(
            &mut core,
            &mut session,
            &format!("create table {table}(k int,v int)"),
        )
        .unwrap();
        for v in [1, 2] {
            step(
                &mut core,
                &mut session,
                &format!("insert into {table} values (0,{v})"),
            )
            .unwrap();
        }
    }
    let from = "from a join b on a.k=b.k join c on a.k=c.k join d on a.k=d.k";
    let greedy = cfg!(feature = "join-bench") && option_env!("VEDB_JOIN_BENCH") == Some("greedy");
    for (suffix, pushed) in [
        ("order by c.v desc, c.k limit 9", !greedy),
        ("order by c.v desc, a.v limit 9", false),
        ("where c.k=0 order by c.v desc limit 9", false),
    ] {
        let sql = format!("select c.v {from} {suffix}");
        let result = step(&mut core, &mut session, &sql).unwrap();
        let Rows::Join(join) = &result.rows else {
            panic!("expected join")
        };
        assert_eq!(join.outer_sort.is_some(), pushed);
        assert_eq!(result.workspace_bytes(), 128 * 1024);
        assert_eq!(result.collect_rows(), [2, 2, 2, 2, 2, 2, 2, 2, 1]);
    }
}

#[test]
fn outer_sort_requires_safe_keys_and_positive_savings() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table a(k int,v int)",
        "create table b(k int,v int)",
        "create table c(k bigint,v int)",
        "create table d(k int,v text)",
        "insert into a values(1,1)",
        "insert into b values(1,1)",
        "insert into c values(1,1)",
        "insert into d values(1,'x')",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    let mut check = |from: &str, pushed: bool| {
        let sql = format!("select x.k from {from} on x.k=y.k order by x.v");
        let result = step(&mut core, &mut session, &sql).unwrap();
        let Rows::Join(join) = &result.rows else {
            panic!("expected join")
        };
        assert_eq!(join.outer_sort.is_some(), pushed, "{sql}");
        assert_eq!(result.collect_rows(), [1]);
    };
    check("a x join b y", true);
    check("a x join c y", false);
    check("d x join b y", false);
    // Two rows of two fields tie the estimated four-field result.
    for table in ["a", "b"] {
        step(
            &mut core,
            &mut session,
            &format!("insert into {table} values(2,2)"),
        )
        .unwrap();
    }
    let result = step(
        &mut core,
        &mut session,
        "select a.k from a join b on a.k=b.k order by a.v",
    )
    .unwrap();
    let Rows::Join(join) = &result.rows else {
        panic!("expected join")
    };
    assert!(join.outer_sort.is_none());
    assert_eq!(result.collect_rows(), [1, 2]);
}

#[test]
fn savepoint_checkpoint_preserves_catalog_and_visibility() {
    let mut core = Core::default();
    let mut tx = Session::default();
    for sql in [
        "begin",
        "savepoint start_here",
        "create table t(v int primary key)",
        "insert into t values(1)",
        "savepoint inner_s",
        "alter table t rename to u",
        "insert into u values(2)",
        "update u set v=3 where v=1",
    ] {
        step(&mut core, &mut tx, sql).unwrap();
    }
    let image = core.checkpoint(u64::MAX).unwrap();
    core = Core::restore(core.applied, &image).unwrap();
    step(&mut core, &mut tx, "rollback to inner_s").unwrap();
    assert_eq!(rows(&core, &tx), [1]);
    step(&mut core, &mut tx, "insert into t values(3)").unwrap();
    assert_eq!(rows(&core, &tx), [1, 3]);
    step(&mut core, &mut tx, "rollback to start_here").unwrap();
    assert_eq!(
        step(&mut core, &mut tx, "select * from t")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    for sql in [
        "rollback to start_here",
        "create table t(v int primary key)",
        "insert into t values(4)",
        "commit",
    ] {
        step(&mut core, &mut tx, sql).unwrap();
    }
    let image = core.checkpoint(u64::MAX).unwrap();
    core = Core::restore(core.applied, &image).unwrap();
    assert_eq!(rows(&core, &tx), [4]);
}

#[test]
fn savepoint_validates_boundary_and_settings() {
    let unsupported = sql::parse("prepare transaction 'hold'").err().unwrap();
    assert_eq!(unsupported.code, "0A000");
    assert_eq!(
        unsupported.message,
        "prepared transactions are not supported"
    );
    let mut core = Core::default();
    let mut tx = Session::default();
    let mut other = Session::default();
    for s in [&mut tx, &mut other] {
        step(&mut core, s, "begin").unwrap();
        step(&mut core, s, "savepoint s").unwrap();
    }
    for (writer, cut) in [(0, 0), (4, 0), (1, 2), (2, 1), (1, 3)] {
        assert!(
            core.apply_committed(3, &Command::Mark(writer, cut).encode())
                .is_err()
        );
    }
    assert!(redo::decode(&[1, 6]).is_err());
    for sql in [
        "set local lock_timeout='10ms'",
        "savepoint t",
        "set local lock_timeout='20ms'",
    ] {
        step(&mut core, &mut tx, sql).unwrap();
    }
    assert_eq!(tx.lock_timeout(), 20);
    assert_eq!(
        step(&mut core, &mut tx, "release missing")
            .err()
            .unwrap()
            .code,
        "3B001"
    );
    assert_eq!(
        step(&mut core, &mut tx, "savepoint z").err().unwrap().code,
        "25P02"
    );
    step(&mut core, &mut tx, "rollback work to savepoint t").unwrap();
    assert_eq!(tx.lock_timeout(), 10);
    for _ in 2..16 {
        step(&mut core, &mut tx, "savepoint x").unwrap();
    }
    assert_eq!(
        step(&mut core, &mut tx, "savepoint x").err().unwrap().code,
        "54000"
    );
    step(&mut core, &mut tx, "rollback transaction to s").unwrap();
    assert_eq!(tx.lock_timeout(), 0);
    assert_eq!(tx.savepoint_depth(), 1);
    step(&mut core, &mut tx, "commit").unwrap();
    assert_eq!(tx.savepoint_depth(), 0);
}

#[hegel::test]
fn savepoint_history(tc: TestCase) {
    // Independent model copies visible values at each savepoint.
    let mut core = Core::default();
    let mut tx = Session::default();
    let mut expected = Vec::new();
    let mut saved = Vec::new();
    step(&mut core, &mut tx, "create table t(v int primary key)").unwrap();
    step(&mut core, &mut tx, "begin").unwrap();
    let actions = tc.draw(gs::vecs(gs::integers::<u8>().max_value(5)).max_size(32));
    for (i, action) in actions.into_iter().enumerate() {
        let sql = match action {
            0 if saved.len() < 16 => {
                saved.push(expected.clone());
                "savepoint s".to_owned()
            }
            1 if !saved.is_empty() => {
                expected = saved.last().unwrap().clone();
                "rollback to s".to_owned()
            }
            2 if !saved.is_empty() => {
                saved.pop();
                "release s".to_owned()
            }
            3 if !expected.is_empty() => {
                let key = expected.pop().unwrap();
                format!("delete from t where v={key}")
            }
            4 => {
                let image = core.checkpoint(u64::MAX).unwrap();
                core = Core::restore(core.applied, &image).unwrap();
                "select 1".to_owned()
            }
            _ => {
                expected.push(i as i32);
                format!("insert into t values({i})")
            }
        };
        step(&mut core, &mut tx, &sql).unwrap();
        assert_eq!(rows(&core, &tx), expected);
        assert!(rows(&core, &Session::default()).is_empty());
    }
    step(&mut core, &mut tx, "commit").unwrap();
    assert_eq!(rows(&core, &Session::default()), expected);
}

#[test]
fn key_share_rechecks_only_locked_homes_and_rejects_stale_snapshots() {
    for repeatable in [false, true] {
        let mut core = Core::default();
        let mut reader = Session::default();
        let mut writer = Session::default();
        step(
            &mut core,
            &mut writer,
            "create table t(k int primary key,v int)",
        )
        .unwrap();
        step(&mut core, &mut writer, "insert into t values(1,7)").unwrap();
        step(&mut core, &mut writer, "insert into t values(2,8)").unwrap();
        let begin = if repeatable {
            "begin isolation level repeatable read"
        } else {
            "begin"
        };
        step(&mut core, &mut reader, begin).unwrap();
        let query = sql::Query::from("select v from t where k=1 for key share");
        assert!(query.retains_snapshot());
        let Some(sql::Action::KeyShare(name, probe)) = query.lock_action(true) else {
            panic!()
        };
        assert_eq!(name, "t");
        let d = core.decide(&reader, probe, core.applied + 1);
        assert!(d.proposal.is_none());
        let homes = d.reply.unwrap();
        assert_eq!(homes.row_mode(), sql::Mode::RowShare);
        assert_eq!(homes.update_homes().len(), 1);
        step(&mut core, &mut writer, "delete from t where k=1").unwrap();
        step(&mut core, &mut writer, "insert into t values(1,9)").unwrap();
        let current = core.decide(&d.session, query.recheck(homes), core.applied + 1);
        assert!(current.proposal.is_none());
        if repeatable {
            assert_eq!(current.reply.err().unwrap().code, "40001");
        } else {
            assert!(current.reply.unwrap().collect_rows().is_empty());
        }
    }
}

#[test]
fn key_share_admission_and_writer_modes() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create table t(label text,k int unique,v int)",
    )
    .unwrap();
    step(&mut core, &mut s, "insert into t values('a',1,7)").unwrap();
    for (q, mode) in [
        ("update t set k=2", sql::Mode::Exclusive),
        ("delete from t", sql::Mode::Exclusive),
        ("update t set label='b'", sql::Mode::ShareUpdateExclusive),
        ("update t set v=2", sql::Mode::ShareUpdateExclusive),
    ] {
        let Some(sql::Action::Update(_, probe)) = sql::Query::from(q).lock_action(true) else {
            panic!()
        };
        let selection = core.decide(&s, probe, core.applied + 1).reply.unwrap();
        assert_eq!(selection.row_mode(), mode);
        assert_eq!(selection.update_homes().len(), 1);
    }
    let q = "select * from t for key share";
    for (session, code) in [(Session::default(), "0A000"), (Session::replica(), "25006")] {
        assert_eq!(
            core.decide(&session, q, core.applied + 1)
                .reply
                .err()
                .unwrap()
                .code,
            code
        );
    }
    for sql in [
        "select * from t limit 1 for key share",
        "select 1 for key share",
        "select k from t group by k for key share",
    ] {
        assert_eq!(sql::parse(sql).err().unwrap().code, "0A000");
    }
}

#[test]
fn savepoint_checkpoint_rejects_spurious_update_header() {
    let mut core = Core::default();
    let mut tx = Session::default();
    step(&mut core, &mut tx, "begin").unwrap();
    step(&mut core, &mut tx, "savepoint s").unwrap();
    let image = core.checkpoint(u64::MAX).unwrap();
    assert!(Core::restore(core.applied, &image).is_ok());
    let mut invalid = b"VECU".to_vec();
    invalid.extend(image);
    assert!(Core::restore(core.applied, &invalid).is_err());
}

#[test]
fn savepoint_survives_snapshot_pressure_but_expires_with_writer() {
    let mut core = Core::default();
    let mut tx = Session::default();
    step(&mut core, &mut tx, "create table t(v int)").unwrap();
    step(&mut core, &mut tx, "begin isolation level repeatable read").unwrap();
    step(&mut core, &mut tx, "savepoint s").unwrap();
    let pins: Vec<_> = (0..128)
        .map(|_| core.heap.lock().unwrap().pin_snapshot(&core).unwrap())
        .collect();
    assert_eq!(
        step(&mut core, &mut tx, "select * from t")
            .err()
            .unwrap()
            .code,
        "53300"
    );
    drop(pins);
    step(&mut core, &mut tx, "rollback to s").unwrap();
    assert!(
        step(&mut core, &mut tx, "select * from t")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    step(
        &mut core,
        &mut Session::default(),
        "insert into t values(3)",
    )
    .unwrap();
    assert_eq!(
        step(&mut core, &mut tx, "select * from missing")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    step(&mut core, &mut tx, "rollback to s").unwrap();
    assert!(rows(&core, &tx).is_empty());
    core.abort_open();
    assert_eq!(
        step(&mut core, &mut tx, "rollback to s")
            .err()
            .unwrap()
            .code,
        "08003"
    );
    assert_eq!(tx.savepoint_depth(), 0);
}

#[test]
fn savepoint_checkpoint_rejects_foreign_or_future_writer() {
    // The catalog follows the full outcome table during restore. Even
    // an existing writer cannot own an earlier marker or outlive commit.
    let mut heap = Heap::default();
    heap.outcomes.insert(2, Outcome::Committed(4));
    for (lsn, writer) in [(1, 2), (4, 2), (5, 2), (3, 1)] {
        assert_eq!(
            heap.mark(lsn, writer, 0, true),
            Err("invalid savepoint writer")
        );
    }
    assert!(heap.catalog.records.is_empty());
    heap.mark(3, 2, 0, true).unwrap();
    assert_eq!(heap.markers.owner(3), Some(2));
}

#[test]
fn savepoint_names_require_identifiers() {
    for command in ["savepoint", "release", "rollback to"] {
        for name in ["42", "'literal'"] {
            assert!(sql::parse(&format!("{command} {name}")).is_err());
        }
    }
}

mod purge;

#[test]
fn purge_conflict_discards_transaction_and_commit_position() {
    let mut core = Core::default();
    let mut reader = Session::replica();
    step(&mut core, &mut Session::default(), "create table t(v int)").unwrap();
    step(
        &mut core,
        &mut reader,
        "begin isolation level repeatable read",
    )
    .unwrap();
    step(&mut core, &mut reader, "select * from t").unwrap();
    assert!(reader.repeatable && reader.snapshot.is_some());
    reader.last_commit = Some((
        ArchiveSource {
            cluster: 2,
            history: 3,
        },
        core.applied,
    ));
    core.heap.lock().unwrap().purge.floor = core.applied + 1;
    let err = step(&mut core, &mut reader, "select * from t")
        .err()
        .unwrap();
    assert_eq!(err.code, "40001");
    assert_eq!(reader.status(), b'E');
    assert!(!reader.repeatable);
    assert!(reader.last_commit.is_none());
    assert!(reader.snapshot.is_none());
}

#[test]
fn checkpoint_reserves_one_full_update_with_both_format_headers() {
    let page = [0; SIZE];
    let homes = (0..update::MAX_ROWS).map(|id| (id, 0)).collect();
    let record = redo::Command::Update(
        Session::default().database,
        redo::Destination::append(update::MAX_ROWS),
        &page,
        Some(1),
        homes,
    )
    .encode();
    // VEP1 and delete flag, VECU, then the update and its writer outcome.
    let headers = b"VEP1\x01VECU";
    let outcome = [0_u64; 2];
    // Bound a full VEO1 image independently of the reservation formula.
    // The empty image includes the counts and sweep cursor. Each payload
    // adds a generation, ordinal and length, each owner a page/slot pair.
    let mut image = Vec::new();
    overflow::Store::default().write(&mut image);
    let descriptor = size_of::<u64>() + size_of::<u8>() + size_of::<u16>();
    let growth = image.len()
        + overflow::MAX_RECORD
        + usize::from(u8::MAX) * descriptor
        + update::MAX_ROWS * size_of::<[u64; 2]>();
    let reservation = growth + headers.len() + record.len() + size_of_val(&outcome);
    assert_eq!(Core::MAX_CHECKPOINT_GROWTH, reservation as u64);
}

mod overflow_values;

#[test]
fn overflow_null_predicate_reads_the_referenced_payload() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(k int,v text)").unwrap();
    let insert = format!("insert into t values(1,'{}')", "a".repeat(5000));
    step(&mut core, &mut session, &insert).unwrap();
    step(&mut core, &mut session, "insert into t values(2,null)").unwrap();
    for (predicate, expected) in [("is null", 2), ("is not null", 1)] {
        let sql = format!("select k from t where v {predicate}");
        let result = step(&mut core, &mut session, &sql).unwrap();
        assert_eq!(result.collect_rows(), vec![expected]);
    }
}

#[test]
fn unlogged_sweep_only_follows_catalog_changes_with_resident_images() {
    let mut core = Core::default();
    let mut session = Session::default();
    session.set_temp_pool(Arc::new(tokio::sync::Semaphore::new(8 << 20)));
    step(
        &mut core,
        &mut session,
        "create unlogged table stage(k int)",
    )
    .unwrap();
    assert!(!core.heap.lock().unwrap().sweep_local);
    core.publish_local(&mut session);
    for sql in ["insert into stage values(1)", "create table sink(k int)"] {
        step(&mut core, &mut session, sql).unwrap();
        core.publish_local(&mut session);
    }
    assert_eq!(core.local_table_count(), 1);
    step(&mut core, &mut session, "insert into sink values(1)").unwrap();
    assert!(!core.heap.lock().unwrap().sweep_local);
    step(&mut core, &mut session, "drop table stage").unwrap();
    assert!(core.heap.lock().unwrap().sweep_local);
    core.publish_local(&mut session);
    assert_eq!(core.local_table_count(), 0);
}

#[test]
fn unlogged_merged_edits_share_the_new_publication_revision() {
    let mut core = Core::default();
    let pool = Arc::new(tokio::sync::Semaphore::new(16 << 20));
    let mut writer = Session::default();
    let mut peer = Session::default();
    writer.set_temp_pool(pool.clone());
    peer.set_temp_pool(pool);
    for (other, sql) in [
        (false, "create unlogged table stage(k int)"),
        (false, "insert into stage values(1)"),
        (false, "begin isolation level repeatable read"),
        (false, "select k from stage"),
        (true, "insert into stage values(2)"),
        (false, "update stage set k=3 where k=1"),
        (false, "insert into stage values(4)"),
        (false, "commit"),
    ] {
        let session = if other { &mut peer } else { &mut writer };
        step(&mut core, session, sql).unwrap();
        core.publish_local(session);
        if other {
            let heap = core.heap.lock().unwrap();
            let table = heap.local_rows.values().next().unwrap();
            assert_eq!(table.versions.rows[0].revision, 1);
            assert_eq!(table.versions.rows[1].revision, 2);
        }
    }
    let heap = core.heap.lock().unwrap();
    let table = heap.local_rows.values().next().unwrap();
    // The peer's row keeps its revision, while both edits publish together.
    assert_eq!(table.generation, 3);
    assert_eq!(
        table
            .versions
            .rows
            .iter()
            .map(|s| s.revision)
            .collect::<Vec<_>>(),
        [3, 2, 3]
    );
}
