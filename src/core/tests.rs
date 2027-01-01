mod aggregates;
mod alter;
mod catalog_history;
mod collation;
mod deletions;
mod discovery;
mod expressions;
mod joins;
mod overflow_values;
mod partition;
mod privileges;
mod purge;
mod recovery;
mod savepoints;
mod scalars;
mod schemas;
mod secondary;
mod sequences;
mod typed_rows;
mod updates;

use super::*;
use crate::test_limits::query_steps;
use hegel::{TestCase, generators as gs};

pub(super) fn step(
    core: &mut Core,
    session: &mut Session,
    sql: &str,
) -> Result<Output, Diagnostic> {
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
    assert!(
        reader.transaction.isolation == sql::Isolation::RepeatableRead
            && reader.transaction.snapshot.is_some()
    );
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
    assert!(reader.transaction.isolation == sql::Isolation::ReadCommitted);
    assert!(reader.last_commit.is_none());
    assert!(reader.transaction.snapshot.is_none());
}

#[test]
fn checkpoint_reserves_one_full_update_with_update_header() {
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
    // VECU, then the update and its writer outcome.
    let headers = b"VECU";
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
    let slot = 48 * 1024 + 3 * 8 + 2;
    let reservation = growth + slot + headers.len() + record.len() + size_of_val(&outcome);
    assert_eq!(Core::MAX_CHECKPOINT_GROWTH, reservation as u64);
}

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

fn grouped(mut set: Output) -> Result<Vec<sql::Row>, Diagnostic> {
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
fn lock_action_requires_transaction_and_grant() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(v int)").unwrap();
    let lock = sql::Query::from("lock table t in access exclusive mode");
    let granted = lock.clone().with_lock_grant();
    let idle = core.decide(&session, granted.clone(), core.applied + 1);
    assert_eq!(idle.reply.err().unwrap().code, "25P01");
    step(&mut core, &mut session, "begin").unwrap();
    let waiting = core.decide(&session, lock, core.applied + 1);
    assert_eq!(waiting.reply.err().unwrap().code, "25P01");
    session.term = 7;
    let acquired = core.decide(&session, granted, core.applied + 1);
    acquired.reply.unwrap();
    assert_eq!(acquired.session.term, 0);
}
