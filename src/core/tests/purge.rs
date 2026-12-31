use super::*;

fn make() -> (Core, Session) {
    let mut c = Core::default();
    let mut s = Session::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    for q in [
        "create table t(k int primary key)",
        "insert into t values(0)",
        "update t set k=1",
    ] {
        step(&mut c, &mut s, q).unwrap();
    }
    (c, s)
}

#[test]
fn purge_horizon_restart_and_replay_conflict() {
    let (mut c, mut w) = make();
    let mut replica = Core::restore(c.applied, &c.checkpoint(u64::MAX).unwrap()).unwrap();
    let mut r = Session::replica();
    let point = "select k from t where k=1";
    let scan = "select k from t where k+0>=1";
    step(
        &mut replica,
        &mut r,
        "begin isolation level repeatable read",
    )
    .unwrap();
    let mut delayed = step(&mut replica, &mut r, point).unwrap();
    let mut delayed_scan = step(&mut replica, &mut r, scan).unwrap();
    assert!(r.repeatable && r.snapshot.is_some());
    r.last_commit = Some((
        ArchiveSource {
            cluster: 2,
            history: 3,
        },
        replica.applied,
    ));
    let old = step(&mut c, &mut w, point).unwrap();
    let heap = step(&mut c, &mut w, scan).unwrap();
    let churn = |c: &mut Core, replica: &mut Core, w: &Session| {
        let index = c.applied + 1;
        let change = c.decide(w, "update t set k=k+1", index);
        let redo = redo::stamp(change.proposal.unwrap(), 0, index, false);
        c.apply_committed(index, &redo).unwrap();
        replica.apply_committed(index, &redo).unwrap();
    };
    for _ in 0..40 {
        churn(&mut c, &mut replica, &w);
    }
    assert!(!c.purge_active);
    assert_eq!(old.collect_rows(), [1]);
    assert_eq!(heap.collect_rows(), [1]);
    let size = c.heap.lock().unwrap().pages.len();
    for _ in 0..200 {
        churn(&mut c, &mut replica, &w);
    }
    assert!(c.purge_active);
    assert_eq!(size, c.heap.lock().unwrap().pages.len());
    assert_eq!(delayed.pull_rows(&mut [vec![]]).unwrap_err().code, "40001");
    assert_eq!(
        delayed_scan.pull_rows(&mut [vec![]]).unwrap_err().code,
        "40001"
    );
    assert_eq!(
        step(&mut replica, &mut r, point).err().unwrap().code,
        "40001"
    );
    assert_eq!(r.status(), b'E');
    assert!(!r.repeatable);
    assert!(r.last_commit.is_none());
    assert!(r.snapshot.is_none());
    step(&mut replica, &mut r, "rollback").unwrap();
    assert_eq!(r.status(), b'I');
    let stats = step(&mut replica, &mut r, "show vedb_heap")
        .unwrap()
        .text
        .unwrap();
    assert!(stats.contains("replay_conflicts=1"));
    let bytes = c.checkpoint(c.checkpoint_size()).unwrap();
    assert_eq!(bytes, replica.checkpoint(u64::MAX).unwrap());
    let mut restored = Core::restore(c.applied, &bytes).unwrap();
    assert_eq!(restored.checkpoint(u64::MAX).unwrap(), bytes);
    assert!(restored.purge_active);
    for c in [&mut c, &mut replica, &mut restored] {
        assert_eq!(rows(c, &w), [241]);
        assert_eq!(
            step(c, &mut w, "select k from t where k=241")
                .unwrap()
                .collect_rows(),
            [241]
        );
        assert_eq!(c.heap.lock().unwrap().secondary.point(&[0], 1), Some(None));
    }
}

#[test]
fn purge_aborted_writer_and_deleted_home() {
    let (mut c, mut s) = make();
    step(&mut c, &mut s, "begin").unwrap();
    for _ in 0..32 {
        step(&mut c, &mut s, "update t set k=k+1").unwrap();
    }
    let writer = s.state.writer().unwrap();
    assert_eq!(rows(&c, &s), [33]);
    assert_eq!(rows(&c, &Session::default()), [1]);
    assert_eq!(
        c.heap
            .lock()
            .unwrap()
            .reclaim_at(DatabaseId::default(), 2, c.applied),
        None
    );
    step(&mut c, &mut s, "rollback").unwrap();
    assert_eq!(rows(&c, &s), [1]);
    for _ in 0..128 {
        step(&mut c, &mut s, "update t set k=k+1").unwrap();
    }
    assert!(!c.heap.lock().unwrap().outcomes.contains_key(&writer));
    let before = c.heap.lock().unwrap().pages.len();
    for k in 130..160 {
        step(&mut c, &mut s, "delete from t").unwrap();
        step(&mut c, &mut s, &format!("insert into t values({k})")).unwrap();
        assert_eq!(rows(&c, &s), [k]);
        c = Core::restore(c.applied, &c.checkpoint(u64::MAX).unwrap()).unwrap();
        assert!(c.delete_active);
    }
    assert_eq!(before, c.heap.lock().unwrap().pages.len());
    let h = c.heap.lock().unwrap();
    assert_eq!(h.secondary.point(&[0], 159), Some(Some((0, 0))));
}

#[test]
fn purge_rejects_live_destination() {
    let (mut c, s) = make();
    let index = c.applied + 1;
    let data = c.decide(&s, "update t set k=2", index).proposal.unwrap();
    let (leaf, inner) = redo::unwrap_index(&data).unwrap();
    let Command::Update(db, mut dest, page, writer, homes) = redo::decode_inner(inner).unwrap()
    else {
        panic!()
    };
    dest.id = 1;
    dest.reuse = true;
    let invalid = redo::indexed(
        Command::Update(db, dest, page, writer, homes).encode(),
        leaf.unwrap(),
    );
    let base = c.checkpoint(u64::MAX).unwrap();
    assert!(c.apply_committed(index, &invalid).is_err());
    assert_eq!(base, c.checkpoint(u64::MAX).unwrap());
}

#[test]
fn purge_provisional_reuse_preserves_savepoint_and_rollback() {
    let (mut c, mut s) = make();
    for q in [
        "update t set k=2",
        "begin",
        "savepoint a",
        "update t set k=3",
    ] {
        step(&mut c, &mut s, q).unwrap();
    }
    assert!(c.purge_active);
    assert_eq!(rows(&c, &s), [3]);
    assert_eq!(rows(&c, &Session::default()), [2]);
    c = Core::restore(c.applied, &c.checkpoint(u64::MAX).unwrap()).unwrap();
    step(&mut c, &mut s, "rollback to a").unwrap();
    assert_eq!(rows(&c, &s), [2]);
    step(&mut c, &mut s, "delete from t").unwrap();
    assert!(rows(&c, &s).is_empty());
    assert_eq!(rows(&c, &Session::default()), [2]);
    step(&mut c, &mut s, "rollback").unwrap();
    assert_eq!(rows(&c, &s), [2]);
    step(&mut c, &mut s, "update t set k=4").unwrap();
    c = Core::restore(c.applied, &c.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(rows(&c, &s), [4]);
}

#[test]
fn purge_frozen_selection_never_rebinds_to_new_insert() {
    let (mut c, mut w) = make();
    let query = sql::Query::from("update t set k=10 where k=1");
    let Some(sql::Action::Update(_, probe)) = query.lock_action(false) else {
        panic!()
    };
    let selected = c.decide(&w, probe, c.applied + 1).reply.unwrap();
    step(&mut c, &mut w, "delete from t").unwrap();
    step(&mut c, &mut w, "insert into t values(1)").unwrap();
    let update = c.decide(&w, query.update_batch(selected), c.applied + 1);
    assert_eq!(update.reply.unwrap().tag, "UPDATE 0");
    assert!(update.proposal.is_none());
    assert_eq!(rows(&c, &w), [1]);
}

#[test]
fn purge_sweep_passes_cold_pages_during_growth() {
    let mut c = Core::default();
    let mut w = Session::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    step(&mut c, &mut w, "create table t(k int,v int)").unwrap();
    for i in 0..20 {
        step(&mut c, &mut w, &format!("insert into t values({i},0)")).unwrap();
    }
    let held = step(&mut c, &mut w, "select k from t").unwrap();
    let hot = "update t set v=v+1 where k=0";
    for _ in 0..22 {
        step(&mut c, &mut w, hot).unwrap();
    }
    for i in 1..20 {
        step(&mut c, &mut w, &format!("update t set v=1 where k={i}")).unwrap();
    }
    assert_eq!(c.applied, 63);
    assert_eq!(held.collect_rows(), (0..20).collect::<Vec<_>>());
    let pages = c.heap.lock().unwrap().pages.len();
    for _ in 0..512 {
        step(&mut c, &mut w, hot).unwrap();
    }
    assert!(c.purge_active);
    assert_eq!(c.heap.lock().unwrap().pages.len(), pages);
    assert_eq!(
        step(&mut c, &mut w, "select v from t where k=0")
            .unwrap()
            .collect_rows(),
        [534]
    );
}

#[test]
fn purge_limits_diagnostics_and_retires_deep_history() {
    let (mut c, mut w) = make();
    let old = step(&mut c, &mut w, "select k from t").unwrap();
    for _ in 0..2048 {
        step(&mut c, &mut w, "update t set k=k+1").unwrap();
    }
    assert_eq!(old.collect_rows(), [1]);
    let stats = step(&mut c, &mut w, "show vedb_heap")
        .unwrap()
        .text
        .unwrap();
    assert!(stats.contains("sampled_batches=512 total_batches=2049"));
    let pages = c.heap.lock().unwrap().pages.len();
    for _ in 0..2048 {
        step(&mut c, &mut w, "update t set k=k+1").unwrap();
    }
    assert_eq!(pages, c.heap.lock().unwrap().pages.len());
    assert_eq!(rows(&c, &w), [4097]);
}

#[test]
fn purge_vacancy_probe_caps_work_for_aborted_suffix() {
    let (mut c, mut w) = make();
    step(&mut c, &mut w, "create table other(k int)").unwrap();
    let held = step(&mut c, &mut w, "select k from t").unwrap();
    step(&mut c, &mut w, "begin").unwrap();
    for _ in 0..2048 {
        step(&mut c, &mut w, "update t set k=k+1").unwrap();
    }
    step(&mut c, &mut w, "rollback").unwrap();
    drop(held);
    for (open, visits) in [(true, 0), (false, 16)] {
        if open {
            step(&mut c, &mut w, "begin").unwrap();
            step(&mut c, &mut w, "insert into other values(7)").unwrap();
        } else {
            step(&mut c, &mut w, "rollback").unwrap();
        }
        let h = c.heap.lock().unwrap();
        assert_eq!(h.updates.targets[&(0, 0)].len(), 2049);
        let mut budget = Heap::VACANCY_BUDGET;
        assert!(!h.vacant(DatabaseId::default(), (0, 0), &mut budget));
        assert_eq!(Heap::VACANCY_BUDGET - budget, visits);
    }
    assert_eq!(rows(&c, &w), [1]);
}

#[test]
fn purge_committed_delete_releases_predecessors_at_commit() {
    let (mut c, mut w) = make();
    let db = DatabaseId::default();
    let held = step(&mut c, &mut w, "select k from t").unwrap();
    for _ in 0..14 {
        step(&mut c, &mut w, "update t set k=k+1").unwrap();
    }
    step(&mut c, &mut w, "begin").unwrap();
    step(&mut c, &mut w, "delete from t").unwrap();
    {
        let h = c.heap.lock().unwrap();
        let mut budget = 16;
        assert!(!h.vacant(db, (0, 0), &mut budget));
        assert_eq!(h.reclaim_at(db, 1, c.applied), None);
    }
    step(&mut c, &mut w, "commit").unwrap();
    assert_eq!(held.collect_rows(), [1]);
    let mut h = c.heap.lock().unwrap();
    assert_eq!(h.reclaim_at(db, 1, c.applied), Some(c.applied));
    let mut budget = 16;
    assert!(h.vacant(db, (0, 0), &mut budget));
    let pin = h.statement_pin(c.applied);
    assert!(h.retention_stats(c.applied).contains("purge_backlog=15 "));
    let retired = h.retire_keys(db, 1, c.applied).unwrap();
    h.retire(1, retired);
    assert!(
        h.retention_stats(c.applied)
            .contains("recycled_batches=1 reused_homes=0 replay_delay_ms=0 replay_conflicts=0")
    );
    h.check_pin(*pin).unwrap();
}

#[test]
fn purge_replay_caps_discarded_insert_births_and_drains_at_equality() {
    let db = DatabaseId::default();
    let mut h = Heap::default();
    let discarded = |h: &mut Heap, slot, at| {
        h.writers.insert((db, 0, slot), 1);
        h.outcomes.insert(1, Outcome::Aborted);
        h.purge.refs.insert(1, 1);
        h.reinsert(db, (0, slot), at);
    };
    discarded(&mut h, 0, 2);
    assert!(h.purge.births.is_empty());
    let reader = h.statement_pin(2);
    discarded(&mut h, 1, 3);
    assert_eq!(h.purge.births[&(0, 1)], 3);
    drop(reader);
    let reader = h.statement_pin(3);
    for slot in 2..130 {
        discarded(&mut h, slot, slot as u64 + 2);
    }
    assert_eq!(h.purge.births.len(), 128);
    assert!(!h.purge.births.contains_key(&(0, 1)));
    h.check_pin(*reader).unwrap();
    discarded(&mut h, 130, 132);
    assert!(h.purge.births.is_empty());
    assert!(h.check_pin(*reader).is_err());
    assert!(h.retention_stats(132).contains("reused_homes=131 "));
    let reader = h.statement_pin(132);
    h.reinsert(db, (0, 0), 133);
    assert!(h.check_pin(*reader).is_err());
}

#[test]
fn purge_diagnostics_stop_at_home_budget() {
    let mut c = Core::default();
    let mut w = Session::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    step(&mut c, &mut w, "create table t(k int)").unwrap();
    for _ in 0..4 {
        step(&mut c, &mut w, "insert into t values(0)").unwrap();
    }
    let held = step(&mut c, &mut w, "select k from t").unwrap();
    for _ in 0..258 {
        step(&mut c, &mut w, "update t set k=k+1").unwrap();
    }
    let h = c.heap.lock().unwrap();
    assert!(
        h.retention_stats(c.applied)
            .contains("purge_backlog=0 sampled_batches=256 total_batches=258")
    );
    drop(held);
    assert!(
        h.retention_stats(c.applied)
            .contains("purge_backlog=256 sampled_batches=256 total_batches=258")
    );
}

#[test]
fn purge_forgets_a_secondary_key_only_after_its_last_version() {
    let (mut core, mut writer) = make();
    let reader = step(&mut core, &mut writer, "select k from t").unwrap();
    // Two versions of the same home contribute the same posting.
    for value in [2, 1, 3] {
        step(&mut core, &mut writer, &format!("update t set k={value}")).unwrap();
    }
    assert_eq!(reader.collect_rows(), [1]);
    let db = writer.database;
    let mut heap = core.heap.lock().unwrap();
    let posting = ((0, 0), 1);
    assert_eq!(heap.purge.postings[&posting], 2);
    let first = heap.retire_keys(db, 1, core.applied).unwrap();
    heap.retire(1, first);
    assert_eq!(heap.purge.postings[&posting], 1);
    assert!(heap.secondary.point(&[0], 1).unwrap().is_some());
    let last = heap.retire_keys(db, 3, core.applied).unwrap();
    heap.retire(3, last);
    assert!(!heap.purge.postings.contains_key(&posting));
    assert_eq!(heap.secondary.point(&[0], 1), Some(None));
}

#[test]
fn checkpoint_restores_each_aborted_insert_reference_before_reuse() {
    let (mut core, mut session) = make();
    for sql in [
        "begin",
        "insert into t values(2)",
        "insert into t values(3)",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    let writer = session.state.writer().unwrap();
    step(&mut core, &mut session, "rollback").unwrap();
    core = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(core.heap.lock().unwrap().purge.refs[&writer], 2);
    step(&mut core, &mut session, "insert into t values(4)").unwrap();
    assert_eq!(rows(&core, &session), [1, 4]);
    {
        let heap = core.heap.lock().unwrap();
        assert_eq!(heap.purge.refs[&writer], 1);
        assert!(heap.outcomes.contains_key(&writer));
    }
    step(&mut core, &mut session, "insert into t values(5)").unwrap();
    assert_eq!(rows(&core, &session), [1, 4, 5]);
    let heap = core.heap.lock().unwrap();
    assert!(!heap.purge.refs.contains_key(&writer));
    assert!(!heap.outcomes.contains_key(&writer));
}
