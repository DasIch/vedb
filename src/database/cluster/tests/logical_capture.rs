//! Positions are inclusive commit indexes, including for multi-entry writers.
use super::*;
use crate::core::logical_fixture::{Event, events};

fn row(value: i32) -> Event {
    Event {
        db: 0,
        root: 0,
        version: 1,
        descriptor: "v".into(),
        old: None,
        new: Some(vec![Some(value.to_be_bytes().to_vec())]),
    }
}

fn barrier(sim: &mut Sim, session: &mut Session) -> u64 {
    for member in &mut sim.members {
        member.rollout.logical_requested = true;
    }
    sim.sql(0, session, "select 1");
    for _ in 0..30 {
        sim.tick();
        if sim.members.iter().all(|m| m.node.core.logical_active) {
            let (end, log) = sim.members[0].node.voter.persisted_log();
            let entry = log[..end]
                .iter()
                .find(|e| e.data.as_ref() == crate::core::redo::ACTIVATE_LOGICAL)
                .unwrap();
            return entry.index;
        }
    }
    panic!("no capture barrier")
}

#[test]
fn logical_capture_filters_savepoints_and_aborts_in_commit_order() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut a = Session::default();
    let mut b = Session::default();
    sim.sql(0, &mut a, "create table t(v int)");
    sim.sql(0, &mut a, "create table u(k int)");
    sim.sql(0, &mut a, "insert into t values(0)");
    let start = barrier(&mut sim, &mut a);
    sim.sql(0, &mut a, "begin");
    sim.sql(0, &mut a, "insert into t values(1)");
    sim.sql(0, &mut a, "savepoint s");
    sim.sql(0, &mut a, "insert into t values(2)");
    sim.sql(0, &mut b, "insert into t values(3)");

    sim.sql(0, &mut a, "rollback to s");
    sim.sql(0, &mut a, "insert into u values(6)");
    sim.sql(0, &mut a, "commit");
    let commit = sim.members[0].node.core.applied;
    sim.sql(0, &mut b, "begin");
    sim.sql(0, &mut b, "insert into t values(4)");
    sim.sql(0, &mut b, "rollback");
    sim.sql(0, &mut b, "insert into t values(5)");
    let voter = &sim.members[0].node.voter;
    let other = || Event {
        root: 1,
        version: 2,
        descriptor: "k".into(),
        ..row(6)
    };
    assert_eq!(events(voter, start - 1), Err("before activation"));
    assert_eq!(
        events(voter, start).unwrap(),
        [row(3), row(1), other(), row(5)]
    );
    assert_eq!(events(voter, commit).unwrap(), [row(1), other(), row(5)]);
    assert_eq!(events(voter, commit + 1).unwrap(), [row(5)]);
}

#[test]
fn logical_capture_ignores_local_outcomes() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut a = Session::default();
    sim.sql(0, &mut a, "create table t(v int)");
    let start = barrier(&mut sim, &mut a);
    sim.sql(0, &mut a, "begin");
    sim.sql(0, &mut a, "insert into t values(7)");
    sim.begin_query(0, &mut a, "commit");
    for _ in 0..200 {
        let voter = &sim.members[0].node.voter;
        let (end, log) = voter.persisted_log();
        if log[end..].iter().any(|e| {
            matches!(
                crate::core::redo::decode(&e.data),
                Ok(crate::core::redo::Command::Outcome(_, true))
            )
        }) {
            assert!(events(voter, start).unwrap().is_empty());
            sim.messages.clear();
            sim.crash(0);
            let successor = sim.elect();
            sim.sql(successor, &mut Session::default(), "select 1");
            assert!(
                events(&sim.members[successor].node.voter, start)
                    .unwrap()
                    .is_empty()
            );
            return;
        }
        assert!(sim.deliver().is_none());
    }
    panic!("missed the locally durable commit");
}

#[test]
fn logical_capture_refuses_an_uncommitted_barrier() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut a = Session::default();
    sim.sql(0, &mut a, "create table t(v int)");
    for member in &mut sim.members {
        member.rollout.logical_requested = true;
    }
    sim.begin_query(0, &mut a, "select 1");
    for _ in 0..200 {
        let voter = &sim.members[0].node.voter;
        let (end, log) = voter.persisted_log();
        if let Some(entry) = log[end..]
            .iter()
            .find(|e| e.data.as_ref() == crate::core::redo::ACTIVATE_LOGICAL)
        {
            assert_eq!(events(voter, entry.index), Err("missing committed barrier"));
            return;
        }
        sim.deliver();
    }
    panic!("missed local activation")
}

#[test]
fn logical_capture_retains_full_row_after_reuse_and_schema_change() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut a = Session::default();
    let old = "o".repeat(5000);
    let new = "n".repeat(5000);
    sim.sql(0, &mut a, "create table t(k int primary key,v text)");
    let schema = sim.members[0].node.core.applied;
    sim.sql(0, &mut a, &format!("insert into t values(1,'{old}')"));
    let start = barrier(&mut sim, &mut a);
    sim.sql(0, &mut a, "begin");
    sim.sql(0, &mut a, &format!("update t set k=2,v='{new}' where k=1"));
    sim.sql(0, &mut a, "savepoint s");
    sim.sql(0, &mut a, "delete from t where k=2");
    sim.sql(0, &mut a, "rollback to s");
    sim.sql(0, &mut a, "commit");
    sim.sql(0, &mut a, "begin");
    sim.sql(0, &mut a, "update t set v='aborted'");
    sim.sql(0, &mut a, "rollback");
    sim.sql(0, &mut a, "alter table t add x int default 4");
    let changed = sim.members[0].node.core.applied;
    for _ in 0..6 {
        sim.sql(0, &mut a, "update t set v='short'");
    }
    sim.sql(0, &mut a, "delete from t");
    sim.sql(0, &mut a, "insert into t values(3,'again',5)");
    let node = &sim.members[0].node;
    assert_eq!(node.core.logical_overflow_bytes(), 0);
    let events = events(&node.voter, start).unwrap();
    assert_eq!(events.len(), 9);
    let pair = |k: i32, v: &str| vec![Some(k.to_be_bytes().to_vec()), Some(v.as_bytes().to_vec())];
    assert_eq!(events[0].version, schema);
    assert_eq!(events[0].old, Some(pair(1, &old)));
    assert_eq!(events[0].new, Some(pair(2, &new)));
    assert_eq!(events[1].version, changed);
    assert_ne!(events[1].descriptor, events[0].descriptor);
    let mut wide = pair(2, &new);
    wide.push(Some(4_i32.to_be_bytes().to_vec()));
    assert_eq!(events[1].old, Some(wide));
    assert!(events[7].new.is_none());
    assert!(events[8].old.is_none());
}

#[test]
fn logical_capture_ignores_temp_and_retains_partition_key_move() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut a = Session::default();
    let start = barrier(&mut sim, &mut a);
    for q in [
        "create table t(k int primary key) partition by range(k)",
        "create table a partition of t for values from (-10) to (0)",
        "create table b partition of t for values from (0) to (10)",
        "insert into t values(-1)",
        "begin",
        "create temp table tmp(v int)",
        "insert into tmp values(2)",
        "update t set k=0 where k=-1",
        "commit",
    ] {
        sim.sql(0, &mut a, q);
    }
    let changes = events(&sim.members[0].node.voter, start).unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[1].root, changes[0].root);
    assert_eq!(changes[1].old, row(-1).new);
    assert_eq!(changes[1].new, row(0).new);
}

#[test]
fn logical_capture_waits_for_all_readers_and_closed_writers() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut s = Session::default();
    for member in &mut sim.members[..2] {
        member.rollout.logical_requested = true;
    }
    sim.sql(0, &mut s, "create table t(v int)");
    sim.tick();
    assert!(!sim.members[0].node.core.logical_active);
    sim.sql(0, &mut s, "begin");
    sim.sql(0, &mut s, "insert into t values(0)");
    sim.members[2].rollout.logical_requested = true;
    sim.sql(0, &mut s, "select 1");
    sim.tick();
    assert!(!sim.members[0].node.core.logical_active);
    sim.sql(0, &mut s, "commit");
    let start = barrier(&mut sim, &mut s);
    let mut msg = sim.members[1].advertise(Message {
        from: 2,
        to: 1,
        ..Default::default()
    });

    msg.mut_unknown_fields().remove(1021);
    assert!(!sim.members[0].compatible(&msg));
    assert!(
        events(&sim.members[0].node.voter, start)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn logical_capture_keeps_each_copied_row_and_every_home_after_alter() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut s = Session::default();
    let start = barrier(&mut sim, &mut s);
    for q in [
        "create table t(k int primary key)",
        "create temp table staging(k int)",
        "insert into staging values(7)",
        "insert into staging values(8)",
    ] {
        sim.sql(0, &mut s, q);
    }
    let copy = "insert into t select * from staging";
    let mut steps = 0;
    let result = execute_direct(&mut s, copy.into(), |session, query| {
        steps += 1;
        assert!(steps <= 3);
        sim.execute(0, session, query)
    })
    .unwrap();
    assert_eq!(result.tag, "INSERT 0 2");
    sim.sql(0, &mut s, "alter table t add v int default 4");
    sim.sql(0, &mut s, "update t set v=6");
    let changes = events(&sim.members[0].node.voter, start).unwrap();
    assert_eq!(changes.len(), 4);
    for (i, key) in [7, 8].into_iter().enumerate() {
        assert_eq!(changes[i].new, row(key).new);
        assert!(changes[i].old.is_none());
        let pair = |n: i32| {
            Some(vec![
                Some(key.to_be_bytes().to_vec()),
                Some(n.to_be_bytes().to_vec()),
            ])
        };
        assert_eq!(changes[i + 2].old, pair(4));
        assert_eq!(changes[i + 2].new, pair(6));
        assert_ne!(changes[i].version, changes[i + 2].version);
    }
}

#[test]
fn logical_capture_excludes_unlogged_rows() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut s = Session::default();
    sim.sql(0, &mut s, "create table t(v int)");
    let start = barrier(&mut sim, &mut s);
    for q in [
        "create unlogged table stage(v int)",
        "begin",
        "insert into stage values(6)",
        "savepoint s",
        "insert into stage values(7)",
        "rollback to s",
        "insert into t select * from stage",
        "commit",
    ] {
        sim.sql(0, &mut s, q);
    }
    assert_eq!(events(&sim.members[0].node.voter, start).unwrap(), [row(6)]);
}

#[test]
fn logical_slot_snapshot_recycling_and_promotion() {
    use crate::SlotRequest::*;
    let dir = tempfile::tempdir().unwrap();
    let boot = |offline| durable_quorum::boot(dir.path(), &Default::default(), offline);
    let mut sim = boot(None);
    assert_eq!(sim.elect(), 0);
    for member in &mut sim.members {
        member.rollout.logical_requested = true;
    }
    let mut a = Session::default();
    let mut b = Session::default();
    let mut consumer = Session::default();
    sim.sql(0, &mut a, "create table t(v int)");
    for _ in 0..30 {
        sim.tick();
    }
    let id = sim
        .execute(0, &mut consumer, Create.into())
        .unwrap()
        .slot
        .take()
        .unwrap()
        .id;
    sim.sql(0, &mut a, "insert into t values(0)");
    sim.sql(0, &mut a, "begin");
    sim.sql(0, &mut a, "insert into t values(1)");
    let first = sim.members[0].node.core.applied;
    sim.sql(0, &mut a, "savepoint s");
    sim.sql(0, &mut a, "insert into t values(2)");
    sim.sql(0, &mut a, "rollback to s");
    let cut = sim
        .execute(0, &mut consumer, Snapshot(id).into())
        .unwrap()
        .slot
        .take()
        .unwrap();
    assert!(cut.through > first);
    sim.sql(0, &mut b, "insert into t values(3)");
    let short = sim.members[0].node.core.applied;
    assert_eq!(sim.sql(0, &mut consumer, "select v from t"), [0]);
    sim.sql(0, &mut consumer, "commit");
    sim.execute(0, &mut consumer, Acknowledge(id, cut.through).into())
        .unwrap();
    let batch = sim
        .execute(0, &mut consumer, Poll(id).into())
        .unwrap()
        .slot
        .take()
        .unwrap();
    assert_eq!(batch.through, short);
    assert_eq!(batch.restart, first);
    assert_eq!(batch.batches.len(), 1);
    assert!(batch.batches[0].ends_with(&3i32.to_be_bytes()));
    sim.execute(0, &mut consumer, Acknowledge(id, short).into())
        .unwrap();
    let pinned = sim
        .execute(0, &mut consumer, Poll(id).into())
        .unwrap()
        .slot
        .take()
        .unwrap();
    assert!(pinned.batches.is_empty());
    assert_eq!(pinned.restart, first);
    assert_eq!(pinned.pinned_bytes * 2, batch.pinned_bytes);
    eprintln!(
        "retained {} bytes before feedback, {} after, spill 0",
        batch.pinned_bytes, pinned.pinned_bytes
    );
    for r in &mut sim.members {
        r.node.journal.recycle.test_limits(1, None);
    }
    for _ in 0..30 {
        sim.tick();
    }
    for r in &mut sim.members {
        assert!(r.node.journal.recycle.index >= short);
        r.node.journal.recycle.test_limits(u64::MAX, None);
    }
    sim.sql(0, &mut a, "insert into t values(4)");
    sim.sql(0, &mut a, "commit");
    let commit = sim.members[0].node.core.applied;
    let lost = sim
        .execute(0, &mut consumer, Poll(id).into())
        .unwrap()
        .slot
        .take()
        .unwrap();
    assert_eq!(lost.through, commit);
    assert_eq!(lost.batches.len(), 2);
    assert!(lost.batches[0].ends_with(&1i32.to_be_bytes()));
    assert!(lost.batches[1].ends_with(&4i32.to_be_bytes()));
    for _ in 0..10 {
        sim.tick();
    }
    drop(sim);
    let mut sim = boot(Some(0));
    let leader = sim.elect();
    let mut fresh = Session::default();
    let again = sim
        .execute(leader, &mut fresh, Poll(id).into())
        .unwrap()
        .slot
        .take()
        .unwrap();
    assert_eq!(again.acknowledged, short);
    assert_eq!(again.restart, first);
    assert_eq!(again.through, commit);
    assert_eq!(again.batches, lost.batches);
    sim.execute(leader, &mut fresh, Acknowledge(id, commit).into())
        .unwrap();
    let empty = sim
        .execute(leader, &mut fresh, Poll(id).into())
        .unwrap()
        .slot
        .take()
        .unwrap();
    assert_eq!(empty.pinned_bytes, 0);
    assert!(empty.batches.is_empty());
}
