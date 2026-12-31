//! The designated read barrier is a fixture for the future activation record.
//! Positions are inclusive commit indexes, including for multi-entry writers.
use super::*;
use crate::core::logical_fixture::{Insert, inserts};

fn row(value: i64) -> Insert {
    Insert {
        root: 0,
        version: 1,
        column: "v".into(),
        value,
    }
}

fn barrier(sim: &mut Sim, session: &mut Session) -> u64 {
    sim.sql(0, session, "select 1");
    sim.members[0].node.core.applied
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
    let during = barrier(&mut sim, &mut b);
    sim.sql(0, &mut a, "rollback to s");
    sim.sql(0, &mut a, "insert into u values(6)");
    sim.sql(0, &mut a, "commit");
    let commit = sim.members[0].node.core.applied;
    sim.sql(0, &mut b, "begin");
    sim.sql(0, &mut b, "insert into t values(4)");
    sim.sql(0, &mut b, "rollback");
    sim.sql(0, &mut b, "insert into t values(5)");
    let voter = &sim.members[0].node.voter;
    let other = || Insert {
        root: 1,
        version: 2,
        column: "k".into(),
        value: 6,
    };
    assert_eq!(inserts(voter, start, start - 1), Err("before activation"));
    assert_eq!(
        inserts(voter, during, during),
        Err("writer spans activation")
    );
    assert_eq!(
        inserts(voter, start, start).unwrap(),
        [row(3), row(1), other(), row(5)]
    );
    assert_eq!(
        inserts(voter, start, commit).unwrap(),
        [row(1), other(), row(5)]
    );
    assert_eq!(inserts(voter, start, commit + 1).unwrap(), [row(5)]);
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
            assert!(inserts(voter, start, start).unwrap().is_empty());
            sim.messages.clear();
            sim.crash(0);
            let successor = sim.elect();
            sim.sql(successor, &mut Session::default(), "select 1");
            assert!(
                inserts(&sim.members[successor].node.voter, start, start)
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
    sim.begin_query(0, &mut a, "select 1");
    let voter = &sim.members[0].node.voter;
    let (end, log) = voter.persisted_log();
    let local = &log[end];
    assert_eq!(local.context.as_ref(), b"read");
    assert_eq!(
        inserts(voter, local.index, local.index),
        Err("missing committed barrier")
    );
}
