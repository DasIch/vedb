//! HEGEL_SEED=200 cargo test --locked --lib pinned_replay
use super::*;
use hegel::{Hegel, Settings, TestCase, generators as gs};

const PRIMARY: usize = 0;
const READER: usize = 1;

fn check(sim: &mut Sim, voter: usize, session: &mut Session, expected: &[i32]) {
    let mut rows = sim.sql(voter, session, "select * from t");
    rows.sort_unstable();
    assert_eq!(rows, expected, "voter {voter}");
}

fn replay(split: i32) {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), PRIMARY);
    let mut writer = Session::default();
    sim.sql(PRIMARY, &mut writer, "create table t(v int)");
    sim.sql(PRIMARY, &mut writer, "insert into t values(0)");
    sim.tick();
    let mut committed = vec![0];

    let mut early = Session::replica();
    let mut late = Session::replica();
    for session in [&mut early, &mut late] {
        sim.sql(READER, session, "begin isolation level repeatable read");
    }
    let first = committed.len();
    check(&mut sim, READER, &mut early, &committed[..first]);
    let mut second = None;

    // First replay several appends into the seed page. Then force growth:
    // More than 690 integer rows with two-byte slots cannot fit on a 4 KiB page.
    let pause = tempfile::NamedTempFile::new().unwrap();
    let mut next = 1;
    const FAILOVER: i32 = 705;
    for end in [4, split, 700, FAILOVER] {
        sim.members[READER].pause_file = Some(pause.path().into());
        let before = committed.len();
        for v in next..end {
            sim.sql(PRIMARY, &mut writer, &format!("insert into t values({v})"));
            committed.push(v);
        }
        next = end;
        for outcome in ["commit", "rollback"] {
            sim.sql(PRIMARY, &mut writer, "begin");
            sim.sql(
                PRIMARY,
                &mut writer,
                &format!("insert into t values({next})"),
            );
            sim.sql(PRIMARY, &mut writer, outcome);
            if outcome == "commit" {
                committed.push(next);
            }
            next += 1;
        }
        sim.tick();
        check(
            &mut sim,
            READER,
            &mut Session::replica(),
            &committed[..before],
        );
        check(&mut sim, READER, &mut early, &committed[..first]);
        if let Some(n) = second {
            check(&mut sim, READER, &mut late, &committed[..n]);
        }

        if end == FAILOVER {
            // Keep the replica sessions alive. Only the primary loses clients.
            drop(writer);
            sim.cut = Some(PRIMARY);
            sim.offline = Some(PRIMARY);
            assert_eq!(sim.elect(), READER);
            break;
        }
        sim.members[READER].pause_file = None;
        sim.tick();
        check(&mut sim, READER, &mut Session::replica(), &committed);
        check(&mut sim, READER, &mut early, &committed[..first]);
        // BEGIN preceded the first replay, but this reader's first query did not.
        let n = *second.get_or_insert(committed.len());
        check(&mut sim, READER, &mut late, &committed[..n]);
    }

    check(&mut sim, READER, &mut Session::default(), &committed);
    check(&mut sim, READER, &mut early, &committed[..first]);
    let second = second.unwrap();
    check(&mut sim, READER, &mut late, &committed[..second]);
    sim.crash(PRIMARY);
    sim.offline = None;
    sim.cut = None;
    for _ in 0..10 {
        sim.tick();
    }
    for i in 0..3 {
        check(&mut sim, i, &mut Session::replica(), &committed);
    }
    check(&mut sim, READER, &mut early, &committed[..first]);
    check(&mut sim, READER, &mut late, &committed[..second]);
}

#[test]
fn pinned_replay_across_promotion() {
    let seed = std::env::var("HEGEL_SEED").map_or(200, |v| v.parse().unwrap());
    Hegel::new(move |tc: TestCase| {
        // Stay below the 1024-entry replay backlog even with a barrier per insert.
        let split = tc.draw(gs::integers::<i32>().min_value(250).max_value(450));
        tc.note(&format!("seed {seed}, split {split}"));
        replay(split);
    })
    .settings(Settings::default().seed(Some(seed)).test_cases(3))
    .run();
}

#[test]
fn secondary_cursor_across_promotion() {
    use crate::core::secondary_fixture::{RANGE, check, indexed, relocate, setup};
    for commit in [false, true] {
        let mut sim = Sim::new();
        for member in &mut sim.members {
            member.rollout.index_requested = true;
        }
        assert_eq!(sim.elect(), PRIMARY);
        let mut writer = Session::default();
        setup(|sql| {
            sim.sql(PRIMARY, &mut writer, sql);
        });
        sim.tick();
        assert!(sim.members.iter().all(|m| m.node.core.index_active));
        let mut reader = Session::replica();
        let scan = sim.execute(READER, &mut reader, RANGE.into()).unwrap();
        let old = indexed(scan, 92);
        sim.sql(PRIMARY, &mut writer, "begin");
        sim.sql(PRIMARY, &mut writer, &relocate());
        if commit {
            sim.sql(PRIMARY, &mut writer, "commit");
        }
        sim.tick();
        sim.crash(PRIMARY);
        assert_eq!(sim.elect(), READER);
        let mut fresh = Session::default();
        check(
            |sql| sim.execute(READER, &mut fresh, sql.into()).unwrap(),
            commit,
        );
        assert_eq!(old.collect_rows(), [93, 94, 95]);
    }
}

#[test]
fn purge_replays_across_lag_election_and_restart() {
    let mut sim = Sim::new();
    for member in &mut sim.members {
        member.rollout.index_requested = true;
    }
    assert_eq!(sim.elect(), PRIMARY);
    let mut w = Session::default();
    for sql in [
        "create table t(k int primary key)",
        "insert into t values(0)",
        "update t set k=1",
    ] {
        sim.sql(PRIMARY, &mut w, sql);
    }
    sim.tick();
    let mut reader = Session::replica();
    let mut old = sim
        .execute(READER, &mut reader, "select k from t where k=1".into())
        .unwrap();
    let pause = tempfile::NamedTempFile::new().unwrap();
    sim.members[READER].pause_file = Some(pause.path().into());
    for _ in 0..20 {
        sim.sql(PRIMARY, &mut w, "update t set k=k+1");
    }
    assert!(sim.members[PRIMARY].node.core.has_reclaimed());
    check(&mut sim, READER, &mut reader, &[1]);
    sim.members[READER].pause_file = None;
    sim.tick();
    assert_eq!(old.pull_rows(&mut [vec![]]).unwrap_err().code, "40001");
    check(&mut sim, READER, &mut reader, &[21]);
    sim.begin_query(PRIMARY, &mut w, "update t set k=k+1");
    // Crash after persisting the reuse proposal, before a second voter
    // receives it. A new leader must retain the predecessor generation.
    for _ in 0..200 {
        if matches!(
            sim.members[PRIMARY].pending.as_ref().unwrap().stage,
            Stage::Apply(_)
        ) {
            break;
        }
        assert!(sim.deliver().is_none());
    }
    let pending = sim.members[PRIMARY].pending.as_ref().unwrap();
    assert!(matches!(pending.stage, Stage::Apply(_)));
    assert!(
        sim.messages
            .iter()
            .flat_map(|m| &m.entries)
            .any(|e| e.index == pending.target
                && crate::core::redo::decode(&e.data).is_ok_and(|cmd| cmd.recycles()))
    );
    sim.crash(PRIMARY);
    sim.messages.clear();
    let next = sim.elect();
    let mut fresh = Session::default();
    check(&mut sim, next, &mut fresh, &[21]);
    sim.sql(next, &mut fresh, "update t set k=k+1");
    sim.cut = None;
    for _ in 0..10 {
        sim.tick();
    }
    for i in 0..3 {
        check(&mut sim, i, &mut Session::replica(), &[22]);
        assert!(sim.members[i].node.core.has_reclaimed());
    }
}
