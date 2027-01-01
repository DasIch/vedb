use super::*;
use raft::eraftpb::MessageType;

fn ready() -> (Sim, Message) {
    requesting(|r| r.index_requested = true)
}

fn requesting(request: fn(&mut format::Rollout)) -> (Sim, Message) {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    for member in &mut sim.members {
        request(&mut member.rollout);
    }
    let mut response = Message {
        from: 2,
        to: 1,
        term: sim.members[0].node.voter.leader_term().unwrap(),
        index: sim.members[0].node.core.applied,
        ..Default::default()
    };
    response.set_msg_type(MessageType::MsgAppendResponse);
    let response = sim.members[1].advertise(response);
    let mut last = response.clone();
    last.from = 3;
    assert!(sim.members[0].compatible(&last));
    (sim, response)
}

#[test]
fn secondary_activation_requires_matching_ack_and_wal_reservation() {
    let (mut sim, response) = ready();
    let leader = &mut sim.members[0];
    for change in 0..5 {
        let mut bad = response.clone();
        match change {
            0 => bad.to = 3,
            1 => bad.term += 1,
            2 => bad.reject = true,
            3 => bad.set_msg_type(MessageType::MsgHeartbeatResponse),
            _ => bad.index -= 1,
        }
        assert!(leader.compatible(&bad));
        assert!(!leader.activate().unwrap());
    }
    assert!(leader.compatible(&response));
    // Remote acknowledgments cannot substitute for local opt-in.
    leader.rollout.index_requested = false;
    assert!(!leader.activate().unwrap());
    leader.rollout.index_requested = true;
    let needed = OVERHEAD + crate::core::redo::ACTIVATE_INDEX.len() as u64;
    leader.node.journal.remaining = Some(needed - 1);
    assert!(!leader.activate().unwrap());
    leader.node.journal.remaining = Some(needed);
    assert!(leader.activate().unwrap());
}

#[test]
fn secondary_activation_discards_legacy_join_during_proposal() {
    check_join_during_activation(ready(), format::MAGIC, |c| c.index_active);
}

#[test]
fn logical_capture_discards_legacy_join_during_proposal() {
    check_join_during_activation(
        requesting(|r| r.logical_requested = true),
        format::MAGIC,
        |c| c.logical_active,
    );
}

fn check_join_during_activation(
    (mut sim, response): (Sim, Message),
    magic: &[u8; 4],
    active: fn(&Core) -> bool,
) {
    assert!(sim.members[0].compatible(&response));
    assert!(sim.members[0].activate().unwrap());
    sim.drive(0);
    let append = sim
        .messages
        .iter()
        .find(|msg| !msg.entries.is_empty())
        .unwrap();
    let mut bytes = vec![];
    write_frame(&mut bytes, append, 1).unwrap();
    assert_eq!(&bytes[..4], magic);
    let follower = &mut sim.members[slot(append.to)];
    follower.node.journal.remaining = Some(0);
    follower.receive(append.clone()).unwrap();
    assert!(follower.replication_stopped);
    follower.node.journal.remaining = None;
    let mut join = Message {
        from: 6,
        to: 1,
        ..Default::default()
    };
    join.set_msg_type(MessageType::MsgPropose);
    sim.members[0].receive(join.clone()).unwrap();
    assert_eq!(sim.members[0].join, Some(6));
    sim.tick();
    assert!(sim.members.iter().all(|m| active(&m.node.core)));
    let leader = &mut sim.members[0];
    assert!(leader.node.voter.membership().learners.is_empty());
    leader.receive(join).unwrap();
    assert!(leader.join.is_none());
}

#[test]
fn secondary_standalone_reserves_activation_once() {
    standalone_activation(
        "VEDB_ACTIVATE_INDEX_READER",
        crate::core::redo::ACTIVATE_INDEX,
        "secondary index format",
        |c| c.index_active,
    );
}

#[test]
fn logical_capture_standalone_reserves_activation_once() {
    standalone_activation(
        "VEDB_ACTIVATE_LOGICAL_READER",
        crate::core::redo::ACTIVATE_LOGICAL,
        "logical capture",
        |c| c.logical_active,
    );
}

fn standalone_activation(setting: &str, command: &[u8], name: &str, active: fn(&Core) -> bool) {
    use crate::database::Database;
    let tmp = tempfile::tempdir().unwrap();
    if let Ok(case) = std::env::var("VEDB_TEST_ACTIVATION_BUDGET") {
        let open = || Database::open(tmp.path());
        if case == "short" {
            let error = open().err().unwrap();
            assert!(error.to_string().contains("insufficient space to activate"));
        } else {
            for _ in 0..2 {
                let db = open().unwrap();
                assert!(active(&db.node.lock().unwrap().core));
            }
        }
        return;
    }
    // Measure the initial campaign barrier on a fresh journal.
    let db = Database::open(tmp.path()).unwrap();
    assert!(!active(&db.node.lock().unwrap().core));
    drop(db);
    let used = std::fs::read_dir(tmp.path())
        .unwrap()
        .map(Result::unwrap)
        .filter(|f| f.path().extension().is_some_and(|ext| ext == "wal"))
        .map(|f| f.metadata().unwrap().len())
        .sum::<u64>();
    let exact = used + OVERHEAD + command.len() as u64;
    let exe = std::env::current_exe().unwrap();
    for (case, limit) in [("short", exact - 1), ("exact", exact)] {
        use std::time::{Duration, Instant};
        let stderr = tempfile::NamedTempFile::new().unwrap();
        let mut child = std::process::Command::new(&exe)
            .args([
                "--nocapture",
                "--exact",
                std::thread::current().name().unwrap(),
            ])
            .env("VEDB_TEST_ACTIVATION_BUDGET", case)
            .env(setting, &exe)
            .env("VEDB_WAL_BYTES", limit.to_string())
            .stderr(stderr.reopen().unwrap())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                child.wait().unwrap();
                let log = std::fs::read_to_string(stderr.path()).unwrap();
                panic!("{case} activation timed out: {log}");
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let log = std::fs::read_to_string(stderr.path()).unwrap();
        assert!(status.success(), "{case}: {log}");
        assert_eq!(
            log.matches(&format!("applied {name} at index 2")).count(),
            2 * usize::from(case == "exact"), // initial application and replay
            "{log}"
        );
    }
}

#[test]
fn unique_wait_recheck_after_split_and_promotion() {
    use crate::core::secondary_fixture::indexed;
    for (end, pinned) in [("commit", false), ("rollback", true), ("rollback", false)] {
        let mut sim = Sim::new();
        for member in &mut sim.members {
            member.rollout.index_requested = true;
        }
        let primary = sim.elect();
        let mut writer = Session::default();
        let mut waiter = Session::default();
        sim.sql(primary, &mut writer, "select 1");
        sim.tick();
        sim.sql(
            primary,
            &mut writer,
            "create table t(k int primary key,v int)",
        );
        for k in 0..96 {
            sim.sql(
                primary,
                &mut writer,
                &format!("insert into t values({k},0)"),
            );
        }
        sim.tick();
        assert!(sim.members.iter().all(|m| m.node.core.index_active));
        for member in &sim.members {
            let core = &member.node.core;
            let checkpoint = core.checkpoint(core.checkpoint_size()).unwrap();
            let recovered = Core::restore(core.applied, &checkpoint).unwrap();
            assert_eq!(
                recovered
                    .decide(&waiter, "insert into t values(94,2)", recovered.applied + 1)
                    .reply
                    .err()
                    .unwrap()
                    .code,
                "23505"
            );
        }
        sim.sql(primary, &mut writer, "begin");
        sim.sql(primary, &mut writer, "insert into t values(96,1)");
        let insert = "insert into t values(96,2)";
        // Embedded sessions have no listener to suspend their task.
        assert_eq!(
            sim.try_sql(primary, &mut waiter, insert).unwrap_err().code,
            "55P03"
        );
        let pin = pinned.then(|| {
            sim.execute(primary, &mut waiter, "select k from t where k>=95".into())
                .unwrap()
        });
        sim.sql(primary, &mut writer, end);
        let winner = if end == "commit" {
            assert_eq!(
                sim.try_sql(primary, &mut waiter, insert).unwrap_err().code,
                "23505"
            );
            1
        } else {
            sim.sql(primary, &mut waiter, insert);
            2
        };
        sim.tick();
        sim.crash(primary);
        let next = sim.elect();
        let mut fresh = Session::default();
        let result = sim
            .execute(next, &mut fresh, "select v from t where k=96".into())
            .unwrap();
        if !pinned {
            assert!(result.is_point());
            assert_eq!(
                sim.members[next].node.core.has_reclaimed(),
                end == "rollback"
            );
            assert_eq!(result.collect_rows(), [winner]);
        } else {
            // A suspended reader keeps the aborted home pinned.
            assert_eq!(pin.unwrap().collect_rows(), [95]);
            assert!(indexed(result, winner).collect_rows().is_empty());
        }
        assert_eq!(
            sim.sql(next, &mut fresh, "select v from t where k+0=96"),
            [winner]
        );
        assert_eq!(
            sim.try_sql(next, &mut fresh, insert).unwrap_err().code,
            "23505"
        );
    }
}

#[test]
fn savepoint_prefix_replays_on_followers_and_promotion() {
    for commit in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut tx = Session::default();
        for sql in [
            "create table t(v int primary key)",
            "insert into t values(1)",
            "begin",
            "insert into t values(2)",
            "savepoint s",
            "insert into t values(3)",
            "savepoint s",
            "delete from t where v=1",
        ] {
            sim.sql(leader, &mut tx, sql);
        }
        assert_eq!(
            sim.try_sql(leader, &mut tx, "insert into t values(2)")
                .unwrap_err()
                .code,
            "23505"
        );
        for sql in [
            "rollback to s",
            "release s",
            "update t set v=4 where v=1",
            "rollback to s",
            "insert into t values(5)",
            "release s",
        ] {
            sim.sql(leader, &mut tx, sql);
        }
        let query = "select v from t where v>=1 order by v";
        assert_eq!(sim.sql(leader, &mut tx, query), [1, 2, 5]);
        sim.tick();
        assert_eq!(sim.sql(1, &mut Session::replica(), query), [1]);
        if commit {
            sim.sql(leader, &mut tx, "commit");
            sim.tick();
            assert_eq!(sim.sql(1, &mut Session::replica(), query), [1, 2, 5]);
        }
        sim.crash(leader);
        let successor = sim.elect();
        let expected = if commit { vec![1, 2, 5] } else { vec![1] };
        assert_eq!(sim.sql(successor, &mut Session::default(), query), expected);
        let core = &sim.members[successor].node.core;
        assert!(core.unfinished().is_empty());
        let image = core.checkpoint(u64::MAX).unwrap();
        let restored = Core::restore(core.applied, &image).unwrap();
        assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
        assert_eq!(
            restored
                .decide(&Session::default(), query, restored.applied + 1)
                .reply
                .unwrap()
                .collect_rows(),
            expected
        );
    }
}

#[test]
fn collation_fence_survives_promotion() {
    let mut sim = Sim::new();
    let primary = sim.elect();
    let mut s = Session::default();
    for q in [
        "create table t(k text collate vedb_ascii unique)",
        "insert into t values('Z')",
        "alter table t upgrade collation",
    ] {
        sim.sql(primary, &mut s, q);
    }
    sim.tick();
    sim.crash(primary);
    let next = sim.elect();
    let mut fresh = Session::default();
    let insert = "insert into t values('z')";
    assert_eq!(
        sim.try_sql(next, &mut fresh, insert).unwrap_err().code,
        "55000"
    );
    sim.sql(next, &mut fresh, "alter table t validate collation");
    assert_eq!(
        sim.try_sql(next, &mut fresh, insert).unwrap_err().code,
        "23505"
    );
}

#[test]
fn partition_follows_transfer_and_restore() {
    for ty in ["numeric", "timestamp"] {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        let mut writer = Session::default();
        sim.sql(0, &mut writer, "create table old(v int)");
        let ddl = format!("create table t(v {ty},k int unique) partition by range(k)");
        let mut rx = transfer(&mut sim, 0, 2);
        for _ in 0..15 {
            sim.tick();
        }
        assert_eq!(rx.try_recv().unwrap(), Ok(()));
        assert_eq!(sim.elect(), 1);
        let core = &sim.members[1].node.core;
        let start = core.applied;
        let image = core.checkpoint(core.checkpoint_size()).unwrap();
        sim.sql(1, &mut writer, &ddl);
        sim.sql(
            1,
            &mut writer,
            "create table a partition of t for values from (0) to (10)",
        );
        sim.sql(1, &mut writer, "insert into t values(null,4)");
        let node = &sim.members[1].node;
        let mut replay = Core::restore(start, &image).unwrap();
        let (end, log) = node.voter.persisted_log();
        for entry in &log[start as usize..end] {
            replay.apply_committed(entry.index, &entry.data).unwrap();
        }
        let image = replay.checkpoint(replay.checkpoint_size()).unwrap();
        let recovered = Core::restore(replay.applied, &image).unwrap();
        for state in [&node.core, &replay, &recovered] {
            assert_eq!(
                state
                    .decide(&Session::default(), "select k from a", state.applied + 1)
                    .reply
                    .unwrap()
                    .collect_rows(),
                [4]
            );
        }
    }
}
