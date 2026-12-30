use super::*;
use raft::eraftpb::MessageType;

fn ready() -> (Sim, Message) {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    for member in &mut sim.members {
        member.rollout.index_requested = true;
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
    let (mut sim, response) = ready();
    assert!(sim.members[0].compatible(&response));
    assert!(sim.members[0].activate().unwrap());
    sim.drive(0);
    let append = sim
        .messages
        .iter()
        .find(|msg| !msg.entries.is_empty())
        .unwrap();
    assert_eq!(format::magic(append), b"VEDH");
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
    assert!(sim.members.iter().all(|m| m.node.core.index_active));
    let leader = &mut sim.members[0];
    assert!(leader.node.voter.membership().learners.is_empty());
    leader.receive(join).unwrap();
    assert!(leader.join.is_none());
    assert_eq!(
        format::magic(&leader.advertise(Message::default())),
        b"VEDH"
    );
}

#[test]
fn secondary_standalone_reserves_activation_once() {
    use crate::database::Database;
    let tmp = tempfile::tempdir().unwrap();
    if let Ok(case) = std::env::var("VEDB_TEST_INDEX_BUDGET") {
        let open = || Database::open(tmp.path());
        if case == "short" {
            let error = open().err().unwrap();
            assert!(error.to_string().contains("insufficient space to activate"));
        } else {
            for _ in 0..2 {
                let db = open().unwrap();
                assert!(db.node.lock().unwrap().core.index_active);
            }
        }
        return;
    }
    // Measure the initial campaign barrier on a fresh journal.
    let db = Database::open(tmp.path()).unwrap();
    assert!(!db.node.lock().unwrap().core.index_active);
    drop(db);
    let used = std::fs::read_dir(tmp.path())
        .unwrap()
        .map(Result::unwrap)
        .filter(|f| f.path().extension().is_some_and(|ext| ext == "wal"))
        .map(|f| f.metadata().unwrap().len())
        .sum::<u64>();
    let exact = used + OVERHEAD + crate::core::redo::ACTIVATE_INDEX.len() as u64;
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
            .env("VEDB_TEST_INDEX_BUDGET", case)
            .env("VEDB_ACTIVATE_INDEX_READER", &exe)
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
            log.matches("applied secondary index format at index 2")
                .count(),
            2 * usize::from(case == "exact"), // initial application and replay
            "{log}"
        );
    }
}
