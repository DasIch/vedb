use super::*;

#[test]
fn format_activation_requires_all_readers_follows_transfer_and_survives_restart() {
    for late in [0, 2] {
        let mut sim = Sim::new();
        for (i, member) in sim.members.iter_mut().enumerate() {
            member.rollout.requested = i != late;
        }
        let mut session = Session::default();
        assert_eq!(sim.elect(), 0);
        sim.sql(0, &mut session, "create table t(v int)");
        let mut rx = transfer(&mut sim, 0, 2);
        for _ in 0..15 {
            sim.tick();
        }
        assert_eq!(rx.try_recv().unwrap(), Ok(()));
        assert_eq!(sim.elect(), 1);
        sim.sql(1, &mut session, "insert into t values(1)");
        sim.tick();
        let node = &sim.members[1].node;
        assert!(!node.core.activated);
        let (_, log) = node.voter.persisted_log();
        assert_eq!(log.last().unwrap().data[0], 2);
        let base = node.core.checkpoint(8192).unwrap();
        let start = node.core.applied;
        assert!(base.starts_with(b"VEC2"));
        sim.members[late].rollout.requested = true;
        sim.sql(1, &mut session, "select * from t");
        // Persist the proposal on the leader, with all append messages
        // still in flight. No format switch on local flush alone.
        while !sim.messages.is_empty() && !sim.messages.iter().any(format::protected) {
            sim.deliver();
        }
        assert!(sim.messages.iter().any(format::protected));
        assert!(!sim.members[1].node.core.activated);
        // An older member's discovery request cannot create a learner.
        let mut join = Message {
            from: 6,
            to: 2,
            ..Message::default()
        };
        join.set_msg_type(raft::eraftpb::MessageType::MsgPropose);
        sim.members[1].receive(join.clone()).unwrap();
        assert_eq!(sim.members[1].join, Some(6));
        sim.tick();
        assert!(sim.members.iter().all(|m| m.node.core.activated));
        assert!(sim.members[1].node.voter.membership().learners.is_empty());
        sim.sql(1, &mut session, "insert into t values(2)");
        sim.tick();
        let node = &sim.members[1].node;
        let (_, log) = node.voter.persisted_log();
        assert_eq!(log.last().unwrap().data[0], 4);
        let mut restored = Core::restore(start, &base).unwrap();
        for e in &log[start as usize..] {
            restored.apply_committed(e.index, &e.data).unwrap();
        }
        assert_eq!(
            restored.checkpoint(8192).unwrap(),
            node.core.checkpoint(8192).unwrap()
        );

        sim.members[1].receive(join).unwrap();
        assert!(sim.members[1].join.is_none());
        sim.crash(1);
        assert!(sim.members[1].node.core.activated);
        let next = sim.elect();
        assert_eq!(sim.sql(next, &mut session, "select * from t"), [1, 2]);
    }
}

#[test]
fn format_probe_and_wire_boundary() {
    let binary = std::env::current_exe().unwrap();
    format::check_reader(&binary).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let bad = tmp.path().join("bad");
    std::fs::write(&bad, b"old reader").unwrap();
    assert!(format::check_reader(&bad).is_err());
    assert!(format::check_reader(tmp.path()).is_err());
    std::fs::copy(&binary, &bad).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&bad)
        .unwrap()
        .write_all(b"wrong")
        .unwrap();
    assert!(format::check_reader(&bad).is_err());
    let mut member = reopen(1, Disk::default());
    for activated in [false, true] {
        member.node.core.activated = activated;
        let mut bytes = vec![];
        let msg = member.advertise(Message::default());
        write_frame(&mut bytes, &msg, 12).unwrap();
        assert_eq!(&bytes[..4], format::MAGIC);
        assert_eq!(read_frame(&bytes[..], 12).unwrap(), msg);
        bytes[3] ^= 1;
        assert!(read_frame(&bytes[..], 12).is_err());
    }
}

#[test]
fn format_switch_resolves_an_interrupted_activation_through_election() {
    for replicated in [false, true] {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        let mut session = Session::default();
        sim.sql(0, &mut session, "create table t(v int)");
        sim.tick();
        for m in &mut sim.members {
            m.rollout.requested = true;
        }
        sim.sql(0, &mut session, "select * from t");
        while !sim.messages.iter().any(format::protected) {
            sim.deliver();
        }
        if replicated {
            // One durable follower. Lose the reply before local leader apply.
            let i = sim.messages.iter().position(format::protected).unwrap();
            sim.messages.swap(0, i);
            sim.deliver();
        }
        sim.messages.clear();
        sim.crash(0);
        assert!(sim.members.iter().all(|m| !m.node.core.activated));
        for m in &mut sim.members {
            m.rollout.requested = false;
        }
        let leader = sim.elect();
        sim.sql(leader, &mut session, "insert into t values(57)");
        let node = &sim.members[leader].node;
        assert_eq!(node.core.activated, replicated);
        let (_, log) = node.voter.persisted_log();
        assert_eq!(log.last().unwrap().data[0], if replicated { 4 } else { 2 });
        sim.cut = None;
        for _ in 0..15 {
            sim.tick();
        }
        assert!(
            sim.members
                .iter()
                .all(|m| m.node.core.activated == replicated)
        );
    }
}

#[test]
fn first_catalog_and_update_writes_need_only_a_quorum() {
    // The third voter has never acknowledged this leader in this term.
    let mut sim = Sim::new();
    sim.cut = Some(2);
    let primary = sim.elect();
    let mut writer = Session::default();
    for sql in [
        "create table t(k int primary key, v numeric)",
        "insert into t values(1,0.1)",
        "begin",
        "savepoint s",
        "update t set v=0.2",
        "rollback to s",
        "commit",
    ] {
        sim.sql(primary, &mut writer, sql);
    }
    sim.cut = None;
    for _ in 0..15 {
        sim.tick();
    }
    assert_eq!(
        sim.sql(2, &mut Session::replica(), "select k from t where v=0.1"),
        [1]
    );
}
