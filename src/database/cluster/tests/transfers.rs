use super::*;

#[test]
fn transfer_catches_up_both_targets_and_fences_old_sessions() {
    for target in [1, 2] {
        for delay in 0..=8 {
            let mut sim = Sim::new();
            assert_eq!(sim.elect(), 0);
            let mut s = Session::default();
            sim.sql(0, &mut s, "create table t(v int)");
            let term = sim.members[0].node.voter.leader_term().unwrap();
            let mut stale = Cluster::session(false, crate::DatabaseId::default(), (term, 0));
            let mut replica = Session::replica();
            sim.cut = Some(target);
            sim.sql(0, &mut s, "insert into t values(42)");
            sim.sql(0, &mut s, "begin");
            sim.sql(0, &mut s, "insert into t values(7)");
            sim.sql(0, &mut s, "insert into t values(8)");
            // Suppress a committed reply to the client before draining.
            sim.begin_query(0, &mut s, "commit");
            while sim.deliver().is_none() {}
            sim.sql(0, &mut stale, "begin");
            sim.sql(0, &mut stale, "insert into t values(99)");
            let mut rx = transfer(&mut sim, 0, VOTERS[target]);
            for _ in 0..delay {
                sim.tick();
                assert!(sim.members[0].transfer.is_some());
                assert!(sim.members[0].node.voter.leader_term().is_some());
            }
            sim.cut = None;
            for _ in 0..30 {
                sim.tick();
                if sim.members[0].transfer.is_none() {
                    break;
                }
            }
            assert_eq!(rx.try_recv().unwrap(), Ok(()));
            assert_eq!(sim.elect(), target);
            assert_eq!(
                sim.try_sql(0, &mut stale, "commit").unwrap_err().code,
                "08006"
            );
            assert_eq!(
                sim.try_sql(target, &mut replica, "insert into t values(10)")
                    .unwrap_err()
                    .code,
                "25006"
            );
            let mut fresh = Session::default();
            assert_eq!(sim.sql(target, &mut fresh, "select * from t"), [42, 7, 8]);
            sim.sql(target, &mut fresh, "insert into t values(9)");
            assert_eq!(
                sim.sql(target, &mut fresh, "select * from t"),
                [42, 7, 8, 9]
            );
        }
    }
}

#[test]
fn interrupted_transfer_bounds_the_drain_and_resumes_through_a_barrier() {
    for after_catchup in [false, true] {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        let term = sim.members[0].node.voter.leader_term().unwrap();
        let mut idle = Cluster::session(false, crate::DatabaseId::default(), (term, 0));
        let mut writer = Cluster::session(false, crate::DatabaseId::default(), (term, 0));
        sim.sql(0, &mut writer, "create table t(v int)");
        sim.sql(0, &mut writer, "begin");
        sim.sql(0, &mut writer, "insert into t values(99)");
        sim.members[0].fences = Some(FenceSchedule {
            period: TICK,
            elapsed: Duration::ZERO,
            sample: Some(1),
        });
        let mut rx = transfer(&mut sim, 0, 2);
        let end = sim.members[0].node.voter.next_index();
        if after_catchup {
            while !sim
                .messages
                .iter()
                .any(|m| m.get_msg_type() == raft::eraftpb::MessageType::MsgTimeoutNow)
            {
                assert!(sim.deliver().is_none());
            }
        }
        sim.cut = Some(1);
        assert!(transfer(&mut sim, 0, 3).try_recv().unwrap().is_err());
        assert_eq!(
            sim.try_sql(0, &mut Session::default(), "select 1")
                .unwrap_err()
                .code,
            "08006"
        );
        for _ in 0..29 {
            sim.tick();
            assert!(sim.members[0].transfer.is_some());
            assert_eq!(sim.members[0].node.voter.next_index(), end);
        }
        sim.tick();
        assert!(rx.try_recv().unwrap().unwrap_err().contains("timed out"));
        assert_eq!(
            sim.try_sql(0, &mut idle, "select 1").unwrap_err().code,
            "08006"
        );
        assert_eq!(
            sim.try_sql(0, &mut writer, "commit").unwrap_err().code,
            "08006"
        );
        let mut fresh = Session::default();
        sim.sql(0, &mut fresh, "insert into t values(42)");
        assert_eq!(sim.sql(0, &mut fresh, "select * from t"), [42]);
        assert!(sim.members[0].node.core.unfinished().is_empty());
    }
}

#[test]
fn exclude_membership_changes_and_unadmitted_transfers() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    for (from, target) in [(0, 1), (0, 9), (1, 3)] {
        assert!(
            transfer(&mut sim, from, target)
                .try_recv()
                .unwrap()
                .is_err()
        );
    }
    sim.members[0].node.journal.remaining = Some(0);
    assert!(transfer(&mut sim, 0, 2).try_recv().unwrap().is_err());
    sim.members[0].node.journal.remaining = None;
    let mut msg = Message {
        from: 2,
        to: 1,
        ..Default::default()
    };
    msg.set_msg_type(raft::eraftpb::MessageType::MsgTransferLeader);
    sim.members[0].receive(msg).unwrap();
    sim.drive(0);
    assert!(
        !sim.messages
            .iter()
            .any(|m| m.get_msg_type() == raft::eraftpb::MessageType::MsgTimeoutNow)
    );
    let mut join = Message {
        from: 5,
        to: 1,
        ..Default::default()
    };
    join.set_msg_type(raft::eraftpb::MessageType::MsgPropose);
    sim.members[0].receive(join).unwrap();
    assert!(transfer(&mut sim, 0, 3).try_recv().unwrap().is_err());
    for _ in 0..3 {
        sim.tick();
    }
    assert!(sim.members[0].node.voter.membership().learners.contains(&5));
    assert!(transfer(&mut sim, 0, 3).try_recv().unwrap().is_err());
}

#[test]
fn isolated_old_leader_resumes_without_authority_after_transfer() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    sim.sql(0, &mut Session::default(), "create table t(v int)");
    let mut response = transfer(&mut sim, 0, 2);
    loop {
        let campaign = sim.messages.front().unwrap().get_msg_type()
            == raft::eraftpb::MessageType::MsgTimeoutNow;
        sim.deliver();
        if campaign {
            break;
        }
    }
    sim.cut = Some(0);
    assert_eq!(sim.elect(), 1);
    sim.sql(1, &mut Session::default(), "insert into t values(42)");
    for _ in 0..30 {
        sim.tick();
    }
    assert!(response.try_recv().unwrap().is_err());
    assert_eq!(
        sim.try_sql(0, &mut Session::default(), "select * from t")
            .unwrap_err()
            .code,
        "08006"
    );
    sim.cut = None;
    for _ in 0..10 {
        sim.tick();
    }
    assert_eq!(
        sim.try_sql(0, &mut Session::default(), "insert into t values(9)")
            .unwrap_err()
            .code,
        "08006"
    );
    assert_eq!(sim.sql(0, &mut Session::replica(), "select * from t"), [42]);
}
