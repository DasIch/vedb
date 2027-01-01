use super::*;

#[test]
fn temporary_copy_survives_leader_loss_only_after_commit() {
    for commit in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut owner = Session::default();
        for sql in [
            "create table published(k int primary key)",
            "create temp table staging(k int)",
            "insert into staging values(7)",
            "begin",
            "insert into published select * from staging",
        ] {
            sim.sql(leader, &mut owner, sql);
        }
        assert_eq!(sim.sql(leader, &mut owner, "select k from published"), [7]);
        let mut replica = Session::replica();
        for sql in [
            "create temp table private(k int)",
            "insert into published select * from staging",
        ] {
            assert_eq!(
                sim.try_sql((leader + 1) % 3, &mut replica, sql)
                    .unwrap_err()
                    .code,
                "25006"
            );
        }
        if commit {
            sim.sql(leader, &mut owner, "commit");
        }
        sim.crash(leader);
        let successor = sim.elect();
        let mut fresh = Session::default();
        assert_eq!(
            sim.sql(successor, &mut fresh, "select k from published"),
            if commit { vec![7] } else { vec![] }
        );
        assert_eq!(
            sim.try_sql(successor, &mut fresh, "select k from staging")
                .unwrap_err()
                .code,
            "42P01"
        );
    }
}

#[test]
fn asynchronous_temporary_copy_respects_transaction_ownership() {
    let (tx, rx) = mpsc::sync_channel(1);
    let cluster = Cluster {
        _archive: None,
        gate: Arc::default(),
        events: Some(Arc::new(tx)),
        address: "127.0.0.1:0".parse().unwrap(),
        workers: vec![],
    };
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    let mut run = |sql: &str, expected: &[&str]| {
        let mut future = std::pin::pin!(cluster.execute_async(&mut session, sql));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for command in expected {
            assert!(future.as_mut().poll(&mut cx).is_pending(), "{sql}");
            let Event::Query(mut state, query, client) = rx.try_recv().unwrap() else {
                panic!()
            };
            assert_eq!(query.text(), *command);
            let reply = sim.execute(leader, &mut state, query);
            assert!(
                client
                    .reply
                    .send(Ok(Decision {
                        session: *state,
                        reply,
                        proposal: None
                    }))
                    .is_ok()
            );
        }
        let std::task::Poll::Ready(result) = future.as_mut().poll(&mut cx) else {
            panic!("extra command for {sql}")
        };
        result.unwrap()
    };
    let copy = "insert into published select * from staging";
    for sql in [
        "create table published(k int primary key)",
        "create temp table staging(k int)",
        "insert into staging values(7)",
        "insert into staging values(8)",
        "begin",
    ] {
        run(sql, &[sql]);
    }
    assert_eq!(run(copy, &[copy, copy]).tag, "INSERT 0 2");
    run("rollback", &["rollback"]);
    let scan = "select k from published order by k";
    assert!(run(scan, &[scan]).collect_rows().is_empty());
    assert_eq!(run(copy, &[copy, copy, "COMMIT"]).tag, "INSERT 0 2");
    assert_eq!(run(scan, &[scan]).collect_rows(), [7, 8]);
}

#[test]
fn unlogged_rejoin_transfer_and_restart() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut owner = Session::default();
    for q in [
        "create unlogged table stage(k int primary key)",
        "create table sink(k int)",
        "begin",
        "insert into stage values(1)",
        "insert into sink select * from stage",
        "commit",
    ] {
        sim.sql(0, &mut owner, q);
    }
    let scan = "select k from stage";
    assert_eq!(sim.sql(0, &mut Session::default(), scan), [1]);
    sim.tick();
    assert_eq!(
        sim.try_sql(1, &mut Session::replica(), scan)
            .unwrap_err()
            .code,
        "0A000"
    );
    for (from, to) in [(0, 1), (1, 0)] {
        let term = sim.members[from].node.voter.leader_term().unwrap();
        let mut stale = Cluster::session(false, crate::DatabaseId::default(), (term, 0));
        let mut rx = transfer(&mut sim, from, VOTERS[to]);
        for _ in 0..30 {
            sim.tick();
            if sim.members[from].transfer.is_none() {
                break;
            }
        }
        assert_eq!(rx.try_recv().unwrap(), Ok(()));
        assert_eq!(sim.elect(), to);
        assert_eq!(
            sim.try_sql(from, &mut stale, scan).unwrap_err().code,
            "08006"
        );
        let mut fresh = Session::default();
        assert!(sim.sql(to, &mut fresh, scan).is_empty());
        assert_eq!(sim.sql(to, &mut fresh, "select * from sink"), [1]);
        sim.sql(to, &mut fresh, "insert into stage values(2)");
    }
    sim.crash(0);
    sim.cut = None;
    let leader = sim.elect();
    assert!(sim.sql(leader, &mut Session::default(), scan).is_empty());
    assert_eq!(
        sim.sql(leader, &mut Session::default(), "select * from sink"),
        [1]
    );
}

#[test]
fn unlogged_transfer_before_first_sql_fences_the_clean_image() {
    for interrupt in [false, true] {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        let mut owner = Session::default();
        for q in [
            "create unlogged table stage(k int)",
            "create table sink(k int)",
            "insert into stage values(17)",
            "insert into sink select * from stage",
        ] {
            sim.sql(0, &mut owner, q);
        }
        sim.tick();
        let node = &sim.members[0].node;
        let term = node.voter.leader_term().unwrap();
        let mut image = Vec::new();
        node.core.write_unlogged(&mut image, 1, term).unwrap();
        for i in 0..3 {
            sim.crash(i);
        }
        sim.cut = None;
        let node = &sim.members[0].node;
        node.core
            .read_unlogged(image.as_slice(), 1, &node.temp_pool)
            .unwrap();
        assert_eq!(sim.elect(), 0);
        assert_eq!(sim.members[0].node.voter.leader_term(), Some(term + 1));
        assert_eq!(sim.members[0].ready_term, None);
        if interrupt {
            sim.cut = Some(1);
            let mut rx = transfer(&mut sim, 0, 2);
            assert_eq!(sim.members[0].clean_unlogged_term(), None);
            for _ in 0..30 {
                sim.tick();
            }
            assert!(rx.try_recv().unwrap().unwrap_err().contains("timed out"));
            assert_eq!(sim.members[0].node.voter.leader_term(), Some(term + 1));
        }
        let mut fresh = Session::default();
        assert_eq!(
            sim.sql(0, &mut fresh, "select * from stage"),
            if interrupt { vec![] } else { vec![17] }
        );
        assert_eq!(sim.sql(0, &mut fresh, "select * from sink"), [17]);
    }
}

#[test]
fn unlogged_clean_restart_without_sql_between_elections() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut owner = Session::default();
    sim.sql(0, &mut owner, "create unlogged table stage(k int)");
    sim.sql(0, &mut owner, "insert into stage values(17)");
    sim.tick();
    for cycle in 0..2 {
        let leader = &sim.members[0];
        let term = leader.node.voter.leader_term().unwrap();
        if cycle == 1 {
            assert_eq!(leader.ready_term, None);
        }
        assert_eq!(leader.clean_unlogged_term(), Some(term));
        let mut image = Vec::new();
        leader
            .node
            .core
            .write_unlogged(&mut image, 1, term)
            .unwrap();
        for i in 0..3 {
            sim.crash(i);
        }
        sim.cut = None;
        let node = &sim.members[0].node;
        node.core
            .read_unlogged(image.as_slice(), 1, &node.temp_pool)
            .unwrap();
        assert_eq!(sim.members[0].clean_unlogged_term(), None);
        assert_eq!(sim.elect(), 0);
        assert_eq!(sim.members[0].node.voter.leader_term(), Some(term + 1));
        // An unapplied suffix must not authorize the next clean image.
        sim.members[0].node.voter.barrier(false).unwrap();
        assert_eq!(sim.members[0].clean_unlogged_term(), None);
        sim.tick();
    }
    assert_eq!(
        sim.sql(0, &mut Session::default(), "select * from stage"),
        [17]
    );
    sim.begin_query(0, &mut Session::default(), "select * from stage");
    assert_eq!(sim.members[0].clean_unlogged_term(), None);
}
