//! Virtual ticks, deterministic election deadlines and FIFO message delivery.
//! A cut drops all traffic to and from one member, including queued messages.
use super::*;
use crate::{database::simulation::Disk, journal::replay_segment};
use std::collections::VecDeque;

struct Sim<W = Disk> {
    members: [Replica<W>; 3],
    offline: Option<usize>,
    messages: VecDeque<Message>,
    traffic: Option<batched_recovery::Traffic>,
    cut: Option<usize>,
}

impl Sim {
    fn new() -> Self {
        Self {
            members: std::array::from_fn(|i| reopen(VOTERS[i], Disk::default())),
            messages: VecDeque::new(),
            traffic: None,
            offline: None,
            cut: None,
        }
    }

    fn crash(&mut self, i: usize) {
        self.cut = Some(i);
        let disk = std::mem::take(&mut self.members[i].node.journal);
        self.members[i] = reopen(self.members[i].node.voter.id(), disk);
    }
}

impl<W: Wal> Sim<W> {
    fn drive(&mut self, i: usize) -> Option<Reply> {
        self.members[i]
            .drive(|msg| self.messages.push_back(msg))
            .unwrap()
    }

    fn deliver(&mut self) -> Option<Reply> {
        if let Some(traffic) = &mut self.traffic {
            traffic.observe(&self.messages);
        }
        let msg = self.messages.pop_front().unwrap();
        let i = slot(msg.to);
        if self.cut == Some(i) || self.cut == Some(slot(msg.from)) {
            return None;
        }
        self.members[i].receive(msg).unwrap();
        self.drive(i)
    }

    fn tick(&mut self) -> Option<Reply> {
        let mut reply = None;
        for i in 0..3 {
            if self.offline == Some(i) {
                continue;
            }
            let voter = &mut self.members[i].node.voter;
            voter.set_timeout(20 + 3 * i);
            self.members[i].tick(|m| self.messages.push_back(m));
            reply = self.drive(i).or(reply);
        }
        let mut delivered = 0;
        while !self.messages.is_empty() {
            delivered += 1;
            assert!(
                delivered <= 10_000,
                "message queue did not drain in one tick"
            );
            reply = self.deliver().or(reply);
        }
        reply
    }

    fn elect(&mut self) -> usize {
        for _ in 0..60 {
            self.tick();
            for i in 0..3 {
                if self.cut != Some(i) && self.members[i].node.voter.leader_term().is_some() {
                    return i;
                }
            }
        }
        panic!("no leader");
    }

    fn begin_query(&mut self, i: usize, session: &mut Session, sql: &str) {
        assert!(
            self.members[i]
                .start(std::mem::take(session), sql.into())
                .unwrap()
                .is_none()
        );
        assert!(self.drive(i).is_none());
    }

    fn sql(&mut self, i: usize, session: &mut Session, sql: &str) -> Vec<i32> {
        self.try_sql(i, session, sql).unwrap()
    }

    fn try_sql(
        &mut self,
        i: usize,
        session: &mut Session,
        sql: &str,
    ) -> Result<Vec<i32>, Diagnostic> {
        self.execute(i, session, sql.into())
            .map(ResultSet::collect_rows)
    }

    fn execute(
        &mut self,
        i: usize,
        session: &mut Session,
        sql: Query,
    ) -> Result<ResultSet, Diagnostic> {
        let statement = sql.sql.clone();
        if let Some(reply) = self.members[i].start(std::mem::take(session), sql).unwrap() {
            let decision = reply?;
            *session = decision.session;
            return decision.reply;
        }
        assert!(self.drive(i).is_none());
        // Stop immediately on local apply, before sending commit notifications.
        for _ in 0..200 {
            let reply = if self.messages.is_empty() {
                self.tick()
            } else {
                self.deliver()
            };
            if let Some(result) = reply {
                let decision = result?;
                *session = decision.session;
                return decision.reply;
            }
        }
        panic!("query stalled on member {i}: {statement}");
    }
}

#[test]
fn access_rollout_and_revocation_across_leader_loss() {
    let login = |id| Session::default().authenticated(crate::RoleId::new(id).unwrap());
    for commit in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut owner = login(1);
        sim.sql(leader, &mut owner, "select 1");
        sim.tick();
        let mut old = Message {
            from: 3,
            to: 1,
            term: sim.members[leader].node.voter.leader_term().unwrap(),
            ..Default::default()
        };
        old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
        old.mut_unknown_fields().add_varint(1001, 1);
        sim.cut = Some(2);
        assert!(sim.members[leader].compatible(&old));
        assert_eq!(
            sim.try_sql(leader, &mut owner, "create table t(v int)")
                .unwrap_err()
                .code,
            "0A000"
        );
        sim.cut = None;
        sim.sql(leader, &mut owner, "select 1");
        sim.tick();
        sim.begin_query(leader, &mut owner, "create table t(v int)");
        while !sim.messages.iter().any(|m| format::magic(m) == b"VED7") {
            sim.deliver();
        }
        let first = sim
            .messages
            .iter()
            .find(|m| format::magic(m) == b"VED7")
            .unwrap();
        let mut bytes = vec![];
        write_frame(&mut bytes, first, 19).unwrap();
        assert_eq!(read_frame(&bytes[..], 19).unwrap(), *first);
        let decision = sim.tick().unwrap().unwrap();
        decision.reply.unwrap();
        owner = decision.session;
        assert!(!sim.members[leader].compatible(&old));
        for sql in [
            "insert into t values(42)",
            "grant select on t to public",
            "begin",
            "revoke select on t from public",
        ] {
            sim.sql(leader, &mut owner, sql);
        }
        assert_eq!(sim.sql(leader, &mut login(2), "select * from t"), [42]);
        if commit {
            sim.sql(leader, &mut owner, "commit");
        }
        sim.crash(leader);
        let successor = sim.elect();
        let result = sim.try_sql(successor, &mut login(2), "select * from t");
        if commit {
            assert_eq!(result.unwrap_err().code, "42501");
        } else {
            assert_eq!(result.unwrap(), [42]);
        }
        assert_eq!(sim.sql(successor, &mut login(1), "select * from t"), [42]);
    }
}

#[test]
fn restored_voters_start_at_the_sql_cut_with_fresh_membership() {
    use raft::Storage;

    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table t(v int)");
    sim.sql(leader, &mut session, "insert into t values(42)");
    let core = &sim.members[leader].node.core;
    let cut = core.applied;
    let image = core.checkpoint(8192).unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("restored");
    let ports = [6201, 6202, 6203];
    assert!(Cluster::seed(&root, [6201; 3], 17, 9, &image, cut).is_err());
    assert!(!root.exists());
    Cluster::seed(&root, ports, 17, 9, &image, cut).unwrap();

    for id in VOTERS {
        let path = root.join(id.to_string());
        let (_, mut identity) = membership::identity(&path, id, ports, 17, false).unwrap();
        let store = MemStorage::new();
        let (index, seed) = Cluster::load_seed(&path, &mut identity, &store).unwrap();
        assert_eq!(seed.as_deref(), Some(image.as_slice()));
        let restored = Core::restore(index, seed.as_ref().unwrap()).unwrap();
        assert_eq!(restored.applied, cut);
        assert_eq!(store.rl().hard_state().commit, cut);
        assert_eq!(store.first_index().unwrap(), cut + 1);
        assert_eq!(store.last_index().unwrap(), cut);
        assert_eq!(store.initial_state().unwrap().conf_state.voters, VOTERS);
        let read = restored.decide(&session, "select v from t", cut + 1);
        assert_eq!(read.reply.unwrap().collect_rows(), [42]);
    }
}

#[test]
fn crash_before_commit_notification() {
    for late_follower in [1, 2] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut s = Session::default();
        sim.sql(leader, &mut s, "create table t(v int)");
        sim.sql(leader, &mut s, "begin");
        sim.sql(leader, &mut s, "insert into t values(42)");
        sim.cut = Some(late_follower);
        sim.sql(leader, &mut s, "commit");
        let applied = sim.members[leader].node.core.applied;
        for i in [1, 2] {
            assert!(sim.members[i].node.core.applied < applied);
        }
        sim.crash(leader);
        let successor = sim.elect();
        assert_eq!(sim.sql(successor, &mut s, "select * from t"), [42]);
    }
}

#[test]
fn partition_fences_old_primary() {
    for query in ["commit", "select * from t"] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut s = Session::default();
        sim.sql(leader, &mut s, "create table t(v int)");
        sim.sql(leader, &mut s, "begin");
        sim.sql(leader, &mut s, "insert into t values(99)");
        sim.cut = Some(leader);
        sim.begin_query(leader, &mut s, query);
        let reply = (0..50).find_map(|_| sim.tick()).unwrap();
        assert!(reply.is_err());
        let next = sim.elect();
        assert!(sim.sql(next, &mut s, "select * from t").is_empty());
        sim.cut = None;
        for _ in 0..20 {
            sim.tick();
        }
        sim.sql(next, &mut s, "insert into t values(1)");
        assert_eq!(sim.sql(next, &mut s, "select * from t"), [1]);
    }
}

#[test]
fn lost_commit_reply_is_atomic() {
    for committed in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut s = Session::default();
        for sql in [
            "create table t(v int)",
            "begin",
            "insert into t values(7)",
            "insert into t values(8)",
        ] {
            sim.sql(leader, &mut s, sql);
        }
        sim.begin_query(leader, &mut s, "commit");
        // Crash with a local-only outcome or discard the successful reply.
        while !matches!(
            sim.members[leader].pending.as_ref().unwrap().stage,
            Stage::Apply(_)
        ) {
            assert!(sim.deliver().is_none());
        }
        if committed {
            while sim.deliver().is_none() {}
        }
        sim.crash(leader);
        let next = sim.elect();
        let expected = if committed { vec![7, 8] } else { vec![] };
        for _ in 0..2 {
            assert_eq!(sim.sql(next, &mut s, "select * from t"), expected);
        }
    }
}

#[test]
fn journal_is_bound_to_the_member_and_peer_list() {
    let dir = tempfile::tempdir().unwrap();
    let open = |id, ports| Cluster::open(dir.path(), id, ports, Some(0), 42, true);
    let ports = [56001, 56002, 56003];
    drop(open(1, ports).unwrap());
    assert!(Database::open(dir.path()).is_err());
    assert!(Cluster::open(dir.path(), 1, ports, Some(0), 43, false).is_err());
    assert!(open(2, ports).is_err());
    assert!(open(1, [56001, 56002, 56004]).is_err());
    drop(Cluster::open(dir.path(), 1, ports, Some(0), 42, false).unwrap());
}

#[test]
fn replica_hides_provisional_rows_and_stays_read_only_after_promotion() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut writer = Session::default();
    sim.sql(leader, &mut writer, "create table t(v int)");
    sim.sql(leader, &mut writer, "begin");
    sim.sql(leader, &mut writer, "insert into t values(42)");
    sim.tick();
    let follower = 1;
    let before = sim.members[follower].node.core.applied;
    assert_eq!(before, sim.members[leader].node.core.applied);
    assert_eq!(sim.members[follower].node.core.unfinished().len(), 1);
    let pause = tempfile::NamedTempFile::new().unwrap();
    sim.members[follower].pause_file = Some(pause.path().into());
    sim.sql(leader, &mut writer, "commit");
    sim.tick();
    assert_eq!(
        sim.members[follower].deferred.last().unwrap().index,
        sim.members[leader].node.core.applied
    );
    assert_eq!(sim.members[follower].node.core.applied, before);
    let mut reader = Session::replica();
    let mut local = |sim: &mut Sim, sql: &str| {
        let decision = sim.members[follower]
            .start(std::mem::take(&mut reader), sql.into())
            .unwrap()
            .unwrap()
            .unwrap();
        reader = decision.session;
        decision.reply.map(|r| r.collect_rows()).map_err(|e| e.code)
    };
    assert!(local(&mut sim, "select * from t").unwrap().is_empty());
    drop(pause);
    sim.tick();
    assert_eq!(local(&mut sim, "select * from t").unwrap(), [42]);
    sim.cut = Some(leader);
    assert_eq!(sim.elect(), follower);
    assert_eq!(local(&mut sim, "create table u(v int)"), Err("25006"));
    assert_eq!(local(&mut sim, "insert into t values(7)"), Err("25006"));
}

fn reopen(id: u64, disk: Disk) -> Replica<Disk> {
    reopen_with_core(id, disk, Core::default())
}

fn reopen_with_core(id: u64, disk: Disk, core: Core) -> Replica<Disk> {
    let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
    replay_segment(&disk.durable, true, &store).unwrap();
    let mut r = Replica::recover(id, store, disk).unwrap();
    r.node.core = core;
    r.drive(|_| {}).unwrap();
    r
}

#[test]
fn replacement_requires_surviving_quorum() {
    for lost_both in [false, true] {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        let mut s = Session::default();
        sim.sql(0, &mut s, "create table t(v int)");
        sim.cut = Some(2);
        sim.sql(0, &mut s, "insert into t values(42)");
        sim.members[1] = reopen(5, Disk::default());
        sim.cut = Some(0);
        if lost_both {
            sim.members[2] = reopen(6, Disk::default());
            sim.cut = None;
        }
        for _ in 0..80 {
            sim.tick();
        }
        for r in &sim.members {
            assert!(r.node.voter.leader_term().is_none());
        }
        if lost_both {
            continue;
        }
        sim.cut = None;
        let leader = sim.elect();
        for _ in 0..30 {
            sim.tick();
        }
        for r in &sim.members {
            let c = r.node.voter.membership();
            assert!(
                c.voters.contains(&5)
                    && c.voters.len() == 3
                    && c.learners.is_empty()
                    && c.voters_outgoing.is_empty(),
                "{c:?}"
            );
        }
        sim.cut = Some(leader);
        let next = sim.elect();
        assert_eq!(sim.sql(next, &mut s, "select * from t"), [42]);
    }
}

// Use the simulator's persisted WAL at the exact learner, joint or
// retired-member transition, before delivering another packet.
fn check_membership_checkpoint(node: &Node<Disk>) {
    use crate::{
        database::checkpoint_tests::{CUTS, interrupt},
        journal::checkpoint::Step,
    };
    let id = node.voter.id();
    let identity = format!("{id} 17");
    let store = || MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
    for cut in CUTS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut journal = Journal::open_member(path, &store(), Some(&identity)).unwrap();
        journal.append(&node.journal.durable).unwrap();
        journal.sync().unwrap();
        let err = journal
            .publish(&node.core, &node.voter, interrupt(Some(cut)))
            .unwrap_err();
        assert_eq!(err.to_string(), "crash");
        drop(journal);

        let restored = store();
        let mut journal = Journal::open_member(path, &restored, Some(&identity)).unwrap();
        let core = journal
            .restore(heap_file::open(path).unwrap(), None)
            .unwrap();
        let published = matches!(cut, Step::Rename | Step::Directory);
        assert_eq!(core.applied, if published { node.core.applied } else { 0 });
        let mut replica = Replica::recover(id, restored, journal).unwrap();
        replica.node.core = core;
        replica.drive(|_| {}).unwrap();
        let recovered = &replica.node;
        assert_eq!(recovered.core.applied, node.core.applied);
        assert_eq!(recovered.core.open_count(), node.core.open_count());
        assert_eq!(
            recovered.core.checkpoint(8192).unwrap(),
            node.core.checkpoint(8192).unwrap()
        );
        let mut actual = recovered.voter.membership();
        let mut expected = node.voter.membership();
        for conf in [&mut actual, &mut expected] {
            conf.voters.sort_unstable();
            conf.voters_outgoing.sort_unstable();
        }
        assert_eq!(actual, expected);
        assert!(recovered.voter.retired_ids().eq(node.voter.retired_ids()));
        drop(replica);

        if published {
            // Keep an identical WAL while changing the member/cluster identity.
            std::fs::write(path.join("member"), "1 18").unwrap();
            assert!(Journal::open_member(path, &store(), Some("1 18")).is_err());
        }
    }
}

#[test]
fn resume_membership_and_fence_returned_disk() {
    for joint in [false, true] {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        let mut s = Session::default();
        sim.sql(0, &mut s, "create table t(v int)");
        let mut pending = Session::default();
        sim.sql(0, &mut pending, "begin");
        sim.sql(0, &mut pending, "insert into t values(41)");
        sim.sql(0, &mut s, "insert into t values(7)");
        let retired = std::mem::replace(&mut sim.members[1], reopen(5, Disk::default()));
        sim.members[1].tick(|m| sim.messages.push_back(m));
        while !sim.messages.is_empty() {
            sim.deliver();
            let c = sim.members[0].node.voter.membership();
            let reached = if joint {
                !c.voters_outgoing.is_empty()
            } else {
                c.learners == [5]
            };
            if reached {
                break;
            }
        }
        let c = sim.members[0].node.voter.membership();
        assert_eq!(c.voters_outgoing.is_empty(), !joint);
        assert!(joint || c.learners == [5]);
        assert_eq!(sim.members[0].node.core.open_count(), 1);
        check_membership_checkpoint(&sim.members[0].node);
        sim.messages.clear();
        for r in &mut sim.members {
            *r = reopen(r.node.voter.id(), std::mem::take(&mut r.node.journal));
        }
        sim.elect();
        for _ in 0..50 {
            sim.tick();
        }
        for r in &sim.members {
            assert!(r.node.voter.retired(2));
            assert_eq!(r.node.voter.membership().voters.len(), 3);
        }
        check_membership_checkpoint(&sim.members[0].node);
        let active = std::mem::replace(&mut sim.members[1], reopen(2, retired.node.journal));
        sim.cut = Some(0);
        for _ in 0..80 {
            sim.tick();
        }
        assert!(
            sim.members
                .iter()
                .all(|r| r.node.voter.leader_term().is_none())
        );
        sim.members[1] = active;
        let leader = sim.elect();
        assert_eq!(sim.sql(leader, &mut s, "select * from t"), [7]);
    }
}

#[test]
fn three_empty_slots_never_bootstrap_by_timeout() {
    let mut sim = Sim::new();
    for (i, r) in sim.members.iter_mut().enumerate() {
        *r = reopen(VOTERS[i] + 3, Disk::default());
    }
    for _ in 0..100 {
        sim.tick();
    }
    for r in &mut sim.members {
        assert!(r.joining());
        assert!(r.node.voter.leader_term().is_none());
        assert_eq!(r.node.voter.next_index(), 1);
        assert!(matches!(
            r.start(Session::default(), "select 1".into()),
            Ok(Some(Err(_)))
        ));
    }
}

#[test]
fn suspended_scan_allows_heartbeats_and_new_quorum_reads() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut writer = Session::default();
    sim.sql(leader, &mut writer, "create table t(v int)");
    sim.sql(leader, &mut writer, "begin");
    for _ in 0..700 {
        sim.sql(leader, &mut writer, "insert into t values(42)");
    }
    let mut reader = Session::default();
    sim.begin_query(leader, &mut reader, "select * from t");
    let mut scan = (0..20)
        .find_map(|_| sim.tick())
        .unwrap()
        .unwrap()
        .reply
        .unwrap();
    let mut batch = [0; 128];
    assert_eq!(scan.pull_step(&mut batch).unwrap(), None);
    let term = sim.members[leader].node.voter.leader_term().unwrap();
    sim.sql(leader, &mut writer, "commit");
    for i in 0..40 {
        sim.tick();
        if i % 10 == 0 {
            assert_eq!(sim.sql(leader, &mut writer, &format!("select {i}")), [i]);
        }
    }
    assert_eq!(sim.members[leader].node.voter.leader_term(), Some(term));
    assert_eq!(scan.pull_step(&mut batch).unwrap(), Some(0));
    assert_eq!(scan.tag, "SELECT 0");
}

#[test]
fn cancelled_client_retains_gate_until_driver_finishes() {
    let (tx, rx) = mpsc::sync_channel(1);
    let cluster = Cluster {
        _archive: None,
        gate: Arc::default(),
        events: Some(Arc::new(tx)),
        address: "127.0.0.1:0".parse().unwrap(),
        workers: vec![],
    };
    // Poll explicitly so cancellation lands between dispatch and completion.
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut queries: VecDeque<_> = (0..16)
        .map(|i| {
            let cluster = &cluster;
            Box::pin(async move {
                let mut session = Session::default();
                let rows = cluster
                    .execute_async(&mut session, &format!("select {i}"))
                    .await
                    .unwrap();
                assert_eq!(rows.collect_rows(), [i]);
            })
        })
        .collect();
    for query in &mut queries {
        assert!(query.as_mut().poll(&mut cx).is_pending());
    }
    let Event::Query(_, _, cancelled) = rx.try_recv().unwrap() else {
        panic!()
    };
    drop(queries.pop_front());
    assert!(cancelled.reply.is_closed());
    assert!(cluster.gate.try_lock().is_err());
    assert!(rx.try_recv().is_err());
    drop(cancelled);

    let core = Core::default();
    for mut query in queries {
        assert!(query.as_mut().poll(&mut cx).is_pending());
        let Event::Query(session, sql, client) = rx.try_recv().unwrap() else {
            panic!()
        };
        assert!(rx.try_recv().is_err());
        assert!(client.reply.send(Ok(core.decide(&session, sql, 1))).is_ok());
        assert!(query.as_mut().poll(&mut cx).is_ready());
    }
}

#[test]
fn promotion_keeps_commit_time_after_clock_regression() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table t(v int)");
    sim.members[leader].node.clock = || 42;
    sim.sql(leader, &mut session, "insert into t values(1)");
    sim.crash(leader);
    let next = sim.elect();
    sim.members[next].node.clock = || 20;
    sim.sql(next, &mut Session::default(), "insert into t values(2)");
    assert_eq!(sim.members[next].node.core.last_time, 42);
}

#[test]
fn legacy_peer_cannot_participate_even_with_matching_cluster_id() {
    for prefix in [b"".as_slice(), b"VED2", b"VED3"] {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut msg = Message::default();
        msg.set_msg_type(raft::eraftpb::MessageType::MsgHeartbeat);
        let bytes = msg.write_to_bytes().unwrap();
        peer.write_all(prefix).unwrap();
        peer.write_all(&(bytes.len() as u32).to_be_bytes()).unwrap();
        peer.write_all(&bytes).unwrap();
        peer.write_all(&42u64.to_be_bytes()).unwrap();
        let socket = listener.accept().unwrap().0;
        assert_eq!(
            transport::receive(socket, 42, None)
                .unwrap_err()
                .to_string(),
            "incompatible peer format"
        );
    }
}

#[test]
fn full_voter_does_not_ack_data_or_block_healthy_quorum() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut s = Session::default();
    sim.sql(0, &mut s, "create table t(v int)");
    sim.tick();
    sim.members[2].node.journal.remaining = Some(0);
    sim.sql(0, &mut s, "insert into t values(42)");
    for _ in 0..30 {
        sim.tick();
    }
    assert!(sim.members[2].node.voter.has_leader());
    assert!(sim.members[2].node.voter.next_index() <= sim.members[0].node.core.applied);
    assert_eq!(sim.sql(0, &mut s, "select * from t"), [42]);
    sim.members[2].node.journal.remaining = None;
    for _ in 0..30 {
        sim.tick();
    }
    assert_eq!(
        sim.members[2].node.core.applied,
        sim.members[0].node.core.applied
    );
}

#[test]
fn heartbeat_uses_protected_queue_space() {
    let pool = Arc::new(tokio::sync::Semaphore::new(8192));
    let mut append = Message::default();
    append.mut_entries().push(Default::default());
    let held = packet(append.clone(), &pool).unwrap();
    assert!(packet(append.clone(), &pool).is_none());
    let mut heartbeat = Message::default();
    heartbeat.set_msg_type(raft::eraftpb::MessageType::MsgHeartbeat);
    assert!(packet(heartbeat, &pool).is_some());
    drop(held);
    assert!(packet(append, &pool).is_some());
}

#[test]
fn paused_apply_reaches_a_bound_and_catches_up() {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let pause = tempfile::NamedTempFile::new().unwrap();
    sim.members[2].pause_file = Some(pause.path().into());
    let mut s = Session::default();
    for _ in 0..1030 {
        assert_eq!(sim.sql(0, &mut s, "select 1"), [1]);
        sim.tick();
    }
    assert!(sim.members[2].deferred.len() <= 1024);
    assert!(sim.members[2].node.voter.next_index() <= sim.members[0].node.core.applied);
    drop(pause);
    for _ in 0..30 {
        sim.tick();
    }
    assert_eq!(
        sim.members[2].node.core.applied,
        sim.members[0].node.core.applied
    );
}

mod schedules {
    mod commit;
    mod registers;
    mod waiting_writer;
    use super::*;
    use hegel::{Hegel, Settings, TestCase, generators as gs};
    use raft::eraftpb::{Entry, MessageType};
    use std::collections::BTreeMap;

    struct Schedule {
        sim: Sim,
        down: [bool; 3],
        leaders: BTreeMap<u64, u64>,
        prefix: Vec<Entry>,
        acknowledged: usize,
    }

    impl Schedule {
        fn check(&mut self) {
            let logs = self.sim.members.each_ref().map(|r| {
                let v = &r.node.voter;
                if let Some(term) = v.leader_term() {
                    assert_eq!(
                        *self.leaders.entry(term).or_insert(v.id()),
                        v.id(),
                        "term {term}"
                    );
                }
                let (commit, log) = v.persisted_log();
                assert!(r.node.core.applied <= commit as u64);
                let common = commit.min(self.prefix.len());
                assert_eq!(self.prefix[..common], log[..common]);
                self.prefix.extend_from_slice(&log[common..commit]);
                log
            });
            // Followers can have the entry without knowing it committed.
            let ack = &self.prefix[..self.acknowledged];
            assert!(
                logs.iter().filter(|log| log.starts_with(ack)).count() >= 2,
                "lost acknowledged prefix"
            );
        }

        fn tick(&mut self, i: usize, timeout: usize) -> Option<Reply> {
            if self.down[i] {
                return None;
            }
            let r = &mut self.sim.members[i];
            r.node.voter.set_timeout(timeout);
            r.tick(|m| self.sim.messages.push_back(m));
            let reply = self.sim.drive(i);
            self.check();
            reply
        }

        fn receive(&mut self, n: usize) -> Option<usize> {
            let m = self.sim.messages.remove(n).unwrap();
            let i = slot(m.to);
            if self.down[i]
                || [i, slot(m.from)]
                    .into_iter()
                    .any(|j| self.sim.cut == Some(j))
            {
                return None;
            }
            self.sim.members[i].receive(m).unwrap();
            Some(i)
        }

        fn deliver(&mut self, n: usize) -> Option<Reply> {
            let i = self.receive(n)?;
            let reply = self.sim.drive(i);
            self.check();
            reply
        }

        fn round(&mut self) {
            for i in 0..3 {
                assert!(self.tick(i, 20 + 3 * i).is_none());
            }
            for _ in 0..512 {
                if self.sim.messages.is_empty() {
                    return;
                }
                assert!(self.deliver(0).is_none());
            }
            panic!("message budget exhausted");
        }

        fn query(&mut self, i: usize, sql: &str) -> Vec<i32> {
            self.statement(i, &mut Session::default(), sql)
        }

        fn statement(&mut self, i: usize, session: &mut Session, sql: &str) -> Vec<i32> {
            self.sim.begin_query(i, session, sql);
            self.check();
            for _ in 0..200 {
                if self.sim.messages.is_empty() {
                    break;
                }
                if let Some(reply) = self.deliver(0) {
                    let decision = reply.unwrap();
                    *session = decision.session;
                    return decision.reply.unwrap().collect_rows();
                }
            }
            panic!("stalled: {sql}");
        }

        fn restart(&mut self, i: usize) {
            let r = &mut self.sim.members[i];
            *r = reopen(r.node.voter.id(), std::mem::take(&mut r.node.journal));
            self.down[i] = false;
            self.check();
        }

        // Each byte selects a fault or a queue offset. Keep this mapping stable
        // so a minimized trace can be pasted directly into a regression.
        fn fault(&mut self, step: u8) -> Option<Reply> {
            let mut reply = None;
            let i = usize::from(step % 3);
            match step {
                0..=23 => {
                    for _ in 0..=step / 3 {
                        reply = self.tick(i, 20 + usize::from(step / 3)).or(reply);
                    }
                }
                24..=26 => self.sim.cut = Some(i),
                27 => self.sim.cut = None,
                28..=30 => {
                    self.restart(i);
                    self.down[i] = true
                }
                31..=33 => self.restart(i),
                _ if !self.sim.messages.is_empty() => {
                    let n = usize::from(step - 34) % self.sim.messages.len();
                    reply = self.deliver(n);
                }
                _ => {}
            }
            self.check();
            reply
        }

        fn faults(&mut self, steps: &[u8]) {
            for &step in steps {
                assert!(self.fault(step).is_none());
            }
            self.heal();
        }

        fn heal(&mut self) {
            self.sim.cut = None;
            for i in 0..3 {
                if self.down[i] {
                    self.restart(i)
                }
            }
        }

        fn baseline() -> Self {
            let mut s = Self {
                sim: Sim::new(),
                down: [false; 3],
                leaders: BTreeMap::new(),
                prefix: vec![],
                acknowledged: 0,
            };
            for _ in 0..20 {
                s.round()
            }
            s.query(0, "create table t(v int)");
            s.query(0, "insert into t values(42)");
            s.acknowledged = s.sim.members[0].node.core.applied as usize;
            s.check();
            s.round();
            s
        }

        fn run(replace: bool, steps: &[u8]) {
            let mut s = Self::baseline();
            // Hold a real response from voter 2 across the transition.
            assert!(s.tick(0, 20).is_none());
            let n = s
                .sim
                .messages
                .iter()
                .position(|m| m.to == 2 && m.get_msg_type() == MessageType::MsgHeartbeat)
                .unwrap();
            s.deliver(n);
            let n = s
                .sim
                .messages
                .iter()
                .position(|m| m.from == 2 && m.get_msg_type() == MessageType::MsgHeartbeatResponse)
                .unwrap();
            let late = s.sim.messages.remove(n).unwrap();
            if replace {
                s.sim.members[1] = reopen(5, Disk::default());
            } else {
                s.sim.cut = Some(0);
            }
            s.check();
            let (before, after) = steps.split_at(steps.len() / 2);
            if replace {
                assert!(s.tick(1, 23).is_none());
            }
            s.faults(before);
            if !replace {
                s.sim.cut = Some(0)
            }
            for _ in 0..80 {
                s.round();
                let transitioned = if replace {
                    s.sim.members[0].node.voter.retired(2)
                } else {
                    s.leaders.values().any(|&id| id != 1)
                };
                if transitioned {
                    break;
                }
            }
            if replace {
                assert!(s.sim.members[0].node.voter.retired(2))
            } else {
                assert!(s.leaders.values().any(|&id| id != 1))
            }
            s.sim.cut = None;
            s.sim.messages.push_front(late);
            s.deliver(0);

            s.faults(after);
            for _ in 0..80 {
                s.round()
            }
            let leader = s
                .sim
                .members
                .iter()
                .position(|r| r.node.voter.leader_term().is_some())
                .expect("no leader after healing");
            s.query(leader, "insert into t values(43)");
            s.acknowledged = s.sim.members[leader].node.core.applied as usize;
            s.check();
            let mut rows = s.query(leader, "select * from t");
            rows.sort();
            assert_eq!(rows, [42, 43]);
        }
    }

    mod failed_flush;

    #[test]
    fn stale_reply_after_election() {
        Schedule::run(false, &[])
    }
    #[test]
    fn stale_reply_after_replacement() {
        Schedule::run(true, &[])
    }

    #[test]
    fn every_single_action_after_stale_reply() {
        for replace in [false, true] {
            for step in 0..=95 {
                Schedule::run(replace, &[step]);
            }
        }
    }

    #[test]
    fn raft_schedules() {
        let seed = std::env::var("HEGEL_SEED").map_or(31, |s| s.parse().unwrap());
        Hegel::new(move |tc: TestCase| {
            let replace = tc.draw(gs::booleans());
            let steps = tc.draw(gs::vecs(gs::integers::<u8>().max_value(95)).max_size(64));
            tc.note(&format!(
                "HEGEL_SEED={seed} replace={replace} steps={steps:?}"
            ));
            Schedule::run(replace, &steps);
        })
        .settings(Settings::default().seed(Some(seed)))
        .run();
    }
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn archive_takeover_after_creation_before_readback() {
    use crate::archive::{Archive, upload::Cursor};
    fn durable(sim: &Sim, member: usize) -> MemStorage {
        let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
        replay_segment(&sim.members[member].node.journal.durable, true, &store).unwrap();
        store
    }
    let archive = Archive::for_test(8);
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table t(v int)");
    let store = durable(&sim, leader);
    let mut cursor = Cursor::default();
    let mut created = Vec::new();
    let interrupted = cursor.step(&archive, &store, |index, put, _| {
        created = put.unwrap().to_vec();
        archive.request(index, put)?;
        // Withhold completion while another SQL transaction commits.
        sim.sql(leader, &mut session, "insert into t values(42)");
        sim.crash(leader);
        Err(io::Error::other("lost PUT response"))
    });
    assert!(interrupted.is_err());
    assert_eq!(cursor.verified, 0);

    let successor = sim.elect();
    assert_ne!(leader, successor);
    assert_eq!(
        sim.sql(successor, &mut Session::default(), "select * from t"),
        [42]
    );
    // Stall all uploads while the successor consumes its remaining WAL.
    let disk = &mut sim.members[successor].node.journal;
    disk.limit = Some(disk.durable.len() as u64 + OVERHEAD + 16384);
    let mut expected = vec![42];
    for value in 100..200 {
        let sql = format!("insert into t values({value})");
        if let Err(error) = sim.try_sql(successor, &mut session, &sql) {
            assert_eq!(error.code, "53100");
            break;
        }
        expected.push(value);
    }
    assert!((2..101).contains(&expected.len()));
    let committed = durable(&sim, successor).rl().hard_state().commit;
    assert!(archive.request(2, None).unwrap().is_none());

    // Restart from scratch with the same missing middle object. Later
    // conditional creates now encounter the objects from the first pass.
    for restart in [false, true] {
        let store = durable(&sim, successor);
        let mut retry = Cursor::default();
        for index in 1..=4 {
            let result = retry.step(&archive, &store, |i, p, _| {
                assert_eq!(i, index);
                if i == 2 && p.is_some() {
                    return Err(io::Error::other("withheld upload"));
                }
                let result = archive.request(i, p)?;
                if p.is_some() {
                    assert_eq!(result.is_none(), restart || i == 1);
                }
                Ok(result)
            });
            assert_eq!(result.is_err(), index == 2);
            assert_eq!(retry.verified, 1);
        }
        assert!(archive.request(4, None).unwrap().is_some());
        assert_eq!(crate::archive::replay::replay(&archive, None).unwrap().1, 1);
        if restart {
            for _ in 0..=committed {
                if retry.verified == committed {
                    break;
                }
                retry
                    .step(&archive, &store, |i, p, _| archive.request(i, p))
                    .unwrap();
            }
            assert_eq!(retry.verified, committed);
        }
    }
    assert_eq!(archive.request(1, None).unwrap().unwrap(), created);
    let (core, position) = crate::archive::replay::replay(&archive, None).unwrap();
    assert_eq!(position, committed);
    let rows = core.decide(&Session::default(), "select * from t", position + 1);
    assert_eq!(rows.reply.unwrap().collect_rows(), expected);
}

#[test]
fn idle_fence_requires_quorum_and_survives_promotion() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.members[leader].node.clock = || 42;
    sim.sql(leader, &mut session, "create table t(v int)");
    sim.sql(leader, &mut session, "insert into t values(1)");
    let index = sim.members[leader].node.core.applied;
    sim.members[leader].fences = Some(FenceSchedule {
        period: TICK * 5,
        elapsed: Duration::ZERO,
        sample: Some(41),
    });
    for _ in 0..5 {
        sim.tick();
    }
    // The commit at 42 already closes the earlier sample at 41.
    assert_eq!(sim.members[leader].node.voter.next_index(), index + 1);
    sim.cut = Some(leader);
    for _ in 0..4 {
        sim.tick();
    }
    assert_eq!(sim.members[leader].node.voter.next_index(), index + 1);
    sim.tick();
    let node = &sim.members[leader].node;
    assert_eq!(node.voter.next_index(), index + 2);
    assert_eq!(node.core.coverage(), Some(41));
    sim.cut = None;
    for _ in 0..6 {
        sim.tick();
    }
    let core = &sim.members[leader].node.core;
    assert_eq!(core.applied, index + 1);
    assert_eq!(core.coverage(), Some(42));
    let image = core.checkpoint(u64::MAX).unwrap();
    let mut restored = Core::restore(core.applied, &image).unwrap();
    assert_eq!(restored.commit_floor(), 43);
    let insert = restored
        .decide(&session, "insert into t values(2)", index + 2)
        .proposal
        .unwrap();
    let tied = crate::core::redo::stamp(insert, 0, 42, false);
    assert!(restored.apply_committed(index + 2, &tied).is_err());
    sim.crash(leader);
    let next = sim.elect();
    sim.members[next].node.clock = || 20;
    for sql in [
        "insert into t values(2)",
        "begin",
        "insert into t values(3)",
        "commit",
    ] {
        sim.sql(next, &mut session, sql);
        assert_eq!(sim.members[next].node.core.commit_floor(), 43);
    }
    assert_eq!(sim.members[next].node.core.last_time, 43);
}

fn transfer(sim: &mut Sim, from: usize, target: u64) -> oneshot::Receiver<transfer::ResultCode> {
    let (tx, rx) = oneshot::channel();
    sim.members[from].begin_transfer(target, tx).unwrap();
    assert!(sim.drive(from).is_none());
    rx
}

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
    for (activated, magic) in [(false, b"VED4"), (true, b"VED5")] {
        member.node.core.activated = activated;
        let mut bytes = vec![];
        let msg = member.advertise(Message::default());
        write_frame(&mut bytes, &msg, 12).unwrap();
        assert_eq!(&bytes[..4], magic);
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

#[test]
fn configured_nonvoters_cannot_request_or_supply_votes() {
    use raft::eraftpb::MessageType::*;
    let mut sim = Sim::new();
    for kind in [
        MsgRequestVote,
        MsgRequestPreVote,
        MsgRequestVoteResponse,
        MsgRequestPreVoteResponse,
    ] {
        let mut msg = Message {
            from: 5,
            to: 1,
            term: 99,
            ..Default::default()
        };
        msg.set_msg_type(kind);
        sim.members[0].receive(msg).unwrap();
        sim.drive(0);
        assert!(sim.messages.is_empty());
    }
    assert_eq!(sim.elect(), 0);
    assert_eq!(sim.members[0].node.voter.leader_term(), Some(1));
}

#[test]
fn endpoint_identity_survives_restore_without_plaintext_fallback() {
    let endpoints = "1@192.0.2.1:6100,2@192.0.2.2:6100,3@192.0.2.3:6100";
    let peers = endpoints.parse::<Peers>().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("1");
    assert!(peers.identity(&path, 1, 17, false).is_err());
    let mut core = Core::default();
    core.apply_committed(1, &[]).unwrap();
    let image = core.checkpoint(8192).unwrap();
    Cluster::seed(dir.path(), peers, 17, 9, &image, 1).unwrap();
    let (_, identity) = endpoints
        .parse::<Peers>()
        .unwrap()
        .identity(&path, 1, 17, false)
        .unwrap();
    assert!(
        std::fs::read_to_string(path.join("member"))
            .unwrap()
            .starts_with(&identity)
    );
    assert_ne!(
        identity,
        membership::identity(&path, 1, [6100; 3], 17, false)
            .unwrap()
            .1
    );
    assert!(endpoints.replace("2@", "1@").parse::<Peers>().is_err());
    assert!(endpoints.replace("2@", "").parse::<Peers>().is_err());
    assert!(
        endpoints
            .replace("192.0.2.1", "0.0.0.0")
            .parse::<Peers>()
            .unwrap()
            .validate()
            .is_err()
    );
}

#[test]
fn cancel_quorum_wait_keeps_writer_for_rollback() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table t(v int)");
    sim.sql(leader, &mut session, "begin");
    sim.sql(leader, &mut session, "insert into t values(42)");
    sim.begin_query(leader, &mut session, "select * from t");
    let cancelled = sim.members[leader].cancel_barrier().unwrap().unwrap();
    assert_eq!(cancelled.reply.err().unwrap().code, "57014");
    session = cancelled.session;
    assert_eq!(session.status(), b'E');
    sim.sql(leader, &mut session, "rollback");
    assert!(sim.sql(leader, &mut session, "select * from t").is_empty());
}

#[test]
fn restarted_follower_keeps_the_writer_until_commit_or_promotion() {
    for promote in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut writer = Session::default();
        sim.sql(leader, &mut writer, "create table t(v int)");
        sim.sql(leader, &mut writer, "begin");
        sim.sql(leader, &mut writer, "insert into t values(19)");
        sim.tick();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        std::fs::write(path.join("heap.v1"), [0xff; 2048]).unwrap();
        let disk = std::mem::take(&mut sim.members[1].node.journal);
        let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
        replay_segment(&disk.durable, true, &store).unwrap();
        let mut follower = Replica::recover(2, store, disk).unwrap();
        follower.node.core = Core::with_pages(heap_file::open(path).unwrap());
        follower.drive(|_| {}).unwrap();
        follower
            .node
            .core
            .sync_heap(SyncPoint::EndOfRecovery)
            .unwrap();
        assert_eq!(follower.node.core.open_count(), 1);
        assert_eq!(std::fs::metadata(path.join("heap.v1")).unwrap().len(), 4096);
        sim.members[1] = follower;
        if promote {
            sim.crash(leader);
            assert_eq!(sim.elect(), 1);
            assert!(
                sim.sql(1, &mut Session::default(), "select * from t")
                    .is_empty()
            );
        } else {
            sim.sql(leader, &mut writer, "commit");
            sim.tick();
            assert_eq!(sim.sql(1, &mut Session::replica(), "select * from t"), [19]);
        }
        assert_eq!(sim.members[1].node.core.open_count(), 0);
    }
}

#[test]
fn promotion_replays_catalog_and_rows_with_one_outcome() {
    for commit in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut s = Session::default();
        sim.sql(leader, &mut s, "create table t(v int)");
        sim.sql(leader, &mut s, "insert into t values(1)");
        sim.tick();
        for sql in [
            "begin",
            "alter table t rename to u",
            "insert into u values(2)",
            "create table t(v int)",
            "insert into t values(3)",
        ] {
            sim.sql(leader, &mut s, sql);
        }
        if commit {
            sim.sql(leader, &mut s, "commit");
        }
        sim.crash(leader);
        let successor = sim.elect();
        let mut client = Session::default();
        if commit {
            assert_eq!(sim.sql(successor, &mut client, "select * from u"), [1, 2]);
            assert_eq!(sim.sql(successor, &mut client, "select * from t"), [3]);
        } else {
            assert_eq!(
                sim.try_sql(successor, &mut client, "select * from u")
                    .unwrap_err()
                    .code,
                "42P01"
            );
            assert_eq!(sim.sql(successor, &mut client, "select * from t"), [1]);
        }
        let core = &sim.members[successor].node.core;
        assert!(core.catalog_active);
        assert!(core.unfinished().is_empty());
        let image = core.checkpoint(u64::MAX).unwrap();
        let restored = Core::restore(core.applied, &image).unwrap();
        assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
    }
}

#[test]
fn temporal_capability_is_separate_from_typed_tables() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table old(v text)");
    sim.tick();
    let mut old = Message {
        from: 3,
        to: 1,
        term: sim.members[leader].node.voter.leader_term().unwrap(),
        ..Default::default()
    };
    old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
    old.mut_unknown_fields().add_varint(1001, 1);
    old.mut_unknown_fields().add_varint(1003, 3);
    sim.cut = Some(2);
    assert!(sim.members[leader].compatible(&old));
    let create = "create table n(x timestamptz)";
    assert_eq!(
        sim.try_sql(leader, &mut session, create).unwrap_err().code,
        "0A000"
    );
    sim.cut = None;
    sim.sql(leader, &mut session, "insert into old values('ok')");
    sim.tick();
    sim.sql(leader, &mut session, create);
    assert!(!sim.members[leader].compatible(&old));
    sim.sql(leader, &mut session, "set time zone 'Europe/Berlin'");
    sim.sql(
        leader,
        &mut session,
        "insert into n values('2024-03-31 02:30')",
    );
    sim.tick();
    sim.crash(leader);
    let promoted = sim.elect();
    assert_eq!(
        sim.sql(
            promoted,
            &mut Session::default(),
            "select 1 from n where x='2024-03-31 01:30+00'"
        ),
        [1]
    );
}

#[test]
fn typed_tables_require_capable_peers_and_survive_promotion() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table old(v int)");
    sim.sql(leader, &mut session, "insert into old values(1)");
    sim.tick();
    let mut old = Message {
        from: 3,
        to: 1,
        term: sim.members[leader].node.voter.leader_term().unwrap(),
        ..Default::default()
    };
    old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
    old.mut_unknown_fields().add_varint(1001, 1);
    sim.cut = Some(2);
    assert!(sim.members[leader].compatible(&old));
    assert_eq!(
        sim.try_sql(leader, &mut session, "insert into old values(NULL)")
            .unwrap_err()
            .code,
        "0A000"
    );
    sim.cut = None;
    sim.sql(leader, &mut session, "select * from old");
    sim.tick();
    sim.begin_query(leader, &mut session, "insert into old values(NULL)");
    while !sim.messages.iter().any(|m| format::magic(m) == b"VED8") {
        sim.deliver();
    }
    let first = sim
        .messages
        .iter()
        .find(|m| format::magic(m) == b"VED8")
        .unwrap();
    let mut bytes = vec![];
    write_frame(&mut bytes, first, 19).unwrap();
    assert_eq!(read_frame(&bytes[..], 19).unwrap(), *first);
    assert!(!sim.members[leader].node.core.typed_active);
    sim.tick().unwrap().unwrap().reply.unwrap();
    assert!(!sim.members[leader].compatible(&old));
    sim.sql(
        leader,
        &mut session,
        "create table t(a int,b text,c bytea,d boolean)",
    );
    sim.sql(
        leader,
        &mut session,
        r"insert into t values(19,'π','\x00ff',null)",
    );
    sim.tick();
    let query = r"select a from t where b='π' and c='\x00ff' and d is null";
    assert_eq!(sim.sql(1, &mut Session::replica(), query), [19]);
    sim.crash(leader);
    let promoted = sim.elect();
    assert_eq!(sim.sql(promoted, &mut Session::default(), query), [19]);
}

#[test]
fn catalog_requires_capable_members_and_fences_old_peers() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut s = Session::default();
    sim.sql(leader, &mut s, "create table t(v int)");
    sim.tick();
    let term = sim.members[leader].node.voter.leader_term().unwrap();
    let mut old = Message {
        from: 3,
        to: 1,
        term,
        ..Default::default()
    };
    old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
    sim.cut = Some(2);
    assert!(sim.members[leader].compatible(&old));
    assert_eq!(
        sim.try_sql(leader, &mut s, "drop table t")
            .unwrap_err()
            .code,
        "0A000"
    );
    assert!(!sim.members[leader].node.core.catalog_active);
    sim.cut = None;
    sim.sql(leader, &mut s, "select * from t");
    sim.tick();
    sim.begin_query(leader, &mut s, "drop table t");
    while !sim.messages.iter().any(|m| format::magic(m) == b"VED6") {
        sim.deliver();
    }
    let first = sim
        .messages
        .iter()
        .find(|m| format::magic(m) == b"VED6")
        .unwrap();
    assert!(!sim.members[leader].node.core.catalog_active);
    let mut bytes = vec![];
    write_frame(&mut bytes, first, 19).unwrap();
    assert_eq!(read_frame(&bytes[..], 19).unwrap(), *first);
    bytes[..4].copy_from_slice(b"VED4");
    assert!(read_frame(&bytes[..], 19).is_err());
    sim.tick().unwrap().unwrap().reply.unwrap();
    assert!(!sim.members[leader].compatible(&old));
}

mod durable_quorum;
mod snapshot_install;

#[test]
fn database_switch_fences_old_peers_and_preserves_identity_on_crash() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut admin = Session::default();
    sim.sql(leader, &mut admin, "select 1");
    sim.tick();
    let mut old = Message {
        from: 3,
        to: 1,
        term: sim.members[leader].node.voter.leader_term().unwrap(),
        ..Default::default()
    };
    old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
    for reader in 1001..=1003 {
        old.mut_unknown_fields().add_varint(reader, 1);
    }
    sim.cut = Some(2);
    assert!(sim.members[leader].compatible(&old));
    let create = "create database app";
    assert_eq!(
        sim.try_sql(leader, &mut admin, create).unwrap_err().code,
        "0A000"
    );
    sim.cut = None;
    sim.sql(leader, &mut admin, "select 1");
    sim.tick();
    sim.begin_query(leader, &mut admin, create);
    while !sim.messages.iter().any(|m| format::magic(m) == b"VEDA") {
        sim.deliver();
    }
    sim.tick().unwrap().unwrap().reply.unwrap();
    assert!(!sim.members[leader].compatible(&old));
    let (id, _lease) = sim.members[leader].node.core.connect("app").unwrap();
    let mut writer = Session::new(id);
    sim.sql(leader, &mut writer, "create table t(v int)");
    sim.sql(leader, &mut writer, "insert into t values(73)");
    sim.tick();
    sim.crash(leader);
    let promoted = sim.elect();
    let (current, _lease) = sim.members[promoted].node.core.connect("app").unwrap();
    assert!(current == id);
    assert_eq!(
        sim.sql(promoted, &mut Session::new(current), "select * from t"),
        [73]
    );
}

mod batched_recovery;
mod index_rollout;
mod logical_capture;
mod pinned_replay;
mod replacement;
mod sequences;
#[test]
fn update_rollout_and_relocation_across_promotion() {
    for (update, magic, visible) in [
        ("update t set v=2 where v=1", b"VEDB", &[2][..]),
        ("delete from t where v=1", b"VEDG", &[][..]),
    ] {
        for commit in [false, true] {
            let mut sim = Sim::new();
            let leader = sim.elect();
            let mut writer = Session::default();
            sim.sql(leader, &mut writer, "create table t(v int)");
            sim.sql(leader, &mut writer, "insert into t values(1)");
            sim.tick();
            let mut old = Message {
                from: 3,
                to: 1,
                term: sim.members[leader].node.voter.leader_term().unwrap(),
                ..Default::default()
            };
            old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
            old.mut_unknown_fields().add_varint(1003, 1);
            sim.cut = Some(2);
            assert!(sim.members[leader].compatible(&old));
            if magic == b"VEDG" {
                old.mut_unknown_fields().add_varint(1006, 1);
                assert!(sim.members[leader].compatible(&old));
            }
            assert_eq!(
                sim.try_sql(leader, &mut writer, update).unwrap_err().code,
                "0A000"
            );
            sim.cut = None;
            sim.sql(leader, &mut writer, "begin");
            sim.tick();
            sim.begin_query(leader, &mut writer, update);
            while !sim.messages.iter().any(|m| format::magic(m) == magic) {
                sim.deliver();
            }
            let first = sim
                .messages
                .iter()
                .find(|m| format::magic(m) == magic)
                .unwrap();
            let mut bytes = vec![];
            write_frame(&mut bytes, first, 19).unwrap();
            assert_eq!(read_frame(&bytes[..], 19).unwrap(), *first);
            let decision = sim.tick().unwrap().unwrap();
            decision.reply.unwrap();
            writer = decision.session;
            assert!(!sim.members[leader].compatible(&old));
            let scan = "select * from t";
            assert_eq!(sim.sql(leader, &mut writer, scan), visible);
            sim.tick();
            assert_eq!(sim.sql(1, &mut Session::replica(), scan), [1]);
            if commit {
                sim.sql(leader, &mut writer, "commit");
            }
            sim.tick();
            let expected = if commit { visible } else { &[1] };
            assert_eq!(sim.sql(1, &mut Session::replica(), scan), expected);
            sim.crash(leader);
            let promoted = sim.elect();
            assert_eq!(sim.sql(promoted, &mut Session::default(), scan), expected);
        }
    }
}

#[test]
fn numeric_capability_is_separate_from_typed_tables() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table old(v text)");
    sim.tick();
    let mut old = Message {
        from: 3,
        to: 1,
        term: sim.members[leader].node.voter.leader_term().unwrap(),
        ..Default::default()
    };
    old.set_msg_type(raft::eraftpb::MessageType::MsgAppendResponse);
    old.mut_unknown_fields().add_varint(1001, 1);
    old.mut_unknown_fields().add_varint(1003, 3);
    sim.cut = Some(2);
    assert!(sim.members[leader].compatible(&old));
    let create = "create table n(x numeric)";
    assert_eq!(
        sim.try_sql(leader, &mut session, create).unwrap_err().code,
        "0A000"
    );
    sim.cut = None;
    sim.sql(leader, &mut session, "insert into old values('ok')");
    sim.tick();
    sim.sql(leader, &mut session, create);
    assert!(!sim.members[leader].compatible(&old));
    sim.sql(leader, &mut session, "insert into n values(0.1+0.2)");
    sim.tick();
    sim.crash(leader);
    let promoted = sim.elect();
    assert_eq!(
        sim.sql(
            promoted,
            &mut Session::default(),
            "select 1 from n where x=0.30"
        ),
        [1]
    );
}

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
                        session: state,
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
