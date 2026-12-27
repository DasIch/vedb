//! Virtual ticks, deterministic election deadlines and FIFO message delivery.
//! A cut drops all traffic to and from one member, including queued messages.
use super::*;
use crate::{database::simulation::Disk, journal::replay_segment};
use std::collections::VecDeque;

struct Sim {
    members: [Replica<Disk>; 3],
    messages: VecDeque<Message>,
    cut: Option<usize>,
}

fn boot(index: usize, disk: Disk) -> Replica<Disk> {
    let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
    replay_segment(&disk.durable, true, &store).unwrap();
    Replica::recover(VOTERS[index], store, disk).unwrap()
}

impl Sim {
    fn new() -> Self {
        Self {
            members: std::array::from_fn(|i| boot(i, Disk::default())),
            messages: VecDeque::new(),
            cut: None,
        }
    }

    fn drive(&mut self, i: usize) -> Option<Reply> {
        self.members[i]
            .drive(|msg| self.messages.push_back(msg))
            .unwrap()
    }

    fn deliver(&mut self) -> Option<Reply> {
        let msg = self.messages.pop_front().unwrap();
        let i = msg.to as usize - 1;
        if self.cut == Some(i) || self.cut == Some(msg.from as usize - 1) {
            return None;
        }
        self.members[i].node.voter.step(msg).unwrap();
        self.drive(i)
    }

    fn tick(&mut self) -> Option<Reply> {
        let mut reply = None;
        for i in 0..3 {
            let voter = &mut self.members[i].node.voter;
            voter.set_timeout(20 + 3 * i);
            voter.tick();
            reply = self.drive(i).or(reply);
        }
        while !self.messages.is_empty() {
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

    fn crash(&mut self, i: usize) {
        self.cut = Some(i);
        let disk = std::mem::take(&mut self.members[i].node.journal);
        self.members[i] = boot(i, disk);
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
        self.begin_query(i, session, sql);
        // Stop immediately on local apply, before sending commit notifications.
        for _ in 0..200 {
            let reply = if self.messages.is_empty() {
                self.tick()
            } else {
                self.deliver()
            };
            if let Some(result) = reply {
                let decision = result.unwrap();
                *session = decision.session;
                return decision.reply.unwrap().rows;
            }
        }
        panic!("query stalled: {sql}");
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
    let open = |id, ports| Cluster::open(dir.path(), id, ports, Some(0));
    let ports = [56001, 56002, 56003];
    drop(open(1, ports).unwrap());
    assert!(Database::open(dir.path()).is_err());
    assert!(open(2, ports).is_err());
    assert!(open(1, [56001, 56002, 56004]).is_err());
    drop(open(1, ports).unwrap());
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
        decision.reply.map(|r| r.rows).map_err(|e| e.code)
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
