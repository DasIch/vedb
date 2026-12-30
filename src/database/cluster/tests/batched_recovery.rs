//! Exercise the listener's probe and continuation requests with disjoint
//! row grants. A fresh replica connection checks each applied frontier.
use super::*;
use crate::{
    core::redo::{Command, decode},
    sql::Action,
};

const OLD: &str = "select k from t where v='old'";
const SHORT: &str = "select k from t where v='short'";

#[derive(Clone, Copy, Debug)]
enum Cut {
    Provisional,
    LocalCommit,
    QuorumCommit,
    LostReply,
}

fn check(mut read: impl FnMut(&str) -> Vec<i32>, committed: bool) {
    let new = format!("select k from t where v='{}'", "x".repeat(3000));
    let keys = &[0, 1, 2][..];
    assert_eq!(read(OLD), if committed { &[][..] } else { keys });
    assert_eq!(read(&new), if committed { keys } else { &[][..] });
    assert_eq!(read(SHORT), [3]);
    assert_eq!(read("select k from t"), [0, 1, 2, 3]);
}

fn visible(sim: &mut Sim, member: usize, mut session: Session, committed: bool) {
    check(|sql| sim.sql(member, &mut session, sql), committed);
}

// Replay only the successor's authoritative prefix. The short commit is at
// time 10. Only the large writer can publish at time 100.
fn restore(node: &Node<Disk>, committed: bool) {
    let (end, log) = node.voter.persisted_log();
    for cutoff in [99, 100] {
        let mut core = Core::default();
        for entry in &log[..end] {
            if !core
                .apply_through(entry.index, &entry.data, Some(cutoff))
                .unwrap()
            {
                break;
            }
        }
        core.abort_open();
        check(
            |sql| {
                core.decide(&Session::default(), sql, core.applied + 1)
                    .reply
                    .unwrap()
                    .collect_rows()
            },
            committed && cutoff == 100,
        );
    }
}

// Stop while the outcome is local, replicated but unacknowledged, or
// applied with its SQL reply held by the simulated network.
fn interrupt(sim: &mut Sim, writer: &mut Session, cut: Cut) {
    sim.members[0].node.clock = || 100;
    sim.begin_query(0, writer, "commit");
    for _ in 0..200 {
        let request = sim.members[0].pending.as_ref().unwrap();
        if matches!(request.stage, Stage::Apply(_)) {
            let target = request.target as usize;
            let copies = sim
                .members
                .iter()
                .filter(|r| r.node.voter.persisted_log().1.len() >= target)
                .count();
            assert!(sim.members[0].node.core.applied < request.target);
            match cut {
                Cut::LocalCommit => {
                    assert_eq!(copies, 1);
                    return;
                }
                Cut::QuorumCommit if copies >= 2 => return,
                _ => {}
            }
        }
        if let Some(reply) = sim.deliver() {
            assert!(matches!(cut, Cut::LostReply));
            assert_eq!(reply.unwrap().reply.unwrap().tag, "COMMIT");
            return;
        }
    }
    panic!("missed {cut:?}")
}

#[test]
fn batched_recovery() {
    for cut in [
        Cut::Provisional,
        Cut::LocalCommit,
        Cut::QuorumCommit,
        Cut::LostReply,
    ] {
        eprintln!("crash at {cut:?}");
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        sim.members[0].node.clock = || 10;
        let mut writer = Session::default();
        sim.sql(0, &mut writer, "create table t(k int,v text)");
        for k in 0..4 {
            sim.sql(0, &mut writer, &format!("insert into t values({k},'old')"));
        }
        let query = Query::from(&format!("update t set v='{}' where k<3", "x".repeat(3000)));
        let Some(Action::Update(_, probe)) = query.lock_action(false) else {
            panic!()
        };
        let mut batch = sim.execute(0, &mut writer, probe).unwrap();
        assert_eq!(batch.update_homes(), [(0, 0), (0, 1), (0, 2)]);
        let mut bytes = 0;
        let end = if matches!(cut, Cut::Provisional) {
            2
        } else {
            3
        };
        for page in [1, end] {
            if page == end {
                // Both images are the same size as the first one. Allow
                // exactly two plus the writer outcome, or one byte less.
                let needed = 2 * bytes as u64 + 3 * OVERHEAD;
                sim.members[0].node.journal.remaining = Some(needed - u64::from(end == 2));
            }
            batch = sim
                .execute(0, &mut writer, query.clone().update_batch(batch))
                .unwrap();
            assert_eq!(batch.tag, format!("UPDATE {page}"));
            assert_eq!(batch.has_update_candidates(), page < 3);
            let node = &sim.members[0].node;
            let (commit, log) = node.voter.persisted_log();
            let id = node.core.first_open().unwrap();
            for slot in (if page == 1 { 0 } else { 1 })..page {
                let data = &log[commit - page + slot].data;
                let Command::Update(_, _, _, Some(owner), homes) = decode(data).unwrap() else {
                    panic!()
                };
                assert_eq!(homes, [(0, slot)]);
                assert_eq!(owner, id);
                assert!(data.len() < crate::core::SIZE + 128);
                bytes += data.len();
            }
            if page == 1 {
                sim.sql(
                    0,
                    &mut Session::default(),
                    "update t set v='short' where k=3",
                );
            }
            sim.tick();
            if page == end {
                sim.crash(1);
                sim.cut = None;
            }
            assert_eq!(sim.members[1].node.core.first_open(), Some(id));
            visible(&mut sim, 1, Session::replica(), false);
        }
        eprintln!("provisional redo bytes {bytes}");
        if !matches!(cut, Cut::Provisional) {
            interrupt(&mut sim, &mut writer, cut);
        }
        sim.messages.clear();
        sim.crash(0);
        let successor = sim.elect();
        let committed = matches!(cut, Cut::QuorumCommit | Cut::LostReply);
        visible(&mut sim, successor, Session::default(), committed);
        assert_eq!(sim.members[successor].node.core.open_count(), 0);
        restore(&sim.members[successor].node, committed);
        sim.cut = None;
        for _ in 0..10 {
            sim.tick();
        }
        sim.crash(0);
        visible(&mut sim, 0, Session::replica(), committed);
    }
}

// Sample the simulated transport before each delivery. Count both follower
// copies and any retries, excluding Raft headers and journal framing.
#[derive(Default)]
pub(super) struct Traffic {
    peak: usize,
    provisional: usize,
    abort: usize,
}

impl Traffic {
    pub(super) fn observe(&mut self, messages: &VecDeque<Message>) {
        let queued = messages
            .iter()
            .flat_map(|m| m.get_entries())
            .map(|entry| entry.data.len())
            .sum();
        self.peak = self.peak.max(queued);
        for entry in messages.front().unwrap().get_entries() {
            match decode(&entry.data).unwrap() {
                Command::Update(_, _, _, Some(_), _) => self.provisional += entry.data.len(),
                Command::Outcome(_, false) => self.abort += entry.data.len(),
                _ => {}
            }
        }
    }
}

#[test]
fn shared_page_abort_pressure() {
    use std::time::Instant;

    let mut sim = Sim::new();
    // Bound each voter independently. The 100 provisional images compete
    // with the shared home page and the short writer's version pages.
    for member in &mut sim.members {
        member.node.core = Core::with_simulated_heap(2, 1);
    }
    assert_eq!(sim.elect(), 0);
    let mut writer = Session::default();
    let mut short = Session::default();
    sim.sql(0, &mut writer, "create table t(k int,v text)");
    for k in 0..=100 {
        sim.sql(0, &mut writer, &format!("insert into t values({k},'old')"));
    }
    let query = Query::from(&format!(
        "update t set v='{}' where k<100",
        "x".repeat(3000)
    ));
    let Some(Action::Update(_, probe)) = query.lock_action(false) else {
        panic!()
    };
    let mut batch = sim.execute(0, &mut writer, probe).unwrap();
    assert_eq!(batch.update_homes().len(), 100);
    assert_eq!(batch.update_homes()[99], (0, 99));
    let short_query = Query::from("update t set v='1' where k=100");
    let Some(Action::Update(_, probe)) = short_query.lock_action(false) else {
        panic!()
    };
    assert_eq!(
        sim.execute(0, &mut short, probe).unwrap().update_homes(),
        [(0, 100)]
    );
    sim.traffic = Some(Traffic::default());
    let mut latencies = Vec::new();
    let mut done = 0;
    for page in (1..100).step_by(2).chain([100]) {
        batch = sim
            .execute(0, &mut writer, query.clone().update_batch(batch))
            .unwrap();
        assert_eq!(batch.tag, format!("UPDATE {page}"));
        assert_eq!(batch.has_update_candidates(), page < 100);
        for short_id in done + 1..=page {
            let sql = Query::from(&format!("update t set v='{short_id}' where k=100"));
            let start = Instant::now();
            let reply = sim.execute(0, &mut short, sql).unwrap();
            latencies.push(start.elapsed());
            assert_eq!(reply.tag, "UPDATE 1");
        }
        done = page;
    }
    while !sim.messages.is_empty() {
        assert!(sim.deliver().is_none());
    }
    // The writer must reload its own provisional versions. Replica reads
    // must still skip those versions even when they are resident.
    let before = sim.members[0].node.core.cache_reads_at_capacity();
    let new = format!("select k from t where v='{}'", "x".repeat(3000));
    assert_eq!(sim.sql(0, &mut writer, &new), (0..100).collect::<Vec<_>>());
    // At most two of the hundred version pages could already be resident.
    assert!(sim.members[0].node.core.cache_reads_at_capacity() >= before + 98);
    sim.tick();
    for i in 0..sim.members.len() {
        let mut reader = Session::replica();
        assert_eq!(sim.sql(i, &mut reader, OLD), (0..100).collect::<Vec<_>>());
        assert_eq!(
            sim.sql(i, &mut reader, "select k from t where v='100'"),
            [100]
        );
        if i != 0 {
            sim.members[i].node.core.cache_reads_at_capacity();
        }
    }
    let traffic = sim.traffic.as_ref().unwrap();
    assert!(traffic.provisional >= 200 * crate::core::SIZE);
    assert!(traffic.peak > 2 * (crate::core::SIZE + 128));
    assert!(traffic.peak <= 4 * (crate::core::SIZE + 128));
    assert_eq!(traffic.abort, 0);

    let start = Instant::now();
    sim.crash(0);
    let leader = sim.elect();
    let mut reader = Session::default();
    let rows = sim.sql(leader, &mut reader, OLD);
    let promotion = start.elapsed();
    assert_eq!(rows, (0..100).collect::<Vec<_>>());
    assert_eq!(
        sim.sql(leader, &mut reader, "select k from t where v='100'"),
        [100]
    );
    while !sim.messages.is_empty() {
        assert!(sim.deliver().is_none());
    }
    let traffic = sim.traffic.unwrap();
    assert!(traffic.abort > 0 && traffic.abort < crate::core::SIZE);
    latencies.sort_unstable();
    eprintln!(
        "simulated transport peak={} wasted={} abort={} bytes, short p99={:?}, promotion through first read={promotion:?}",
        traffic.peak, traffic.provisional, traffic.abort, latencies[98]
    );
}
