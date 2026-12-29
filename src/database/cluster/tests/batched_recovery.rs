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
        for page in 1..=3 {
            batch = sim
                .execute(0, &mut writer, query.clone().update_batch(batch))
                .unwrap();
            assert_eq!(batch.tag, format!("UPDATE {page}"));
            assert_eq!(batch.has_update_candidates(), page < 3);
            let node = &sim.members[0].node;
            let (commit, log) = node.voter.persisted_log();
            let data = &log[commit - 1].data;
            let Command::Update(_, _, _, Some(id), homes) = decode(data).unwrap() else {
                panic!()
            };
            assert_eq!(homes, [(0, page - 1)]);
            assert_eq!(node.core.first_open(), Some(id));
            assert!(data.len() < crate::core::SIZE + 128);
            bytes += data.len();
            if page == 1 {
                sim.sql(
                    0,
                    &mut Session::default(),
                    "update t set v='short' where k=3",
                );
            }
            sim.tick();
            if page == 2 {
                sim.crash(1);
                sim.cut = None;
            }
            assert_eq!(sim.members[1].node.core.first_open(), Some(id));
            visible(&mut sim, 1, Session::replica(), false);
            if page == 2 && matches!(cut, Cut::Provisional) {
                break;
            }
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
