//! Exercise the listener's probe and continuation requests with disjoint
//! row grants. A fresh replica connection checks each applied frontier.
mod cleanup;
use super::*;
use crate::{
    core::redo::{Command, decode},
    sql::Action,
};

const OLD: &str = "select k from t where v='old'";
const CUTS: [Cut; 4] = [
    Cut::Provisional,
    Cut::LocalCommit,
    Cut::QuorumCommit,
    Cut::LostReply,
];

#[derive(Clone, Copy, Debug)]
enum Cut {
    Provisional,
    LocalCommit,
    QuorumCommit,
    LostReply,
}

fn check(mut read: impl FnMut(&str) -> Vec<i32>, committed: bool, count: i32, short: &str) {
    let new = format!("select k from t where v='{}'", "x".repeat(3000));
    let keys = (0..count).collect::<Vec<_>>();
    let keys = keys.as_slice();
    assert_eq!(read(OLD), if committed { &[][..] } else { keys });
    assert_eq!(read(&new), if committed { keys } else { &[][..] });
    assert_eq!(read(&format!("select k from t where v='{short}'")), [count]);
    assert_eq!(read("select k from t"), (0..=count).collect::<Vec<_>>());
}

fn visible(sim: &mut Sim, member: usize, mut session: Session, committed: bool) {
    check(
        |sql| sim.sql(member, &mut session, sql),
        committed,
        3,
        "short",
    );
}

// Replay only the successor's authoritative prefix. The short commit is at
// time 10. Only the large writer can publish at time 100.
fn restore(node: &Node<Disk>, committed: bool, count: i32, short: &str) {
    let (end, log) = node.voter.persisted_log();
    for cutoff in [99, 100] {
        let mut core = Core::with_simulated_heap(2, 1);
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
            count,
            short,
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
    for cut in CUTS {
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
                let needed = 2 * bytes as u64 + 2 * OVERHEAD + crate::journal::cleanup_wal(1);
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
        restore(&sim.members[successor].node, committed, 3, "short");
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

fn drain(sim: &mut Sim<impl Wal>) {
    for _ in 0..200 {
        if sim.messages.is_empty() {
            return;
        }
        assert!(sim.deliver().is_none());
    }
    assert!(sim.messages.is_empty(), "transport failed to drain");
}

#[test]
fn shared_page_pressure() {
    for cut in CUTS {
        eprintln!("crash at {cut:?}");
        pressure(cut);
    }
}

fn pressure(cut: Cut) {
    use std::time::Instant;

    let mut sim = Sim::new();
    // Bound each voter independently. The 100 provisional images compete
    // with the shared home page and the short writer's version pages.
    for member in &mut sim.members {
        member.node.core = Core::with_simulated_heap(2, 1);
    }
    let (mut writer, mut latencies) = interleave(&mut sim, 100, |_| {});
    // The writer must reload its own provisional versions. Replica reads
    // must still skip those versions even when they are resident.
    let before = sim.members[0].node.core.cache_reads_at_capacity();
    let new = format!("select k from t where v='{}'", "x".repeat(3000));
    assert_eq!(sim.sql(0, &mut writer, &new), (0..100).collect::<Vec<_>>());
    // At most two of the hundred version pages could already be resident.
    assert!(sim.members[0].node.core.cache_reads_at_capacity() >= before + 98);
    sim.tick();
    // Restart the preferred successor from its durable journal while
    // the owner is still live. Keep the same cache limits during replay.
    let owner = sim.members[0].node.core.first_open().unwrap();
    let disk = std::mem::take(&mut sim.members[1].node.journal);
    sim.members[1] = reopen_with_core(VOTERS[1], disk, Core::with_simulated_heap(2, 1));
    for i in 0..sim.members.len() {
        assert_eq!(sim.members[i].node.core.first_open(), Some(owner));
        let mut reader = Session::replica();
        check(|sql| sim.sql(i, &mut reader, sql), false, 100, "100");
        sim.members[i].node.core.cache_reads_at_capacity();
    }
    let traffic = sim.traffic.as_ref().unwrap();
    assert!(traffic.provisional >= 200 * crate::core::SIZE);
    assert!(traffic.peak > 2 * (crate::core::SIZE + 128));
    assert!(traffic.peak <= 4 * (crate::core::SIZE + 128));
    assert_eq!(traffic.abort, 0);

    if !matches!(cut, Cut::Provisional) {
        interrupt(&mut sim, &mut writer, cut);
    }
    sim.messages.clear();
    let committed = matches!(cut, Cut::QuorumCommit | Cut::LostReply);
    let before = sim.members[1].node.core.cache_reads_at_capacity();
    let start = Instant::now();
    sim.crash(0);
    let leader = sim.elect();
    assert_eq!(leader, 1);
    let mut reader = Session::default();
    let rows = sim.sql(leader, &mut reader, if committed { &new } else { OLD });
    let promotion = start.elapsed();
    assert_eq!(rows, (0..100).collect::<Vec<_>>());
    // Only the winning writer requires fetching the evicted versions.
    // After an abort the original values are still on the home page.
    if committed {
        assert!(sim.members[leader].node.core.cache_reads_at_capacity() >= before + 98);
    }
    assert_eq!(sim.members[leader].node.core.open_count(), 0);
    check(
        |sql| sim.sql(leader, &mut reader, sql),
        committed,
        100,
        "100",
    );
    restore(&sim.members[leader].node, committed, 100, "100");
    drain(&mut sim);
    let traffic = sim.traffic.unwrap();
    if committed {
        assert_eq!(traffic.abort, 0);
    } else {
        assert!(traffic.abort > 0 && traffic.abort < crate::core::SIZE);
    }
    latencies.sort_unstable();
    eprintln!(
        "simulated transport peak={} provisional={} abort={} bytes, short p99={:?}, promotion through first read={promotion:?}",
        traffic.peak, traffic.provisional, traffic.abort, latencies[98]
    );
}

fn interleave<W: Wal>(
    sim: &mut Sim<W>,
    count: usize,
    mut observe: impl FnMut(&mut Sim<W>),
) -> (Session, Vec<std::time::Duration>) {
    use std::time::Instant;

    assert_eq!(sim.elect(), 0);
    let mut writer = Session::default();
    sim.members[0].node.clock = || 10;
    let mut short = Session::default();
    sim.sql(0, &mut writer, "create table t(k int,v text)");
    for k in 0..=count {
        if k % 5 == 0 {
            drain(sim);
            sim.tick();
        }
        sim.sql(0, &mut writer, &format!("insert into t values({k},'old')"));
    }
    let query = Query::from(&format!(
        "update t set v='{}' where k<{count}",
        "x".repeat(3000)
    ));
    let Some(Action::Update(_, probe)) = query.lock_action(false) else {
        panic!()
    };
    let mut batch = sim.execute(0, &mut writer, probe).unwrap();
    assert_eq!(batch.update_homes().len(), count);
    assert_eq!(batch.update_homes()[count - 1], (0, count - 1));
    let short_query = Query::from(&format!("update t set v='1' where k={count}"));
    let Some(Action::Update(_, probe)) = short_query.lock_action(false) else {
        panic!()
    };
    assert_eq!(
        sim.execute(0, &mut short, probe).unwrap().update_homes(),
        [(0, count)]
    );
    sim.traffic = Some(Traffic::default());
    let mut latencies = Vec::new();
    let mut done = 0;
    for page in (1..count).step_by(2).chain([count]) {
        batch = sim
            .execute(0, &mut writer, query.clone().update_batch(batch))
            .unwrap();
        assert_eq!(batch.tag, format!("UPDATE {page}"));
        assert_eq!(batch.has_update_candidates(), page < count);
        for short_id in done + 1..=page {
            let sql = Query::from(&format!("update t set v='{short_id}' where k={count}"));
            let start = Instant::now();
            let reply = sim.execute(0, &mut short, sql).unwrap();
            latencies.push(start.elapsed());
            assert_eq!(reply.tag, "UPDATE 1");
        }
        observe(sim);
        done = page;
    }
    drain(sim);
    (writer, latencies)
}

#[test]
fn recycling_smoke() {
    // Enough to cross multiple checkpoint boundaries on every voter.
    recycling(16);
}

#[test]
fn recycled_batches() {
    recycling(100);
}

fn recycling(count: usize) {
    use raft::Storage;

    // Isolate production journal and heap settings from parallel tests.
    if std::env::var_os("VEDB_TEST_RECYCLE_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env("VEDB_TEST_RECYCLE_CHILD", "1")
            .env("VEDB_HEAP_BYTES", "8KiB")
            .env("VEDB_DIRTY_BYTES", "4KiB")
            .env("VEDB_ENGINE_BYTES", "384KiB")
            .env("VEDB_WAL_BYTES", "80KiB")
            .env("VEDB_RECYCLE_BYTES", "32KiB")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    for commit in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let boot = |offline| durable_quorum::boot(dir.path(), &Default::default(), offline);
        let mut sim = boot(None);
        let mut previous = [0; 3];
        let mut rotations = [0; 3];
        let mut peak = [0; 3];
        let mut wal_peak = [0; 3];
        let (mut writer, mut latencies) = interleave(&mut sim, count, |sim| {
            // Complete replication and advertise the covered prefix to followers.
            drain(sim);
            sim.tick();
            for (i, member) in sim.members.iter().enumerate() {
                let node = &member.node;
                let store = node.voter.storage();
                let first = store.first_index().unwrap();
                assert_eq!(first, node.journal.recycle.index + 1);
                if previous[i] != 0 && first > previous[i] {
                    rotations[i] += 1;
                }
                previous[i] = first;
                let end = store.last_index().unwrap() + 1;
                let bytes: usize = if first == end {
                    0
                } else {
                    store
                        .entries(first, end, None, raft::GetEntriesContext::empty(false))
                        .unwrap()
                        .iter()
                        .map(|e| e.data.len())
                        .sum()
                };
                peak[i] = peak[i].max(bytes);
                let wal: u64 = std::fs::read_dir(node.journal.path())
                    .unwrap()
                    .map(Result::unwrap)
                    .filter(|f| f.path().extension().is_some_and(|s| s == "wal"))
                    .map(|f| f.metadata().unwrap().len())
                    .sum();
                assert!(bytes as u64 <= wal);
                wal_peak[i] = wal_peak[i].max(wal);
            }
        });
        latencies.sort_unstable();
        eprintln!(
            "commit={commit} rotations={rotations:?} sampled WAL peak={wal_peak:?} Raft payload peak={peak:?} short p99={:?}",
            latencies[(count * 99).div_ceil(100) - 1]
        );
        assert!(rotations.iter().all(|&n| n >= 2));
        assert!(wal_peak.iter().all(|&n| n <= 80 * 1024));
        assert!(peak.iter().all(|&n| n > 0));
        for member in &sim.members {
            member.node.core.cache_reads_at_capacity();
            assert_eq!(member.node.core.open_count(), 1);
        }
        if commit {
            sim.sql(0, &mut writer, "commit");
            drain(&mut sim);
        }
        drop(sim);
        // Reopen the surviving pair from the rotated checkpoint and suffix.
        let mut sim = boot(Some(0));
        for member in &sim.members[1..] {
            assert_eq!(member.node.core.open_count(), u64::from(!commit));
        }
        let mut replica = Session::replica();
        check(
            |sql| sim.sql(1, &mut replica, sql),
            commit,
            count as i32,
            &count.to_string(),
        );
        let leader = sim.elect();
        let mut reader = Session::default();
        check(
            |sql| sim.sql(leader, &mut reader, sql),
            commit,
            count as i32,
            &count.to_string(),
        );
        assert_eq!(sim.members[leader].node.core.open_count(), 0);
    }
}

#[test]
fn alter_rewrite_survives_leader_loss() {
    for cut in CUTS {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        sim.members[0].node.clock = || 10;
        let mut writer = Session::default();
        sim.sql(
            0,
            &mut writer,
            "create table t(k integer primary key,v text)",
        );
        for k in 0..3 {
            sim.sql(
                0,
                &mut writer,
                &format!("insert into t values({k},'{}')", "x".repeat(3000)),
            );
        }
        let query = Query::from("alter table t alter column k type bigint");
        let Some(Action::Rewrite(_, probe)) = query.lock_action(false) else {
            panic!()
        };
        let mut batch = sim.execute(0, &mut writer, probe).unwrap();
        assert_eq!(batch.update_homes().len(), 3);
        batch = sim
            .execute(0, &mut writer, query.clone().update_batch(batch))
            .unwrap();
        assert!(batch.has_update_candidates());
        if !matches!(cut, Cut::Provisional) {
            for _ in 0..2 {
                if !batch.has_update_candidates() {
                    break;
                }
                batch = sim
                    .execute(0, &mut writer, query.clone().update_batch(batch))
                    .unwrap();
            }
            assert!(!batch.has_update_candidates());
            interrupt(&mut sim, &mut writer, cut);
        }
        sim.messages.clear();
        sim.crash(0);
        let successor = sim.elect();
        let committed = matches!(cut, Cut::QuorumCommit | Cut::LostReply);
        let expected = if committed {
            crate::sql::Type::Int8
        } else {
            crate::sql::Type::Int4
        };
        let mut reader = Session::default();

        for k in 0..3 {
            let read = sim
                .execute(
                    successor,
                    &mut reader,
                    Query::from(&format!("select k from t where k={k}")),
                )
                .unwrap();
            assert!(read.is_point());
            assert_eq!(read.fields[0].ty, expected);
            assert_eq!(read.collect_rows(), [k]);
        }
        assert_eq!(sim.members[successor].node.core.open_count(), 0);
        assert_eq!(
            sim.sql(successor, &mut reader, "select k from t"),
            [0, 1, 2]
        );
        assert_eq!(
            sim.try_sql(
                successor,
                &mut reader,
                "insert into t values(2,'duplicate')"
            )
            .unwrap_err()
            .code,
            "23505"
        );
    }
}

#[test]
fn partition_move_survives_leader_loss() {
    for cut in CUTS {
        let mut sim = Sim::new();
        assert_eq!(sim.elect(), 0);
        sim.members[0].node.clock = || 10;
        let mut writer = Session::default();
        for sql in [
            "create table t(k int primary key) partition by range(k)",
            "create table a partition of t for values from (-10) to (0)",
            "create table b partition of t for values from (0) to (10)",
            "insert into t values(-1)",
            "begin",
            "update t set k=0 where k=-1",
        ] {
            sim.sql(0, &mut writer, sql);
        }
        if !matches!(cut, Cut::Provisional) {
            interrupt(&mut sim, &mut writer, cut);
        }
        sim.messages.clear();
        sim.crash(0);
        let successor = sim.elect();
        let committed = matches!(cut, Cut::QuorumCommit | Cut::LostReply);
        let mut reader = Session::default();
        assert_eq!(
            sim.sql(successor, &mut reader, "select k from t"),
            [if committed { 0 } else { -1 }]
        );
        assert_eq!(
            sim.sql(successor, &mut reader, "select k from a"),
            (!committed).then_some(-1).as_slice()
        );
        assert_eq!(
            sim.sql(successor, &mut reader, "select k from b"),
            committed.then_some(0).as_slice()
        );
        assert_eq!(sim.members[successor].node.core.open_count(), 0);
    }
}
