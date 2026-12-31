//! Hold the archive frontier while a slow follower defers apply. Stop after
//! the first inherited outcome, lose the leader and reopen the other pair.
use super::*;
use crate::archive::{Archive, upload::Cursor};
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn interrupted_cleanup() {
    drill(None);
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn archive_interrupted_cleanup() {
    drill(Some(Archive::for_test(93)));
}

fn upload(archive: &Archive, cursor: &mut Cursor, node: &Node<Journal>) {
    let store = node.voter.storage();
    let end = store.rl().hard_state().commit;
    for _ in 0..=end {
        if cursor.verified == end {
            return;
        }
        cursor
            .step(archive, store, |i, p, _| archive.request(i, p))
            .unwrap();
    }
    panic!("archive gap at {}", cursor.verified);
}

fn drill(archive: Option<Archive>) {
    let dir = tempfile::tempdir().unwrap();
    let boot = |offline| durable_quorum::boot(dir.path(), &Default::default(), offline);
    let mut sim = boot(None);
    let (mut writer, _) = interleave(&mut sim, 16, |_| {});
    sim.tick();
    let mut cursor = Cursor::default();
    let leader = &sim.members[0].node;
    let frontier = Arc::new(AtomicU64::new(leader.core.applied));
    if let Some(a) = &archive {
        upload(a, &mut cursor, leader);
        assert_eq!(cursor.verified, leader.core.applied);
        a.publish_test_base(&leader.core).unwrap();
    }
    let paused = dir.path().join("pause");
    std::fs::write(&paused, []).unwrap();
    sim.members[2].pause_file = Some(paused.clone());
    for r in &mut sim.members {
        r.node
            .journal
            .recycle
            .test_limits(1, Some(frontier.clone()));
    }
    let mut other = Session::default();
    sim.sql(0, &mut other, "begin");
    sim.sql(0, &mut other, "savepoint s");
    sim.sql(0, &mut other, "insert into t values(99,'other')");
    sim.tick();
    assert!(!sim.members[2].deferred.is_empty());
    assert_eq!(sim.members[0].node.core.open_count(), 2);
    let ids = sim.members[0].node.core.unfinished();
    if let Some(a) = &archive {
        let store = sim.members[0].node.voter.storage();
        assert!(
            cursor
                .step(a, store, |_, p, _| {
                    assert!(p.is_some());
                    Err(io::Error::other("stalled PUT"))
                })
                .is_err()
        );
    }
    // Leave room for a read barrier and both outcomes, but no new images.
    let mut limits = [0; 3];
    for (r, limit) in sim.members.iter_mut().zip(&mut limits) {
        *limit =
            r.node.journal.test_capacity(None) + OVERHEAD + crate::journal::cleanup_wal(2) + 1024;
        r.node.journal.test_capacity(Some(*limit));
    }
    sim.begin_query(0, &mut writer, "select k from t");
    let cancelled = sim.members[0].cancel_barrier().unwrap().unwrap();
    assert_eq!(cancelled.reply.err().unwrap().code, "57014");
    drain(&mut sim);
    let retry = "insert into t values(17,'resumed')";
    let mut reader = Session::default();
    assert_eq!(
        sim.try_sql(0, &mut reader, retry).unwrap_err().code,
        "53100"
    );
    assert_eq!(sim.members[0].node.core.unfinished(), ids);
    std::fs::remove_file(paused).unwrap();
    sim.tick();
    for r in &sim.members {
        assert_eq!(r.node.core.unfinished(), ids);
        assert_eq!(r.node.journal.recycle.index, 0);
    }
    let start = Instant::now();
    sim.cut = Some(0);
    let next = sim.elect();
    assert_eq!(next, 1);
    sim.begin_query(next, &mut Session::default(), "select k from t");
    for _ in 0..200 {
        if sim.members[next].node.core.open_count() == 1 {
            break;
        }
        assert!(sim.deliver().is_none());
    }
    assert_eq!(sim.members[next].node.core.unfinished(), ids[1..]);
    // Lose all volatile state, including in-flight commit notifications.
    drop(sim);
    let tail = dir.path().join("3/0000000000000000.wal");
    std::fs::OpenOptions::new()
        .append(true)
        .open(tail)
        .unwrap()
        .write_all(b"VED")
        .unwrap();
    let mut sim = boot(Some(next));
    for (r, limit) in sim.members.iter_mut().zip(limits) {
        r.node.journal.test_capacity(Some(limit));
        r.node
            .journal
            .recycle
            .test_limits(1, Some(frontier.clone()));
    }
    let leader = sim.elect();
    assert_ne!(leader, next);
    assert_eq!(
        sim.sql(leader, &mut Session::default(), OLD),
        (0..16).collect::<Vec<_>>()
    );
    drain(&mut sim);
    let elapsed = start.elapsed();
    let node = &sim.members[leader].node;
    assert_eq!(node.core.open_count(), 0);
    let (end, log) = node.voter.persisted_log();
    let aborted = log[..end]
        .iter()
        .filter_map(|e| match decode(&e.data).unwrap() {
            Command::Outcome(w, false) => Some(w),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(aborted, ids);
    assert_eq!(
        sim.try_sql(leader, &mut reader, retry).unwrap_err().code,
        "53100"
    );
    let minimum = sim
        .members
        .iter_mut()
        .zip(limits)
        .map(|(r, limit)| {
            limit
                .checked_sub(r.node.journal.test_capacity(None))
                .unwrap()
        })
        .min()
        .unwrap();
    eprintln!("cleanup drain={elapsed:?} minimum WAL remaining={minimum} retries=2");
    let node = &sim.members[leader].node;
    if let Some(a) = &archive {
        cursor = Cursor::default();
        upload(a, &mut cursor, node);
        assert_eq!(cursor.verified, node.core.applied);
        let (restored, position) = crate::archive::replay::replay(a, None).unwrap();
        assert_eq!(position, cursor.verified);
        assert_eq!(restored.open_count(), 0);
        let rows = restored.decide(&Session::default(), OLD, position + 1);
        assert_eq!(
            rows.reply.unwrap().collect_rows(),
            (0..16).collect::<Vec<_>>()
        );
    }
    // Only the verified prefix can back recycling. The failed leader
    // must rejoin and obtain the missing suffix before serving SQL.
    let base = frontier.load(Ordering::Acquire);
    frontier.store(node.core.applied, Ordering::Release);
    sim.cut = None;
    sim.offline = None;
    for r in &mut sim.members {
        r.node.journal.recycle.test_archive_base(base);
    }
    for _ in 0..30 {
        sim.tick();
    }
    assert!(sim.members[leader].node.journal.recycle.index > 0);
    sim.sql(leader, &mut reader, retry);
    assert_eq!(
        sim.sql(leader, &mut reader, "select k from t"),
        (0..18).collect::<Vec<_>>()
    );
}

#[test]
fn follower_bounds_marker_and_sequence_before_ack() {
    for sql in ["savepoint s", "select nextval('t_id_seq')"] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut tx = Session::default();
        sim.sql(
            leader,
            &mut tx,
            "create table t(id int generated always as identity)",
        );
        sim.sql(leader, &mut tx, "begin");
        sim.tick();
        sim.begin_query(leader, &mut tx, sql);
        let mut tested = false;
        for _ in 0..200 {
            if let Some(msg) = sim
                .messages
                .iter()
                .find(|msg| msg.entries.iter().any(|e| !e.data.is_empty()))
            {
                let follower = &mut sim.members[slot(msg.to)];
                let entry = msg.entries.last().unwrap();
                let new = match decode(&entry.data).unwrap() {
                    Command::Mark(w, _) if w == entry.index => 1,
                    Command::Reserve(..) => 0,
                    _ => panic!("expected marker or sequence reservation"),
                };
                let pending = msg.index - follower.node.core.applied;
                let exact = u64::from(msg.compute_size())
                    + OVERHEAD
                    + crate::journal::cleanup_wal(pending + new);
                let before = follower.node.voter.next_index();
                follower.node.journal.remaining = Some(exact - 1);
                follower.receive(msg.clone()).unwrap();
                assert!(follower.replication_stopped);
                assert_eq!(follower.node.voter.next_index(), before);
                follower.node.journal.remaining = Some(exact);
                follower.receive(msg.clone()).unwrap();
                assert!(!follower.replication_stopped);
                assert!(follower.node.voter.next_index() > before);
                tested = true;
                break;
            }
            assert!(sim.deliver().is_none());
        }
        assert!(tested, "no proposal for {sql}");
    }
}

#[test]
fn cancelled_barriers_preserve_other_writers() {
    for promote in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut a = Session::default();
        let mut b = Session::default();
        let mut reader = Session::default();
        sim.sql(leader, &mut a, "create table t(v int)");
        for session in [&mut a, &mut b, &mut reader] {
            sim.sql(leader, session, "begin");
        }
        sim.sql(leader, &mut a, "insert into t values(1)");
        sim.sql(leader, &mut b, "insert into t values(2)");
        sim.tick();
        let i = if promote {
            sim.crash(leader);
            sim.elect()
        } else {
            leader
        };
        let disk = &mut sim.members[i].node.journal;
        let limit = disk.durable.len() as u64 + crate::journal::cleanup_wal(2);
        disk.limit = Some(limit);
        let before = sim.members[i].node.voter.next_index();
        if promote {
            sim.begin_query(i, &mut Session::default(), "select * from t");
            for _ in 0..32 {
                assert!(sim.members[i].cancel_barrier().is_none());
            }
            let mut cancelled = false;
            for _ in 0..200 {
                if let Some(reply) = sim.deliver() {
                    assert_eq!(reply.unwrap().reply.err().unwrap().code, "57014");
                    cancelled = true;
                    break;
                }
            }
            assert!(cancelled);
            for _ in 0..32 {
                assert_eq!(
                    sim.try_sql(i, &mut Session::default(), "select * from t")
                        .unwrap_err()
                        .code,
                    "53100"
                );
            }
            assert_eq!(sim.members[i].node.voter.next_index(), before + 3);
        } else {
            for _ in 0..32 {
                assert_eq!(
                    sim.try_sql(i, &mut reader, "rollback").unwrap_err().code,
                    "53100"
                );
            }
            assert_eq!(sim.members[i].node.voter.next_index(), before);
            sim.begin_query(i, &mut a, "commit");
            let reply = sim.members[i].cancel_barrier().unwrap().unwrap();
            assert_eq!(reply.reply.err().unwrap().code, "57014");
            a = reply.session;
            let rollback = a.failed_rollback().unwrap();
            sim.execute(i, &mut a, rollback).unwrap();
            assert_eq!(sim.members[i].node.voter.next_index(), before + 2);
            assert_eq!(sim.members[i].node.core.open_count(), 1);
            sim.sql(i, &mut b, "rollback");
        }
        drain(&mut sim);
        let node = &sim.members[i].node;
        assert_eq!(node.core.open_count(), 0);
        assert!(node.journal.durable.len() as u64 <= limit);
        assert!(
            sim.sql(i, &mut Session::replica(), "select * from t")
                .is_empty()
        );
    }
}

#[test]
fn describe_cannot_spend_an_outcome_barrier() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut a = Session::default();
    let mut b = Session::default();
    sim.sql(leader, &mut a, "create table t(v int)");
    for tx in [&mut a, &mut b] {
        sim.sql(leader, tx, "begin");
        sim.sql(leader, tx, "insert into t values(1)");
    }
    sim.tick();
    let node = &mut sim.members[leader].node;
    let before = (node.voter.next_index(), node.journal.durable.len());
    let limit = before.1 as u64 + crate::journal::cleanup_wal(2);
    node.journal.limit = Some(limit);
    for (tx, sql) in [(&mut a, "COMMIT"), (&mut b, "ROLLBACK")] {
        assert_eq!(tx.status(), b'T');
        for _ in 0..32 {
            let describe = Query::prepare(sql, None).unwrap().0;
            assert_eq!(
                sim.execute(leader, tx, describe).err().unwrap().code,
                "53100"
            );
            assert_eq!(tx.status(), b'E');
            let node = &sim.members[leader].node;
            assert_eq!(
                (node.voter.next_index(), node.journal.durable.len()),
                before
            );
            assert_eq!(node.core.open_count(), 2);
        }
    }
    // Extended Execute of COMMIT on a failed block must still abort it.
    let execute = Query::prepare("COMMIT", None).unwrap().0.bind(None);
    assert_eq!(
        sim.execute(leader, &mut a, execute).unwrap().tag,
        "ROLLBACK"
    );
    let abort = b.failed_rollback().unwrap();
    sim.execute(leader, &mut b, abort).unwrap();
    drain(&mut sim);
    let node = &sim.members[leader].node;
    assert_eq!(node.core.open_count(), 0);
    assert_eq!(node.voter.next_index(), before.0 + 2);
    assert!(node.journal.durable.len() as u64 <= limit);
    assert!(
        sim.sql(leader, &mut Session::replica(), "select * from t")
            .is_empty()
    );
}
