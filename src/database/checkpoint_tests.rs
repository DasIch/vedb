use super::*;
use crate::journal::checkpoint::Step;
use std::fs;

pub(super) const CUTS: [Step; 7] = [
    Step::Create,
    Step::Header,
    Step::Image,
    Step::Digest,
    Step::Sync,
    Step::Rename,
    Step::Directory,
];

pub(super) fn interrupt(cut: Option<Step>) -> impl FnMut(Step) -> io::Result<()> {
    move |stage| {
        if Some(stage) == cut {
            Err(io::Error::other("crash"))
        } else {
            Ok(())
        }
    }
}

fn publish(db: &Database, cut: Option<Step>) -> io::Result<()> {
    let node = db.node.lock().unwrap();
    node.journal
        .publish(&node.core, &node.voter, interrupt(cut))
}

#[test]
fn interrupted_publication_preserves_the_previous_or_new_generation() {
    for cut in CUTS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut db = Database::open(path).unwrap();
        db.execute("create table t(v int)").unwrap();
        let old = db.node.lock().unwrap().core.applied;
        publish(&db, None).unwrap();
        db.execute("begin").unwrap();
        db.execute("insert into t values(3)").unwrap();
        let new = db.node.lock().unwrap().core.applied;
        assert_eq!(publish(&db, Some(cut)).unwrap_err().to_string(), "crash");
        db.execute_in(&mut Session::default(), "insert into t values(5)")
            .unwrap();
        drop(db);
        let full = tempfile::tempdir().unwrap();
        let wal = "0000000000000000.wal";
        fs::copy(path.join(wal), full.path().join(wal)).unwrap();
        let mut expected = Database::open(full.path()).unwrap();
        let rows = expected.execute("select * from t").unwrap().collect_rows();
        assert_eq!(rows, [5]);
        for length in [201, 3177] {
            fs::write(path.join("heap.v1"), vec![0xff; length]).unwrap();
            let store = MemStorage::new_with_conf_state((vec![1], vec![]));
            let mut journal = Journal::open(path, &store).unwrap();
            let core = journal
                .restore(heap_file::open(path).unwrap(), None)
                .unwrap();
            assert_eq!(
                core.applied,
                if matches!(cut, Step::Rename | Step::Directory) {
                    new
                } else {
                    old
                }
            );
            assert_eq!(core.open_count(), u64::from(core.applied == new));
            let mut node = Node::recover(store, journal, core).unwrap();
            assert_eq!(node.core.open_count(), 0);
            assert_eq!(
                node.execute(&mut Session::default(), "select * from t")
                    .unwrap()
                    .collect_rows(),
                rows
            );
            assert_eq!(
                fs::read(path.join("heap.v1")).unwrap(),
                fs::read(full.path().join("heap.v1")).unwrap()
            );
        }
    }
}

#[test]
fn checkpoint_preserves_writer_until_suffix_commit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table t(v int)").unwrap();
    db.execute("begin").unwrap();
    db.execute("insert into t values(41)").unwrap();
    publish(&db, None).unwrap();
    db.execute("commit").unwrap();
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    assert_eq!(db.execute("select * from t").unwrap().collect_rows(), [41]);
}

#[test]
fn sequence_restart_requires_an_aligned_endpoint() {
    use sha2::{Digest, Sha256};

    let next = "select nextval('s')";
    for start in [1_i32, -1] {
        for damage in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let mut db = Database::open(path).unwrap();
            db.execute(&format!(
                "create sequence s start {start} increment by {} cache 1",
                5 * start
            ))
            .unwrap();
            for value in [start, 6 * start, 11 * start] {
                assert_eq!(db.execute(next).unwrap().collect_rows(), [value]);
            }
            publish(&db, None).unwrap();
            let size = db.node.lock().unwrap().core.checkpoint_size() as usize;
            drop(db);

            if damage {
                let name = path.join("checkpoint.v1");
                let mut bytes = fs::read(&name).unwrap();
                let (payload, digest) = bytes.split_last_chunk_mut::<32>().unwrap();
                // VES1, count, database, relation, present flag, then the endpoint.
                let (_, core) = payload.split_at_mut(payload.len() - size);
                assert_eq!(&core[..4], b"VES1");
                assert_eq!(&core[29..37], &i64::from(11 * start).to_le_bytes());
                core[29..37].copy_from_slice(&i64::from(12 * start).to_le_bytes());
                digest.copy_from_slice(&Sha256::digest(payload));
                fs::write(name, bytes).unwrap();
                let error = Database::open(path)
                    .err()
                    .expect("restarted with an off-step sequence endpoint");
                assert_eq!(error.to_string(), "invalid sequence high water mark");
            } else {
                let mut db = Database::open(path).unwrap();
                assert_eq!(db.execute(next).unwrap().collect_rows(), [16 * start]);
            }
        }
    }
}

#[test]
fn reject_torn_damaged_and_foreign_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = Database::open(path).unwrap();
    db.execute("create table t(v int)").unwrap();
    publish(&db, None).unwrap();
    drop(db);
    let name = path.join("checkpoint.v1");
    let mut image = fs::read(&name).unwrap();
    let foreign = tempfile::tempdir().unwrap();
    let mut db = Database::open(foreign.path()).unwrap();
    db.execute("create table u(v int)").unwrap();
    drop(db);
    fs::write(foreign.path().join("checkpoint.v1"), &image).unwrap();
    assert!(Database::open(foreign.path()).is_err());
    let offset = image.len() / 2;
    fs::write(&name, &image[..offset]).unwrap();
    assert!(Database::open(path).is_err());
    image[offset] ^= 1;
    fs::write(&name, &image).unwrap();
    assert!(Database::open(path).is_err());
}

#[test]
fn recycle_across_archive_stall_restart_and_open_writer() {
    use raft::Storage;
    use std::sync::atomic::{AtomicU64, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = Database::open(path).unwrap();
    let frontier = Arc::new(AtomicU64::new(u64::MAX));
    db.node
        .lock()
        .unwrap()
        .journal
        .recycle
        .test_limits(1, Some(frontier.clone()));
    assert!(!db.node.lock().unwrap().journal.permits(1, 0, 2));
    frontier.store(0, Ordering::Release);
    assert!(!db.node.lock().unwrap().journal.permits(1, 0, 17));
    db.execute("create table t(v int)").unwrap();
    publish(&db, None).unwrap();
    assert!(path.join("0000000000000000.wal").exists());
    drop(db);
    let mut db = Database::open(path).unwrap();
    for i in 1..=6 {
        db.node
            .lock()
            .unwrap()
            .journal
            .recycle
            .test_limits(1, Some(frontier.clone()));
        db.execute("begin").unwrap();
        db.execute(format!("insert into t values({i})").as_str())
            .unwrap();
        {
            let mut node = db.node.lock().unwrap();
            let Node {
                journal,
                core,
                voter,
                ..
            } = &mut *node;
            let first = voter.storage().first_index().unwrap();
            frontier.store(core.applied - 1, Ordering::Release);
            journal.checkpoint(core, voter).unwrap();
            assert_eq!(voter.storage().first_index().unwrap(), first);
            frontier.store(core.applied, Ordering::Release);
            journal.checkpoint(core, voter).unwrap();
            assert_eq!(voter.storage().first_index().unwrap(), core.applied + 1);
            assert!(journal.permits(8192, 1, voter.next_index()));
        }
        db.execute("commit").unwrap();
        drop(db);
        // Simulate a crash after durable publication but before unlink.
        fs::write(path.join("0000000000000000.wal"), b"obsolete").unwrap();
        db = Database::open(path).unwrap();
        assert!(!path.join("0000000000000000.wal").exists());
        assert_eq!(
            db.execute("select * from t").unwrap().collect_rows(),
            (1..=i).collect::<Vec<_>>()
        );
    }
    db.node.lock().unwrap().journal.recycle.test_limits(1, None);
    for _ in 0..6 {
        db.execute("insert into t values(7)").unwrap();
    }
    drop(db);
    assert_eq!(
        Database::open(path)
            .unwrap()
            .execute("select * from t")
            .unwrap()
            .collect_rows()
            .len(),
        12
    );
    fs::remove_file(path.join("checkpoint.v1")).unwrap();
    assert!(Database::open(path).is_err());
}

#[test]
fn crash_at_each_recycle_publication_step() {
    for cut in CUTS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut db = Database::open(path).unwrap();
        db.execute("create table t(v int)").unwrap();
        db.execute("insert into t values(54)").unwrap();
        {
            let mut node = db.node.lock().unwrap();
            let Node {
                journal,
                core,
                voter,
                ..
            } = &mut *node;
            assert_eq!(
                journal
                    .rotate(core, voter, interrupt(Some(cut)))
                    .unwrap_err()
                    .to_string(),
                "crash"
            );
        }
        drop(db);
        let mut db = Database::open(path).unwrap();
        assert_eq!(db.execute("select * from t").unwrap().collect_rows(), [54]);
        assert_eq!(
            path.join("0000000000000000.wal").exists(),
            !matches!(cut, Step::Rename | Step::Directory)
        );
        db.node.lock().unwrap().journal.recycle.test_limits(1, None);
        db.execute("insert into t values(55)").unwrap();
        drop(db);
        assert_eq!(
            Database::open(path)
                .unwrap()
                .execute("select * from t")
                .unwrap()
                .collect_rows(),
            [54, 55]
        );
    }
}

#[test]
fn damaged_recycle_generation_preserves_old_segments() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = Database::open(path).unwrap();
    db.node.lock().unwrap().journal.recycle.test_limits(1, None);
    db.execute("create table t(v int)").unwrap();
    drop(db);
    let old = path.join("0000000000000000.wal");
    fs::write(&old, b"obsolete").unwrap();
    let anchor = fs::read_dir(path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|s| s == "anchor"))
        .unwrap();
    let original = fs::read(&anchor).unwrap();
    for damage in [vec![0; 32], vec![0; 31]] {
        fs::write(&anchor, damage).unwrap();
        assert!(Database::open(path).is_err());
        assert!(old.exists());
    }
    fs::write(&anchor, original).unwrap();
    fs::remove_file(anchor.with_extension("wal")).unwrap();
    assert!(Database::open(path).is_err());
    assert!(old.exists());
}

#[test]
fn update_relocation_repairs_torn_target_from_open_checkpoint_and_suffix() {
    for commit in [false, true] {
        for base_after_move in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path();
            let mut db = Database::open(path).unwrap();
            db.execute("create table t(k int,v text)").unwrap();
            db.execute("insert into t values(1,'old')").unwrap();
            db.execute("insert into t values(2,'other')").unwrap();
            if !base_after_move {
                publish(&db, None).unwrap();
            }
            db.execute("begin").unwrap();
            let wide = "x".repeat(3900);
            db.execute(&format!("update t set v='{wide}' where k=1"))
                .unwrap();
            if base_after_move {
                publish(&db, None).unwrap();
            }
            if commit {
                db.execute("commit").unwrap();
            }
            drop(db);
            // Simulate persistence of a home and just the first sector of its new target.
            fs::OpenOptions::new()
                .write(true)
                .open(path.join("heap.v1"))
                .unwrap()
                .set_len(4096 + 512)
                .unwrap();
            let mut db = Database::open(path).unwrap();
            let expected = if commit { &wide } else { "old" };
            assert_eq!(
                db.execute(&format!("select k from t where v='{expected}'"))
                    .unwrap()
                    .collect_rows(),
                [1]
            );
            assert_eq!(
                db.execute("select k from t").unwrap().collect_rows(),
                [1, 2]
            );
        }
    }
}

#[test]
fn partition_pending_child_fences_embedded_writers() {
    for commit in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(dir.path()).unwrap();
        let mut a = Session::default();
        let mut b = Session::default();
        for q in [
            "create table t(k int) partition by range(k)",
            "begin",
            "create table a partition of t for values from (0) to (10)",
        ] {
            db.execute_in(&mut a, q).unwrap();
        }
        let create = "create table b partition of t for values from (0) to (10)";
        assert_eq!(db.execute_in(&mut b, create).err().unwrap().code, "55P03");
        db.execute_in(&mut a, if commit { "commit" } else { "rollback" })
            .unwrap();
        if commit {
            assert_eq!(db.execute_in(&mut b, create).err().unwrap().code, "42P17");
        } else {
            db.execute_in(&mut b, create).unwrap();
        }
        db.execute_in(&mut b, "insert into t values(3)").unwrap();
        publish(&db, None).unwrap();
        drop(db);
        let mut db = Database::open(dir.path()).unwrap();
        for (name, exists) in [("a", commit), ("b", !commit)] {
            let result = db.execute(&format!("select k from {name}"));
            if exists {
                assert_eq!(result.unwrap().collect_rows(), [3]);
            } else {
                assert_eq!(result.err().unwrap().code, "42P01");
            }
        }
    }
}

#[test]
#[ignore = "local durable commit timing"]
fn logical_capture_cost() {
    for active in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(dir.path()).unwrap();
        db.execute("create table t(k int primary key,v text)")
            .unwrap();
        db.execute("insert into t values(1,'hello')").unwrap();
        if active {
            db.node
                .lock()
                .unwrap()
                .persist(crate::core::redo::ACTIVATE_LOGICAL.to_vec())
                .unwrap();
        }
        let bytes = || {
            fs::read_dir(dir.path())
                .unwrap()
                .map(Result::unwrap)
                .filter(|f| f.path().extension().is_some_and(|s| s == "wal"))
                .map(|f| f.metadata().unwrap().len())
                .sum::<u64>()
        };
        let sql = "update t set k=k+1";
        for _ in 0..50 {
            db.execute(sql).unwrap();
        }
        let start = bytes();
        let mut times = Vec::with_capacity(1000);
        for _ in 0..1000 {
            let at = std::time::Instant::now();
            db.execute(sql).unwrap();
            times.push(at.elapsed());
        }
        times.sort();
        eprintln!(
            "logical {active}, WAL {} bytes over 1000 updates, p99 {:?}",
            bytes() - start,
            times[989]
        );
    }
}
