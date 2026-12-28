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
