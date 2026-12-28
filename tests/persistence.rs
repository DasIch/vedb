use raft::eraftpb::{Entry, Message, MessageType};
use vedb::voter::Voter;

#[test]
fn append_response_waits_for_covering_flush() {
    let mut follower = Voter::new(2, vec![1, 2]).unwrap();
    let mut append = Message::default();
    append.set_msg_type(MessageType::MsgAppend);
    append.from = 1;
    append.to = 2;
    append.term = 1;
    let entry = Entry {
        term: 1,
        index: 1,
        ..Default::default()
    };
    append.mut_entries().push(entry);
    follower.step(append).unwrap();
    let (ticket, bytes) = follower.pending().unwrap().unwrap();
    let buffered = bytes.to_vec();
    let mut input = protobuf::CodedInputStream::from_bytes(&buffered);
    let state: raft::eraftpb::HardState = input.read_message().unwrap();
    let persisted: Entry = input.read_message().unwrap();
    assert_eq!((state.term, persisted.index, persisted.term), (1, 1, 1));
    assert!(follower.flushed(ticket - 1).unwrap().is_none());
    assert_eq!(
        follower.pending().unwrap().unwrap(),
        (ticket, buffered.as_slice())
    );
    let output = follower.flushed(ticket).unwrap().unwrap();
    assert_eq!(output.messages.len(), 1);
    let ack = &output.messages[0];
    assert_eq!(ack.get_msg_type(), MessageType::MsgAppendResponse);
    assert!(!ack.reject);
    assert_eq!((ack.to, ack.index), (1, 1));
}

use std::fs;
use vedb::Database;

#[test]
fn incomplete_tail_is_discarded_before_appending_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let wal = path.join("0000000000000000.wal");
    let mut db = Database::open(path).unwrap();
    db.execute("create table t (v int)").unwrap();
    db.execute("insert into t (v) values (-2147483648)")
        .unwrap();
    let prefix = fs::metadata(&wal).unwrap().len();
    db.execute("insert into t values (9)").unwrap();
    drop(db);
    let bytes = fs::read(&wal).unwrap();
    for cut in [1, 15, 16, 30, bytes.len() - prefix as usize - 1] {
        fs::write(&wal, &bytes[..prefix as usize + cut]).unwrap();
        let mut db = Database::open(path).unwrap();
        assert_eq!(rows(db.execute("select * from t").unwrap()), [i32::MIN]);
        db.execute("insert into t values (7)").unwrap();
        drop(db);
        let mut db = Database::open(path).unwrap();
        assert_eq!(rows(db.execute("select v from t").unwrap()), [i32::MIN, 7]);
    }
}

#[test]
fn damaged_frame_fences_startup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = Database::open(path).unwrap();
    db.execute("create table t (v integer)").unwrap();
    drop(db);
    let wal = path.join("0000000000000000.wal");
    let mut bytes = fs::read(&wal).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(wal, bytes).unwrap();
    assert!(Database::open(path).is_err());
}

#[test]
fn shared_page_recovers_only_committed_writers() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table t (v int)").unwrap();
    let mut a = vedb::Session::default();
    let mut b = vedb::Session::default();
    for session in [&mut a, &mut b] {
        db.execute_in(session, "begin").unwrap();
    }
    db.execute_in(&mut a, "insert into t values (1)").unwrap();
    db.execute_in(&mut b, "insert into t values (2)").unwrap();
    db.execute_in(&mut b, "commit").unwrap();
    assert_eq!(
        rows(db.execute_in(&mut a, "select * from t").unwrap()),
        [1, 2]
    );
    db.execute_in(&mut b, "begin").unwrap();
    db.execute_in(&mut b, "insert into t values (3)").unwrap();
    db.execute_in(&mut b, "rollback").unwrap();
    drop(db);
    for _ in 0..2 {
        let mut db = Database::open(dir.path()).unwrap();
        assert_eq!(rows(db.execute("select * from t").unwrap()), [2]);
    }
}

fn rows(mut result: vedb::sql::ResultSet) -> Vec<i32> {
    let mut batch = [0; 2];
    let mut values = Vec::new();
    loop {
        let n = result.pull(&mut batch).unwrap();
        if n == 0 {
            return values;
        }
        values.extend_from_slice(&batch[..n]);
    }
}

// Captured before VED2: CREATE t, autocommit 1, commit 2, roll back 3.
const OLD: &[u8] = include_bytes!("fixtures/ved1.wal");
const WAL: &str = "0000000000000000.wal";

#[test]
fn offline_upgrade_preserves_visibility_and_can_restart_from_source() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("old");
    fs::create_dir(&source).unwrap();
    let wal = source.join(WAL);
    fs::write(&wal, OLD).unwrap();
    assert!(Database::open(&source).is_err());
    assert_eq!(fs::read(&wal).unwrap(), OLD);

    // Fail after copying valid frames. Even a short unknown header is fatal.
    let interrupted = dir.path().join("interrupted");
    let damaged = [OLD, b"VED9"].concat();
    fs::write(&wal, &damaged).unwrap();
    assert!(vedb::upgrade(&source, &interrupted).is_err());
    assert!(Database::open(&interrupted).is_err());
    assert_eq!(fs::read(&wal).unwrap(), damaged);

    fs::write(&wal, OLD).unwrap();
    let target = dir.path().join("new");
    assert!(
        std::process::Command::new(env!("CARGO_BIN_EXE_vedb"))
            .arg("upgrade")
            .arg(&source)
            .arg(&target)
            .status()
            .unwrap()
            .success()
    );
    assert!(vedb::upgrade(&source, &target).is_err());
    assert!(fs::read(target.join(WAL)).unwrap().starts_with(b"VED2"));
    let mut db = Database::open(&target).unwrap();
    assert_eq!(rows(db.execute("select * from t").unwrap()), [1, 2]);
    db.execute("insert into t values (4)").unwrap();
    drop(db);
    let mut db = Database::open(&target).unwrap();
    assert_eq!(rows(db.execute("select * from t").unwrap()), [1, 2, 4]);
    assert_eq!(fs::read(wal).unwrap(), OLD);
}

#[test]
fn reopen_while_spawning_children() {
    let dir = tempfile::tempdir().unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            for _ in 0..32 {
                assert!(
                    std::process::Command::new("true")
                        .status()
                        .unwrap()
                        .success()
                );
            }
        });
        barrier.wait();
        for _ in 0..32 {
            drop(Database::open(dir.path()).unwrap());
        }
    });
}

#[test]
fn only_exact_committed_images_are_reused() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Database::open(dir.path()).unwrap();
    let heap = dir.path().join("heap.v1");
    let mut db = open();
    db.execute("create table t(v int)").unwrap();
    db.execute("insert into t values(19)").unwrap();
    let pending = db.execute("select * from t").unwrap();
    drop(db);
    // A surviving cursor can evict frames and must keep the file exclusive.
    assert!(Database::open(dir.path()).is_err());
    assert_eq!(rows(pending), [19]);
    drop(open());
    let image = fs::read(&heap).unwrap();
    assert_eq!(image.len(), 4096);
    let mut stale = image.clone();
    stale[..8].copy_from_slice(&u64::MAX.to_le_bytes());
    let mut torn = image.clone();
    torn[4095] ^= 1;
    for damaged in [stale, torn, image[..2048].to_vec(), vec![]] {
        fs::write(&heap, damaged).unwrap();
        let mut db = open();
        assert_eq!(fs::read(&heap).unwrap(), image);
        assert_eq!(rows(db.execute("select * from t").unwrap()), [19]);
        assert!(
            db.execute("show vedb_heap")
                .unwrap()
                .text
                .unwrap()
                .contains("writes=1 reused=0")
        );
    }
    let mut db = open();
    assert!(
        db.execute("show vedb_heap")
            .unwrap()
            .text
            .unwrap()
            .contains("writes=0 reused=1")
    );
}

#[test]
fn nullable_typed_rows_survive_restart_and_rollback() {
    use vedb::sql::{Scalar::*, Type};
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table t(a smallint,b int,c bigint,d text,e bytea,f boolean)")
        .unwrap();
    db.execute(
        r"insert into t values(-32768,2147483647,-9223372036854775808,'π','\x00 80ff',true)",
    )
    .unwrap();
    db.execute("insert into t(f,d,e) values(false,'','')")
        .unwrap();
    db.execute("insert into t values(NULL)").unwrap();
    let mut session = vedb::Session::default();
    for q in ["begin", "insert into t values(3)", "rollback"] {
        db.execute_in(&mut session, q).unwrap();
    }
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    let mut set = db.execute("select a,b,c,d,e,f from t").unwrap();
    assert_eq!(
        set.fields.iter().map(|f| f.ty).collect::<Vec<_>>(),
        [
            Type::Int2,
            Type::Int4,
            Type::Int8,
            Type::Text,
            Type::Bytea,
            Type::Bool
        ]
    );
    let mut rows = vec![vec![]; 4];
    assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(3));
    assert_eq!(
        rows[0],
        [
            Integer(-32768),
            Integer(2147483647),
            Integer(i64::MIN),
            Text("π".into()),
            Bytea(vec![0, 128, 255]),
            Bool(true)
        ]
    );
    assert_eq!(
        rows[1],
        [
            Null,
            Null,
            Null,
            Text("".into()),
            Bytea(vec![]),
            Bool(false)
        ]
    );
    assert_eq!(rows[2], vec![Null; 6]);
    assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(0));
    assert_eq!(set.tag, "SELECT 3");
}
