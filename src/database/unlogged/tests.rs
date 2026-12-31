use super::*;

const SCAN: &str = "select k from stage";

#[test]
fn unlogged_clean_restart_and_backup_restore() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for q in [
        "create unlogged table stage(k int primary key)",
        "insert into stage values(1)",
        "insert into stage values(2)",
        "create table sink(k int)",
        "insert into sink select * from stage",
    ] {
        db.execute(q).unwrap();
    }
    {
        let node = db.node.lock().unwrap();
        let core = &node.core;
        let base = core.checkpoint(core.checkpoint_size()).unwrap();
        let restored = Core::restore(core.applied, &base).unwrap();
        assert!(restored.unlogged_active);
        let mut session = Session::default();
        session.attach_embedded_pool(&node.temp_pool);
        let rows = |q: &str| {
            restored
                .decide(&session, q, core.applied + 1)
                .reply
                .unwrap()
                .collect_rows()
        };
        assert!(rows(SCAN).is_empty());
        assert_eq!(rows("select * from sink"), [1, 2]);
    }
    db.execute("begin").unwrap();
    db.execute("delete from stage").unwrap();
    drop(db);
    let marker = dir.path().join("unlogged.clean");
    assert!(marker.exists());
    let mut db = Database::open(dir.path()).unwrap();
    assert!(!marker.exists());
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [1, 2]);
    assert_eq!(
        db.execute("insert into stage values(2)")
            .err()
            .unwrap()
            .code,
        "23505"
    );
    drop(db);
    let mut bytes = std::fs::read(&marker).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&marker, bytes).unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    assert!(db.execute(SCAN).unwrap().collect_rows().is_empty());
    assert_eq!(
        db.execute("select * from sink").unwrap().collect_rows(),
        [1, 2]
    );
}

#[test]
fn unlogged_writer_conflict_and_savepoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut peer = Session::default();
    for q in [
        "create unlogged table stage(k int)",
        "begin",
        "insert into stage values(1)",
        "savepoint s",
        "delete from stage",
        "rollback to s",
    ] {
        db.execute(q).unwrap();
    }
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [1]);
    assert!(
        db.execute_in(&mut peer, SCAN)
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    db.execute_in(&mut peer, "insert into stage values(2)")
        .unwrap();
    assert_eq!(db.execute("commit").err().unwrap().code, "40001");
    db.execute("rollback").unwrap();
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [2]);
    assert_eq!(db.node.lock().unwrap().core.local_table_count(), 1);
    db.execute("drop table stage").unwrap();
    assert_eq!(db.node.lock().unwrap().core.local_table_count(), 0);
    db.execute("create unlogged table stage(k int)").unwrap();
    assert!(db.execute(SCAN).unwrap().collect_rows().is_empty());
}

#[test]
fn unlogged_requires_same_member_position_and_next_term() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create unlogged table stage(k int)").unwrap();
    db.execute("insert into stage values(17)").unwrap();
    let node = db.node.lock().unwrap();
    let core = &node.core;
    let mut image = vec![];
    core.write_unlogged(&mut image, 2, 7).unwrap();
    let load = |member: u64| core.read_unlogged(image.as_slice(), member, &node.temp_pool);
    let mut unknown_version = image.clone();
    unknown_version[3] = b'2';
    let (body, checksum) = unknown_version.split_at_mut(image.len() - 4);
    checksum.copy_from_slice(&crc32fast::hash(body).to_le_bytes());
    assert!(
        core.read_unlogged(unknown_version.as_slice(), 2, &node.temp_pool)
            .is_err()
    );
    assert!(load(1).is_err());
    assert!(load(0).is_err());
    load(2).unwrap();
    core.resume_unlogged(8);
    assert_eq!(core.local_table_count(), 1);
    core.resume_unlogged(8);
    assert_eq!(core.local_table_count(), 0);
    load(2).unwrap();
    core.resume_unlogged(9);
    assert_eq!(core.local_table_count(), 0);
    let mut newer = Core::restore(
        core.applied,
        &core.checkpoint(core.checkpoint_size()).unwrap(),
    )
    .unwrap();
    newer.apply_committed(core.applied + 1, &[]).unwrap();
    assert!(
        newer
            .read_unlogged(image.as_slice(), 2, &node.temp_pool)
            .is_err()
    );
}

#[test]
fn unlogged_restore_reserves_sql_headroom_for_the_whole_image() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for table in ["stage", "other"] {
        db.execute(&format!("create unlogged table {table}(k int)"))
            .unwrap();
        db.execute(&format!("insert into {table} values(17)"))
            .unwrap();
    }
    let node = db.node.lock().unwrap();
    let core = &node.core;
    let mut image = vec![];
    core.write_unlogged(&mut image, 2, 7).unwrap();
    let headroom = 256 * 1024;
    let exact = 2 * 1024 * 1024 + headroom;
    for bytes in [exact - 1, exact] {
        let pool = Arc::new(tokio::sync::Semaphore::new(bytes));
        let result = core.read_unlogged(image.as_slice(), 2, &pool);
        if bytes == exact {
            result.unwrap();
            assert_eq!(pool.available_permits(), headroom);
        } else {
            assert!(result.is_err());
            assert_eq!(pool.available_permits(), bytes);
        }
    }
}

#[test]
fn unlogged_only_executed_writes_require_the_table_key() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create unlogged table stage(k int)").unwrap();
    let insert = "insert into stage values(1)";
    let (describe, _, _) = Query::prepare(insert, None).unwrap();
    let described = db.execute(describe.with_lock_grant()).unwrap();
    assert!(described.unique_keys().is_empty());
    let write = Query::from(insert).with_lock_grant();
    let keys = db.execute(write.clone()).unwrap();
    assert_eq!(keys.unique_keys().len(), 1);
    assert!(db.execute(SCAN).unwrap().collect_rows().is_empty());
    db.execute(write.with_unique_grants(keys)).unwrap();
    db.execute("begin isolation level repeatable read").unwrap();
    let scan = Query::from(SCAN).with_lock_grant();
    assert_eq!(db.execute(scan.clone()).unwrap().collect_rows(), [1]);
    db.execute_in(&mut Session::default(), "update stage set k=2")
        .unwrap();
    assert_eq!(db.execute(scan).unwrap().collect_rows(), [1]);
    assert_eq!(db.execute(insert).err().unwrap().code, "40001");
    db.execute("rollback").unwrap();
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [2]);
}

#[test]
fn unlogged_creation_during_destination_wait_cannot_redirect_a_private_copy() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table sink(k int)").unwrap();
    db.execute("create temp table stage(k int)").unwrap();
    db.execute("insert into stage values(1)").unwrap();
    db.execute("set search_path=public,pg_temp").unwrap();
    let copy = Query::from("insert into sink select * from stage");
    assert!(db.default_session.private_relation("stage"));
    let admitted = copy.clone().with_private_source();
    let mut peer = Session::default();
    db.execute_in(&mut peer, "create unlogged table stage(k int)")
        .unwrap();
    db.execute_in(&mut peer, "insert into stage values(2)")
        .unwrap();
    assert!(!db.default_session.private_relation("stage"));
    db.execute(admitted).unwrap();
    assert_eq!(
        db.execute("select * from sink").unwrap().collect_rows(),
        [1]
    );
    db.execute(copy).unwrap();
    assert_eq!(
        db.execute("select * from sink").unwrap().collect_rows(),
        [1, 2]
    );
}
