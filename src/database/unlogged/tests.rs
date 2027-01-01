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
    db.execute("insert into sink values(3)").unwrap();
    drop(db);
    let marker = dir.path().join("unlogged.clean");
    assert!(marker.exists());
    let mut db = Database::open(dir.path()).unwrap();
    assert!(!marker.exists());
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [1, 2]);
    assert_eq!(
        db.execute("select * from sink").unwrap().collect_rows(),
        [1, 2]
    );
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
    db.execute("commit").unwrap();
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [2, 1]);
    db.execute("begin").unwrap();
    db.execute("update stage set k=4 where k=1").unwrap();
    db.execute_in(&mut peer, "delete from stage where k=1")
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
    let described = db.dispatch(describe.with_lock_grant()).unwrap();
    assert!(described.unique_keys().is_empty());
    let write = Query::from(insert).with_lock_grant();
    let keys = db.dispatch(write.clone()).unwrap();
    assert_eq!(keys.unique_keys().len(), 1);
    assert!(db.execute(SCAN).unwrap().collect_rows().is_empty());
    db.execute(write.with_unique_grants(keys)).unwrap();
    db.execute("begin isolation level repeatable read").unwrap();
    let scan = Query::from(SCAN).with_lock_grant();
    assert_eq!(db.execute(scan.clone()).unwrap().collect_rows(), [1]);
    db.execute_in(&mut Session::default(), "update stage set k=2")
        .unwrap();
    assert_eq!(db.execute(scan).unwrap().collect_rows(), [1]);
    db.execute(insert).unwrap();
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [1, 1]);
    db.execute("commit").unwrap();
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [2, 1]);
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

#[test]
fn unlogged_rechecks_only_matching_identities_after_compaction() {
    for (sql, tag, expected) in [
        ("delete from stage", "DELETE 1", vec![3]),
        ("update stage set k=k+10", "UPDATE 1", vec![12, 3]),
        ("delete from stage where k=1", "DELETE 0", vec![2, 3]),
        ("update stage set k=4 where k=2", "UPDATE 0", vec![2, 3]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(dir.path()).unwrap();
        db.execute("create unlogged table stage(k int)").unwrap();
        db.execute("insert into stage values(0)").unwrap();
        db.execute("insert into stage values(1)").unwrap();
        let query = Query::from(sql);
        let Some(crate::sql::Action::Update(_, probe)) = query.lock_action(false) else {
            panic!()
        };
        let mut waiter = Session::default();
        let selection = db.dispatch_in(&mut waiter, probe).unwrap();
        for change in [
            "begin",
            "delete from stage where k=0",
            "update stage set k=2",
            "insert into stage values(3)",
            "commit",
        ] {
            db.execute(change).unwrap();
        }
        let result = db
            .execute_in(&mut waiter, query.update_batch(selection))
            .unwrap();
        assert_eq!(result.tag, tag);
        assert_eq!(db.execute(SCAN).unwrap().collect_rows(), expected);
    }
}

#[test]
fn unlogged_repeatable_read_merges_disjoint_changes_and_rechecks_constraints() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut peer = Session::default();
    for q in [
        "create unlogged table stage(k int primary key)",
        "insert into stage values(1)",
        "insert into stage values(2)",
        "insert into stage values(3)",
        "begin isolation level repeatable read",
    ] {
        db.execute(q).unwrap();
    }
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [1, 2, 3]);
    db.execute_in(&mut peer, "update stage set k=9 where k=1")
        .unwrap();
    db.execute_in(&mut peer, "insert into stage values(4)")
        .unwrap();
    db.execute("savepoint s").unwrap();
    for (query, state) in [
        ("insert into stage values(4)", "23505"),
        ("delete from stage where k=1", "40001"),
        ("update stage set k=7 where k=1", "40001"),
        ("update stage set k=2 where k=1", "40001"),
        ("update stage set k=3 where k=2", "23505"),
    ] {
        assert_eq!(db.execute(query).err().unwrap().code, state);
        db.execute("rollback to s").unwrap();
    }
    db.execute("delete from stage where k=2").unwrap();
    db.execute("update stage set k=1 where k=3").unwrap();
    db.execute("insert into stage values(5)").unwrap();
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [1, 1, 5]);
    assert_eq!(
        db.execute_in(&mut peer, SCAN).unwrap().collect_rows(),
        [9, 2, 3, 4]
    );
    db.execute("commit").unwrap();
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [9, 1, 4, 5]);
}

#[test]
fn unlogged_clean_restart_preserves_timestamp_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for q in [
        "create unlogged table stage(k int)",
        "insert into stage values(42)",
        "create unlogged table times(lo timestamptz, hi timestamptz, ts timestamp)",
        "insert into times values('0001-01-01 00:00:00+01', '9999-12-31 23:30-01', '2020-03-01 23:00:00.123456')",
    ] {
        db.execute(q).unwrap();
    }
    let scan = |db: &mut Database| {
        let mut rows = [vec![]];
        assert_eq!(
            db.execute("select * from times")
                .unwrap()
                .pull_rows(&mut rows)
                .unwrap(),
            Some(1)
        );
        rows
    };
    let expected = scan(&mut db);
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    assert_eq!(scan(&mut db), expected);
    assert_eq!(db.execute(SCAN).unwrap().collect_rows(), [42]);
}

#[test]
fn unlogged_copy_pins_probe_through_every_batch() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create unlogged table stage(k int)").unwrap();
    db.execute("insert into stage values(1)").unwrap();
    db.execute("insert into stage values(2)").unwrap();
    db.execute("create table sink(k int)").unwrap();
    let copy = Query::from("insert into sink select * from stage");
    let Some(crate::sql::Action::Copy { probe, .. }) = copy.lock_action(false) else {
        panic!()
    };
    let mut waiter = Session::default();
    db.execute("create unlogged table other(k int)").unwrap();
    let selection = db.dispatch_in(&mut waiter, probe.clone()).unwrap();
    let redirected = Query::from("insert into sink select * from other").update_batch(selection);
    assert_eq!(
        db.execute_in(&mut waiter, redirected).err().unwrap().code,
        "40001"
    );
    let selection = db.dispatch_in(&mut waiter, probe).unwrap();
    let batch = copy.clone().update_batch(selection);
    assert_eq!(db.execute(batch.clone()).err().unwrap().code, "40001");
    db.execute("update stage set k=k+10").unwrap();
    let first = db.dispatch_in(&mut waiter, batch).unwrap();
    assert!(first.continuation.copy_more);
    db.execute("delete from stage").unwrap();
    db.execute("insert into stage values(3)").unwrap();
    let last = db
        .dispatch_in(&mut waiter, copy.clone().update_batch(first))
        .unwrap();
    assert_eq!(last.tag, "INSERT 0 2");
    assert!(!last.continuation.copy_more);
    db.execute_in(&mut waiter, "commit").unwrap();
    assert_eq!(
        db.execute("select * from sink").unwrap().collect_rows(),
        [1, 2]
    );
    assert_eq!(db.execute_in(&mut waiter, copy).unwrap().tag, "INSERT 0 1");
    assert_eq!(
        db.execute("select * from sink").unwrap().collect_rows(),
        [1, 2, 3]
    );
}

#[test]
fn unlogged_snapshot_reserves_one_mib_per_table_without_wrapping() {
    assert_eq!(snapshot_reservation(0), 0);
    assert_eq!(snapshot_reservation(3), 3 * 1024 * 1024);
    assert_eq!(snapshot_reservation(u64::MAX), u64::MAX);
}

#[test]
fn unlogged_marker_open_failure_must_prevent_admission() {
    let dir = tempfile::tempdir().unwrap();
    // A symlink loop fails even for privileged test users. Only a missing
    // image can safely be treated as an empty restart.
    let marker = dir.path().join(FILE);
    std::os::unix::fs::symlink(FILE, &marker).unwrap();
    let err = Database::open(dir.path())
        .err()
        .expect("unreadable clean marker");
    assert_eq!(
        err.raw_os_error(),
        std::fs::File::open(marker).unwrap_err().raw_os_error()
    );
}
