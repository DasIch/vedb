use super::*;

#[test]
fn unlogged_creation_rejects_temporary_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("set search_path=pg_temp,public").unwrap();
    for sql in [
        "create unlogged table stage(k int)",
        "create unlogged table pg_temp.x(k int)",
    ] {
        assert_eq!(db.execute(sql).err().unwrap().code, "42P16");
    }
    assert_eq!(
        db.execute("select * from public.stage").err().unwrap().code,
        "42P01"
    );
    db.execute("create unlogged table public.stage(k int)")
        .unwrap();
}

#[test]
fn unlogged_copy_cannot_resume_from_an_offset_without_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create unlogged table stage(k int)").unwrap();
    db.execute("insert into stage values(1)").unwrap();
    db.execute("insert into stage values(2)").unwrap();
    db.execute("create table sink(k int)").unwrap();
    let mut resume = Query::from("insert into sink select * from stage");
    resume.context.update_count = Some(1);
    assert_eq!(db.execute(resume).err().unwrap().code, "40001");
    assert!(
        db.execute("select * from sink")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
}

#[test]
fn unlogged_describe_commit_does_not_validate_or_publish_stale_edits() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create unlogged table stage(k int)").unwrap();
    db.execute("insert into stage values(1)").unwrap();
    drop(db);
    for extra in [false, true] {
        // A restored row starts at revision one. Exercise both an immediate
        // conflict and one following publication of an unrelated row.
        let mut db = Database::open(dir.path()).unwrap();
        let mut peer = Session::default();
        if extra {
            db.execute("insert into stage values(2)").unwrap();
        }
        db.execute("begin").unwrap();
        db.execute("update stage set k=3 where k=1").unwrap();
        db.execute_in(&mut peer, "update stage set k=1 where k=1")
            .unwrap();
        let (describe, _, _) = Query::prepare("commit", None).unwrap();
        db.execute(describe).unwrap();
        assert_eq!(db.default_session.status(), b'T');
        assert_eq!(db.execute("commit").err().unwrap().code, "40001");
        db.execute("rollback").unwrap();
        assert_eq!(
            db.execute("select k from stage where k=1")
                .unwrap()
                .collect_rows(),
            [1]
        );
    }
}

#[test]
fn unlogged_transaction_boundaries_clear_commit_position_only_on_execution() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create unlogged table stage(k int)").unwrap();
    db.execute("create table sink(k int)").unwrap();
    db.execute("insert into stage values(1)").unwrap();
    db.node.lock().unwrap().archive_source = Some(crate::core::ArchiveSource {
        cluster: 7,
        history: 9,
    });
    let position = |db: &mut Database| db.execute("show vedb_last_commit").unwrap().text.unwrap();
    for sql in ["begin", "commit", "rollback"] {
        db.execute("insert into sink select * from stage").unwrap();
        let before = position(&mut db);
        assert!(before.starts_with("cluster=7 history=9 position="));
        let (describe, _, _) = Query::prepare(sql, None).unwrap();
        db.execute(describe).unwrap();
        assert_eq!(position(&mut db), before);
        db.execute(sql).unwrap();
        assert_eq!(position(&mut db), "none");
        if sql == "begin" {
            db.execute("rollback").unwrap();
        }
    }
}
