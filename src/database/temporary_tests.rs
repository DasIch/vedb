use super::*;

#[test]
fn temporary_embedded_copy_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    for sql in [
        "create table published(k int primary key)",
        "create temp table staging(k int)",
        "insert into staging values(1)",
        "insert into staging values(3)",
    ] {
        db.execute_in(&mut session, sql).unwrap();
    }
    let copy = "insert into published select * from staging";
    assert_eq!(db.execute_in(&mut session, copy).unwrap().tag, "INSERT 0 2");
    assert_eq!(session.status(), b'I');
    assert_eq!(
        db.execute_in(&mut session, copy).err().unwrap().code,
        "23505"
    );
    assert_eq!(session.status(), b'I');
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    let scan = "select k from staging";
    assert_eq!(
        db.execute_in(&mut session, scan).err().unwrap().code,
        "08003"
    );
    assert_eq!(
        db.execute_in(&mut session, scan).err().unwrap().code,
        "42P01"
    );
    assert_eq!(
        db.execute("select k from published order by k")
            .unwrap()
            .collect_rows(),
        [1, 3]
    );
}

#[test]
fn temporary_memory_tracks_savepoint_images_and_releases_after_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    let pool = Arc::new(tokio::sync::Semaphore::new(3 << 20));
    session.set_temp_pool(pool.clone());
    for sql in [
        "create temp table t(k int)",
        "create temp table u(k int)",
        "begin",
        "savepoint a",
        "insert into t values(3)",
        "savepoint b",
    ] {
        db.execute_in(&mut session, sql).unwrap();
    }
    assert_eq!(pool.available_permits(), 0);
    assert_eq!(
        db.execute_in(&mut session, "insert into u values(4)")
            .err()
            .unwrap()
            .code,
        "53300"
    );
    db.execute_in(&mut session, "rollback to a").unwrap();
    assert_eq!(pool.available_permits(), 1 << 20);
    db.execute_in(&mut session, "insert into u values(4)")
        .unwrap();
    db.execute_in(&mut session, "commit").unwrap();
    assert_eq!(
        db.execute_in(&mut session, "select k from u")
            .unwrap()
            .collect_rows(),
        [4]
    );
    drop(session);
    assert_eq!(pool.available_permits(), 3 << 20);
}

#[test]
fn temporary_expiry_keeps_configured_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(1 << 20));
    let mut session = Session::default();
    session.set_temp_pool(pool.clone());
    let create = "create temp table t(k int)";
    db.execute_in(&mut session, create).unwrap();
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    assert_eq!(
        db.execute_in(&mut session, create).err().unwrap().code,
        "08003"
    );
    let held = pool.try_acquire_many(1 << 20).unwrap();
    assert_eq!(
        db.execute_in(&mut session, create).err().unwrap().code,
        "53300"
    );
    drop(held);
    db.execute_in(&mut session, create).unwrap();
    assert_eq!(pool.available_permits(), 0);
}

#[test]
fn temporary_embedded_budgets_are_independent() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut first = Database::open(a.path()).unwrap();
    let mut second = Database::open(b.path()).unwrap();
    let pool = first.node.lock().unwrap().temp_pool.clone();
    let held = pool
        .try_acquire_many(pool.available_permits() as u32)
        .unwrap();
    let create = "create temp table t(k int)";
    assert_eq!(first.execute(create).err().unwrap().code, "53300");
    second.execute(create).unwrap();
    drop(held);
    first.execute(create).unwrap();
}

#[test]
fn temporary_constraints_paths_and_end_actions() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for sql in [
        "create table t(v int)",
        "insert into t values(99)",
        "begin",
        "create temporary table t(v int primary key) on commit preserve rows",
        "create temp table u(v int unique) on commit delete rows",
        "create temp table gone(v int) on commit drop",
        "insert into t values(1)",
        "insert into t values(2)",
        "insert into u values(null)",
        "insert into u values(null)",
        "insert into u values(8)",
        "update u set v=null where v=8",
        "set search_path=public,pg_temp",
    ] {
        db.execute(sql).unwrap();
    }
    assert_eq!(db.execute("select v from t").unwrap().collect_rows(), [99]);
    assert_eq!(
        db.execute("select v from pg_temp.t order by v")
            .unwrap()
            .collect_rows(),
        [1, 2]
    );
    assert_eq!(
        db.execute("select v from u where v=8")
            .unwrap()
            .collect_rows(),
        Vec::<i32>::new()
    );
    db.execute("set search_path=pg_temp,public").unwrap();
    assert_eq!(
        db.execute("select v from t order by v")
            .unwrap()
            .collect_rows(),
        [1, 2]
    );
    db.execute("commit").unwrap();
    assert!(
        db.execute("select v from u")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    assert_eq!(
        db.execute("select v from gone").err().unwrap().code,
        "42P01"
    );
    for (sql, code) in [
        ("insert into t values(null)", "23502"),
        ("update t set v=v+1", "23505"),
        ("insert into t select * from t", "0A000"),
        ("insert into public.t select * from public.t", "0A000"),
        (
            "create temp table seq(v int generated always as identity)",
            "0A000",
        ),
        (
            "create temp table c(v text collate vedb_ascii unique)",
            "0A000",
        ),
    ] {
        assert_eq!(db.execute(sql).err().unwrap().code, code, "{sql}");
    }
    assert_eq!(
        db.execute("update t set v=4 where v=2").unwrap().tag,
        "UPDATE 1"
    );
    assert_eq!(
        db.execute("select v from t order by v")
            .unwrap()
            .collect_rows(),
        [1, 4]
    );
    assert_eq!(
        db.execute("delete from t where v=1").unwrap().tag,
        "DELETE 1"
    );
    assert_eq!(db.execute("select v from t").unwrap().collect_rows(), [4]);
    db.execute("begin").unwrap();
    db.execute("savepoint s").unwrap();
    let scan = db.execute("select v from t").unwrap();
    db.execute("drop table t").unwrap();
    db.execute("create temp table t(v int)").unwrap();
    let replaced = db.execute("select v from t").unwrap();
    assert!(!scan.same_relation(&replaced));
    db.execute("rollback to s").unwrap();
    assert!(scan.same_relation(&db.execute("select v from t").unwrap()));
    db.execute("commit").unwrap();
}

#[test]
fn temporary_table_count_and_epoch_fence() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    session.admission = Some((1, 1));
    for i in 0..16 {
        db.execute_in(&mut session, &format!("create temp table t{i}(v int)"))
            .unwrap();
    }
    assert_eq!(
        db.execute_in(&mut session, "create temp table extra(v int)")
            .err()
            .unwrap()
            .code,
        "54000"
    );
    db.execute_in(&mut session, "drop table t0").unwrap();
    db.execute_in(&mut session, "create temp table extra(v int)")
        .unwrap();
    session.admission = Some((1, 2));
    let sql = "select v from extra";
    assert_eq!(
        db.execute_in(&mut session, sql).err().unwrap().code,
        "08003"
    );
    assert_eq!(
        db.execute_in(&mut session, sql).err().unwrap().code,
        "42P01"
    );
}

#[test]
fn temporary_copy_probe_empty_source_and_explicit_abort() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table dest(v int primary key)").unwrap();
    db.execute("create temp table src(v int)").unwrap();
    let copy = "insert into dest select * from src";
    assert_eq!(db.execute(copy).unwrap().tag, "INSERT 0 0");
    db.execute("insert into src values(5)").unwrap();
    let (describe, _, _) = Query::prepare(copy, None).unwrap();
    assert!(db.execute(describe).unwrap().tag.is_empty());
    let Some(crate::sql::Action::Copy {
        target,
        source,
        probe,
    }) = Query::from(copy).lock_action(false)
    else {
        panic!("missing copy probe")
    };
    assert_eq!(target, "dest");
    assert_eq!(source, "src");
    assert!(db.default_session.private_relation(&source));
    assert!(!db.default_session.private_relation("public.src"));
    assert_eq!(
        db.dispatch(probe).unwrap().row_mode(),
        crate::sql::Mode::RowExclusive
    );
    assert!(
        db.execute("select v from dest")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    db.execute("begin").unwrap();
    assert_eq!(db.execute(copy).unwrap().tag, "INSERT 0 1");
    db.execute("rollback").unwrap();
    assert!(
        db.execute("select v from dest")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
}

#[test]
fn temporary_shadow_prevents_accidental_permanent_grants_and_joins() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for sql in [
        "create table t(v int)",
        "create table peer(v int)",
        "create temp table t(v int) on commit delete rows",
        "begin",
        "set search_path=missing,pg_temp,public",
        "insert into t values(3)",
    ] {
        db.execute(sql).unwrap();
    }
    assert_eq!(db.execute("select v from t").unwrap().collect_rows(), [3]);
    db.execute("commit").unwrap();
    assert!(
        db.execute("select v from t")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    assert!(
        db.execute("select v from public.t")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    for sql in [
        "grant select on t to public",
        "select t.v from peer join t on t.v=peer.v",
    ] {
        assert_eq!(db.execute(sql).err().unwrap().code, "0A000", "{sql}");
    }
}

#[test]
fn temporary_creation_follows_first_existing_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut peer = Session::default();
    db.execute("create table dest(v int)").unwrap();
    db.execute("set search_path=pg_temp").unwrap();
    assert!(
        db.default_session
            .private_statement(&Query::from("create table t(v int)"))
    );
    assert!(
        !db.default_session
            .private_statement(&Query::from("create table public.t(v int)"))
    );
    db.execute("set search_path=missing,pg_temp,public")
        .unwrap();
    assert!(
        matches!(Query::from("create table public.t(v int)").lock_action(false),Some(crate::sql::Action::Reserve(None, name)) if name=="t")
    );
    assert!(
        db.default_session
            .private_statement(&Query::from("create table t(v int)"))
    );
    assert!(
        Query::from("create table pg_temp.u(v int)")
            .lock_action(false)
            .is_none()
    );
    for sql in [
        "create table seq(v int generated always as identity)",
        "create table collated(v text collate vedb_ascii unique)",
    ] {
        assert_eq!(db.execute(sql).err().unwrap().code, "0A000");
    }
    db.execute("create table t(v int)").unwrap();
    db.execute("insert into t values(7)").unwrap();
    assert_eq!(
        db.execute("select v from pg_temp.t")
            .unwrap()
            .collect_rows(),
        [7]
    );
    let copy = "insert into dest select * from t";
    assert_eq!(db.execute_in(&mut peer, copy).err().unwrap().code, "42P01");
    assert_eq!(
        db.execute_in(&mut peer, "select v from public.t")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    db.execute("create temp table gone(v int) on commit drop")
        .unwrap();
    assert_eq!(
        db.execute("insert into dest select * from gone")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    db.execute("create table public.t(v int)").unwrap();
    db.execute("set search_path=public,pg_temp").unwrap();
    assert_eq!(db.execute(copy).err().unwrap().code, "0A000");
    db.execute("create table pg_temp.u(v int)").unwrap();
    assert_eq!(
        db.execute_in(&mut peer, "select v from public.u")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    db.execute("create schema app").unwrap();
    db.execute("set search_path=app,pg_temp,public").unwrap();
    db.execute("create table visible(v int)").unwrap();
    assert!(
        db.execute_in(&mut peer, "select v from app.visible")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
}

#[test]
fn portal_result_owns_temporary_image_credit() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(2 << 20));
    let mut session = Session::default();
    session.set_temp_pool(pool.clone());
    db.execute_in(&mut session, "create temp table t(k int)")
        .unwrap();
    let portal = db
        .dispatch_in(&mut session, "select k from t")
        .unwrap()
        .result;
    assert_eq!(pool.available_permits(), 0);
    drop(portal);
    assert_eq!(pool.available_permits(), 1 << 20);
}

#[test]
fn discovery_catalog_tracks_temporary_generations() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    let mut query = |sql: &str| db.execute_in(&mut session, sql).unwrap().collect_rows();
    query("create table staging(v int)");
    let public = query("select to_regclass('staging')::oid");
    let mut previous = public.clone();
    for _ in 0..2 {
        query("create temp table staging(v int)");
        assert_eq!(
            query(
                "select ordinal_position from information_schema.columns where table_schema='pg_temp_1' and table_name='staging'"
            ),
            [1]
        );
        assert_eq!(
            query(
                "select case when table_type='LOCAL TEMPORARY' then 1 else 0 end from information_schema.tables where table_name='staging' and table_schema='pg_temp_1'"
            ),
            [1]
        );
        let temporary = query("select to_regclass('staging')::oid");
        assert_eq!(temporary.len(), 1);
        assert!(temporary[0] > 0);
        assert_ne!(temporary, previous);
        assert_eq!(
            query("select to_regclass('pg_temp.staging')::oid"),
            temporary
        );
        assert_eq!(
            query("select oid from pg_class where relpersistence='t'"),
            temporary
        );
        assert_eq!(query("select to_regclass('public.staging')::oid"), public);
        previous = temporary;
        query("drop table staging");
        assert_eq!(query("select to_regclass('staging')::oid"), public);
    }
}

#[test]
fn discovery_catalog_reports_identity_modes_and_unlogged_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create unlogged table stage(k int primary key)")
        .unwrap();
    assert_eq!(
        db.execute("select relnatts from pg_class where relname='stage' and relpersistence='u'")
            .unwrap()
            .collect_rows(),
        [1]
    );
    for (name, mode, flag) in [
        ("automatic", "always", "a"),
        ("optional", "by default", "d"),
    ] {
        db.execute(&format!(
            "create table {name}(k int generated {mode} as identity)"
        ))
        .unwrap();
        let attributes = format!(
            "select attnum from pg_attribute where attrelid='{name}'::regclass and attidentity='{flag}' and attnotnull"
        );
        assert_eq!(db.execute(&attributes).unwrap().collect_rows(), [1]);
        let columns = format!(
            "select ordinal_position from information_schema.columns where table_name='{name}' and is_nullable='NO' and is_identity='YES' and identity_generation='{}'",
            mode.to_uppercase()
        );
        assert_eq!(db.execute(&columns).unwrap().collect_rows(), [1]);
    }
}

#[test]
fn discovery_catalog_can_precede_temporary_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create temp table pg_class(k int)").unwrap();
    db.execute("set search_path=pg_catalog,pg_temp,public")
        .unwrap();
    assert_eq!(
        db.execute("select to_regclass('pg_class')::oid")
            .unwrap()
            .collect_rows(),
        [1259]
    );
    assert_eq!(
        db.execute(
            "select oid from pg_catalog.pg_class where oid=1259 and pg_table_is_visible(oid)"
        )
        .unwrap()
        .collect_rows(),
        [1259]
    );
}

#[test]
fn discovery_generated_index_respects_explicit_temp_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    let mut query = |sql: &str| db.execute_in(&mut session, sql).unwrap().collect_rows();
    query("create table staging(v int primary key)");
    let lookup = "select to_regclass('staging_pkey')::oid";
    let public = query(lookup);
    query("create temp table staging(v int primary key)");
    let temporary = query(lookup);
    assert_ne!(temporary, public);
    assert_eq!(
        temporary,
        query("select to_regclass('pg_temp.staging_pkey')::oid")
    );
    query("set search_path=public,pg_temp");
    assert_eq!(query(lookup), public);
    query("set search_path=pg_temp,public");
    assert_eq!(query(lookup), temporary);
}
