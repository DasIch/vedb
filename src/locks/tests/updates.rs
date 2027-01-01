use super::*;

#[tokio::test]
async fn batched_update_returns_one_tag_and_one_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table t(v int)").unwrap();
    for i in 0..193 {
        db.execute(&format!("insert into t values({i})")).unwrap();
    }
    db.execute("insert into t values(-1)").unwrap();
    let db = Arc::new(Server::Local(Arc::new(tokio::sync::Mutex::new(db))));
    let listen = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listen.local_addr().unwrap();
    let task = tokio::spawn(listener::listen(
        listen,
        db,
        false,
        Arc::new(Semaphore::new(1 << 20)),
        None,
    ));
    for extended in [false, true] {
        let mut writer = Client::connect(addr, extended).await;
        let mut observer = Client::connect(addr, false).await;
        // A false conflict on an adjacent slot must fail this test before
        // the writer can roll back and release its row grants.
        assert_eq!(observer.query("set lock_timeout='1s'").await, "SET");
        assert_eq!(writer.query("begin").await, "BEGIN");
        assert_eq!(
            writer.query("update t set v=42 where v>=0").await,
            "UPDATE 193"
        );
        assert_eq!(observer.query("select v from t where v=0").await, "0");
        // A disjoint home on the same page can still commit.
        assert_eq!(
            observer.query("update t set v=v-1 where v<0").await,
            "UPDATE 1"
        );
        assert_eq!(writer.query("rollback").await, "ROLLBACK");
        assert_eq!(
            writer.query("update t set v=0 where v>=0").await,
            "UPDATE 193"
        );
        assert_eq!(
            observer.query("select v from t where v>0").await,
            "SELECT 0"
        );
    }
    task.abort();
}

#[tokio::test]
async fn batched_update_interruptions_preserve_one_outcome() {
    use crate::cancel;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut local = Database::open(dir.path()).unwrap();
    local.execute("create table t(v int)").unwrap();
    for i in 0..66 {
        local
            .execute(&format!("insert into t values({i})"))
            .unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(tokio::sync::Mutex::new(local))));
    let (backend, key) = cancel::Backend::register().unwrap();
    let mut locks = Locks::new(Manager::default(), backend.pid());
    let mut state = Session::default();
    let sql = "update t set v=100";
    for (statement, cancel_at, code, pages) in [
        (sql, Some(1), "57014", 1),
        (sql, Some(2), "57014", 2),
        // The first page holds 64 rows. Row 65 triggers the split and
        // row 66 fails only when the second page is produced.
        ("update t set v=100/(65-v)", None, "22012", 1),
    ] {
        let seen = Arc::new(AtomicUsize::new(0));
        let counter = seen.clone();
        locks.after_update_page = Some(Box::new(move |more| {
            let page = counter.fetch_add(1, Ordering::SeqCst) + 1;
            assert_eq!(more, page == 1);
            if cancel_at == Some(page) {
                cancel::request(key);
            }
        }));
        let error = locks
            .execute(
                &mut tokio::io::empty(),
                &db,
                &mut state,
                statement.into(),
                backend.begin(),
                false,
            )
            .await
            .err()
            .unwrap();
        backend.finish();
        assert_eq!(error.code, code);
        assert_eq!(seen.load(Ordering::SeqCst), pages);
        assert_eq!(state.status(), b'I');
        assert!(!locks.manager.graph.lock().unwrap().release(locks.owner));
        for session in [&mut state, &mut Session::default()] {
            let mut rows = db
                .execute_in(session, "select v from t order by v")
                .await
                .unwrap();
            let mut values = [0; 66];
            assert_eq!(rows.pull(&mut values).unwrap(), values.len());
            assert!(values.into_iter().eq(0..66));
        }
    }

    // Drop the receiving socket. No bytes are emitted for UPDATE until
    // COMMIT has applied, so the first failed write loses CommandComplete.
    locks.after_update_page = None;
    let (mut client, peer) = tokio::io::duplex(1);
    drop(peer);
    let error = crate::query(
        &mut client,
        sql,
        db.clone(),
        &mut state,
        backend.begin(),
        &mut locks,
        &Arc::new(Semaphore::new(0)),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    assert_eq!(state.status(), b'I');
    assert!(!locks.manager.graph.lock().unwrap().release(locks.owner));
    drop(db);
    let mut reopened = Database::open(dir.path()).unwrap();
    let mut rows = reopened.execute("select v from t order by v").unwrap();
    let mut values = [0; 66];
    assert_eq!(rows.pull(&mut values).unwrap(), 66);
    assert_eq!(values, [100; 66]);
}

#[tokio::test]
async fn unique_key_waits_follow_transaction_outcome() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path()).unwrap();
        let db = Arc::new(Server::Local(Arc::new(tokio::sync::Mutex::new(db))));
        let listen = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listen.local_addr().unwrap();
        let task = tokio::spawn(listener::listen(
            listen,
            db,
            false,
            Arc::new(Semaphore::new(2 << 20)),
            None,
        ));
        let mut a = Client::connect(addr, false).await;
        let mut b = Client::connect(addr, true).await;
        let mut observer = Client::connect(addr, false).await;
        assert_eq!(
            a.query("create table t(k int unique)").await,
            "CREATE TABLE"
        );
        for (key, end, expected) in [(1, "rollback", "INSERT 0 1"), (2, "commit", "23505")] {
            assert_eq!(a.query("begin").await, "BEGIN");
            let insert = format!("insert into t values({key})");
            assert_eq!(a.query(&insert).await, "INSERT 0 1");
            b.start(&insert).await;
            observer.wait_for(b.pid, &a.pid.to_string()).await;
            assert_eq!(
                observer.query("insert into t values(null)").await,
                "INSERT 0 1"
            );
            assert_eq!(a.query(end).await, end.to_ascii_uppercase());
            assert_eq!(b.finish().await, expected);
        }
        assert_eq!(a.query("begin").await, "BEGIN");
        assert_eq!(a.query("update t set k=3 where k=1").await, "UPDATE 1");
        b.start("insert into t values(1)").await;
        observer.wait_for(b.pid, &a.pid.to_string()).await;
        assert_eq!(a.query("commit").await, "COMMIT");
        assert_eq!(b.finish().await, "INSERT 0 1");
        assert_eq!(b.query("insert into t values(3)").await, "23505");
        let insert = "insert into t values(4)";
        assert_eq!(b.query("begin").await, "BEGIN");
        assert_eq!(b.query(insert).await, "INSERT 0 1");
        a.start(insert).await;
        observer.wait_for(a.pid, &b.pid.to_string()).await;
        assert_eq!(b.query(insert).await, "23505");
        assert_eq!(a.finish().await, "INSERT 0 1");
        assert_eq!(b.query("select 1").await, "25P02");
        assert_eq!(b.query("commit").await, "ROLLBACK");
        assert_eq!(b.query("begin").await, "BEGIN");
        let insert = "insert into t values(5)";
        assert_eq!(b.query(insert).await, "INSERT 0 1");
        a.start(insert).await;
        observer.wait_for(a.pid, &b.pid.to_string()).await;
        drop(b);
        assert_eq!(a.finish().await, "INSERT 0 1");
        for cache in [1,4] {
            let name=format!("ids{cache}");
            let ddl=format!("create table {name}(id int generated by default as identity (cache {cache}) primary key)");
            assert_eq!(a.query(&ddl).await,"CREATE TABLE");
            assert_eq!(a.query(&format!("insert into {name} values(1)")).await,"INSERT 0 1");
            let insert=format!("insert into {name} default values");
            let curr=format!("select currval('{name}_id_seq')");
            assert_eq!(a.query("begin").await,"BEGIN");
            assert_eq!(a.query(&insert).await,"23505");
            assert_eq!(a.query("rollback").await,"ROLLBACK");
            assert_eq!(a.query(&curr).await,"1");
            assert_eq!(a.query(&insert).await,"INSERT 0 1");
            assert_eq!(a.query(&curr).await,"2");
        }
        task.abort();
    })
    .await
    .unwrap();
}
