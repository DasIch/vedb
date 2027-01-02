use super::*;

#[tokio::test]
async fn wire_waits() {
    for extended in [false, true] {
        tokio::time::timeout(Duration::from_secs(10), schedule(extended))
            .await
            .unwrap();
    }
}

async fn schedule(extended: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for table in ["a", "b"] {
        db.execute(&format!("create table {table}(v int)")).unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(tokio::sync::Mutex::new(db))));
    let listen = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listen.local_addr().unwrap();
    let task = tokio::spawn(listener::listen(
        listen,
        db,
        false,
        // The observer needs 320 KiB for grouping and 128 KiB for sorting
        // while the holder and waiter retain their own session credits.
        Arc::new(Semaphore::new(2 << 20)),
        None,
    ));
    let mut a = Client::connect(addr, extended).await;
    let mut b = Client::connect(addr, extended).await;
    let mut observer = Client::connect(addr, extended).await;
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    let timestamp = a.query("SELECT CURRENT_TIMESTAMP").await;
    assert!(timestamp.contains(':'), "{timestamp}");
    assert_eq!(a.query("SELECT CURRENT_TIMESTAMP").await, timestamp);
    assert_eq!(a.query("COMMIT").await, "COMMIT");
    if extended {
        assert_eq!(a.query("BEGIN").await, "BEGIN");
        let sql = "SELECT pid FROM pg_stat_activity";
        send(&mut a.conn, b'P', format!("\0{sql}\0\0\0").as_bytes())
            .await
            .unwrap();
        send(&mut a.conn, b'B', b"x\0\0\0\0\0\0\0\0").await.unwrap();
        send(&mut a.conn, b'S', &[]).await.unwrap();
        a.conn.flush().await.unwrap();
        for tag in b"12Z" {
            assert_eq!(a.conn.read_u8().await.unwrap(), *tag);
            payload(&mut a.conn, 1024).await.unwrap();
        }
        for _ in 0..2 {
            // Interleave a different query, then resume x without rebinding.
            assert_eq!(a.query("SELECT 42").await, "42");
            send(&mut a.conn, b'E', b"x\0\0\0\0\x01").await.unwrap();
            send(&mut a.conn, b'H', &[]).await.unwrap();
            a.conn.flush().await.unwrap();
            for tag in b"Ds" {
                assert_eq!(a.conn.read_u8().await.unwrap(), *tag);
                payload(&mut a.conn, 1024).await.unwrap();
            }
            assert_eq!(
                observer
                    .query(&format!(
                        "SELECT query FROM pg_stat_activity WHERE pid={} AND state='active'",
                        a.pid
                    ))
                    .await,
                sql
            );
            send(&mut a.conn, b'S', &[]).await.unwrap();
            a.conn.flush().await.unwrap();
            assert_eq!(a.conn.read_u8().await.unwrap(), b'Z');
            payload(&mut a.conn, 1024).await.unwrap();
        }
        assert_eq!(a.query("COMMIT").await, "COMMIT");
    }
    assert_eq!(
        a.query("CREATE TABLE pg_locks(v int)").await,
        "CREATE TABLE"
    );
    assert_eq!(a.query("SELECT v FROM public.pg_locks").await, "SELECT 0");
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(a.query("CREATE TABLE c(v int)").await, "CREATE TABLE");
    assert_eq!(b.query("SELECT * FROM c").await, "42P01");
    assert_eq!(a.query("COMMIT").await, "COMMIT");
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(
        b.query("SELECT c.v FROM c JOIN public.pg_locks p ON c.v=p.v")
            .await,
        "SELECT 0"
    );
    assert_eq!(
        b.query("SELECT c.v FROM c JOIN pg_catalog.pg_locks p ON c.v=p.pid")
            .await,
        "0A000"
    );
    assert_eq!(a.query("ALTER TABLE c RENAME TO d").await, "ALTER TABLE");
    b.start("SELECT * FROM c").await;
    observer.wait_for(b.pid, &a.pid.to_string()).await;
    let check = |column: &str, view: &str, pid: u32| {
        format!("SELECT {column} FROM pg_catalog.{view} WHERE pid={pid}")
    };
    for (column, pid, expected) in [
        ("state", a.pid, "idle in transaction"),
        ("wait_event", b.pid, "relation"),
        ("query", b.pid, "SELECT * FROM c"),
        ("usename", a.pid, "postgres"),
    ] {
        assert_eq!(
            observer
                .query(&check(column, "pg_stat_activity", pid))
                .await,
            expected
        );
    }
    for (column, pid, expected) in [
        ("mode", a.pid, "AccessExclusiveLock"),
        ("waitstart IS NULL", b.pid, "f"),
        ("granted", b.pid, "f"),
        ("granted", a.pid, "t"),
        ("vedb_relation", a.pid, "c"),
    ] {
        assert_eq!(
            observer.query(&check(column, "pg_locks", pid)).await,
            expected
        );
    }
    assert_eq!(
        observer
            .query("SELECT pg_locks.pid FROM pg_locks ORDER BY granted LIMIT 1")
            .await,
        b.pid.to_string()
    );
    assert_eq!(
        observer
            .query("SELECT count(*) AS n FROM pg_locks GROUP BY vedb_relation ORDER BY n LIMIT 1")
            .await,
        "2"
    );
    assert_eq!(
        observer
            .query(
                "SELECT * FROM pg_locks JOIN pg_stat_activity ON pg_locks.pid=pg_stat_activity.pid"
            )
            .await,
        "0A000"
    );
    assert_eq!(
        observer.query("SELECT * FROM pg_catalog.unknown").await,
        "42P01"
    );
    assert_eq!(a.query("COMMIT").await, "COMMIT");
    assert_eq!(b.finish().await, "42P01");
    assert_eq!(b.query("DROP TABLE d").await, "DROP TABLE");
    assert_eq!(a.query("create table u(v int)").await, "CREATE TABLE");
    assert_eq!(a.query("insert into u values (1)").await, "INSERT 0 1");
    assert_eq!(a.query("insert into u values (4)").await, "INSERT 0 1");
    assert_eq!(
        a.query("begin isolation level read uncommitted").await,
        "BEGIN"
    );
    assert_eq!(a.query("update u set v=2 where v=1").await, "UPDATE 1");
    assert_eq!(b.query("update u set v=5 where v=4").await, "UPDATE 1");
    assert_eq!(b.query("set lock_timeout='2ms'").await, "SET");
    assert_eq!(b.query("update u set v=3 where v=1").await, "55P03");
    assert_eq!(b.query("reset lock_timeout").await, "RESET");
    b.start("update u set v=3 where v=1").await;
    observer.wait_for(b.pid, &a.pid.to_string()).await;
    assert_eq!(
        observer
            .query("SELECT pid FROM pg_locks WHERE NOT granted")
            .await,
        "SELECT 0"
    );
    assert_eq!(a.query("commit").await, "COMMIT");
    assert_eq!(b.finish().await, "UPDATE 0");
    assert_eq!(b.query("update u set v=1 where v=5").await, "UPDATE 1");
    assert_eq!(a.query("LOCK TABLE a").await, "25P01");
    assert_eq!(a.query("SHOW lock_timeout").await, "0");
    assert_eq!(a.query("SET lock_timeout = '1s'").await, "SET");
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(a.query("SET LOCAL lock_timeout TO '2ms'").await, "SET");
    assert_eq!(a.query("SHOW lock_timeout").await, "2ms");
    assert_eq!(b.query("BEGIN").await, "BEGIN");
    assert_eq!(b.query("LOCK TABLE b").await, "LOCK TABLE");
    assert_eq!(a.query("SELECT * FROM b").await, "55P03");
    assert_eq!(a.query("ROLLBACK").await, "ROLLBACK");
    // A join waits for the second relation. Failure releases the first lock.
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(a.query("SET LOCAL lock_timeout TO '2ms'").await, "SET");
    assert_eq!(a.query("SELECT * FROM a JOIN b ON a.v=b.v").await, "55P03");
    assert_eq!(a.query("ROLLBACK").await, "ROLLBACK");
    assert_eq!(a.query("SHOW lock_timeout").await, "1s");
    assert_eq!(a.query("RESET lock_timeout").await, "RESET");
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(a.query("LOCK TABLE b NOWAIT").await, "55P03");
    assert_eq!(a.query("ROLLBACK").await, "ROLLBACK");
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(
        a.query("LOCK TABLE a IN EXCLUSIVE MODE").await,
        "LOCK TABLE"
    );
    assert_eq!(b.query("SELECT * FROM a").await, "SELECT 0");
    a.start("LOCK TABLE b").await;
    observer.wait_for(a.pid, &b.pid.to_string()).await;
    assert_eq!(b.query("INSERT INTO a VALUES (1)").await, "40P01");
    assert_eq!(a.finish().await, "LOCK TABLE");
    assert_eq!(b.query("ROLLBACK").await, "ROLLBACK");
    b.start("SELECT * FROM b").await;
    observer.wait_for(b.pid, &a.pid.to_string()).await;
    let pid = b.pid;
    drop(b);
    observer.wait_for(pid, "").await;
    assert_eq!(
        observer.query(&check("pid", "pg_stat_activity", pid)).await,
        "SELECT 0"
    );
    assert_eq!(
        observer.query(&check("pid", "pg_locks", pid)).await,
        "SELECT 0"
    );
    assert_eq!(a.query("COMMIT").await, "COMMIT");

    // The listener's shared "a" key cannot identify one of two schemas.
    let table_oid = observer
        .query("SELECT oid FROM pg_class WHERE relname='a'")
        .await;
    assert!(table_oid.parse::<u32>().unwrap() > 0);
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(a.query("LOCK TABLE a").await, "LOCK TABLE");
    assert_eq!(
        observer.query(&check("relation", "pg_locks", a.pid)).await,
        table_oid
    );
    assert_eq!(
        observer
            .query(&check("waitstart IS NULL", "pg_locks", a.pid))
            .await,
        "t"
    );
    assert_eq!(a.query("ROLLBACK").await, "ROLLBACK");
    assert_eq!(
        observer
            .query(&check("xact_start IS NULL", "pg_stat_activity", a.pid))
            .await,
        "t"
    );
    assert_eq!(a.query("CREATE SCHEMA other").await, "CREATE SCHEMA");
    assert_eq!(a.query("CREATE TABLE other.a(v int)").await, "CREATE TABLE");
    assert_eq!(a.query("BEGIN").await, "BEGIN");
    assert_eq!(a.query("LOCK TABLE a").await, "LOCK TABLE");
    assert_eq!(
        observer
            .query(&check("relation IS NULL", "pg_locks", a.pid))
            .await,
        "t"
    );
    assert_eq!(a.query("ROLLBACK").await, "ROLLBACK");
    task.abort();
}

#[tokio::test]
async fn cancel_and_pipeline_limit_remove_waiters() {
    let dir = tempfile::tempdir().unwrap();
    let mut local = Database::open(dir.path()).unwrap();
    local.execute("create table a(v int)").unwrap();
    let db = Server::Local(Arc::new(tokio::sync::Mutex::new(local)));
    let manager = Manager::default();
    let scope = Scope(DatabaseId::default(), None);
    let key = Key::relation(scope, "a".into());
    let mut waiter = Locks::new(manager.clone(), 2);
    let mut state = Session::default();
    manager
        .graph
        .lock()
        .unwrap()
        .acquire(Owner(1), &key, Mode::AccessExclusive);
    for overflow in [false, true] {
        let (cancel, rx) = watch::channel(false);
        let (mut client, mut conn) = tokio::io::duplex(8192);
        if overflow {
            client.write_all(&[0; 4097]).await.unwrap();
        } else {
            cancel.send_replace(true);
        }
        let result = waiter
            .execute(
                &mut conn,
                &db,
                &mut state,
                "select * from a".into(),
                rx,
                false,
            )
            .await;
        assert_eq!(
            result.err().unwrap().code,
            if overflow { "53300" } else { "57014" }
        );
        assert!(
            manager
                .graph
                .lock()
                .unwrap()
                .blockers(scope, Owner(2))
                .is_empty()
        );
    }
}

#[tokio::test]
async fn unauthorized_locks_do_not_enter_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let db = Server::Local(Arc::new(tokio::sync::Mutex::new(
        Database::open(dir.path()).unwrap(),
    )));
    let mut owner = Session::default().authenticated(vedb::RoleId::new(1).unwrap());
    db.execute_in(&mut owner, "create table t(v int)")
        .await
        .unwrap();
    let manager = Manager::default();
    let mut locks = Locks::new(manager.clone(), 1);
    let mut other = Locks::new(manager, 2);
    let mut reader = Session::default().authenticated(vedb::RoleId::new(2).unwrap());
    let (_tx, rx) = watch::channel(false);
    let (mut socket, _peer) = tokio::io::duplex(8192);
    db.execute_in(&mut owner, "begin").await.unwrap();
    locks
        .execute(
            &mut socket,
            &db,
            &mut owner,
            "lock table t in access share mode".into(),
            rx.clone(),
            false,
        )
        .await
        .unwrap();
    for sql in [
        "lock table t nowait",
        "drop table t",
        "alter table t rename to u",
    ] {
        db.execute_in(&mut reader, "begin").await.unwrap();
        db.execute_in(&mut reader, "set local lock_timeout='50ms'")
            .await
            .unwrap();
        let err = other
            .execute(&mut socket, &db, &mut reader, sql.into(), rx.clone(), false)
            .await
            .err()
            .unwrap();
        assert_eq!(err.code, "42501");
        assert_eq!(reader.status(), b'E');
        db.execute_in(&mut reader, "rollback").await.unwrap();
    }
    db.execute_in(&mut owner, "commit").await.unwrap();
    locks.release();
    for (rights, expected) in [
        ("select", [true, false, false]),
        ("insert", [true, true, false]),
        ("all", [true, true, true]),
    ] {
        db.execute_in(&mut owner, "revoke all on t from public")
            .await
            .unwrap();
        db.execute_in(&mut owner, &format!("grant {rights} on t to public"))
            .await
            .unwrap();
        for (mode, permit) in ["access share", "row exclusive", "access exclusive"]
            .into_iter()
            .zip(expected)
        {
            db.execute_in(&mut reader, "begin").await.unwrap();
            let sql = format!("lock table t in {mode} mode");
            assert_eq!(
                other
                    .execute(
                        &mut socket,
                        &db,
                        &mut reader,
                        (&sql).into(),
                        rx.clone(),
                        false
                    )
                    .await
                    .is_ok(),
                permit
            );
            db.execute_in(&mut reader, "rollback").await.unwrap();
            other.release();
        }
    }
}
