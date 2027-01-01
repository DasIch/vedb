use super::*;

#[tokio::test]
async fn temporary_and_aborted_reads_skip_permanent_locks() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table t(v int)").unwrap();
    let db = Arc::new(Server::Local(Arc::new(tokio::sync::Mutex::new(db))));
    let listen = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listen.local_addr().unwrap();
    let task = tokio::spawn(listener::listen(
        listen,
        db,
        false,
        Arc::new(Semaphore::new(8 << 20)),
        None,
    ));
    let mut owner = Client::connect(addr, false).await;
    assert_eq!(owner.query("begin").await, "BEGIN");
    assert_eq!(
        owner.query("lock table t in access exclusive mode").await,
        "LOCK TABLE"
    );
    for extended in [false, true] {
        let mut peer = Client::connect(addr, extended).await;
        assert_eq!(peer.query("set lock_timeout='100ms'").await, "SET");
        assert_eq!(
            peer.query("create temp table t(v int primary key)").await,
            "CREATE TABLE"
        );
        assert_eq!(peer.query("insert into t values(7)").await, "INSERT 0 1");
        assert_eq!(peer.query("select v from t").await, "7");
        assert_eq!(peer.query("begin").await, "BEGIN");
        assert_eq!(peer.query("insert into t values(7)").await, "23505");
        assert_eq!(peer.query("select v from public.t").await, "25P02");
        assert_eq!(peer.query("rollback").await, "ROLLBACK");
        assert_eq!(peer.query("select v from public.t").await, "55P03");
    }
    assert_eq!(owner.query("rollback").await, "ROLLBACK");
    task.abort();
}

#[tokio::test]
async fn unlogged_copy_holds_source_until_commit_and_skips_a_private_shadow() {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(dir.path()).unwrap();
        db.execute("create unlogged table stage(k int)").unwrap();
        db.execute("insert into stage values(1)").unwrap();
        db.execute("create table sink(k int)").unwrap();
        let db = Arc::new(Server::Local(Arc::new(tokio::sync::Mutex::new(db))));
        let listen = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listen.local_addr().unwrap();
        let task = tokio::spawn(listener::listen(
            listen,
            db,
            false,
            Arc::new(Semaphore::new(8 << 20)),
            None,
        ));
        let mut owner = Client::connect(addr, false).await;
        let mut peer = Client::connect(addr, false).await;
        for client in [&mut owner, &mut peer] {
            assert_eq!(client.query("set lock_timeout='100ms'").await, "SET");
        }
        let copy = "insert into sink select * from stage";
        assert_eq!(owner.query("begin").await, "BEGIN");
        assert_eq!(
            owner
                .query("lock table stage in access exclusive mode")
                .await,
            "LOCK TABLE"
        );
        assert_eq!(peer.query(copy).await, "55P03");
        assert_eq!(
            peer.query("create temp table stage(k int)").await,
            "CREATE TABLE"
        );
        assert_eq!(peer.query(copy).await, "INSERT 0 0");
        assert_eq!(peer.query("drop table stage").await, "DROP TABLE");
        assert_eq!(owner.query("rollback").await, "ROLLBACK");
        assert_eq!(peer.query("begin").await, "BEGIN");
        assert_eq!(peer.query(copy).await, "INSERT 0 1");
        assert_eq!(owner.query("drop table stage").await, "55P03");
        assert_eq!(peer.query("commit").await, "COMMIT");
        assert_eq!(owner.query("drop table stage").await, "DROP TABLE");
        task.abort();
    })
    .await
    .expect("unlogged copy lock test stalled");
}
