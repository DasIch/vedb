use super::*;

#[test]
fn savepoint_rewinds_child_grants_and_cancels_only_its_wait() {
    use Outcome::{Granted, Waiting};
    let mut graph = Graph::default();
    let scope = Scope(DatabaseId::default(), None);
    let (a, b, c) = (Owner(1), Owner(2), Owner(3));
    let parent = Key::unique(scope, 1, 7);
    let child = Key::row(scope, 1, 2);
    let busy = Key::unique(scope, 1, 8);
    assert_eq!(graph.acquire(a, &parent, Mode::Exclusive), Granted);
    let saved = graph.grants(a);
    assert_eq!(graph.acquire(a, &child, Mode::Exclusive), Granted);
    assert_eq!(graph.acquire(b, &busy, Mode::Exclusive), Granted);
    assert_eq!(graph.acquire(a, &busy, Mode::Exclusive), Waiting);
    assert_eq!(graph.acquire(c, &parent, Mode::Exclusive), Waiting);
    graph.rewind(a, saved);
    assert!(graph.blockers(scope, a).is_empty());
    assert_eq!(graph.blockers(scope, c), [a].into());
    assert_eq!(graph.acquire(b, &child, Mode::Exclusive), Granted);
}

#[tokio::test]
async fn savepoint_preserves_parent_lock_after_error() {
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
        let mut a = Client::connect(addr, true).await;
        let mut b = Client::connect(addr, false).await;
        let mut observer = Client::connect(addr, false).await;
        let parent = "insert into t values(1)";
        let child = "insert into t values(2)";
        assert_eq!(
            a.query("create table t(k int primary key)").await,
            "CREATE TABLE"
        );
        assert_eq!(a.query("begin").await, "BEGIN");
        assert_eq!(a.query(parent).await, "INSERT 0 1");
        assert_eq!(a.query("savepoint s").await, "SAVEPOINT");
        assert_eq!(a.query(child).await, "INSERT 0 1");
        b.start(child).await;
        observer.wait_for(b.pid, &a.pid.to_string()).await;
        assert_eq!(a.query("rollback to s").await, "ROLLBACK");
        assert_eq!(b.finish().await, "INSERT 0 1");
        assert_eq!(b.query("delete from t where k=2").await, "DELETE 1");
        assert_eq!(a.query(child).await, "INSERT 0 1");
        assert_eq!(a.query(child).await, "23505");
        assert_eq!(b.query(child).await, "INSERT 0 1");
        b.start(parent).await;
        observer.wait_for(b.pid, &a.pid.to_string()).await;
        assert_eq!(a.query("rollback to s").await, "ROLLBACK");
        assert_eq!(a.query("commit").await, "COMMIT");
        assert_eq!(b.finish().await, "23505");
        task.abort();
    })
    .await
    .unwrap();
}

#[test]
fn savepoint_release_wakes_waiter() {
    let manager = Manager::default();
    let mut locks = Locks::new(manager.clone(), 1);
    let key = Key::unique(Scope(DatabaseId::default(), None), 1, 7);
    let acquire = |id| {
        manager
            .graph
            .lock()
            .unwrap()
            .acquire(Owner(id), &key, Mode::Exclusive)
    };
    assert_eq!(acquire(1), Outcome::Granted);
    locks.savepoint(1, false);
    assert_eq!(acquire(2), Outcome::Waiting);
    let changes = manager.changes.subscribe();
    locks.release();
    assert!(changes.has_changed().unwrap());
    assert!(locks.savepoints.is_empty());
    assert_eq!(acquire(2), Outcome::Granted);
}
