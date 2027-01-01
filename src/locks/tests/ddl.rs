use super::*;

#[tokio::test]
async fn alter_waits_and_failed_rewrite_rewinds_only_the_savepoint() {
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
            a.query("create table t(k int primary key,v text)").await,
            "CREATE TABLE"
        );
        // A successful CREATE makes only that exact destination private.
        // A reader holding the shared basename must not block the new table.
        assert_eq!(a.query("create schema other").await, "CREATE SCHEMA");
        assert_eq!(a.query("begin").await, "BEGIN");
        assert_eq!(a.query("create table other.t(k int)").await, "CREATE TABLE");
        assert_eq!(a.query("set local lock_timeout='50ms'").await, "SET");
        assert_eq!(b.query("begin").await, "BEGIN");
        assert_eq!(b.query("select k from public.t").await, "SELECT 0");
        assert_eq!(a.query("set search_path = other").await, "SET");
        for (table, tag) in [("t", "ALTER TABLE"), ("public.t", "55P03")] {
            assert_eq!(
                a.query(&format!("alter table {table} add x int default 7"))
                    .await,
                tag
            );
        }
        assert_eq!(a.query("rollback").await, "ROLLBACK");
        assert_eq!(b.query("rollback").await, "ROLLBACK");
        for k in 0..2 {
            assert_eq!(
                a.query(&format!("insert into t values({k},'{}')", "x".repeat(3000)))
                    .await,
                "INSERT 0 1"
            );
        }
        // The second waiter's extended Bind promised int4 before the
        // width change. It must rebind before it can read int8.
        for (change, expected) in [
            ("alter table t add x int default -8", "1"),
            ("alter table public.t alter column k type bigint", "0A000"),
        ] {
            assert_eq!(a.query("begin").await, "BEGIN");
            assert_eq!(a.query(change).await, "ALTER TABLE");
            b.start("select k from t where k=1").await;
            observer.wait_for(b.pid, &a.pid.to_string()).await;
            assert_eq!(a.query("commit").await, "COMMIT");
            assert_eq!(b.finish().await, expected);
            assert_eq!(b.query("select k from t where k=1").await, "1");
        }
        assert_eq!(a.query("begin").await, "BEGIN");
        assert_eq!(
            a.query("insert into t(k) values(40000)").await,
            "INSERT 0 1"
        );
        assert_eq!(a.query("savepoint s").await, "SAVEPOINT");
        assert_eq!(
            a.query("alter table t alter k type smallint").await,
            "22003"
        );
        assert_eq!(a.query("rollback to s").await, "ROLLBACK");
        assert_eq!(b.query("select x from t where k=40000").await, "SELECT 0");
        assert_eq!(a.query("commit").await, "COMMIT");
        assert_eq!(b.query("select x from t where k=40000").await, "-8");
        assert_eq!(
            a.query("alter table t alter k type smallint").await,
            "22003"
        );
        assert_eq!(b.query("insert into t(k) values(40000)").await, "23505");
        task.abort();
    })
    .await
    .unwrap()
}

#[test]
fn alter_private_destinations_preserve_shared_waits_and_rewind() {
    use Mode::{AccessExclusive, AccessShare};
    use Outcome::{Granted, Waiting};
    let mut graph = Graph::default();
    let scope = Scope(DatabaseId::default(), None);
    let relation = |s: &str| Key::relation(scope, s.into());
    let a = Owner(1);
    let b = Owner(2);
    assert_eq!(
        graph.acquire(a, &Key::reservation(scope, "t"), AccessExclusive),
        Granted
    );
    let before = graph.grants(a);
    graph.record_private(a, scope, "other.t");
    assert_eq!(
        graph.acquire(b, &relation("public.t"), AccessShare),
        Granted
    );
    assert_eq!(
        graph.acquire(a, &relation("other.t"), AccessExclusive),
        Granted
    );
    assert_eq!(
        graph.acquire(a, &relation("public.t"), AccessExclusive),
        Waiting
    );
    assert_eq!(graph.blockers(scope, a), [b].into());
    graph.rewind(a, before);
    assert_eq!(
        graph.acquire(a, &relation("other.t"), AccessExclusive),
        Waiting
    );
    graph.release(b);
    assert_eq!(
        graph.acquire(a, &relation("other.t"), AccessExclusive),
        Granted
    );
    assert_eq!(graph.acquire(b, &relation("t"), AccessShare), Waiting);
}

#[test]
fn alter_private_destinations_fall_back_to_shared_waits_at_capacity() {
    use Mode::{AccessExclusive, AccessShare};
    use Outcome::{Granted, Waiting};
    let mut graph = Graph::default();
    let scope = Scope(DatabaseId::default(), None);
    let ddl = Owner(1);
    let reader = Owner(2);
    assert_eq!(
        graph.acquire(ddl, &Key::reservation(scope, "t"), AccessExclusive),
        Granted
    );
    assert_eq!(
        graph.acquire(
            reader,
            &Key::relation(scope, "public.t".into()),
            AccessShare
        ),
        Granted
    );
    // One basename reservation can cover multiple schemas.
    for i in 0..=128 {
        let name = format!("s{i}.t");
        graph.record_private(ddl, scope, &name);
        assert_eq!(
            graph.acquire(ddl, &Key::relation(scope, name), AccessExclusive),
            if i < 128 { Granted } else { Waiting }
        );
    }
    assert_eq!(graph.blockers(scope, ddl), [reader].into());
}
