use super::*;
use crate::{Connection, Database, Server, listener, payload, send};
use hegel::{TestCase, generators as gs};
use tokio::{
    io::{AsyncWriteExt, BufWriter},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};
use vedb::DatabaseId;

#[hegel::test]
fn wait_chain(tc: TestCase) {
    use Mode::*;
    use Outcome::*;
    let n = tc.draw(gs::integers::<u32>().min_value(2).max_value(16));
    let victim = tc.draw(gs::integers::<u32>().max_value(n - 1));
    let scope = Scope(DatabaseId::default(), Some((1, 0)));
    let key = |i| Key::relation(scope, format!("t{i}"));
    let mut graph = Graph::default();
    for i in 0..n {
        assert_eq!(graph.acquire(Owner(i), &key(i), AccessExclusive), Granted);
    }
    for j in 1..n {
        let i = (victim + j) % n;
        let next = (i + 1) % n;
        assert_eq!(graph.acquire(Owner(i), &key(next), AccessShare), Waiting);
        assert_eq!(graph.blockers(scope, Owner(i)), [Owner(next)].into());
    }
    assert_eq!(
        graph.acquire(Owner(victim), &key((victim + 1) % n), AccessShare),
        Deadlock
    );
    assert!(graph.release(Owner(victim)));
    let snapshot = |graph: &Graph| {
        graph
            .snapshot(vedb::sql::View::Locks, &Session::default(), scope)
            .unwrap()
    };
    let rows = snapshot(&graph);
    assert_eq!(rows.len(), 2 * (n - 1) as usize);
    for j in 1..n {
        use vedb::sql::Scalar::*;
        let pid = (victim + j) % n;
        for (relation, granted) in [(pid, true), ((pid + 1) % n, false)] {
            assert!(rows.iter().any(|r| r[1] == Text(format!("t{relation}"))
                && r[2] == Integer(pid.into())
                && r[4] == Bool(granted)));
        }
        let i = (victim + n - j) % n;
        assert_eq!(
            graph.acquire(Owner(i), &key((i + 1) % n), AccessShare),
            Granted
        );
        assert!(graph.release(Owner(i)));
    }
    assert!(snapshot(&graph).is_empty());
}

#[test]
fn queue_upgrades_and_fencing() {
    use Mode::*;
    use Outcome::*;
    let mut graph = Graph::default();
    let scope = Scope(DatabaseId::default(), Some((1, 0)));
    let table = Key::relation(scope, "a".into());
    let new_term = Key::relation(Scope(DatabaseId::default(), Some((2, 0))), "a".into());
    assert_eq!(graph.acquire(Owner(1), &table, AccessShare), Granted);
    assert_eq!(graph.acquire(Owner(2), &table, AccessExclusive), Waiting);
    assert_eq!(graph.acquire(Owner(3), &table, AccessShare), Waiting);
    assert_eq!(graph.blockers(scope, Owner(3)), [Owner(2)].into());
    assert_eq!(graph.acquire(Owner(4), &new_term, AccessExclusive), Granted);
    assert_eq!(graph.acquire(Owner(1), &table, RowExclusive), Granted);
    assert_eq!(graph.acquire(Owner(1), &table, RowExclusive), Granted);
    for i in 1..128 {
        assert_eq!(
            graph.acquire(Owner(1), &Key::relation(scope, i.to_string()), Share),
            Granted
        );
    }
    assert_eq!(
        graph.acquire(Owner(1), &Key::relation(scope, "more".into()), Share),
        Full
    );
}

struct Client {
    conn: Connection,
    pid: u32,
    extended: bool,
}

impl Client {
    async fn connect(addr: std::net::SocketAddr, extended: bool) -> Self {
        let socket = TcpStream::connect(addr).await.unwrap();
        socket.set_nodelay(true).unwrap();
        let mut conn: Connection = BufWriter::new(Box::new(socket));
        conn.write_all(b"\0\0\0\x17\0\x03\0\0user\0postgres\0\0")
            .await
            .unwrap();
        conn.flush().await.unwrap();
        let mut pid = 0;
        loop {
            let tag = conn.read_u8().await.unwrap();
            let bytes = payload(&mut conn, 1024).await.unwrap();
            if tag == b'K' {
                pid = u32::from_be_bytes(bytes[..4].try_into().unwrap());
            }
            if tag == b'Z' {
                break;
            }
        }
        Self {
            conn,
            pid,
            extended,
        }
    }

    async fn start(&mut self, sql: &str) {
        if self.extended {
            send(&mut self.conn, b'P', format!("\0{sql}\0\0\0").as_bytes())
                .await
                .unwrap();
            send(&mut self.conn, b'B', &[0; 8]).await.unwrap();
            send(&mut self.conn, b'E', &[0; 5]).await.unwrap();
            send(&mut self.conn, b'S', &[]).await.unwrap();
        } else {
            send(&mut self.conn, b'Q', format!("{sql}\0").as_bytes())
                .await
                .unwrap();
        }
        self.conn.flush().await.unwrap();
    }

    async fn finish(&mut self) -> String {
        let mut result = None;
        loop {
            let tag = self.conn.read_u8().await.unwrap();
            let bytes = payload(&mut self.conn, 4096).await.unwrap();
            match tag {
                b'E' => {
                    result = Some(
                        bytes
                            .split(|b| *b == 0)
                            .find(|s| s.starts_with(b"C"))
                            .unwrap()[1..]
                            .to_vec(),
                    )
                }
                b'D' => result = Some(bytes[6..].to_vec()),
                b'C' if result.is_none() => result = Some(bytes[..bytes.len() - 1].to_vec()),
                b'Z' => return String::from_utf8(result.unwrap()).unwrap(),
                _ => {}
            }
        }
    }

    async fn query(&mut self, sql: &str) -> String {
        self.start(sql).await;
        self.finish().await
    }

    async fn wait_for(&mut self, pid: u32, blocker: &str) {
        while self
            .query(&format!("SELECT vedb_blocking_pids({pid})"))
            .await
            != blocker
        {
            tokio::task::yield_now().await;
        }
    }
}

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

#[test]
fn observation_masks_before_projection_and_excludes_other_epochs() {
    use vedb::{
        RoleId,
        sql::{Scalar::*, View},
    };
    let mut graph = Graph::default();
    let scope = Scope(DatabaseId::default(), None);
    let stale = Scope(scope.0, Some((4, 1)));
    let user = Session::default().authenticated(RoleId::new(1).unwrap());
    let other = Session::default().authenticated(RoleId::new(2).unwrap());
    let admin = Session::default().administrator(RoleId::new(3).unwrap());
    graph.register(Owner(1), &user, "one".into());
    graph.register(Owner(2), &other, "two".into());
    let query = format!("{}ö", "a".repeat(255));
    graph.active(Owner(1), scope, &query);
    graph.active(Owner(2), stale, "stale");
    let inspect = |who: &Session| graph.snapshot(View::Activity, who, scope).unwrap();
    let mine = inspect(&user);
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0][5], Text("a".repeat(255)));
    assert_eq!(inspect(&admin), mine);
    assert_eq!(
        inspect(&other)[0],
        vec![
            Integer(1),
            Text("one".into()),
            Null,
            Null,
            Null,
            Text("<insufficient privilege>".into())
        ]
    );
    graph.acquire(Owner(2), &Key::relation(stale, "a".into()), Mode::Share);
    graph.acquire(Owner(1), &Key::reservation(scope, "new"), Mode::Share);
    assert!(
        graph
            .snapshot(View::Locks, &other, scope)
            .unwrap()
            .is_empty()
    );
    for id in 3..6 {
        for n in 0..128 {
            graph.acquire(
                Owner(id),
                &Key::relation(scope, n.to_string()),
                Mode::AccessShare,
            );
        }
    }
    assert_eq!(
        graph.snapshot(View::Locks, &admin, scope).unwrap_err().code,
        "54000"
    );
    graph.disconnect(Owner(5));
    assert_eq!(
        graph.snapshot(View::Locks, &admin, scope).unwrap().len(),
        256
    );
}

#[test]
fn packed_row_grants_preserve_waiters_and_charge_each_page_once() {
    use Mode::Exclusive;
    use Outcome::*;
    let mut graph = Graph::default();
    let scope = Scope(DatabaseId::default(), Some((1, 0)));
    let row = |page, slot| Key::row(scope, page, slot);
    let a = Owner(1);
    let b = Owner(2);
    for page in 0..128 {
        assert_eq!(graph.acquire(a, &row(page, 0), Exclusive), Granted);
    }
    assert_eq!(graph.acquire(a, &row(128, 0), Exclusive), Full);
    for slot in [63, 64, 127, 128, 1024, 2047] {
        assert_eq!(graph.acquire(a, &row(0, slot), Exclusive), Granted);
    }
    assert_eq!(graph.acquire(b, &row(0, 129), Exclusive), Granted);
    assert_eq!(graph.acquire(b, &row(0, 128), Exclusive), Waiting);
    assert_eq!(graph.blockers(scope, b), [a].into());
    assert_eq!(graph.acquire(a, &row(0, 128), Exclusive), Granted);
    assert_eq!(graph.acquire(a, &row(0, 129), Exclusive), Deadlock);
    assert!(graph.release(a));
    assert_eq!(graph.acquire(b, &row(0, 128), Exclusive), Granted);
}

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
        &backend,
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

#[test]
fn row_modes_preserve_the_strongest_grant_and_queue_conflicts() {
    use Mode::{Exclusive as delete, RowShare as share, ShareUpdateExclusive as update};
    use Outcome::*;
    let scope = Scope(DatabaseId::default(), Some((1, 0)));
    let row = Key::row(scope, 0, 2047);
    let [a, b, c] = [Owner(1), Owner(2), Owner(3)];
    for (held, requested, outcome) in [
        (share, share, Granted),
        (share, update, Granted),
        (share, delete, Waiting),
        (update, share, Granted),
        (update, update, Waiting),
        (update, delete, Waiting),
        (delete, share, Waiting),
        (delete, update, Waiting),
        (delete, delete, Waiting),
    ] {
        let mut graph = Graph::default();
        assert_eq!(graph.acquire(a, &row, held), Granted);
        assert_eq!(graph.acquire(a, &row, share), Granted);
        assert_eq!(graph.acquire(b, &row, requested), outcome);
    }
    let mut graph = Graph::default();
    assert_eq!(graph.acquire(a, &row, share), Granted);
    assert_eq!(graph.acquire(b, &row, delete), Waiting);
    assert_eq!(graph.acquire(c, &row, share), Waiting);
    assert_eq!(graph.acquire(a, &row, update), Granted);
    assert_eq!(graph.acquire(a, &row, delete), Granted);
    // A later non-key write must not downgrade an exclusive grant.
    assert_eq!(graph.acquire(a, &row, update), Granted);
    assert_eq!(graph.blockers(scope, c), [a, b].into());
    assert!(graph.release(a));
    assert_eq!(graph.acquire(b, &row, delete), Granted);
    assert!(graph.release(b));
    assert_eq!(graph.acquire(c, &row, share), Granted);
}

#[tokio::test]
async fn key_share_survives_non_key_update_and_blocks_delete() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(dir.path()).unwrap();
        db.execute("create table t(k int primary key,v int)")
            .unwrap();
        db.execute("insert into t values(1,2)").unwrap();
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
        let share = "select v from t where k=1 for key share";
        assert_eq!(a.query("begin").await, "BEGIN");
        assert_eq!(a.query(share).await, "2");
        assert_eq!(b.query("update t set v=3 where k=1").await, "UPDATE 1");
        assert_eq!(b.query(share).await, "3");
        b.start("delete from t where k=1").await;
        observer.wait_for(b.pid, &a.pid.to_string()).await;
        assert_eq!(a.query("commit").await, "COMMIT");
        assert_eq!(b.finish().await, "DELETE 1");
        assert_eq!(a.query(share).await, "SELECT 0");
        task.abort();
    })
    .await
    .unwrap();
}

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

#[test]
fn non_key_upgrade_preserves_neighbors_and_allows_key_share() {
    use Mode::{Exclusive, RowShare, ShareUpdateExclusive};
    use Outcome::{Granted, Waiting};
    let scope = Scope(DatabaseId::default(), Some((1, 0)));
    let row = |slot| Key::row(scope, 0, slot);
    let mut graph = Graph::default();
    let a = Owner(1);
    let b = Owner(2);
    assert_eq!(graph.acquire(a, &row(1), RowShare), Granted);
    assert_eq!(graph.acquire(a, &row(2), RowShare), Granted);
    assert_eq!(graph.acquire(a, &row(2), ShareUpdateExclusive), Granted);
    assert_eq!(graph.acquire(b, &row(2), RowShare), Granted);
    assert_eq!(graph.acquire(b, &row(3), Exclusive), Granted);
    assert_eq!(graph.acquire(b, &row(1), Exclusive), Waiting);
}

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
