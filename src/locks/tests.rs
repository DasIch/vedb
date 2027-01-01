mod ddl;
mod local_tables;
mod savepoints;
mod updates;
mod waiting;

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
            assert!(rows.iter().any(|r| r[16] == Text(format!("t{relation}"))
                && r[11] == Integer(pid.into())
                && r[13] == Bool(granted)));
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
    let client = |name: &str| super::Client {
        user: name.into(),
        application: "probe".into(),
        peer: "[::1]:48000".parse().unwrap(),
    };
    graph.register(Owner(1), &user, client("one"));
    graph.register(Owner(2), &other, client("two"));
    let query = format!("{}ö", "a".repeat(255));
    graph.active(Owner(1), scope, &query);
    graph.active(Owner(2), stale, "stale");
    let inspect = |who: &Session| graph.snapshot(View::Activity, who, scope).unwrap();
    let mine = inspect(&user);
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0][20], Text("a".repeat(255)));
    assert_eq!(
        mine[0][7].binary(vedb::sql::Type::Inet),
        [
            3, 128, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
        ]
    );
    assert_eq!(mine[0][9], Integer(48000));
    assert_eq!(mine[0][16], Text("active".into()));
    assert_eq!(mine[0][21], Text("client backend".into()));
    assert_eq!(mine[0][11], mine[0][12]);
    assert!(matches!(mine[0][12], Timestamptz(_)));
    assert_eq!(inspect(&admin), mine);
    assert_eq!(
        inspect(&other)[0],
        vec![
            Integer(1),
            Null,
            Integer(1),
            Null,
            Integer(1),
            Text("one".into()),
            Text("probe".into()),
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Null,
            Text("<insufficient privilege>".into()),
            Null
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

#[test]
fn monitoring_timestamps_follow_dispatch_wait_and_transaction_boundaries() {
    use vedb::sql::{Scalar::*, View};
    let instant = |tick| {
        chrono::DateTime::from_timestamp_micros(tick)
            .unwrap()
            .with_timezone(&chrono_tz::UTC)
    };
    let at = |tick| Timestamptz(instant(tick));
    let mut tick = 0;
    let mut graph = Graph::new(move || {
        tick += 1;
        instant(tick)
    });
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut state = db.connect("postgres").unwrap();
    let owner = Owner(1);
    let holder = Owner(2);
    let scope = Scope(DatabaseId::default(), None);
    let key = Key::relation(scope, "t".into());
    let times = |graph: &Graph, state: &Session| {
        graph.snapshot(View::Activity, state, scope).unwrap()[0][10..14].to_vec()
    };
    graph.register(
        owner,
        &state,
        super::Client {
            user: "one".into(),
            application: String::new(),
            peer: "127.0.0.1:42".parse().unwrap(),
        },
    );
    assert_eq!(times(&graph, &state), [at(1), Null, Null, at(1)]);
    graph.active(owner, scope, "BEGIN");
    db.execute_in(&mut state, "BEGIN").unwrap();
    graph.idle(owner, &state);
    assert_eq!(times(&graph, &state), [at(1), at(2), at(2), at(3)]);
    assert_eq!(
        graph.acquire(holder, &key, Mode::AccessExclusive),
        Outcome::Granted
    );
    graph.active(owner, scope, "select * from t");
    assert_eq!(times(&graph, &state), [at(1), at(2), at(5), at(5)]);
    for _ in 0..2 {
        assert_eq!(
            graph.acquire(owner, &key, Mode::AccessShare),
            Outcome::Waiting
        );
        let rows = graph.snapshot(View::Locks, &state, scope).unwrap();
        assert_eq!(rows[0][15], Null);
        assert_eq!(rows[1][15], at(6));
    }
    assert!(graph.release(holder));
    assert_eq!(
        graph.acquire(owner, &key, Mode::AccessShare),
        Outcome::Granted
    );
    assert_eq!(
        graph.snapshot(View::Locks, &state, scope).unwrap()[0][15],
        Null
    );
    graph.active(owner, scope, "COMMIT");
    db.execute_in(&mut state, "COMMIT").unwrap();
    graph.idle(owner, &state);
    assert_eq!(times(&graph, &state), [at(1), Null, at(7), at(8)]);
}
