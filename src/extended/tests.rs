use super::*;
use crate::protocol::within;
use crate::{Shared, payload, session};
use hegel::{TestCase, generators as gs};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufWriter},
    net::{TcpListener, TcpStream},
    sync::Mutex,
};

#[hegel::test]
fn parameter_roundtrip(tc: TestCase) {
    let n = tc.draw(gs::integers::<i32>());
    for binary in [false, true] {
        let bytes = if binary {
            n.to_be_bytes().to_vec()
        } else {
            n.to_string().into_bytes()
        };
        let mut bind = vec![0, 1, 0, u8::from(binary), 0, 1];
        bind.extend((bytes.len() as i32).to_be_bytes());
        bind.extend(bytes);
        for end in 0..bind.len() {
            assert!(Frame(&bind[..end]).parameter(true).is_err());
        }
        assert_eq!(Frame(&bind).parameter(true).unwrap(), Some(n));
    }
}

#[test]
fn malformed_messages() {
    for (bytes, code) in [
        (&b"\0\x01\0\x02"[..], "22023"),
        (b"\0\x02", "08P01"),
        (b"\0\0\0\0", "08P01"),
        (b"\0\0\0\x01\0\0\0\x01\xff", "22021"),
        (b"\0\0\0\x01\0\0\0\x0a2147483648", "22003"),
        (b"\0\x01\0\x01\0\x01\0\0\0\x01a", "08P01"),
    ] {
        assert_eq!(Frame(bytes).parameter(true).unwrap_err().code, code);
    }
    assert!(Frame(b"trailing").finish().is_err());
    assert!(Frame(b"missing nul").string().is_err());
    assert!(Query::prepare("INSERT INTO t(v) VALUES ($1::int4); SELECT 1", None).is_err());
    assert!(Query::prepare("INSERT INTO t(v) VALUES ($1::int4);", None).is_ok());
    assert!(Query::prepare("SELECT $1", None).is_err());
    assert!(Query::prepare("CREATE TABLE t(v int)", None).is_ok());
    for oid in [0, 25] {
        assert!(Query::prepare("SELECT 1", Some(oid)).is_err());
    }
    assert!(retain(&Arc::new(Semaphore::new(0)), 1, false).is_err());
}

async fn read(conn: &mut Connection, tags: &[u8]) -> Vec<u8> {
    within(
        Duration::from_secs(5),
        String::from_utf8_lossy(tags),
        async {
            let mut body = vec![];
            for tag in tags {
                assert_eq!(conn.read_u8().await.unwrap(), *tag);
                body = payload(conn, 1024).await.unwrap();
            }
            body
        },
    )
    .await
}

async fn write(conn: &mut Connection, messages: &[(u8, &[u8])]) {
    within(Duration::from_secs(5), "frontend write", async {
        for (tag, body) in messages {
            send(conn, *tag, body).await.unwrap();
        }
        conn.flush().await.unwrap();
    })
    .await;
}

async fn session_exit(task: tokio::task::JoinHandle<io::Result<()>>) -> io::Result<()> {
    within(Duration::from_secs(5), "session exit", task)
        .await
        .unwrap()
}

async fn connect(
    db: Shared,
    pool: Arc<Semaphore>,
) -> (Connection, tokio::task::JoinHandle<io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut conn: Connection = BufWriter::new(Box::new(
        TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap(),
    ));
    let (socket, _) = listener.accept().await.unwrap();
    let task = tokio::spawn(session(
        socket,
        db,
        false,
        pool,
        Arc::new(Semaphore::new(1)),
        None,
        crate::locks::Manager::default(),
    ));
    conn.write_all(b"\0\0\0\x17\0\x03\0\0user\0postgres\0\0")
        .await
        .unwrap();
    conn.flush().await.unwrap();
    read(&mut conn, b"RSSSSKZ").await;
    (conn, task)
}

#[tokio::test]
async fn simple_batches_have_one_ready_and_stop_at_first_error() {
    let dir = tempfile::tempdir().unwrap();
    let local = vedb::Database::open(dir.path()).unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let pool = Arc::new(Semaphore::new(1 << 20));
    let (mut c, task) = connect(db.clone(), pool.clone()).await;
    for (sql, tags, status) in [
        (";;", "IZ", "I"),
        ("; SELECT 1;;", "TDCZ", "I"),
        ("SELECT 'π'; SELECT * FROM absent", "TDCEZ", "I"),
        ("SELECT 1; SET lock_timeout = -1", "TDCEZ", "I"),
        (
            "CREATE TABLE t(v int); INSERT INTO t VALUES(1); SELECT 1/0; COMMIT",
            "CCEZ",
            "I",
        ),
        ("SELECT * FROM t", "EZ", "I"),
        (
            "CREATE TABLE u(v text); INSERT INTO u VALUES('bad'); SELECT v::int FROM u; COMMIT",
            "CCTEZ",
            "I",
        ),
        ("SELECT * FROM u", "EZ", "I"),
        (
            "CREATE TABLE t(v int); INSERT INTO t VALUES(2); SELECT * FROM t",
            "CCTDCZ",
            "I",
        ),
        ("INSERT INTO t VALUES(3); BEGIN; SELECT 1/0", "CCEZ", "E"),
        ("SELECT 2; COMMIT", "EZ", "E"),
        ("COMMIT; SELECT * FROM t", "CTDCZ", "I"),
        ("INSERT INTO t VALUES(4); COMMIT; SELECT (", "EZ", "I"),
        (
            "SET LOCAL lock_timeout = '2ms'; SHOW lock_timeout",
            "CTDCZ",
            "I",
        ),
        ("BEGIN; INSERT INTO t VALUES(5)", "CCZ", "T"),
    ] {
        write(&mut c, &[(b'Q', format!("{sql}\0").as_bytes())]).await;
        assert_eq!(
            read(&mut c, tags.as_bytes()).await,
            status.as_bytes(),
            "{sql}"
        );
    }
    drop(c);
    assert_eq!(
        session_exit(task).await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    let (mut c, task) = connect(db, pool).await;
    write(&mut c, &[(b'Q', b"SELECT * FROM t\0"), (b'X', b"")]).await;
    assert_eq!(read(&mut c, b"TDC").await, b"SELECT 1\0");
    read(&mut c, b"Z").await;
    session_exit(task).await.unwrap();
}

#[tokio::test]
async fn pipeline_portals_and_disconnect() {
    within(Duration::from_secs(10), "portal pipeline", exercise()).await;
}

async fn exercise() {
    let dir = tempfile::tempdir().unwrap();
    let mut local = vedb::Database::open(dir.path()).unwrap();
    local.execute("CREATE TABLE t(v int)").unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let budget = 1 << 20;
    let pool = Arc::new(Semaphore::new(budget));
    let (mut c, task) = connect(db.clone(), pool.clone()).await;
    let bind = (b'B', &b"\0put\0\0\0\0\x01\0\0\0\x011\0\0"[..]);
    let execute = (b'E', &b"\0\0\0\0\0"[..]);
    let sync = (b'S', &b""[..]);
    let unnamed = (b'B', &b"\0\0\0\0\0\0\0\0"[..]);
    write(
        &mut c,
        &[
            (b'P', b"put\0INSERT INTO t VALUES ($1)\0\0\0"),
            (b'D', b"Sput\0"),
            bind,
            execute,
            bind,
            execute,
            sync,
        ],
    )
    .await;
    assert_eq!(read(&mut c, b"1tn2C2CZ").await, b"I");
    write(
        &mut c,
        &[
            bind,
            execute,
            (b'B', b"\0put\0\0\0\0\x01\0\0\0\x01x\0\0"),
            bind,
            execute,
            sync,
        ],
    )
    .await;
    assert_eq!(read(&mut c, b"2CEZ").await, b"I");
    write(
        &mut c,
        &[
            (b'P', b"\0BEGIN\0\0\0"),
            unnamed,
            execute,
            sync,
            (b'P', b"scan\0SELECT * FROM t\0\0\0"),
            (b'B', b"p\0scan\0\0\0\0\0\0\x01\0\x01"),
            (b'D', b"Pp\0"),
            (b'E', b"p\0\0\0\0\x01"),
            (b'H', b""),
        ],
    )
    .await;
    assert_eq!(read(&mut c, b"12CZ").await, b"T");
    assert_eq!(read(&mut c, b"12TD").await, b"\0\x01\0\0\0\x04\0\0\0\x01");
    read(&mut c, b"s").await;
    write(
        &mut c,
        &[
            (b'C', b"Sscan\0"),
            sync,
            (b'E', b"p\0\0\0\0\0"),
            (b'C', b"Pp\0"),
            sync,
        ],
    )
    .await;
    assert_eq!(read(&mut c, b"3ZDC").await, b"SELECT 1\0");
    assert_eq!(read(&mut c, b"3Z").await, b"T");
    write(
        &mut c,
        &[
            (b'E', b"p\0\0\0\0\0"),
            sync,
            bind,
            sync,
            (b'P', b"\0ROLLBACK\0\0\0"),
            unnamed,
            execute,
            sync,
        ],
    )
    .await;
    assert_eq!(read(&mut c, b"EZ").await, b"E");
    assert_eq!(read(&mut c, b"EZ").await, b"E");
    assert_eq!(read(&mut c, b"12CZ").await, b"I");
    write(&mut c, &[bind, execute, execute, sync]).await;
    assert_eq!(read(&mut c, b"2CEZ").await, b"I");
    for message in [
        (b'P', &b"put\0SELECT 1\0\0\0"[..]),
        (b'D', b"Sunknown\0"),
        (b'D', b"Punknown\0"),
        (b'C', b"Xbad\0"),
        (b'B', b"missing"),
    ] {
        write(&mut c, &[message, sync]).await;
        assert_eq!(read(&mut c, b"EZ").await, b"I");
    }
    write(
        &mut c,
        &[
            (b'Q', b"SELECT 1\0"),
            (b'P', b"\0SELECT $1::int4\0\0\x01\0\0\0\x17"),
            (b'D', b"S\0"),
            (b'B', b"\0\0\0\0\0\x01\0\0\0\x012\0\0"),
            execute,
            sync,
        ],
    )
    .await;
    assert_eq!(read(&mut c, b"TDCZ1tT2DCZ").await, b"I");
    write(
        &mut c,
        &[
            bind,
            execute,
            (b'P', b"\0SELECT * FROM t\0\0\0"),
            unnamed,
            (b'E', b"\0\0\0\0\x01"),
            (b'H', b""),
        ],
    )
    .await;
    read(&mut c, b"2C12Ds").await;
    assert!(pool.available_permits() < budget);
    drop(c);
    assert_eq!(
        session_exit(task).await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert_eq!(pool.available_permits(), budget);
    let mut rows = db
        .execute_in(&mut Session::default(), "SELECT * FROM t")
        .await
        .unwrap();
    assert_eq!(rows.pull(&mut [0; 16]).unwrap(), 2);
}

#[tokio::test]
async fn typed_portal_formats_resume_and_runtime_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut local = vedb::Database::open(dir.path()).unwrap();
    for sql in [
        "create table t(a smallint,b text,c bytea,d bool)",
        r"insert into t values(3,'1','\x00ff',null)",
        "insert into t values(null,'bad','',true)",
    ] {
        local.execute(sql).unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let (mut client, task) = connect(db.clone(), Arc::new(Semaphore::new(1 << 20))).await;
    write(
        &mut client,
        &[
            (b'P', b"typed\0select * from t\0\0\0"),
            (b'B', b"p\0typed\0\0\0\0\0\0\x04\0\x01\0\0\0\x01\0\x01"),
            (b'D', b"Pp\0"),
            (b'E', b"p\0\0\0\0\x01"),
            (b'H', b""),
        ],
    )
    .await;
    assert_eq!(
        read(&mut client, b"12TD").await,
        b"\0\x04\0\0\0\x02\0\x03\0\0\0\x011\0\0\0\x02\0\xff\xff\xff\xff\xff"
    );
    read(&mut client, b"s").await;
    db.execute_in(&mut Session::default(), "insert into t values(4)")
        .await
        .unwrap();
    write(&mut client, &[(b'E', b"p\0\0\0\0\0"), (b'S', b"")]).await;
    assert_eq!(
        read(&mut client, b"D").await,
        b"\0\x04\xff\xff\xff\xff\0\0\0\x03bad\0\0\0\0\0\0\0\x01\x01"
    );
    assert_eq!(read(&mut client, b"C").await, b"SELECT 1\0");
    read(&mut client, b"Z").await;
    write(
        &mut client,
        &[(b'Q', b"begin\0"), (b'Q', b"select b::int from t\0")],
    )
    .await;
    let err = read(&mut client, b"CZT").await;
    assert_eq!(&err[..2], b"\0\x01");
    assert!(
        read(&mut client, b"E")
            .await
            .windows(6)
            .any(|s| s == b"C22P02")
    );
    assert_eq!(read(&mut client, b"Z").await, b"E");
    drop(client);
    assert!(session_exit(task).await.is_err());
}

#[tokio::test]
async fn revoked_access_rechecks_statement_portal_and_suspended_scan() {
    let dir = tempfile::tempdir().unwrap();
    let db = Server::Local(Arc::new(Mutex::new(
        vedb::Database::open(dir.path()).unwrap(),
    )));
    let mut owner = Session::default().authenticated(vedb::RoleId::new(1).unwrap());
    for sql in [
        "create table t(v int)",
        "insert into t values(1)",
        "insert into t values(2)",
        "grant all on t to public",
    ] {
        db.execute_in(&mut owner, sql).await.unwrap();
    }
    let mut reader = Session::default().authenticated(vedb::RoleId::new(2).unwrap());
    let pool = Arc::new(Semaphore::new(1 << 20));
    let mut extended = Extended::new(crate::locks::Locks::new(
        crate::locks::Manager::default(),
        1,
    ));
    let (writer, _peer) = tokio::io::duplex(8192);
    let mut conn: Connection = BufWriter::new(Box::new(writer));
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let bind = (b'B', &b"p\0s\0\0\0\0\0\0\0"[..]);
    let insert = (b'B', &b"i\0w\0\0\0\0\0\0\0"[..]);
    let execute = (b'E', &b"p\0\0\0\0\x01"[..]);
    for msg in [
        (b'P', &b"s\0select * from t\0\0\0"[..]),
        (b'P', b"w\0insert into t values (3)\0\0\0"),
        bind,
        insert,
        execute,
    ] {
        assert!(
            extended
                .process(&mut conn, &db, &mut reader, &pool, msg, &rx)
                .await
                .is_ok()
        );
    }
    db.execute_in(&mut owner, "revoke all on t from public")
        .await
        .unwrap();
    for msg in [
        (b'D', &b"Ss\0"[..]),
        (b'D', b"Pp\0"),
        (b'B', b"q\0s\0\0\0\0\0\0\0"),
        (b'B', b"j\0w\0\0\0\0\0\0\0"),
        execute,
        (b'E', b"i\0\0\0\0\0"),
    ] {
        let Err(Failure::Sql(e)) = extended
            .process(&mut conn, &db, &mut reader, &pool, msg, &rx)
            .await
        else {
            panic!("authorized after revoke")
        };
        assert_eq!(e.code, "42501");
    }
    extended.sync(&db, &mut reader).await.unwrap();
    let mut set = db.execute_in(&mut owner, "select * from t").await.unwrap();
    assert_eq!(set.pull(&mut [0; 8]).unwrap(), 2);

    // Followers can apply drop/recreate despite local portal locks.
    db.execute_in(&mut owner, "grant select on t to public")
        .await
        .unwrap();
    assert!(
        extended
            .process(&mut conn, &db, &mut reader, &pool, bind, &rx)
            .await
            .is_ok()
    );
    for sql in [
        "drop table t",
        "create table t(v int)",
        "grant select on t to public",
    ] {
        db.execute_in(&mut owner, sql).await.unwrap();
    }
    let Err(Failure::Sql(e)) = extended
        .process(&mut conn, &db, &mut reader, &pool, execute, &rx)
        .await
    else {
        panic!("authorized stale portal")
    };
    assert_eq!(e.code, "42501");
}

#[tokio::test]
async fn suspended_operators_hold_workspace_until_eof_or_close() {
    for finish in [false, true] {
        check_workspace("SELECT * FROM t ORDER BY v", 128, finish).await;
        check_workspace("SELECT v,count(*) FROM t GROUP BY v", 320, finish).await;
        check_workspace(
            "SELECT v,count(*) FROM t GROUP BY v ORDER BY v",
            448,
            finish,
        )
        .await;
    }
}

async fn check_workspace(query: &str, kib: usize, finish: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut local = vedb::Database::open(dir.path()).unwrap();
    local.execute("CREATE TABLE t(v int)").unwrap();
    for n in [2, 1] {
        local
            .execute(&format!("insert into t values({n})"))
            .unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let budget = 1 << 20;
    let pool = Arc::new(Semaphore::new(budget));
    let (mut c, task) = connect(db, pool.clone()).await;
    let pressure = pool.try_acquire_many(768 * 1024).unwrap();
    let simple = format!("{query}\0");
    write(&mut c, &[(b'Q', simple.as_bytes())]).await;
    assert!(read(&mut c, b"E").await.windows(6).any(|s| s == b"C53300"));
    assert_eq!(read(&mut c, b"Z").await, b"I");
    drop(pressure);
    let parse = format!("s\0{query} LIMIT 2\0\0\0");
    write(
        &mut c,
        &[
            (b'Q', b"BEGIN\0"),
            (b'P', parse.as_bytes()),
            (b'B', b"p\0s\0\0\0\0\0\0\0"),
            (b'E', b"p\0\0\0\0\x01"),
            (b'S', b""),
        ],
    )
    .await;
    assert_eq!(read(&mut c, b"CZ12DsZ").await, b"T");
    let held = pool.available_permits();
    assert!(held <= budget - kib * 1024);
    if finish {
        // A suspension at the SQL LIMIT still holds the operators until EOF.
        write(&mut c, &[(b'E', b"p\0\0\0\0\x01"), (b'S', b"")]).await;
        assert_eq!(read(&mut c, b"DsZ").await, b"T");
        assert_eq!(pool.available_permits(), held);
        write(&mut c, &[(b'E', b"p\0\0\0\0\0"), (b'S', b"")]).await;
        assert_eq!(read(&mut c, b"CZ").await, b"T");
        assert_eq!(pool.available_permits(), held + kib * 1024);
    }
    write(&mut c, &[(b'C', b"Pp\0"), (b'S', b"")]).await;
    assert_eq!(read(&mut c, b"3Z").await, b"T");
    assert!(pool.available_permits() >= held + kib * 1024);
    write(&mut c, &[(b'X', b"")]).await;
    session_exit(task).await.unwrap();
    assert_eq!(pool.available_permits(), budget);
}

#[test]
fn discovery_text_parameter_validates_frame_and_encoding() {
    for format in [0, 1] {
        let bytes = [0, 1, 0, format, 0, 1, 0, 0, 0, 3, b'a', b'b', b'c'];
        for end in 0..bytes.len() {
            assert!(Frame(&bytes[..end]).texts(1).is_err());
        }
        assert_eq!(Frame(&bytes).texts(1).unwrap(), [Some("abc".into())]);
    }
    assert_eq!(
        Frame(&[0, 0, 0, 1, 255, 255, 255, 255]).texts(1).unwrap(),
        [None]
    );
    assert_eq!(Frame(&[0, 0, 0, 0]).texts(1).unwrap_err().code, "08P01");
    for byte in [0, 255] {
        assert_eq!(
            Frame(&[0, 0, 0, 1, 0, 0, 0, 1, byte])
                .texts(1)
                .unwrap_err()
                .code,
            "22021"
        );
    }
}

#[tokio::test]
async fn savepoint_rollback_closes_only_child_portals() {
    within(Duration::from_secs(10), "savepoint portals", async {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Server::Local(Arc::new(Mutex::new(
            vedb::Database::open(dir.path()).unwrap(),
        ))));
        let (mut c, task) = connect(db, Arc::new(Semaphore::new(1 << 20))).await;
        write(
            &mut c,
            &[
                (b'Q', b"BEGIN\0"),
                (b'P', b"q\0SELECT 1\0\0\0"),
                (b'B', b"old\0q\0\0\0\0\0\0\0"),
                (b'S', b""),
                (b'Q', b"SAVEPOINT s\0"),
                (b'B', b"new\0q\0\0\0\0\0\0\0"),
                (b'S', b""),
                // No Sync before resuming the named portals. Execute must
                // invalidate the child immediately.
                (b'P', b"\0ROLLBACK TO s\0\0\0"),
                (b'B', &[0; 8]),
                (b'E', &[0; 5]),
                (b'D', b"Pold\0"),
                (b'E', b"new\0\0\0\0\0"),
                (b'S', b""),
                (b'Q', b"ROLLBACK TO s\0"),
                (b'E', b"old\0\0\0\0\0"),
                (b'S', b""),
                (b'X', b""),
            ],
        )
        .await;
        assert_eq!(read(&mut c, b"CZ12ZCZ2Z12CTEZCZDCZ").await, b"T");
        session_exit(task).await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn discovery_binds_mixed_text_formats_in_position_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(
        vedb::Database::open(dir.path()).unwrap(),
    ))));
    let (mut c, task) = connect(db, Arc::new(Semaphore::new(1 << 20))).await;
    write(&mut c,&[
        (b'Q',b"CREATE TABLE t(v int)\0"),
        (b'P',b"q\0select relname from pg_class c join pg_namespace n on n.oid=c.relnamespace where c.relname=$2 and n.nspname=$1\0\0\x02\0\0\x04\x13\0\0\0\0"),
        (b'D',b"Sq\0"),
        (b'B',b"\0q\0\0\x02\0\0\0\x01\0\x02\0\0\0\x06public\0\0\0\x01t\0\0"),
        (b'E',b"\0\0\0\0\0"),
        (b'S',b""),
    ]).await;
    assert_eq!(read(&mut c, b"CZ1t").await, b"\0\x02\0\0\x04\x13\0\0\0\x13");
    assert_eq!(read(&mut c, b"T2D").await, b"\0\x01\0\0\0\x01t");
    assert_eq!(read(&mut c, b"CZ").await, b"I");
    write(&mut c, &[(b'X', b"")]).await;
    session_exit(task).await.unwrap();
}

#[tokio::test]
async fn discovery_rejects_bad_signatures_and_format_counts() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(
        vedb::Database::open(dir.path()).unwrap(),
    ))));
    let (mut c, task) = connect(db, Arc::new(Semaphore::new(1 << 20))).await;
    let single = "select relname from pg_class where relname=$1";
    let pair = "select slot_name from pg_replication_slots where database=$1 and plugin=$2";
    let triple = "select slot_name from pg_replication_slots where database=$1 and plugin=$2 and slot_name=$3";
    for (sql, oids, ok) in [
        ("select 1", vec![23, 23], false),
        (single, vec![25, 25], false),
        (pair, vec![25, 23], false),
        (pair, vec![25, 1043], true),
        (triple, vec![25, 25, 25], true),
        (triple, vec![25, 25, 25, 25], false),
    ] {
        let mut frame = format!("\0{sql}\0").into_bytes();
        frame.extend((oids.len() as u16).to_be_bytes());
        for oid in oids {
            frame.extend(u32::to_be_bytes(oid));
        }
        write(&mut c, &[(b'P', &frame), (b'S', b"")]).await;
        if ok {
            read(&mut c, b"1Z").await;
        } else {
            let error = read(&mut c, b"E").await;
            assert!(error.windows(6).any(|s| s == b"C0A000"));
            read(&mut c, b"Z").await;
        }
    }
    write(&mut c, &[(b'X', b"")]).await;
    session_exit(task).await.unwrap();
    assert_eq!(
        Frame(&[0, 1, 0, 2, 0, 1]).texts(1).unwrap_err().code,
        "22023"
    );
    assert_eq!(
        Frame(&[0, 2, 0, 0, 0, 0, 0, 1, 255, 255, 255, 255])
            .texts(1)
            .unwrap_err()
            .code,
        "08P01"
    );
    assert_eq!(
        Frame(&[0, 1, 0, 1, 0, 2, 255, 255, 255, 255, 255, 255, 255, 255])
            .texts(2)
            .unwrap(),
        [None, None]
    );
}

#[test]
fn catalog_binary_input_checks_shape_and_element_width() {
    let ints = [1i32, 0, 23, 2, 1, 4, 42, 4, 7];
    let encoded = ints
        .into_iter()
        .flat_map(i32::to_be_bytes)
        .collect::<Vec<_>>();
    for end in 0..encoded.len() {
        assert!(binary_catalog_value(&encoded[..end], 1007).is_err());
    }
    assert_eq!(binary_catalog_value(&encoded, 1007).unwrap(), "{42,7}");
    assert_eq!(
        binary_catalog_value(&encoded, 1028).unwrap_err().code,
        "22P03"
    );
    assert_eq!(binary_catalog_value(&[0, 0, 0, 1], 26).unwrap(), "1");
    assert_eq!(binary_catalog_value(&[0, 1], 21).unwrap(), "1");
    assert!(binary_catalog_value(&[0, 1], 23).is_err());
}

#[test]
fn catalog_binary_scalars_enforce_postgres_widths() {
    for (ty, bytes, expected) in [
        (16, vec![0], "false"),
        (16, vec![1], "true"),
        (16, vec![255], "true"),
        (21, i16::MIN.to_be_bytes().to_vec(), "-32768"),
        (23, (-42i32).to_be_bytes().to_vec(), "-42"),
        (20, i64::MAX.to_be_bytes().to_vec(), "9223372036854775807"),
        (2205, u32::MAX.to_be_bytes().to_vec(), "4294967295"),
        (26, u32::MAX.to_be_bytes().to_vec(), "4294967295"),
    ] {
        assert_eq!(binary_catalog_value(&bytes, ty).unwrap(), expected);
        for n in 0..bytes.len() {
            assert_eq!(
                binary_catalog_value(&bytes[..n], ty).unwrap_err().code,
                "22P03"
            );
        }
        let mut long = bytes;
        long.push(0);
        assert_eq!(binary_catalog_value(&long, ty).unwrap_err().code, "22P03");
    }
}

#[test]
fn catalog_binary_arrays_preserve_nulls_quoting_and_bounds() {
    use vedb::sql::{Scalar, Type};
    let encode = |words: &[i32]| {
        words
            .iter()
            .flat_map(|n| n.to_be_bytes())
            .collect::<Vec<_>>()
    };
    let data = encode(&[1, 1, 23, 3, 1, 4, -42, -1, 4, 0]);
    assert_eq!(binary_catalog_value(&data, 1007).unwrap(), "{-42,NULL,0}");
    assert_eq!(
        Scalar::Text("{-42,NULL,0}".into()).binary(Type::Int4Array),
        data
    );
    assert_eq!(
        Scalar::Text("{}".into()).binary(Type::Int4Array),
        encode(&[0, 0, 23])
    );
    assert_eq!(
        Scalar::Text("2 1".into()).binary(Type::OidVector),
        encode(&[1, 0, 26, 2, 0, 4, 2, 4, 1])
    );
    for (slot, value) in [(0, 2), (1, 2), (2, 26), (3, -1), (3, 257), (4, 0)] {
        let mut invalid = data.clone();
        invalid[4 * slot..4 * slot + 4].copy_from_slice(&i32::to_be_bytes(value));
        assert_eq!(
            binary_catalog_value(&invalid, 1007).unwrap_err().code,
            "22P03"
        );
    }
    let mut text = encode(&[1, 1, 25, 4, 1, 0, -1, 4]);
    text.extend(b"NULL");
    text.extend(3i32.to_be_bytes());
    text.extend(b"a,b");
    let values = binary_catalog_value(&text, 1009).unwrap();
    assert_eq!(values, r#"{"",NULL,"NULL","a,b"}"#);
    assert_eq!(Scalar::Text(values).binary(Type::TextArray), text);
}

#[test]
fn mixed_catalog_bind_decodes_binary_values_and_nulls_at_their_slots() {
    let mut bytes = vec![0, 3, 0, 1, 0, 0, 0, 1, 0, 3];
    bytes.extend(4i32.to_be_bytes());
    bytes.extend(42i32.to_be_bytes());
    bytes.extend(1i32.to_be_bytes());
    bytes.push(b'x');
    bytes.extend((-1i32).to_be_bytes());
    for end in 0..bytes.len() {
        assert!(Frame(&bytes[..end]).catalog_values(&[23, 25, 16]).is_err());
    }
    let mut frame = Frame(&bytes);
    assert_eq!(
        frame.catalog_values(&[23, 25, 16]).unwrap(),
        [Some("42".into()), Some("x".into()), None]
    );
    frame.finish().unwrap();
    let encode = |words: &[i32]| {
        words
            .iter()
            .flat_map(|n| n.to_be_bytes())
            .collect::<Vec<_>>()
    };
    let mut small = encode(&[1, 0, 21, 1, 1, 2]);
    small.extend((-3i16).to_be_bytes());
    assert_eq!(binary_catalog_value(&small, 1005).unwrap(), "{-3}");
    let mut varchar = encode(&[1, 0, 1043, 1, 1, 1]);
    varchar.push(0);
    assert_eq!(
        binary_catalog_value(&varchar, 1015).unwrap_err().code,
        "22P03"
    );
    *varchar.last_mut().unwrap() = b'a';
    assert_eq!(binary_catalog_value(&varchar, 1015).unwrap(), r#"{"a"}"#);
    assert!(Query::prepare_typed("select $1 from (select 1 as x) v", &[99999]).is_err());
    assert!(
        Query::prepare("select 1", None)
            .unwrap()
            .0
            .catalog_types()
            .is_none()
    );
}

#[test]
fn catalog_bind_single_binary_format_applies_to_every_parameter() {
    let mut bytes = vec![0, 1, 0, 1, 0, 2];
    for n in [42i32, -3] {
        bytes.extend(4i32.to_be_bytes());
        bytes.extend(n.to_be_bytes());
    }
    assert_eq!(
        Frame(&bytes).catalog_values(&[23, 23]).unwrap(),
        [Some("42".into()), Some("-3".into())]
    );
}

#[tokio::test]
async fn catalog_parse_limits_and_inference_preserve_sync() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(
        vedb::Database::open(dir.path()).unwrap(),
    ))));
    let (mut c, task) = connect(db, Arc::new(Semaphore::new(1 << 20))).await;
    for (count, last, code) in [
        (65u16, 65, None),
        (64, 64, Some(b"1Z".as_slice())),
        (2, 1, None),
        (1, 2, Some(b"1Z")),
    ] {
        let mut frame =
            format!("\0select ${last}::int from (select 1 as x) v where v.x=$1\0").into_bytes();
        frame.extend(count.to_be_bytes());
        for _ in 0..count {
            frame.extend(23u32.to_be_bytes())
        }
        write(&mut c, &[(b'P', &frame), (b'S', b"")]).await;
        if let Some(tags) = code {
            assert_eq!(read(&mut c, tags).await, b"I");
        } else {
            let reply = read(&mut c, b"E").await;
            let state = if count == 65 { b"C0A000" } else { b"C08P01" };
            assert!(reply.windows(6).any(|s| s == state));
            assert_eq!(read(&mut c, b"Z").await, b"I");
        }
    }
    let mut parse = b"\0select relname from pg_class where oid=$1::regclass\0\0\x01".to_vec();
    parse.extend(2205u32.to_be_bytes());
    write(&mut c, &[(b'P', &parse), (b'S', b"")]).await;
    assert_eq!(read(&mut c, b"1Z").await, b"I");
    write(&mut c, &[(b'X', b"")]).await;
    session_exit(task).await.unwrap();
}

#[test]
fn catalog_bind_keeps_per_parameter_formats_after_a_binary_null() {
    // All four parameters have the same type. Only their format codes
    // determine whether the payload is a decimal string or a network integer.
    let mut bytes = vec![0, 4, 0, 0, 0, 1, 0, 1, 0, 0, 0, 4];
    bytes.extend(2i32.to_be_bytes());
    bytes.extend(b"17");
    bytes.extend((-1i32).to_be_bytes());
    bytes.extend(4i32.to_be_bytes());
    bytes.extend((-42i32).to_be_bytes());
    bytes.extend(1i32.to_be_bytes());
    bytes.push(b'0');
    let mut frame = Frame(&bytes);
    assert_eq!(
        frame.catalog_values(&[23; 4]).unwrap(),
        [
            Some("17".into()),
            None,
            Some("-42".into()),
            Some("0".into())
        ]
    );
    frame.finish().unwrap();
}
