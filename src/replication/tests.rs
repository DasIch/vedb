use super::*;
use tokio::io::DuplexStream;

async fn frame(client: &mut DuplexStream, expected: u8) -> Vec<u8> {
    let tag = client.read_u8().await.unwrap();
    let size = client.read_u32().await.unwrap();
    assert!((4..=8192).contains(&size));
    let mut body = vec![0; size as usize - 4];
    client.read_exact(&mut body).await.unwrap();
    assert_eq!(tag, expected, "{body:?}");
    body
}

async fn command(client: &mut DuplexStream, query: &str) {
    send(client, b'Q', format!("{query}\0").as_bytes())
        .await
        .unwrap();
}

async fn result(client: &mut DuplexStream) -> Vec<u8> {
    frame(client, b'T').await;
    let data = frame(client, b'D').await;
    frame(client, b'C').await;
    data
}

async fn control_row(db: &Server, session: &mut Session, sql: &str) -> Vec<u8> {
    let (socket, mut client) = tokio::io::duplex(8192);
    let mut conn: Connection = BufWriter::new(Box::new(socket));
    let request = control(sql, session).unwrap();
    assert!(
        execute_control(&mut conn, db, session, request)
            .await
            .is_ok(),
        "{sql}"
    );
    conn.flush().await.unwrap();
    result(&mut client).await
}

#[tokio::test]
async fn pgoutput_roundtrip() {
    // Activation is process-wide. Isolate it from concurrently running databases.
    if std::env::var_os("VEDB_ROUNDTRIP_CHILD").is_none() {
        let exe = std::env::current_exe().unwrap();
        let out = crate::auth::tests::bounded_probe(
            std::process::Command::new(&exe)
                .env("VEDB_ROUNDTRIP_CHILD", "1")
                .env("VEDB_ACTIVATE_LOGICAL_READER", &exe)
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ]),
            Duration::from_secs(30),
        )
        .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    timeout(Duration::from_secs(15), roundtrip()).await.unwrap();
}

async fn roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let db = Server::Local(Arc::new(Mutex::new(Database::open(dir.path()).unwrap())));
    let role = vedb::RoleId::new(1).unwrap();
    let mut admin = Session::default().administrator(role);
    db.execute_in(&mut admin, "create table items(id int primary key, v text)")
        .await
        .unwrap();
    let mut query = db
        .execute_in(&mut admin, "select oid from pg_class where relname='items'")
        .await
        .unwrap();
    let mut rows = [vec![]];
    assert_eq!(query.pull_rows(&mut rows).unwrap(), Some(1));
    let oid = rows[0][0].text().parse().unwrap();
    drop(query);
    let created = control_row(&db, &mut admin, "SELECT * FROM vedb_create_logical_slot()").await;
    let size = u32::from_be_bytes(created[2..6].try_into().unwrap()) as usize;
    let name = std::str::from_utf8(&created[6..6 + size]).unwrap();
    let slot = name.strip_prefix("vedb_").unwrap().parse().unwrap();
    let p = Arc::new(Publication {
        slot,
        name: "pub".into(),
        tables: [(oid, "items".into())].into(),
    });
    let mut reader = Session::default().authenticated(role);
    reader.set_login("owner", "postgres", Some(p.clone()));
    let snapshot = control_row(&db, &mut reader, "SELECT * FROM vedb_slot_snapshot()").await;
    assert!(snapshot[6..].starts_with(b"0/"));
    db.execute_in(&mut reader, "commit").await.unwrap();
    for sql in [
        "begin",
        "insert into items values(7,'hello')",
        "insert into items values(8,'hello')",
        "commit",
    ] {
        db.execute_in(&mut admin, sql).await.unwrap();
    }
    let (socket, mut client) = tokio::io::duplex(8192);
    let pool = tokio::sync::Semaphore::new(4 << 20);
    let server = serve(
        BufWriter::new(Box::new(socket)),
        &db,
        reader,
        &pool,
        p.clone(),
        42,
    );
    let probe = async {
        ready(&mut client).await;
        command(&mut client, "IDENTIFY_SYSTEM").await;
        assert!(result(&mut client).await.ends_with(b"postgres"));
        frame(&mut client, b'Z').await;
        command(&mut client, "BEGIN").await;
        frame(&mut client, b'C').await;
        assert_eq!(frame(&mut client, b'Z').await, b"T");
        for sql in [
            "select pg_is_in_recovery()",
            "SELECT puballtables FROM pg_publication WHERE pubname = 'pub'",
        ] {
            command(&mut client, sql).await;
            assert_eq!(result(&mut client).await, b"\0\x01\0\0\0\x01f");
            frame(&mut client, b'Z').await;
        }
        command(&mut client, "COMMIT").await;
        frame(&mut client, b'C').await;
        assert_eq!(frame(&mut client, b'Z').await, b"I");
        command(&mut client,&format!(r#"START_REPLICATION SLOT "{name}" LOGICAL 0/0 ("proto_version" '1', "publication_names" 'pub')"#)).await;
        assert_eq!(frame(&mut client, b'W').await, [0; 3]);
        let mut position = 0;
        for tag in b"BRIIC" {
            let data = frame(&mut client, b'd').await;
            assert_eq!(data[0], b'w');
            assert_eq!(data[25], *tag);
            let at = u64::from_be_bytes(data[1..9].try_into().unwrap());
            if *tag == b'B' {
                position = at;
                assert_eq!(&data[42..], &(at as u32 + 3).to_be_bytes());
            }
            assert_eq!(at, position);
            if *tag == b'I' {
                assert!(data.ends_with(b"hello"));
            }
        }
        let mut status = [0; 34];
        status[0] = b'r';
        status[9..17].copy_from_slice(&position.to_be_bytes());
        status[33] = 1;
        send(&mut client, b'd', &status).await.unwrap();
        let reply = frame(&mut client, b'd').await;
        assert_eq!(reply[0], b'k');
        assert_eq!(reply[17], 0);
        send(&mut client, b'c', &[]).await.unwrap();
        frame(&mut client, b'c').await;
        frame(&mut client, b'C').await;
        frame(&mut client, b'Z').await;
        send(&mut client, b'X', &[]).await.unwrap();
        position
    };
    let (done, position) = tokio::join!(server, probe);
    done.unwrap();
    let info = db
        .execute_in(&mut admin, SlotRequest::Poll(slot))
        .await
        .unwrap();
    assert_eq!(info.slot.as_ref().unwrap().acknowledged, position);
    let drop = format!("SELECT vedb_drop_logical_slot('{name}')");
    assert!(control_row(&db, &mut admin, &drop).await.ends_with(b"t"));
    assert!(
        db.execute_in(&mut admin, SlotRequest::Poll(slot))
            .await
            .is_err()
    );
}

async fn ready(client: &mut DuplexStream) {
    for tag in b"RSSSSZ" {
        frame(client, *tag).await;
    }
}

#[derive(Default)]
struct Window {
    second_poll: Arc<tokio::sync::Notify>,
    last_poll: Option<Instant>,
    acknowledgments: Vec<u64>,
}

impl SlotSource for &mut Window {
    async fn request(&mut self, req: SlotRequest) -> io::Result<Option<Box<SlotReply>>> {
        match req {
            SlotRequest::Inspect(_) => (),
            SlotRequest::Stream(_, after) => {
                if let Some(last) = self.last_poll {
                    assert!(last.elapsed() >= Duration::from_millis(95), "busy poll");
                    self.second_poll.notify_one();
                }
                if after == 10 {
                    self.last_poll = Some(Instant::now());
                }
            }
            SlotRequest::Feedback(_, at) => {
                self.acknowledgments.push(at);
                return Ok(None);
            }
            _ => panic!("unexpected slot operation"),
        }
        Ok(Some(Box::new(SlotReply {
            id: 777,
            through: 10,
            acknowledged: 5,
            restart: 6,
            pinned_bytes: 0,
            batches: vec![],
        })))
    }
}

fn start_at(position: u64) -> String {
    format!(
        r#"START_REPLICATION SLOT "vedb_777" LOGICAL 0/{position:X} ("proto_version" '1', "publication_names" 'pub')"#
    )
}

async fn exchange(commands: &[&str], expected: &[u8], memory: usize) {
    let (socket, mut client) = tokio::io::duplex(8192);
    let pool = tokio::sync::Semaphore::new(memory);
    let publication = Arc::new(Publication {
        slot: 777,
        name: "pub".into(),
        tables: Default::default(),
    });
    let mut window = Window::default();
    let server = run(
        BufWriter::new(Box::new(socket)),
        &pool,
        publication,
        1,
        &mut window,
    );
    let probe = async {
        if memory > 0 {
            ready(&mut client).await;
            let (last, prefix) = commands.split_last().unwrap();
            for sql in prefix {
                command(&mut client, sql).await;
                frame(&mut client, b'C').await;
                frame(&mut client, b'Z').await;
            }
            command(&mut client, last).await;
        }
        if expected == b"COPY" {
            frame(&mut client, b'W').await;
            // A malformed status must stop COPY, not return to query mode.
            send(&mut client, b'd', &[]).await.unwrap();
            let error = frame(&mut client, b'E').await;
            assert!(error.windows(5).any(|s| s == b"55000"));
        } else {
            let error = frame(&mut client, b'E').await;
            assert!(error.windows(5).any(|s| s == expected), "{error:?}");
        }
    };
    timeout(Duration::from_secs(2), async {
        tokio::join!(server, probe).0.unwrap()
    })
    .await
    .unwrap();
    assert_eq!(pool.available_permits(), memory);
}

#[tokio::test]
async fn pgoutput_rejects_invalid_transitions_and_out_of_window_starts() {
    assert_eq!(CONTROL_BYTES, 16 << 10);
    assert_eq!(COPY_BYTES, 3 << 20);
    let memory = (CONTROL_BYTES + COPY_BYTES) as usize;
    {
        let _busy = Active::acquire(777).unwrap();
        exchange(&[&start_at(5)], b"55006", memory).await;
    }
    exchange(&[], b"53300", 0).await;
    exchange(&[&start_at(5)], b"53300", memory - 1).await;
    for sql in ["COMMIT", &start_at(4), &start_at(11)] {
        exchange(&[sql], b"0A000", memory).await;
    }
    for sql in ["BEGIN", "IDENTIFY_SYSTEM", &start_at(5)] {
        exchange(&["BEGIN", sql], b"0A000", memory).await;
    }
    for at in [0, 5, 10] {
        exchange(&[&start_at(at)], b"COPY", memory).await;
    }
}

#[tokio::test]
async fn pgoutput_suppresses_duplicate_feedback_and_backs_off_when_idle() {
    let (socket, mut client) = tokio::io::duplex(8192);
    let mut conn: Connection = BufWriter::new(Box::new(socket));
    let p = Arc::new(Publication {
        slot: 778,
        name: "pub".into(),
        tables: Default::default(),
    });
    let mut window = Window::default();
    let second_poll = window.second_poll.clone();
    let mut source = &mut window;
    let probe = async {
        second_poll.notified().await;
        for at in [5u64, 8, 8, 6] {
            let mut status = [0; 34];
            status[0] = b'r';
            status[9..17].copy_from_slice(&at.to_be_bytes());
            send(&mut client, b'd', &status).await.unwrap();
        }
        send(&mut client, b'c', &[]).await.unwrap();
    };
    timeout(Duration::from_secs(3), async {
        tokio::join!(copy(&mut conn, &mut source, &p, 10, 5), probe)
            .0
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(window.acknowledgments, [8]);
    assert!(window.last_poll.is_some());
}

#[tokio::test]
async fn pgoutput_wraps_transaction_ids_and_uses_postgres_epoch() {
    let (socket, mut client) = tokio::io::duplex(8192);
    let mut conn: Connection = BufWriter::new(Box::new(socket));
    let p = Publication {
        slot: 779,
        name: "pub".into(),
        tables: Default::default(),
    };
    let in_micros = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH + Duration::from_secs(946684800))
            .unwrap()
            .as_micros() as i64
    };
    let before = in_micros();
    let slot = SlotReply {
        id: 779,
        through: u64::from(u32::MAX) - 2,
        acknowledged: 0,
        restart: 1,
        pinned_bytes: 0,
        batches: vec![],
    };
    timeout(Duration::from_secs(2), async {
        transaction(&mut conn, &slot, &p).await.unwrap();
        let data = frame(&mut client, b'd').await;
        assert_eq!(&data[42..], &3u32.to_be_bytes());
        let time = i64::from_be_bytes(data[17..25].try_into().unwrap());
        assert!((before..=in_micros()).contains(&time));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pgoutput_rejects_malformed_copy_done_and_expired_peer() {
    let (socket, mut client) = tokio::io::duplex(8192);
    let mut conn: Connection = BufWriter::new(Box::new(socket));
    let mut interval = tokio::time::interval(Duration::from_secs(5));
    let next = Instant::now() + Duration::from_secs(1);
    send(&mut client, b'c', b"extra").await.unwrap();
    assert!(
        matches!(wait_peer(&mut conn,1,next,&mut interval,Instant::now()).await,Err(e) if e.kind()==ErrorKind::TimedOut)
    );
    assert!(
        matches!(wait_peer(&mut conn,1,next,&mut interval,next).await,Err(e) if e.to_string()=="expected CopyData")
    );
}

#[tokio::test]
async fn pgoutput_rejects_malformed_command_envelopes() {
    for (tag, body) in [(b'X', &b"extra"[..]), (b'Q', b""), (b'P', b"BEGIN\0")] {
        let (socket, mut client) = tokio::io::duplex(8192);
        let pool = tokio::sync::Semaphore::new(CONTROL_BYTES as usize);
        let publication = Arc::new(Publication {
            slot: 780,
            name: "pub".into(),
            tables: Default::default(),
        });
        let mut window = Window::default();
        send(&mut client, tag, body).await.unwrap();
        let server = run(
            BufWriter::new(Box::new(socket)),
            &pool,
            publication,
            1,
            &mut window,
        );
        let error = timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.to_string(), "expected replication command");
    }
}
