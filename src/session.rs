use super::*;

// Account for parser scratch, typed projections, bytea expansion and wire frames.
fn request_bytes(length: u32) -> u32 {
    192 * 1024 + 8 * length
}

pub(super) async fn session(
    socket: TcpStream,
    db: Shared,
    replica: bool,
    pool: Arc<tokio::sync::Semaphore>,
    logins: Arc<tokio::sync::Semaphore>,
    auth: Option<Arc<auth::Auth>>,
    locks: locks::Manager,
) -> io::Result<()> {
    let Some((mut conn, database, client, role)) = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        negotiate(socket, auth.as_deref()),
    )
    .await
    .map_err(|_| io::ErrorKind::TimedOut)??
    else {
        return Ok(());
    };
    let Ok(_slot) = logins.try_acquire() else {
        return reject(&mut conn, b"SFATAL\0C53300\0Mtoo many connections\0\0").await;
    };
    let admitted = match &*db {
        Server::Cluster(cluster) => cluster.connect(replica, database.clone()).await,
        Server::Local(local) => Some(local.lock().await.connect(&database)),
    };
    let Some(resolved) = admitted else {
        let error: &[u8] = if replica {
            b"SFATAL\0C57P03\0Mreplica unavailable\0\0"
        } else {
            b"SFATAL\0C57P03\0Mprimary unavailable, requires Raft quorum and completed membership\0\0"
        };
        send(&mut conn, b'E', error).await?;
        return conn.flush().await;
    };
    let Some(mut state) = resolved else {
        return reject(&mut conn, b"SFATAL\0C3D000\0Mdatabase does not exist\0\0").await;
    };
    let publication = role
        .as_ref()
        .and_then(|r| r.publication.clone())
        .filter(|_| database == "postgres");
    state.set_login(&client.user, &database, publication.clone());
    if let Some(identity) = role {
        if identity.streaming {
            let Some(publication) = publication.filter(|_| !replica) else {
                return reject(
                    &mut conn,
                    b"SFATAL\0C28000\0Mlogical replication requires primary\0\0",
                )
                .await;
            };
            let system = auth.as_ref().unwrap().system_id();
            return replication::serve(
                conn,
                &db,
                state.authenticated(identity.role),
                &pool,
                publication,
                system,
            )
            .await;
        }
        state.set_roles(identity.roles);
        state = if identity.admin {
            state.administrator(identity.role)
        } else {
            state.authenticated(identity.role)
        };
    }
    state.set_temp_pool(pool.clone());
    serve(conn, &db, &mut state, pool, locks, auth, client).await
}

async fn serve(
    mut conn: Connection,
    db: &Shared,
    state: &mut Session,
    pool: Arc<tokio::sync::Semaphore>,
    locks: locks::Manager,
    auth: Option<Arc<auth::Auth>>,
    client: locks::Client,
) -> io::Result<()> {
    let (backend, key) = cancel::Backend::register()?;
    startup(&mut conn).await?;
    send(&mut conn, b'K', &key).await?;
    let mut extended =
        extended::Extended::new(locks::Locks::new(locks, backend.pid()).with_auth(auth));
    extended.locks.register(state, client);
    let result = messages(conn, db, state, pool, &mut extended, backend).await;
    // Keep listener grants until a disconnect's provisional writes are hidden.
    if state.status() != b'I' {
        let _ = db.execute_in(state, "ROLLBACK").await;
    }
    result
}

async fn messages(
    mut conn: Connection,
    db: &Shared,
    state: &mut Session,
    pool: Arc<tokio::sync::Semaphore>,
    extended: &mut extended::Extended,
    backend: cancel::Backend,
) -> io::Result<()> {
    let mut ready = true;
    loop {
        if ready {
            extended.locks.idle(state);
            send(&mut conn, b'Z', &[state.status()]).await?;
            conn.flush().await?;
            ready = false;
        }
        let mut input = (&mut extended.locks.pending).chain(&mut conn);
        let tag = input.read_u8().await?;
        let length = input.read_u32().await?;
        if tag == b'X' && length == 4 {
            return Ok(());
        }
        if !(4..=1024 * 1024).contains(&length) {
            return Err(io::Error::other("invalid query length"));
        }
        let len = length - 4;
        // Wire body, owned dispatch copy and lowercase parser scratch,
        // plus a page image, redo and streaming response batch. Retain
        // through gate waits and slow writes. Reject before reading the body.
        let Ok(_credit) = pool.try_acquire_many(request_bytes(len)) else {
            send(
                &mut conn,
                b'E',
                b"SFATAL\0C53300\0Mforeground memory exhausted\0\0",
            )
            .await?;
            return conn.flush().await;
        };
        let mut body = vec![0; len as usize];
        input.read_exact(&mut body).await?;
        let pending = &mut extended.locks.pending;
        if pending.position() != 0 {
            let read = pending.position() as usize;
            pending.get_mut().drain(..read);
            pending.set_position(0);
        }
        if extended.skipping && tag != b'S' {
            continue;
        }
        if let Some(p) = state.publication() {
            state.set_slot_active(replication::active(p.slot));
        }
        let result = match tag {
            b'Q' => {
                let sql = std::ffi::CStr::from_bytes_with_nul(&body)
                    .ok()
                    .and_then(|s| s.to_str().ok())
                    .ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidData, "invalid query string")
                    })?;
                ready = true;
                if state.role().is_some()
                    && let Some(request) = replication::control(sql, state)
                {
                    extended.simple();
                    replication::execute_control(&mut conn, db, state, request).await
                } else {
                    extended
                        .simple_query(&mut conn, sql, db, state, &backend, &pool)
                        .await
                }
            }
            b'S' if body.is_empty() => {
                ready = true;
                extended
                    .sync(db, state)
                    .await
                    .map_err(extended::Failure::Sql)
            }
            b'H' if body.is_empty() => {
                conn.flush().await?;
                Ok(())
            }
            b'P' | b'B' | b'D' | b'E' | b'C' => {
                let cancel = backend.begin();
                let result = extended
                    .process(&mut conn, db, state, &pool, (tag, &body), &cancel)
                    .await;
                backend.finish();
                result
            }
            _ => {
                send(
                    &mut conn,
                    b'E',
                    b"SFATAL\0C08P01\0Minvalid frontend message\0\0",
                )
                .await?;
                return conn.flush().await;
            }
        };
        match result {
            Ok(()) => (),
            Err(extended::Failure::Io(error)) => return Err(error),
            Err(extended::Failure::Sql(error)) => {
                state.fail();
                extended
                    .locks
                    .release_failed(db, state)
                    .await
                    .map_err(|_| io::Error::other("failed to abort writer"))?;
                extended.cleanup(state);
                extended.skipping = !ready;
                let fatal = error.code == "08006";
                let (_, body) = protocol::error(error);
                send(&mut conn, b'E', &body).await?;
                conn.flush().await?;
                if fatal {
                    return Ok(());
                }
            }
        }
    }
}

#[tokio::test]
async fn queued_query_reserves_bytes_before_receiving_body() {
    crate::protocol::within(
        std::time::Duration::from_secs(10),
        "queued query admission",
        queued_query(),
    )
    .await;
}

#[cfg(test)]
async fn queued_query() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(
        Database::open(dir.path()).unwrap(),
    ))));
    let pool = Arc::new(tokio::sync::Semaphore::new(request_bytes(10) as usize));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connect = || async {
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let db = db.clone();
        let pool = pool.clone();
        let task = tokio::spawn(async move {
            serve(
                BufWriter::new(Box::new(socket)),
                &db,
                &mut Session::default(),
                pool,
                locks::Manager::default(),
                None,
                locks::Client {
                    user: "postgres".into(),
                    application: String::new(),
                    peer: "127.0.0.1:1234".parse().unwrap(),
                },
            )
            .await
        });
        (client, task)
    };
    let (mut first, t1) = connect().await;
    first.write_all(b"Q\0\0\0\x0e").await.unwrap();
    while pool.available_permits() != 0 {
        tokio::task::yield_now().await;
    }
    let (mut second, t2) = connect().await;
    second.write_all(b"Q\0\0\0\x0e").await.unwrap();
    let mut reply = vec![];
    second.read_to_end(&mut reply).await.unwrap();
    assert!(reply.windows(6).any(|s| s == b"C53300"));
    t2.await.unwrap().unwrap();
    drop(first);
    assert!(t1.await.unwrap().is_err());
    assert_eq!(pool.available_permits(), request_bytes(10) as usize);
}

#[tokio::test]
async fn cancel_waiting_query_returns_credits_and_keeps_transaction() {
    crate::protocol::within(
        std::time::Duration::from_secs(10),
        "waiting query cancellation",
        async {
            for sql in [
                b"select 1\0".as_slice(),
                b"select c.relname from pg_class c join pg_namespace n on c.relnamespace=n.oid\0",
            ] {
                cancel_waiting_query(sql).await;
            }
        },
    )
    .await;
}

#[cfg(test)]
async fn cancel_waiting_query(sql: &[u8]) {
    let dir = tempfile::tempdir().unwrap();
    let local = Arc::new(Mutex::new(Database::open(dir.path()).unwrap()));
    let db = Arc::new(Server::Local(local.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(1 << 20));
    let task = tokio::spawn(listener::listen(listener, db, false, pool.clone(), None));
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let params = b"\0\x03\0\0user\0postgres\0\0";
    conn.write_u32(params.len() as u32 + 4).await.unwrap();
    conn.write_all(params).await.unwrap();
    let mut conn: Connection = BufWriter::new(Box::new(conn));
    let mut key = Vec::new();
    loop {
        let tag = conn.read_u8().await.unwrap();
        let data = payload(&mut conn, 1024).await.unwrap();
        if tag == b'K' {
            key = data;
        }
        if tag == b'Z' {
            break;
        }
    }
    send(&mut conn, b'Q', b"begin\0").await.unwrap();
    conn.flush().await.unwrap();
    assert_eq!(conn.read_u8().await.unwrap(), b'C');
    payload(&mut conn, 1024).await.unwrap();
    assert_eq!(conn.read_u8().await.unwrap(), b'Z');
    assert_eq!(payload(&mut conn, 1024).await.unwrap(), b"T");
    let guard = local.lock().await;
    send(&mut conn, b'Q', sql).await.unwrap();
    conn.flush().await.unwrap();
    crate::protocol::within(std::time::Duration::from_secs(5), "cancellation", async {
        while pool.available_permits() == 1 << 20 {
            tokio::task::yield_now().await;
        }
        let mut cancel = TcpStream::connect(addr).await.unwrap();
        cancel.write_u32(16).await.unwrap();
        cancel.write_u32(80877102).await.unwrap();
        cancel.write_all(&key).await.unwrap();
        assert_eq!(cancel.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(conn.read_u8().await.unwrap(), b'E');
        let error = payload(&mut conn, 1024).await.unwrap();
        assert!(error.windows(6).any(|s| s == b"C57014"));
        assert_eq!(conn.read_u8().await.unwrap(), b'Z');
        assert_eq!(payload(&mut conn, 1024).await.unwrap(), b"E");
    })
    .await;
    assert_eq!(pool.available_permits(), 1 << 20);
    drop(guard);
    drop(conn);
    task.abort();
}

// Set a small TCP window to exercise a real blocked stream without a
// timing-dependent sleep or a production test hook.
#[tokio::test]
async fn cancel_with_libpq() {
    for secure in [false, true] {
        check_cancel(secure).await;
    }
}

#[cfg(test)]
async fn check_cancel(secure: bool) {
    let Some(python) = std::env::var_os("VEDB_CANCEL_PYTHON") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(
        Database::open(dir.path()).unwrap(),
    ))));
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_send_buffer_size(4096).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = socket.local_addr().unwrap().port();
    let pool = Arc::new(tokio::sync::Semaphore::new(1 << 20));
    let auth = secure.then(|| auth::tests::fixture(dir.path()));
    let task = tokio::spawn(listener::listen(
        socket.listen(16).unwrap(),
        db,
        false,
        pool.clone(),
        auth,
    ));
    let certificate = dir.path().join("server.crt");
    let status = tokio::task::spawn_blocking(move || {
        let mut command = std::process::Command::new(python);
        command
            .arg("-B")
            .arg("tests/cancel.py")
            .arg(port.to_string());
        if secure {
            command.arg(certificate);
        }
        command.status().unwrap()
    })
    .await
    .unwrap();
    assert!(status.success());
    assert_eq!(pool.available_permits(), 1 << 20);
    task.abort();
}
