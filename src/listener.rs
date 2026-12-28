use super::*;
pub(super) async fn run_listeners(
    db: Shared,
    listener: TcpListener,
    replica: Option<TcpListener>,
    path: &std::path::Path,
    transfer_setting: Option<std::ffi::OsString>,
    auth: Option<Arc<auth::Auth>>,
) -> io::Result<()> {
    let bytes = vedb::foreground_bytes()?;
    if bytes > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(io::Error::other("foreground budget too large"));
    }
    let pool = Arc::new(tokio::sync::Semaphore::new(bytes));
    let admin = match transfer_setting.as_deref().map(std::ffi::OsStr::to_str) {
        None | Some(Some("0")) => None,
        Some(Some("1")) if matches!(*db, Server::Cluster(_)) => Some(transfer::bind(path)?),
        _ => {
            return Err(io::Error::other(
                "expected VEDB_TRANSFER=0 or 1 in cluster mode",
            ));
        }
    };
    let control = async {
        if let (Some(listener), Server::Cluster(cluster)) = (admin, &*db) {
            transfer::serve(listener, cluster).await
        } else {
            std::future::pending::<io::Result<()>>().await
        }
    };
    println!("Listening on {}", listener.local_addr()?);
    if let Some(replica) = replica {
        println!("Replica listening on {}", replica.local_addr()?);
        tokio::try_join!(
            listen(listener, db.clone(), false, pool.clone(), auth.clone()),
            listen(replica, db.clone(), true, pool, auth),
            control
        )?;
        Ok(())
    } else {
        tokio::try_join!(listen(listener, db.clone(), false, pool, auth), control)?;
        Ok(())
    }
}

// Retry aborted connections and temporary OS resource exhaustion only.
pub(super) fn accept_delay(error: &io::Error, failures: u32) -> Option<std::time::Duration> {
    match (error.kind(), error.raw_os_error()) {
        (ErrorKind::Interrupted | ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset, _)
        | (_, Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)) => {
            Some(std::time::Duration::from_millis(10 << failures.min(7)))
        }
        _ => None,
    }
}

#[test]
fn accept_retry_is_bounded_and_selective() {
    let exhausted = io::Error::from_raw_os_error(libc::EMFILE);
    assert_eq!(accept_delay(&exhausted, 0).unwrap().as_millis(), 10);
    assert_eq!(
        accept_delay(&exhausted, u32::MAX).unwrap().as_millis(),
        1280
    );
    assert!(accept_delay(&ErrorKind::ConnectionAborted.into(), 0).is_some());
    assert!(accept_delay(&ErrorKind::InvalidInput.into(), 0).is_none());
}

// Count completed sessions until their results have been collected.
// Leave room for a CancelRequest even with 128 established sessions.
const MAX_TASKS: usize = 128 + 1;

async fn accept_session(
    listener: &TcpListener,
    tasks: &mut tokio::task::JoinSet<()>,
) -> io::Result<(TcpStream, std::net::SocketAddr)> {
    loop {
        return tokio::select! {
            result = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(Err(error)) = result {
                    eprintln!("SQL session task failed: {error}");
                }
                continue;
            }
            accepted = listener.accept(), if tasks.len() < MAX_TASKS => accepted,
        };
    }
}

#[tokio::test]
async fn session_limit_requires_reaping_before_accept() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    let (release, wait) = tokio::sync::oneshot::channel();
    tasks.spawn(async { wait.await.unwrap() });
    for _ in 1..MAX_TASKS {
        tasks.spawn(std::future::pending());
    }
    let _client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    tokio::select! {
        biased;
        _ = accept_session(&listener, &mut tasks) => panic!("accepted while full"),
        _ = tokio::task::yield_now() => {}
    }
    release.send(()).unwrap();
    let _connection = accept_session(&listener, &mut tasks).await.unwrap();
    assert_eq!(tasks.len(), MAX_TASKS - 1);
    // Keep one slot cycling while all other sessions stay busy.
    for _ in 0..MAX_TASKS * 2 {
        tasks.spawn(async {});
        let _client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let _next = accept_session(&listener, &mut tasks).await.unwrap();
        assert_eq!(tasks.len(), MAX_TASKS - 1);
    }
}

pub(super) async fn listen(
    listener: TcpListener,
    db: Shared,
    replica: bool,
    pool: Arc<tokio::sync::Semaphore>,
    auth: Option<Arc<auth::Auth>>,
) -> io::Result<()> {
    let locks = locks::Manager::default();
    let mut tasks = tokio::task::JoinSet::new();
    let logins = Arc::new(tokio::sync::Semaphore::new(MAX_TASKS - 1));
    let mut failures = 0u32;
    loop {
        let accepted = accept_session(&listener, &mut tasks).await;
        let socket = match accepted {
            Ok((socket, _)) => socket,
            Err(error) => {
                let Some(delay) = accept_delay(&error, failures) else {
                    return Err(error);
                };
                eprintln!("SQL accept failed, retrying in {delay:?}: {error}");
                failures = failures.saturating_add(1);
                tokio::time::sleep(delay).await;
                continue;
            }
        };
        failures = 0;
        let db = db.clone();
        let pool = pool.clone();
        let auth = auth.clone();
        let logins = logins.clone();
        let locks = locks.clone();
        tasks.spawn(async move {
            if let Err(error) = session(socket, db, replica, pool, logins, auth, locks).await
                && !matches!(
                    error.kind(),
                    ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                )
            {
                eprintln!("Session ended with {error}");
            }
        });
    }
}

#[tokio::test]
async fn full_listener_rejects_logins_but_accepts_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(
        Database::open(dir.path()).unwrap(),
    ))));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (backend, key) = cancel::Backend::register().unwrap();
    let signal = backend.begin();
    let login = b"\0\x03\0\0user\0postgres\0\0";
    let cancel = [80877102u32.to_be_bytes().as_slice(), &key].concat();
    for body in [login.as_slice(), &cancel] {
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        client.write_u32(body.len() as u32 + 4).await.unwrap();
        client.write_all(body).await.unwrap();
        let empty = Arc::new(tokio::sync::Semaphore::new(0));
        session(
            socket,
            db.clone(),
            false,
            empty.clone(),
            empty,
            None,
            locks::Manager::default(),
        )
        .await
        .unwrap();
        let mut reply = vec![];
        client.read_to_end(&mut reply).await.unwrap();
        if body == login {
            assert!(reply.windows(6).any(|s| s == b"C53300"));
            assert!(!*signal.borrow());
        } else {
            assert!(reply.is_empty());
            assert!(*signal.borrow());
        }
    }
}
