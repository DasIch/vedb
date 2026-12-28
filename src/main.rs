mod auth;
mod cancel;
mod extended;
mod protocol;
mod transfer;
use std::sync::Arc;
use tokio::sync::Mutex;
use vedb::{Database, DatabaseId, Session};
type Shared = Arc<Server>;

enum Server {
    Local(Arc<Mutex<Database>>),
    Cluster(vedb::Cluster),
}

fn setting<T: std::str::FromStr>(
    name: &str,
    value: Option<std::ffi::OsString>,
) -> io::Result<Option<T>> {
    value
        .map(|raw| {
            raw.to_str()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, format!("invalid {name}")))
        })
        .transpose()
}

fn bootstrap(value: Option<std::ffi::OsString>) -> io::Result<bool> {
    match value.as_deref().map(std::ffi::OsStr::to_str) {
        None | Some(Some("0")) => Ok(false),
        Some(Some("1")) => Ok(true),
        _ => Err(io::Error::new(
            ErrorKind::InvalidInput,
            "expected VEDB_BOOTSTRAP=0 or 1",
        )),
    }
}

#[test]
fn only_missing_settings_use_defaults() {
    use std::os::unix::ffi::OsStringExt;
    assert!(!bootstrap(None).unwrap());
    assert!(!bootstrap(Some("0".into())).unwrap());
    assert!(bootstrap(Some("1".into())).unwrap());
    assert!(bootstrap(Some("yes".into())).is_err());
    assert_eq!(setting::<u16>("PORT", None).unwrap(), None);
    let invalid = std::ffi::OsString::from_vec(vec![255]);
    assert!(
        setting::<u16>("PORT", Some(invalid))
            .unwrap_err()
            .to_string()
            .contains("PORT")
    );
}

impl Server {
    fn open(path: &std::path::Path) -> io::Result<Self> {
        fn number<T: std::str::FromStr>(s: &str) -> io::Result<T> {
            s.parse()
                .map_err(|_| io::Error::other("invalid cluster configuration"))
        }
        let env = |name| std::env::var(name).map_err(io::Error::other);
        if [
            "VEDB_NODE_ID",
            "VEDB_PEERS",
            "VEDB_RAFT_PORT",
            "VEDB_CLUSTER_ID",
            "VEDB_BOOTSTRAP",
        ]
        .iter()
        .all(|key| std::env::var_os(key).is_none())
        {
            return Ok(Self::Local(Arc::new(Mutex::new(Database::open(path)?))));
        }
        let id = number(&env("VEDB_NODE_ID")?)?;
        let ports = env("VEDB_PEERS")?
            .split(',')
            .map(number)
            .collect::<io::Result<Vec<_>>>()?
            .try_into()
            .map_err(|_| io::Error::other("expected three VEDB_PEERS ports"))?;
        let bind = setting("VEDB_RAFT_PORT", std::env::var_os("VEDB_RAFT_PORT"))?;
        Ok(Self::Cluster(vedb::Cluster::open(
            path,
            id,
            ports,
            bind,
            number(&env("VEDB_CLUSTER_ID")?)?,
            bootstrap(std::env::var_os("VEDB_BOOTSTRAP"))?,
        )?))
    }

    async fn execute_in(
        &self,
        session: &mut Session,
        sql: impl Into<vedb::sql::Query>,
    ) -> Result<vedb::sql::ResultSet, vedb::sql::Diagnostic> {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        self.execute_cancellable(session, sql, rx).await
    }

    async fn execute_cancellable(
        &self,
        session: &mut Session,
        sql: impl Into<vedb::sql::Query>,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<vedb::sql::ResultSet, vedb::sql::Diagnostic> {
        match self {
            Self::Local(db) => {
                let mut db = tokio::select! {
                    biased;
                    _ = cancel.wait_for(|v| *v) => return Err(session.cancel_statement()),
                    db = db.clone().lock_owned() => db,
                };
                let mut state = std::mem::take(session);
                let sql = sql.into();
                let (state, result) = tokio::task::spawn_blocking(move || {
                    let result = db.execute_in(&mut state, sql);
                    (state, result)
                })
                .await
                .expect("database worker panicked");
                *session = state;
                result
            }
            Self::Cluster(db) => db.execute_cancellable(session, sql, cancel).await,
        }
    }
}

use std::io::{self, ErrorKind};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [] => (),
        [cmd, dir, target] if cmd == "transfer-leadership" => {
            let target = target.to_string_lossy().parse().map_err(io::Error::other)?;
            return transfer::request(dir.as_ref(), target).await;
        }
        [cmd, base @ ..] if cmd == "archive-position" && base.len() <= 1 => {
            return vedb::inspect_archive(setting("BASE", base.first().cloned())?);
        }
        [cmd, base, target, path, ports] if cmd == "archive-restore" => {
            let peers = ports
                .to_string_lossy()
                .split(',')
                .map(str::parse)
                .collect::<Result<Vec<_>, _>>()
                .map_err(io::Error::other)?
                .try_into()
                .map_err(|_| io::Error::other("expected three ports"))?;
            let target = target.to_string_lossy();
            let base = base.to_string_lossy().parse().map_err(io::Error::other)?;
            return match target.strip_prefix("utc-us:") {
                Some(t) => vedb::restore_time(
                    base,
                    t.parse().map_err(io::Error::other)?,
                    path.as_ref(),
                    peers,
                ),
                None => vedb::restore(
                    base,
                    target.parse().map_err(io::Error::other)?,
                    path.as_ref(),
                    peers,
                ),
            };
        }
        [cmd, base @ .., index, budget] if cmd == "archive-backup" && base.len() <= 1 => {
            return vedb::backup(
                base.first()
                    .map(|b| b.to_string_lossy().parse())
                    .transpose()
                    .map_err(io::Error::other)?,
                index.to_string_lossy().parse().map_err(io::Error::other)?,
                budget.to_string_lossy().parse().map_err(io::Error::other)?,
            );
        }
        [cmd, base @ .., index, sql] if cmd == "archive-replay" && base.len() <= 1 => {
            return vedb::inspect_from(
                base.first()
                    .map(|b| b.to_string_lossy().parse())
                    .transpose()
                    .map_err(io::Error::other)?,
                Some(index.to_string_lossy().parse().map_err(io::Error::other)?),
                Some(
                    sql.to_str()
                        .ok_or_else(|| io::Error::other("invalid SQL"))?,
                ),
            );
        }
        [cmd, source, target] if cmd == "upgrade" => {
            return vedb::upgrade(source.as_ref(), target.as_ref());
        }
        _ => {
            return Err(io::Error::other(
                "usage: vedb [transfer-leadership DIR MEMBER_ID | upgrade SOURCE TARGET | archive-position [BASE] | archive-restore BASE COMMIT|utc-us:MICROS DIR PORTS | archive-backup [BASE] INDEX BYTES | archive-replay [BASE] INDEX SELECT]",
            ));
        }
    }
    let port: u16 = setting("VEDB_PORT", std::env::var_os("VEDB_PORT"))?.unwrap_or(55432);
    let path = std::env::var_os("VEDB_DATA_DIR").unwrap_or_else(|| "vedb-data".into());
    let db = Arc::new(Server::open(std::path::Path::new(&path))?);
    let auth = auth::Auth::load(std::path::Path::new(&path))?;
    let address = setting("VEDB_SQL_HOST", std::env::var_os("VEDB_SQL_HOST"))?
        .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    if auth.is_none() && !address.is_loopback() {
        return Err(io::Error::other(
            "insecure SQL access is limited to loopback",
        ));
    }
    let listener = TcpListener::bind((address, port)).await?;
    let replica = if let Some(port) = std::env::var_os("VEDB_REPLICA_PORT") {
        if matches!(*db, Server::Local(_)) {
            return Err(io::Error::other("VEDB_REPLICA_PORT requires cluster mode"));
        }
        let port: u16 = port
            .to_string_lossy()
            .parse()
            .map_err(|_| io::Error::other("invalid VEDB_REPLICA_PORT"))?;
        Some(TcpListener::bind((address, port)).await?)
    } else {
        None
    };
    run_listeners(
        db,
        listener,
        replica,
        path.as_ref(),
        std::env::var_os("VEDB_TRANSFER"),
        auth,
    )
    .await
}

async fn run_listeners(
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
fn accept_delay(error: &io::Error, failures: u32) -> Option<std::time::Duration> {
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

async fn listen(
    listener: TcpListener,
    db: Shared,
    replica: bool,
    pool: Arc<tokio::sync::Semaphore>,
    auth: Option<Arc<auth::Auth>>,
) -> io::Result<()> {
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
        tasks.spawn(async move {
            if let Err(error) = session(socket, db, replica, pool, logins, auth).await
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

trait Socket: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> Socket for T {}
type Connection = BufWriter<Box<dyn Socket>>;

async fn payload(conn: &mut Connection, max: u32) -> io::Result<Vec<u8>> {
    let length = conn.read_u32().await?;
    if !(4..=max).contains(&length) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid message length",
        ));
    }
    let mut body = vec![0; length as usize - 4];
    conn.read_exact(&mut body).await?;
    Ok(body)
}

async fn send(
    conn: &mut (impl tokio::io::AsyncWrite + Unpin),
    tag: u8,
    body: &[u8],
) -> io::Result<()> {
    conn.write_u8(tag).await?;
    conn.write_u32(4 + body.len() as u32).await?;
    conn.write_all(body).await
}

struct Startup<'a> {
    database: Option<DatabaseId>,
    user: &'a str,
    replication: bool,
}

fn startup_parameters(parameters: &[u8]) -> io::Result<Startup<'_>> {
    let invalid = || io::Error::new(ErrorKind::InvalidData, "invalid startup parameters");
    let mut fields = parameters.split_inclusive(|&byte| byte == 0);
    let mut user = None;
    let mut database = None;
    let mut replication = false;
    loop {
        let key = fields.next().ok_or_else(invalid)?;
        if key == b"\0" {
            if fields.next().is_some() {
                return Err(invalid());
            }
            break;
        }
        let value = fields.next().ok_or_else(invalid)?;
        let value = value.strip_suffix(&[0]).ok_or_else(invalid)?;
        match key {
            b"user\0" if user.is_some() => return Err(invalid()),
            b"user\0" => user = Some(value),
            b"replication\0" => replication |= !matches!(value, b"0" | b"false" | b"off"),
            b"database\0" => database = Some(value),
            _ => {}
        }
    }
    let name = database
        .filter(|name| !name.is_empty())
        .or(user)
        .unwrap_or_default();
    Ok(Startup {
        database: DatabaseId::resolve(name),
        user: std::str::from_utf8(user.unwrap_or_default()).map_err(|_| invalid())?,
        replication,
    })
}

async fn reject(conn: &mut Connection, fields: &[u8]) -> io::Result<()> {
    send(conn, b'E', fields).await?;
    conn.flush().await
}

async fn negotiate(
    socket: TcpStream,
    auth: Option<&auth::Auth>,
) -> io::Result<Option<(Connection, DatabaseId, Option<vedb::RoleId>)>> {
    let mut conn: Connection = BufWriter::new(Box::new(socket));
    let mut secure = false;
    for _ in 0..3 {
        let body = payload(&mut conn, 10000).await?;
        let mut bytes = body.as_slice();
        match bytes.read_u32().await? {
            80877102 if bytes.len() == 8 => {
                if secure || auth.is_none() {
                    cancel::request(bytes.try_into().unwrap());
                }
                // EOF acknowledges cancellation. TLS needs close_notify for
                // libpq to distinguish that acknowledgement from truncation.
                conn.shutdown().await?;
                return Ok(None);
            }
            80877103 if bytes.is_empty() && !secure && auth.is_some() => {
                conn.write_all(b"S").await?;
                conn.flush().await?;
                let tls = auth.unwrap().tls.accept(conn.into_inner()).await?;
                conn = BufWriter::new(Box::new(tls));
                secure = true;
            }
            80877103 | 80877104 if bytes.is_empty() && !secure => {
                conn.write_all(b"N").await?;
                conn.flush().await?;
            }
            version if version >> 16 == 3 && bytes.ends_with(&[0]) => {
                if auth.is_some() && !secure {
                    reject(&mut conn, b"SFATAL\0C28000\0MTLS required\0\0").await?;
                    return Ok(None);
                }
                if version != 3 << 16 {
                    send(&mut conn, b'v', &[0, 3, 0, 0, 0, 0, 0, 0]).await?;
                }
                let startup = startup_parameters(bytes)?;
                if startup.replication {
                    reject(
                        &mut conn,
                        b"SFATAL\0C28000\0Mreplication unavailable on SQL listeners\0\0",
                    )
                    .await?;
                    return Ok(None);
                }
                let role = if let Some(auth) = auth {
                    let Ok(role) = auth.authenticate(&mut conn, startup.user).await else {
                        reject(&mut conn, b"SFATAL\0C28P01\0Mauthentication failed\0\0").await?;
                        return Ok(None);
                    };
                    Some(role)
                } else {
                    None
                };
                let Some(database) = startup.database else {
                    reject(&mut conn, b"SFATAL\0C3D000\0Mdatabase does not exist\0\0").await?;
                    return Ok(None);
                };
                return Ok(Some((conn, database, role)));
            }
            _ => break,
        }
    }
    Err(io::Error::new(
        ErrorKind::InvalidData,
        "invalid startup packet",
    ))
}

async fn startup(conn: &mut Connection) -> io::Result<()> {
    send(conn, b'R', &0u32.to_be_bytes()).await?;
    for parameter in [
        "server_version\x0018.0\0",
        "server_encoding\0UTF8\0",
        "client_encoding\0UTF8\0",
        "standard_conforming_strings\0on\0",
    ] {
        send(conn, b'S', parameter.as_bytes()).await?;
    }
    Ok(())
}

async fn query(
    conn: &mut (impl tokio::io::AsyncWrite + Unpin),
    sql: &str,
    db: Shared,
    state: &mut Session,
    backend: &cancel::Backend,
) -> io::Result<()> {
    let cancel = backend.begin();
    let result = db.execute_cancellable(state, sql, cancel.clone()).await;
    // Never replace a completed write's reply with a cancellation.
    let streaming = result.as_ref().is_ok_and(|set| set.column.is_some());
    let fatal = matches!(&result, Err(error) if error.code == "08006");
    // A scan can fault in a page or wait behind writeback. Move a bounded
    // batch off the executor and return all pins before awaiting the socket.
    let scan = result.as_ref().is_ok_and(|set| set.is_scan());
    if stream_steps(
        conn,
        scan,
        protocol::response(result),
        streaming.then_some(&cancel),
    )
    .await?
    .is_none()
    {
        let (tag, body) = protocol::error(state.cancel_statement());
        send(conn, tag, &body).await?;
    }
    backend.finish();
    if fatal {
        conn.flush().await?;
        return Err(io::ErrorKind::ConnectionReset.into());
    }
    Ok(())
}

async fn stream_steps<I: Iterator<Item = protocol::Step> + Send + 'static>(
    conn: &mut (impl tokio::io::AsyncWrite + Unpin),
    scan: bool,
    mut steps: I,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> io::Result<Option<I>> {
    let mut batch = Vec::new();
    loop {
        if scan {
            (steps, batch) = tokio::task::spawn_blocking(move || {
                for step in steps.by_ref().take(128) {
                    if matches!(step, protocol::Step::Yield) {
                        batch.push(step);
                        break;
                    }
                    batch.push(step);
                }
                (steps, batch)
            })
            .await?;
        } else {
            batch.extend(steps.by_ref().take(128));
        }
        if batch.is_empty() {
            break;
        }
        let failed = matches!(batch.last(), Some(protocol::Step::Failed(_)));
        for step in batch.drain(..) {
            // Complete each frame before observing cancellation. Never
            // suppress a storage failure discovered while filling the batch.
            if !failed && cancel.is_some_and(|rx| *rx.borrow()) {
                return Ok(None);
            }
            match step {
                protocol::Step::Send((tag, body)) => send(conn, tag, &body).await?,
                protocol::Step::Yield => tokio::task::yield_now().await,
                protocol::Step::Failed(error) => {
                    send(conn, b'E', b"SFATAL\0C58030\0Mheap access failed\0\0").await?;
                    conn.flush().await?;
                    return Err(error);
                }
            }
        }
    }
    Ok(Some(steps))
}

async fn session(
    socket: TcpStream,
    db: Shared,
    replica: bool,
    pool: Arc<tokio::sync::Semaphore>,
    logins: Arc<tokio::sync::Semaphore>,
    auth: Option<Arc<auth::Auth>>,
) -> io::Result<()> {
    let Some((mut conn, database, role)) = tokio::time::timeout(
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
        Server::Cluster(cluster) => cluster.admit_async(replica, database).await,
        Server::Local(_) => Some(Session::new(database)),
    };
    let Some(mut state) = admitted else {
        let error: &[u8] = if replica {
            b"SFATAL\0C57P03\0Mreplica unavailable\0\0"
        } else {
            b"SFATAL\0C57P03\0Mprimary unavailable, requires Raft quorum and completed membership\0\0"
        };
        send(&mut conn, b'E', error).await?;
        return conn.flush().await;
    };
    if let Some(role) = role {
        state = state.authenticated(role);
    }
    let result = serve(conn, &db, &mut state, pool).await;
    if state.status() != b'I' {
        let _ = db.execute_in(&mut state, "ROLLBACK").await;
    }
    result
}

async fn serve(
    mut conn: Connection,
    db: &Shared,
    state: &mut Session,
    pool: Arc<tokio::sync::Semaphore>,
) -> io::Result<()> {
    let (backend, key) = cancel::Backend::register()?;
    startup(&mut conn).await?;
    send(&mut conn, b'K', &key).await?;
    let mut extended = extended::Extended::default();
    let mut ready = true;
    loop {
        if ready {
            send(&mut conn, b'Z', &[state.status()]).await?;
            conn.flush().await?;
            ready = false;
        }
        let tag = conn.read_u8().await?;
        let length = conn.read_u32().await?;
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
        let Ok(_credit) = pool.try_acquire_many(3 * len + 32 * 1024) else {
            send(
                &mut conn,
                b'E',
                b"SFATAL\0C53300\0Mforeground memory exhausted\0\0",
            )
            .await?;
            return conn.flush().await;
        };
        let mut body = vec![0; len as usize];
        conn.read_exact(&mut body).await?;
        if extended.skipping && tag != b'S' {
            continue;
        }
        let result = match tag {
            b'Q' => {
                let sql = std::ffi::CStr::from_bytes_with_nul(&body)
                    .ok()
                    .and_then(|s| s.to_str().ok())
                    .ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidData, "invalid query string")
                    })?;
                extended.simple();
                query(&mut conn, sql, db.clone(), state, &backend).await?;
                ready = true;
                extended
                    .sync(db, state)
                    .await
                    .map_err(extended::Failure::Sql)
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
async fn disconnect_while_writing_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let mut local = Database::open(dir.path()).unwrap();
    local.execute("create table t (v int)").unwrap();
    for i in 0..4 {
        local
            .execute(&format!("insert into t values ({i})"))
            .unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let (mut writer, mut reader) = tokio::io::duplex(1);
    let mut session = Session::default();
    let read = async {
        assert_eq!(reader.read_u8().await.unwrap(), b'T');
        let len = reader.read_u32().await.unwrap();
        reader
            .read_exact(&mut vec![0; len as usize - 4])
            .await
            .unwrap();
        assert_eq!(reader.read_u8().await.unwrap(), b'D');
        // With only one byte of capacity the writer is blocked mid-row.
        db.execute_in(&mut Session::default(), "select 1")
            .await
            .unwrap();
        drop(reader);
    };
    let (backend, _) = cancel::Backend::register().unwrap();
    let (result, ()) = tokio::join!(
        query(
            &mut writer,
            "select * from t",
            db.clone(),
            &mut session,
            &backend
        ),
        read
    );
    assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    db.execute_in(&mut session, "insert into t values (4)")
        .await
        .unwrap();
}

#[tokio::test]
async fn queued_query_reserves_bytes_before_receiving_body() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(
        Database::open(dir.path()).unwrap(),
    ))));
    let pool = Arc::new(tokio::sync::Semaphore::new(32 * 1024 + 30));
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
    assert_eq!(pool.available_permits(), 32 * 1024 + 30);
}

#[tokio::test]
async fn operator_socket_transfers_between_live_voters() {
    use std::{net::Ipv4Addr, time::Duration};
    // Keep each port reserved until its voter binds. Another process can
    // still win the close/bind race, so retry only that setup failure.
    let mut retries = 3;
    let (_temp, paths, nodes) = 'setup: loop {
        let temp = tempfile::tempdir().unwrap();
        let reserved: [_; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
        let ports = reserved.each_ref().map(|l| l.local_addr().unwrap().port());
        let paths: [_; 3] = std::array::from_fn(|i| temp.path().join(i.to_string()));
        let mut nodes = Vec::new();
        for (i, listener) in reserved.into_iter().enumerate() {
            drop(listener);
            match vedb::Cluster::open(&paths[i], i as u64 + 1, ports, None, 42, true) {
                Ok(cluster) => nodes.push(Arc::new(Server::Cluster(cluster))),
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && retries > 0 => {
                    retries -= 1;
                    continue 'setup;
                }
                Err(e) => panic!("starting voter {}: {e}", i + 1),
            }
        }
        break (temp, paths, nodes);
    };
    let database = DatabaseId::default();
    let check = async {
        let (old, mut idle) = 'election: loop {
            for (i, db) in nodes.iter().enumerate() {
                let Server::Cluster(cluster) = &**db else {
                    unreachable!()
                };
                if let Some(mut session) = cluster.admit_async(false, database).await
                    && db.execute_in(&mut session, "select 1").await.is_ok()
                {
                    break 'election (i, session);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let next = (old + 1) % 3;
        let Server::Cluster(target) = &*nodes[next] else {
            unreachable!()
        };
        let mut replica = loop {
            if let Some(session) = target.admit_async(true, database).await {
                break session;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let reader = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let control = run_listeners(
            nodes[old].clone(),
            listener,
            Some(reader),
            &paths[old],
            Some("1".into()),
            None,
        );
        let operator = async {
            while !paths[old].join("admin/transfer").exists() {
                tokio::task::yield_now().await;
            }
            assert!(transfer::request(&paths[old], 0).await.is_err());
            transfer::request(&paths[old], next as u64 + 1)
                .await
                .unwrap();
            assert_eq!(
                nodes[old]
                    .execute_in(&mut idle, "select 1")
                    .await
                    .err()
                    .unwrap()
                    .code,
                "08006"
            );
            let mut primary = target.admit_async(false, database).await.unwrap();
            nodes[next]
                .execute_in(&mut primary, "create table t(v int)")
                .await
                .unwrap();
            assert_eq!(
                nodes[next]
                    .execute_in(&mut replica, "insert into t values(9)")
                    .await
                    .err()
                    .unwrap()
                    .code,
                "25006"
            );
        };
        tokio::select! {
            result = control => panic!("listener exited: {result:?}"),
            () = operator => {}
        }
    };
    tokio::time::timeout(Duration::from_secs(12), check)
        .await
        .unwrap();
}

#[tokio::test]
async fn cancel_waiting_query_returns_credits_and_keeps_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let local = Arc::new(Mutex::new(Database::open(dir.path()).unwrap()));
    let db = Arc::new(Server::Local(local.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(65536));
    let task = tokio::spawn(listen(listener, db, false, pool.clone(), None));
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
    send(&mut conn, b'Q', b"select 1\0").await.unwrap();
    conn.flush().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while pool.available_permits() == 65536 {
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
    .await
    .unwrap();
    assert_eq!(pool.available_permits(), 65536);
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
    let pool = Arc::new(tokio::sync::Semaphore::new(65536));
    let auth = secure.then(|| auth::tests::fixture(dir.path()));
    let task = tokio::spawn(listen(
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
    assert_eq!(pool.available_permits(), 65536);
    task.abort();
}

#[tokio::test]
async fn cancel_mid_frame_preserves_row_and_next_command() {
    let dir = tempfile::tempdir().unwrap();
    let mut local = Database::open(dir.path()).unwrap();
    local.execute("create table t(v int)").unwrap();
    for value in [1, 3] {
        local
            .execute(&format!("insert into t values({value})"))
            .unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let (backend, key) = cancel::Backend::register().unwrap();
    let (mut writer, mut reader) = tokio::io::duplex(1);
    let mut state = Session::default();
    let write = async {
        query(
            &mut writer,
            "select * from t",
            db.clone(),
            &mut state,
            &backend,
        )
        .await
        .unwrap();
        query(&mut writer, "select 2", db, &mut state, &backend)
            .await
            .unwrap();
    };
    let read = async {
        for (i, tag) in b"TDETDC".iter().enumerate() {
            assert_eq!(reader.read_u8().await.unwrap(), *tag);
            if i == 1 {
                cancel::request(key);
            }
            let n = reader.read_u32().await.unwrap();
            let mut body = vec![0; n as usize - 4];
            reader.read_exact(&mut body).await.unwrap();
            if *tag == b'D' {
                // The buffered second row (3) must not leak into the next response.
                assert_eq!(&body[6..], if i == 1 { b"1" } else { b"2" });
            }
            if *tag == b'E' {
                assert!(body.windows(6).any(|s| s == b"C57014"));
            }
        }
    };
    tokio::join!(write, read);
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
        session(socket, db.clone(), false, empty.clone(), empty, None)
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
