mod listener;
mod locks;
use listener::{accept_delay, run_listeners};
mod startup;
use startup::{negotiate, reject, startup};
mod stream;
use stream::{query, stream_steps};
mod replication;
mod session;
use session::session;
mod auth;
mod cancel;
mod extended;
mod offline;
mod protocol;
mod transfer;
use std::sync::Arc;
use tokio::sync::Mutex;
use vedb::{Database, Session};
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
            "VEDB_PEER_CA",
            "VEDB_PEER_CERT",
            "VEDB_PEER_KEY",
            "VEDB_RAFT_PORT",
            "VEDB_RAFT_HOST",
            "VEDB_CLUSTER_ID",
            "VEDB_BOOTSTRAP",
        ]
        .iter()
        .all(|key| std::env::var_os(key).is_none())
        {
            return Ok(Self::Local(Arc::new(Mutex::new(Database::open(path)?))));
        }
        let id = number(&env("VEDB_NODE_ID")?)?;
        let ports = env("VEDB_PEERS")?.parse::<vedb::Peers>()?;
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
    ) -> Result<vedb::execution::Output, vedb::sql::Diagnostic> {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        self.execute_cancellable(session, sql, rx).await
    }

    async fn execute_cancellable(
        &self,
        session: &mut Session,
        sql: impl Into<vedb::sql::Query>,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<vedb::execution::Output, vedb::sql::Diagnostic> {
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
                    let result = db.dispatch_in(&mut state, sql);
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
    if !args.is_empty() {
        return offline::dispatch(&args).await;
    }
    vedb::configure_spill()?;
    vedb::configure_foreground()?;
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
    let serving = run_listeners(
        db,
        listener,
        replica,
        path.as_ref(),
        std::env::var_os("VEDB_TRANSFER"),
        auth,
    );
    tokio::select! {
        result = serving => result,
        result = tokio::signal::ctrl_c() => result,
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
