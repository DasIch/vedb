//! SQL TLS authentication methods use a cluster-scoped external login registry. Keep
//! credential material out of user SQL, the journal and the Raft transport.
use crate::{Connection, payload, send};
use base64::{Engine, engine::general_purpose::STANDARD};
use pgwire::api::auth::sasl::scram::{ScramSecret, ScramServerAuth};
use pgwire::error::PgWireError;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};
use vedb::RoleId;
use zeroize::Zeroizing;

pub struct Identity {
    pub roles: Arc<[vedb::LoginRole]>,
    pub role: RoleId,
    pub admin: bool,
    pub publication: Option<Arc<vedb::Publication>>,
    pub streaming: bool,
}

pub enum LoginFailure {
    ChannelBinding,
    Certificate,
    Credentials,
}

impl From<io::Error> for LoginFailure {
    fn from(_: io::Error) -> Self {
        Self::Credentials
    }
}

impl From<PgWireError> for LoginFailure {
    fn from(error: PgWireError) -> Self {
        // pgwire 0.44 reports the binding failure as an unstructured detail.
        // Never expose arbitrary provider messages or registry lookup results.
        match error {
            PgWireError::InvalidScramMessage(detail) if detail == "Channel binding mismatch" => {
                Self::ChannelBinding
            }
            _ => Self::Credentials,
        }
    }
}

enum Method {
    Scram,
    Password,
    Cert(PathBuf),
}

fn common_name(cert: &CertificateDer<'_>) -> Option<String> {
    use x509_cert::{
        Certificate,
        der::{Decode, asn1::ObjectIdentifier},
    };
    const CN: ObjectIdentifier = ObjectIdentifier::new_unwrap("2.5.4.3");
    let cert = Certificate::from_der(cert.as_ref()).ok()?;
    let subject = cert.tbs_certificate().subject();
    if subject.iter().filter(|attr| attr.oid == CN).count() != 1 {
        return None;
    }
    Some(subject.common_name().ok()??.value().into_owned())
}

pub struct Auth {
    pub tls: TlsAcceptor,
    scram: ScramServerAuth,
    method: Method,
    registry: PathBuf,
    cluster: u64,
    reads: Arc<Semaphore>,
}

#[derive(PartialEq)]
struct Login {
    publication: Option<Arc<vedb::Publication>>,
    admin: bool,
    id: RoleId,
    salt: Vec<u8>,
    iterations: usize,
    stored_key: Vec<u8>,
    server_key: Vec<u8>,
}

fn invalid() -> io::Error {
    io::Error::other("invalid SQL login registry")
}

fn login(id: RoleId, encoded: &str) -> io::Result<Login> {
    let encoded = encoded.strip_prefix("SCRAM-SHA-256$").ok_or_else(invalid)?;
    let (params, keys) = encoded.split_once('$').ok_or_else(invalid)?;
    let (iterations, salt) = params.split_once(':').ok_or_else(invalid)?;
    let (stored, server) = keys.split_once(':').ok_or_else(invalid)?;
    let iterations = iterations.parse().map_err(|_| invalid())?;
    let decode = |field: &str| STANDARD.decode(field).map_err(|_| invalid());
    let salt = decode(salt)?;
    let stored_key = decode(stored)?;
    let server_key = decode(server)?;
    if !(4096..=1_000_000).contains(&iterations)
        || !(16..=64).contains(&salt.len())
        || stored_key.len() != 32
        || server_key.len() != 32
    {
        return Err(invalid());
    }
    Ok(Login {
        publication: None,
        admin: false,
        id,
        salt,
        iterations,
        stored_key,
        server_key,
    })
}

fn registry(path: &Path, cluster: u64) -> io::Result<BTreeMap<String, Login>> {
    const LIMIT: u64 = 64 * 1024;
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid());
    }
    let mut records = String::new();
    file.take(LIMIT + 1).read_to_string(&mut records)?;
    if records.len() > LIMIT as usize {
        return Err(invalid());
    }
    let mut lines = records.lines();
    if lines.next() != Some(format!("VEDB-SQL-1 {cluster}").as_str()) {
        return Err(invalid());
    }
    let mut ids = BTreeSet::new();
    let mut users = BTreeMap::new();
    let mut slots = BTreeSet::new();
    for line in lines {
        let mut fields = line.split_whitespace();
        let id = fields
            .next()
            .and_then(|v| v.parse().ok())
            .and_then(RoleId::new)
            .ok_or_else(invalid)?;
        let name = fields.next().ok_or_else(invalid)?;
        let verifier = fields.next().ok_or_else(invalid)?;
        let mut entry = login(id, verifier)?;
        entry.admin = match fields.next() {
            None => false,
            Some("admin") => true,
            Some(spec) => {
                let grant = publication(spec)?;
                if !slots.insert(grant.slot) {
                    return Err(invalid());
                }
                entry.publication = Some(Arc::new(grant));
                false
            }
        };
        if fields.next().is_some()
            || !ids.insert(id)
            || name.len() > 63
            || name.contains('\0')
            || users.insert(name.into(), entry).is_some()
        {
            return Err(invalid());
        }
    }
    if users.is_empty() {
        return Err(invalid());
    }
    Ok(users)
}

fn publication(spec: &str) -> io::Result<vedb::Publication> {
    let mut parts = spec
        .strip_prefix("replication:vedb_")
        .ok_or_else(invalid)?
        .split(':');
    let slot = parts
        .next()
        .and_then(|n| n.parse::<u64>().ok())
        .filter(|n| *n > 0)
        .ok_or_else(invalid)?;
    let identifier = |name: &str| {
        (1..=63).contains(&name.len())
            && name
                .bytes()
                .enumerate()
                .all(|(i, b)| b.is_ascii_lowercase() || b == b'_' || i > 0 && b.is_ascii_digit())
    };
    let name = parts
        .next()
        .filter(|s| identifier(s))
        .ok_or_else(invalid)?
        .to_owned();
    let mut tables = BTreeMap::new();
    for pair in parts.next().ok_or_else(invalid)?.split(',') {
        let (table, n) = pair.split_once('=').ok_or_else(invalid)?;
        let oid = n.parse::<u32>().map_err(|_| invalid())?;
        if oid < 16384
            || !(oid - 16384).is_multiple_of(3)
            || !identifier(table)
            || tables.len() >= 64
            || tables.values().any(|t| t == table)
            || tables.insert(oid, table.to_owned()).is_some()
        {
            return Err(invalid());
        }
    }
    if parts.next().is_some() {
        return Err(invalid());
    }
    Ok(vedb::Publication { slot, name, tables })
}

impl Auth {
    pub fn system_id(&self) -> u64 {
        self.cluster
    }

    pub fn load(data: &Path) -> io::Result<Option<Arc<Self>>> {
        let marker = data.join("sql-auth-required");
        let method = std::env::var_os("VEDB_SQL_AUTH");
        let client_ca = std::env::var_os("VEDB_SQL_CLIENT_CA");
        let selected = match (method.as_deref(), client_ca) {
            (None, None) => Method::Scram,
            (Some(name), None) if name == "scram-sha-256" => Method::Scram,
            (Some(name), None) if name == "password" => Method::Password,
            (Some(name), Some(path)) if name == "cert" => Method::Cert(path.into()),
            _ => {
                return Err(io::Error::other(
                    "invalid VEDB_SQL_AUTH or VEDB_SQL_CLIENT_CA",
                ));
            }
        };
        let vars = ["VEDB_SQL_CERT", "VEDB_SQL_KEY", "VEDB_SQL_ROLES"].map(std::env::var_os);
        let [Some(cert), Some(key), Some(roles)] = vars else {
            if method.is_none() && vars.iter().all(Option::is_none) && !marker.try_exists()? {
                return Ok(None);
            }
            return Err(io::Error::other(
                "SQL authentication requires VEDB_SQL_CERT, VEDB_SQL_KEY and VEDB_SQL_ROLES",
            ));
        };
        let cluster =
            crate::setting("VEDB_CLUSTER_ID", std::env::var_os("VEDB_CLUSTER_ID"))?.unwrap_or(0);
        Self::from_files(
            data,
            cluster,
            cert.into(),
            key.into(),
            roles.into(),
            selected,
        )
        .map(Some)
    }

    fn from_files(
        data: &Path,
        cluster: u64,
        cert: PathBuf,
        key: PathBuf,
        registry_path: PathBuf,
        method: Method,
    ) -> io::Result<Arc<Self>> {
        let marker = data.join("sql-auth-required");
        registry(&registry_path, cluster)?;
        let cert = fs::read(cert)?;
        let tls_error = |_| io::Error::other("invalid SQL TLS certificate or private key");
        let chain = CertificateDer::pem_slice_iter(&cert)
            .collect::<Result<Vec<_>, _>>()
            .map_err(tls_error)?;
        let key = PrivateKeyDer::from_pem_file(key).map_err(tls_error)?;
        let config = ServerConfig::builder_with_provider(
            tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_safe_default_protocol_versions()
        .map_err(|_| io::Error::other("invalid SQL TLS provider"))?;
        let config = if let Method::Cert(path) = &method {
            use rustls::{RootCertStore, server::WebPkiClientVerifier};
            let mut roots = RootCertStore::empty();
            for ca in CertificateDer::pem_file_iter(path).map_err(tls_error)? {
                roots
                    .add(ca.map_err(tls_error)?)
                    .map_err(io::Error::other)?;
            }
            // Let missing certificates reach startup so clients receive 28000.
            // A supplied chain must pass verification during the handshake.
            let verifier = WebPkiClientVerifier::builder_with_provider(
                roots.into(),
                rustls::crypto::aws_lc_rs::default_provider().into(),
            )
            .allow_unauthenticated()
            .build()
            .map_err(io::Error::other)?;
            config.with_client_cert_verifier(verifier)
        } else {
            config.with_no_client_auth()
        }
        .with_single_cert(chain, key)
        .map_err(|_| io::Error::other("invalid SQL TLS key pair"))?;
        let mut scram = ScramServerAuth::new();
        scram
            .configure_certificate(&cert)
            .map_err(|_| io::Error::other("invalid SQL channel binding certificate"))?;
        // Never silently downgrade a configured data directory on restart.
        if !marker.try_exists()? {
            File::create_new(marker)?.sync_all()?;
            File::open(data)?.sync_all()?;
        }
        Ok(Arc::new(Self {
            tls: TlsAcceptor::from(Arc::new(config)),
            scram,
            method,
            registry: registry_path,
            cluster,
            reads: Arc::new(Semaphore::new(8)),
        }))
    }

    async fn snapshot(&self) -> io::Result<BTreeMap<String, Login>> {
        let permit = self.reads.clone().acquire_owned().await.unwrap();
        let (path, cluster) = (self.registry.clone(), self.cluster);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            registry(&path, cluster)
        })
        .await
        .map_err(|_| invalid())?
    }

    pub async fn resolve(&self, name: &str) -> Option<RoleId> {
        self.snapshot().await.ok()?.get(name).map(|login| login.id)
    }

    pub async fn authenticate(
        &self,
        conn: &mut Connection,
        user: &str,
        peer: Option<&CertificateDer<'_>>,
    ) -> Result<Identity, LoginFailure> {
        let login = self
            .snapshot()
            .await
            .and_then(|mut users| users.remove(user).ok_or_else(invalid));
        let verifier = match self.method {
            Method::Cert(_) => {
                if peer.and_then(common_name).as_deref() != Some(user) || login.is_err() {
                    return Err(LoginFailure::Certificate);
                }
                None
            }
            Method::Password => {
                self.check_password(conn, login.as_ref().ok()).await?;
                None
            }
            Method::Scram => Some(self.check_scram(conn, login.as_ref().ok()).await?),
        };
        let login = login?;
        // A rotation during a handshake must invalidate the old challenge.
        let snapshot = self.snapshot().await?;
        if snapshot.get(user) != Some(&login) {
            return Err(LoginFailure::Credentials);
        }
        if let Some(verifier) = verifier {
            send(
                conn,
                b'R',
                &[&12u32.to_be_bytes()[..], verifier.as_bytes()].concat(),
            )
            .await?;
        }
        Ok(Identity {
            roles: snapshot
                .into_iter()
                .map(|(name, entry)| vedb::LoginRole {
                    id: entry.id,
                    name,
                    admin: entry.admin,
                    replication: entry.publication.is_some(),
                })
                .collect(),
            role: login.id,
            admin: login.admin,
            publication: login.publication,
            streaming: false,
        })
    }
    // Startup requires TLS before dispatching any authentication method.
    async fn check_password(
        &self,
        conn: &mut Connection,
        login: Option<&Login>,
    ) -> Result<(), LoginFailure> {
        send(conn, b'R', &3u32.to_be_bytes()).await?;
        conn.flush().await?;
        if conn.read_u8().await? != b'p' {
            return Err(LoginFailure::Credentials);
        }
        let bytes = Zeroizing::new(payload(conn, 8192).await?);
        // Charge even unknown roles for a derivation and bound concurrent CPU
        // work independently of the connection lifetime.
        let permit = self.reads.clone().acquire_owned().await.unwrap();
        let (salt, iterations) = login
            .map(|role| (role.salt.clone(), role.iterations))
            .unwrap_or_else(|| (vec![0; 16], 4096));
        let derived = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let password = std::ffi::CStr::from_bytes_with_nul(&bytes)
                .ok()?
                .to_str()
                .ok()?;
            if password.is_empty() {
                return None;
            }
            let salted =
                pgwire::api::auth::sasl::scram::gen_salted_password(password, &salt, iterations)
                    .ok()?;
            Some(ScramSecret::verifier_from_salted_password(
                salt, salted, iterations,
            ))
        })
        .await
        .map_err(|_| invalid())?;
        if let (
            Some(role),
            Some(ScramSecret::Verifier {
                stored_key,
                server_key,
                ..
            }),
        ) = (login, derived)
            && bool::from(role.stored_key.ct_eq(&stored_key) & role.server_key.ct_eq(&server_key))
        {
            return Ok(());
        }
        Err(LoginFailure::Credentials)
    }

    async fn check_scram(
        &self,
        conn: &mut Connection,
        login: Option<&Login>,
    ) -> Result<String, LoginFailure> {
        send(
            conn,
            b'R',
            b"\0\0\0\x0aSCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0",
        )
        .await?;
        conn.flush().await?;
        if conn.read_u8().await? != b'p' {
            return Err(LoginFailure::Credentials);
        }
        let initial = payload(conn, 8192).await?;
        let (rest, header) = if let Some(rest) = initial.strip_prefix(b"SCRAM-SHA-256-PLUS\0") {
            (rest, &b"p=tls-server-end-point,,"[..])
        } else {
            (
                initial
                    .strip_prefix(b"SCRAM-SHA-256\0")
                    .ok_or_else(invalid)?,
                &b"n,,"[..],
            )
        };
        let (len, first) = rest.split_at_checked(4).ok_or_else(invalid)?;
        if u32::from_be_bytes(len.try_into().unwrap()) as usize != first.len()
            || !first.starts_with(header)
        {
            return Err(LoginFailure::Credentials);
        }
        // A missing user still gets a challenge. No placeholder can grant
        // access because success requires the original lookup and a recheck.
        let secret = if let Some(login) = login {
            ScramSecret::Verifier {
                salt: login.salt.clone(),
                iterations: login.iterations,
                stored_key: login.stored_key.clone(),
                server_key: login.server_key.clone(),
            }
        } else {
            let mut salt = vec![0; 16];
            tokio_rustls::rustls::crypto::aws_lc_rs::default_provider()
                .secure_random
                .fill(&mut salt)
                .map_err(|_| invalid())?;
            ScramSecret::Verifier {
                salt,
                iterations: 4096,
                stored_key: vec![0; 32],
                server_key: vec![0; 32],
            }
        };
        let (challenge, waiting) = self
            .scram
            .on_client_first_message_with_secret(first, secret)
            .map_err(|_| invalid())?;
        send(
            conn,
            b'R',
            &[&11u32.to_be_bytes()[..], challenge.as_bytes()].concat(),
        )
        .await?;
        conn.flush().await?;
        if conn.read_u8().await? != b'p' {
            return Err(LoginFailure::Credentials);
        }
        let proof = payload(conn, 8192).await?;
        let verifier = waiting.on_client_final_message(&proof)?;
        Ok(verifier)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};
    mod fixtures {
        include!("../tests/fixtures/sql_auth.rs");
    }
    pub(crate) fn fixture(root: &Path) -> Arc<Auth> {
        fixtures::certificate(root);
        fixtures::registry(root, "valid", 0);
        Auth::from_files(
            root,
            0,
            root.join("server.crt"),
            root.join("server.key"),
            root.join("roles"),
            Method::Scram,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn certificate_requires_a_matching_registered_name() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fixtures::certificate(root);
        fixtures::registry(root, "valid", 0);
        let path = root.join("roles");
        let records = fs::read_to_string(&path).unwrap();
        let cert = root.join("server.crt");
        let auth = Auth::from_files(
            root,
            0,
            cert.clone(),
            root.join("server.key"),
            path.clone(),
            Method::Cert(cert.clone()),
        )
        .unwrap();
        // Exercise the post-handshake mapping with a known CN.
        let leaf = CertificateDer::from_pem_file(cert).unwrap();
        let (server, client) = tokio::io::duplex(128);
        drop(client); // Unexpected password or SCRAM I/O must fail immediately.
        let mut conn: Connection = tokio::io::BufWriter::new(Box::new(server));
        for (user, peer) in [
            ("app", None),
            ("manager", Some(&leaf)),
            ("localhost", Some(&leaf)),
        ] {
            assert!(matches!(
                auth.authenticate(&mut conn, user, peer).await,
                Err(LoginFailure::Certificate)
            ));
        }
        fs::write(path, records.replace("7 app ", "7 localhost ")).unwrap();
        let identity = auth
            .authenticate(&mut conn, "localhost", Some(&leaf))
            .await
            .ok()
            .unwrap();
        assert!(identity.role == RoleId::new(7).unwrap());
        assert!(!identity.admin);
    }

    pub(crate) fn bounded_probe(
        cmd: &mut std::process::Command,
        limit: std::time::Duration,
    ) -> io::Result<std::process::Output> {
        use std::process::Stdio;
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let deadline = std::time::Instant::now() + limit;
        loop {
            match child.try_wait() {
                Ok(Some(_)) => return child.wait_with_output(),
                Ok(None) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(10))
                }
                result => {
                    let _ = child.kill();
                    child.wait()?;
                    result?;
                    return Err(io::ErrorKind::TimedOut.into());
                }
            }
        }
    }

    #[test]
    fn pgoutput_probe_reaps_silent_child() {
        let result = bounded_probe(
            std::process::Command::new("sleep").arg("10"),
            std::time::Duration::from_millis(50),
        );
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
    }

    pub(crate) async fn check_replica(root: &Path, db: crate::Shared) {
        fixtures::certificate(root);
        fixtures::registry(root, "valid", 42);
        let path = root.join("roles");
        let records = fs::read_to_string(&path)
            .unwrap()
            .replace("\n9 manager", " replication:vedb_2:pub:t=16384\n9 manager");
        fs::write(&path, records).unwrap();
        let auth = Auth::from_files(
            root,
            42,
            root.join("server.crt"),
            root.join("server.key"),
            path,
            Method::Scram,
        )
        .unwrap();
        assert_eq!(auth.system_id(), 42);
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = socket.local_addr().unwrap().port();
        let task = tokio::spawn(crate::listener::listen(
            socket,
            db,
            true,
            Arc::new(Semaphore::new(4 << 20)),
            Some(auth),
        ));
        let mut cmd = fixtures::client(root, port, "valid");
        cmd.args([
            "-U",
            "reader",
            "-d",
            "dbname=postgres replication=database",
            "-c",
            "IDENTIFY_SYSTEM",
        ]);
        let result = tokio::task::spawn_blocking(move || {
            bounded_probe(&mut cmd, std::time::Duration::from_secs(8))
        })
        .await
        .unwrap()
        .unwrap();
        task.abort();
        assert!(!result.status.success());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            error.contains("logical replication requires primary"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn resolve_reads_the_current_registry_and_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let auth = fixture(dir.path());
        assert!(auth.resolve("app").await == RoleId::new(7));
        assert!(auth.resolve("manager").await == RoleId::new(9));
        assert!(auth.resolve("Reader").await.is_none());
        let path = dir.path().join("roles");
        let updated = fs::read_to_string(&path)
            .unwrap()
            .replace("8 reader ", "8 analyst ");
        fs::write(&path, updated).unwrap();
        assert!(auth.resolve("reader").await.is_none());
        assert!(auth.resolve("analyst").await == RoleId::new(8));
        fixtures::registry(dir.path(), "valid", 42);
        assert!(auth.resolve("app").await.is_none());
        fs::remove_file(path).unwrap();
        assert!(auth.resolve("manager").await.is_none());
    }

    #[tokio::test]
    async fn password_requires_exact_frame_and_current_verifier() {
        let root = tempfile::tempdir().unwrap();
        let mut auth = fixture(root.path());
        Arc::get_mut(&mut auth).unwrap().method = Method::Password;
        for (tag, body, user, success) in [
            (b'p', &b"valid\0"[..], "app", true),
            (b'p', b"valid\0", "absent", false),
            (b'Q', b"valid\0", "app", false),
            (b'p', b"valid", "app", false),
            (b'p', b"valid\0other\0", "app", false),
            (b'p', b"\xff\0", "app", false),
            (b'p', b"invalid\0", "app", false),
            (b'p', b"\0", "app", false),
        ] {
            let (client, server) = tokio::io::duplex(8192);
            let mut client: Connection = tokio::io::BufWriter::new(Box::new(client));
            let mut server: Connection = tokio::io::BufWriter::new(Box::new(server));
            send(&mut client, tag, body).await.unwrap();
            client.shutdown().await.unwrap();
            let result = auth.authenticate(&mut server, user, None).await;
            drop(server);
            assert_eq!(client.read_u8().await.unwrap(), b'R');
            assert_eq!(
                payload(&mut client, 8192).await.unwrap(),
                3u32.to_be_bytes()
            );
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
            assert_eq!(result.is_ok(), success);
        }
    }

    #[tokio::test]
    async fn password_requires_both_verifier_keys() {
        let root = tempfile::tempdir().unwrap();
        let auth = fixture(root.path());
        for (change_stored, change_server) in [(false, false), (true, false), (false, true)] {
            let mut role = auth.snapshot().await.unwrap().remove("app").unwrap();
            if change_stored {
                role.stored_key[0] ^= 1;
            }
            if change_server {
                role.server_key[0] ^= 1;
            }
            let (client, server) = tokio::io::duplex(8192);
            let mut client: Connection = tokio::io::BufWriter::new(Box::new(client));
            let mut server: Connection = tokio::io::BufWriter::new(Box::new(server));
            send(&mut client, b'p', b"valid\0").await.unwrap();
            client.shutdown().await.unwrap();
            let result = auth.check_password(&mut server, Some(&role)).await;
            assert_eq!(result.is_ok(), !change_stored && !change_server);
        }
    }

    #[tokio::test]
    async fn malformed_scram_frames_stop_before_the_next_challenge() {
        let root = tempfile::tempdir().unwrap();
        let auth = fixture(root.path());
        for (first_tag, header, challenges) in
            [(b'Q', b"n,,", 1), (b'p', b"y,,", 1), (b'p', b"n,,", 2)]
        {
            let (client, server) = tokio::io::duplex(8192);
            let mut client: Connection = tokio::io::BufWriter::new(Box::new(client));
            let mut server: Connection = tokio::io::BufWriter::new(Box::new(server));
            let first = [&header[..], b"n=app,r=abcdefgh"].concat();
            let body = [
                &b"SCRAM-SHA-256\0"[..],
                &(first.len() as u32).to_be_bytes(),
                &first,
            ]
            .concat();
            send(&mut client, first_tag, &body).await.unwrap();
            send(&mut client, b'Q', b"").await.unwrap();
            client.shutdown().await.unwrap();
            assert!(matches!(
                auth.authenticate(&mut server, "app", None).await,
                Err(LoginFailure::Credentials)
            ));
            drop(server);
            for code in 10u32..10 + challenges {
                assert_eq!(client.read_u8().await.unwrap(), b'R');
                assert!(
                    payload(&mut client, 8192)
                        .await
                        .unwrap()
                        .starts_with(&code.to_be_bytes())
                );
            }
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn rotation_during_scram_invalidates_the_pending_login() {
        check_pending_login(false).await;
        check_pending_login(true).await;
    }

    async fn check_pending_login(rotate: bool) {
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let auth = fixture(root.path());
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cmd = fixtures::client(root.path(), socket.local_addr().unwrap().port(), "valid");
        cmd.args(["-c", "SELECT 1"]);
        let child =
            tokio::task::spawn_blocking(move || bounded_probe(&mut cmd, Duration::from_secs(8)));
        tokio::time::timeout(Duration::from_secs(10), async {
            let (mut stream, _) = socket.accept().await.unwrap();
            assert_eq!(stream.read_u32().await.unwrap(), 8);
            assert_eq!(stream.read_u32().await.unwrap(), 80877103);
            stream.write_all(b"S").await.unwrap();
            let tls = auth.tls.accept(stream).await.unwrap();
            let mut client: Connection = tokio::io::BufWriter::new(Box::new(tls));
            payload(&mut client, 8192).await.unwrap();
            let (inner, outer) = tokio::io::duplex(8192);
            let mut server: Connection = tokio::io::BufWriter::new(Box::new(inner));
            let mut pending: Connection = tokio::io::BufWriter::new(Box::new(outer));
            // Pause the in-memory exchange after the challenge, before the
            // stock client responds. No scheduling assumptions or sleeps.
            let exchange = async {
                for code in [10u32, 11] {
                    assert_eq!(pending.read_u8().await.unwrap(), b'R');
                    let body = payload(&mut pending, 8192).await.unwrap();
                    assert!(body.starts_with(&code.to_be_bytes()));
                    if rotate && code == 11 {
                        fixtures::registry(root.path(), "rotated", 0);
                    }
                    send(&mut client, b'R', &body).await.unwrap();
                    client.flush().await.unwrap();
                    assert_eq!(client.read_u8().await.unwrap(), b'p');
                    send(
                        &mut pending,
                        b'p',
                        &payload(&mut client, 8192).await.unwrap(),
                    )
                    .await
                    .unwrap();
                    pending.flush().await.unwrap();
                }
            };
            let (result, ()) = tokio::join!(auth.authenticate(&mut server, "app", None), exchange);
            if rotate {
                assert!(matches!(result, Err(LoginFailure::Credentials)));
            } else {
                assert!(result.is_ok());
            }
        })
        .await
        .unwrap();
        // The probe stops at proof verification, before session startup.
        child.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn standalone_handshake() {
        use crate::{Server, listener::listen};
        use fixtures::{client, sql};
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_owned();
        let auth = fixture(&root);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let db = Server::Local(Arc::new(tokio::sync::Mutex::new(
            vedb::Database::open(&root.join("db")).unwrap(),
        )));
        let task = tokio::spawn(listen(
            listener,
            Arc::new(db),
            false,
            Arc::new(Semaphore::new(4 << 20)),
            Some(auth),
        ));
        // Even a valid backend key must travel over TLS on this listener.
        let (backend, key) = crate::cancel::Backend::register().unwrap();
        let signal = backend.begin();
        let mut plain = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        plain.write_u32(16).await.unwrap();
        plain.write_u32(80877102).await.unwrap();
        plain.write_all(&key).await.unwrap();
        assert_eq!(plain.read(&mut [0]).await.unwrap(), 0);
        assert!(!*signal.borrow());
        tokio::task::spawn_blocking(move || {
            let command = || client(&root, port, "valid");
            assert!(sql(&mut command(), "SELECT 42").status.success());
            assert!(
                sql(command().env("PGCHANNELBINDING", "disable"), "SELECT 42")
                    .status
                    .success()
            );
            for (key, value) in [
                ("-U", "absent"),
                ("-d", "missing"),
                ("-d", "dbname=postgres replication=database"),
            ] {
                assert!(
                    !sql(command().args([key, value]), "SELECT 42")
                        .status
                        .success()
                );
            }
            assert!(
                !sql(
                    command()
                        .env("PGCHANNELBINDING", "disable")
                        .env("PGSSLMODE", "disable"),
                    "SELECT 1"
                )
                .status
                .success()
            );
            assert!(
                !sql(&mut client(&root, port, "wrong"), "SELECT 1")
                    .status
                    .success()
            );
            // A dedicated login reaches the primary stream admission check.
            // This database has never activated logical capture.
            let file = root.join("roles");
            let registry = fs::read_to_string(&file)
                .unwrap()
                .replace("\n9 manager", " replication:vedb_2:pub:t=16384\n9 manager");
            fs::write(file, registry).unwrap();
            let roles = sql(
                &mut command(),
                "SELECT oid,rolname,rolcreatedb,rolreplication FROM pg_roles ORDER BY oid",
            );
            assert_eq!(roles.stdout, b"7|app|f|f\n8|reader|f|t\n9|manager|t|f\n");
            let check = include_str!("../tests/debezium/login.sql")
                .lines()
                .next()
                .unwrap();
            assert_eq!(
                sql(command().args(["-U", "reader"]), check).stdout,
                b"t|t|f|f|f|f\n"
            );
            assert_eq!(sql(&mut command(), check).stdout, b"t|f|f|f|f|f\n");
            for (login, query) in [
                ("manager", "SELECT * FROM vedb_create_logical_slot()"),
                ("reader", "SELECT * FROM vedb_slot_snapshot()"),
            ] {
                let result = bounded_probe(
                    command().args(["-U", login, "-c", query]),
                    std::time::Duration::from_secs(8),
                )
                .unwrap();
                let text = String::from_utf8_lossy(&result.stderr);
                assert!(
                    !result.status.success() && text.contains("capture-enabled primary"),
                    "{text}"
                );
            }
            let foreign = bounded_probe(
                command().args([
                    "-U",
                    "reader",
                    "-d",
                    "dbname=other replication=database",
                    "-c",
                    "IDENTIFY_SYSTEM",
                ]),
                std::time::Duration::from_secs(8),
            )
            .unwrap();
            assert!(
                String::from_utf8_lossy(&foreign.stderr)
                    .contains("replication unavailable on SQL listeners")
            );
            let identify = |login: &str| {
                bounded_probe(
                    command().args([
                        "-U",
                        login,
                        "-d",
                        "dbname=postgres replication=database",
                        "-c",
                        "IDENTIFY_SYSTEM",
                    ]),
                    std::time::Duration::from_secs(8),
                )
                .unwrap()
            };
            let error = identify("reader");
            assert!(!error.status.success());
            let text = String::from_utf8_lossy(&error.stderr);
            assert!(text.contains("capture-enabled primary"), "{text}");
            for login in ["app", "manager"] {
                let error = identify(login);
                assert!(!error.status.success());
                assert!(
                    String::from_utf8_lossy(&error.stderr)
                        .contains("replication identity required")
                );
            }
            fixtures::registry(&root, "next", 1);
            assert!(!sql(&mut command(), "SELECT 1").status.success());
        })
        .await
        .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[hegel::test]
    fn verifier_fields_are_checked(tc: TestCase) {
        let n = tc.draw(gs::integers::<u8>()) as usize;
        let salt = STANDARD.encode(vec![0; n]);
        let key = STANDARD.encode([1; 32]);
        let verifier = format!("SCRAM-SHA-256$4096:{salt}${key}:{key}");
        let result = login(RoleId::new(1).unwrap(), &verifier);
        assert_eq!(result.is_ok(), (16..=64).contains(&n));
        for n in 0..verifier.len() {
            assert!(login(RoleId::new(1).unwrap(), &verifier[..n]).is_err());
        }
    }

    #[test]
    fn registry_is_validated_as_a_unit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("roles");
        let (salt, key) = (STANDARD.encode([1; 16]), STANDARD.encode([1; 32]));
        let verifier = format!("SCRAM-SHA-256$4096:{salt}${key}:{key}");
        let record = format!("7 app {verifier}");
        for invalid in [
            String::new(),
            format!("0 user {verifier}"),
            format!("{record}\n7 other {verifier}"),
            format!("{record}\n8 app {verifier}"),
            format!("{record} extra"),
            format!(
                "{record} replication:vedb_2:pub:t=16384\n8 other {verifier} replication:vedb_2:other:u=16387"
            ),
            format!("{record}\n8 other invalid"),
            "x".repeat(65536),
        ] {
            fs::write(&path, format!("VEDB-SQL-1 42\n{invalid}")).unwrap();
            assert!(registry(&path, 42).is_err());
        }
        fs::write(&path, format!("VEDB-SQL-1 42\n{record}")).unwrap();
        let users = registry(&path, 42).unwrap();
        let mut session = vedb::Session::default().authenticated(users["app"].id);
        let mut db = vedb::Database::open(&dir.path().join("data")).unwrap();
        for sql in ["BEGIN", "SELECT 1", "ROLLBACK"] {
            db.execute_in(&mut session, sql).unwrap();
            assert!(session.role() == RoleId::new(7));
        }
    }
}

#[test]
fn pgoutput_registry_rejects_ambiguous_permissions() {
    let mut spec = format!("replication:vedb_1:{}:", "_".repeat(63));
    for i in 0..64 {
        if i != 0 {
            spec.push(',');
        }
        spec.push_str(&format!("t_{i}={}", 16384 + 3 * i));
    }
    assert_eq!(publication(&spec).unwrap().tables.len(), 64);
    assert!(publication(&format!("{spec},extra=16576")).is_err());
    assert!(publication(&spec.replace("vedb_1:", "vedb_1:_")).is_err());
    let p = publication("replication:vedb_2:pub:t=16384,u=16387").unwrap();
    assert_eq!(p.slot, 2);
    assert_eq!(p.name, "pub");
    assert_eq!(p.tables[&16387], "u");
    for spec in [
        "replication:vedb_0:pub:t=16384",
        "replication:vedb_1:pub:t=16384,u=16384",
        "replication:vedb_1:pub:t=16384,t=16387",
        "replication:vedb_1:pub:t=16383",
        "replication:vedb_1:pub:t=16385",
        "replication:vedb_1:pub:t=16381",
        "replication:vedb_1:pub:0t=16384",
        "replication:vedb_1:pub:9=16384",
        "replication:vedb_1:pub:=16384",
        "replication:vedb_1:pub:t=16384:admin",
        "replication:vedb_1:pub:",
        "replication:vedb_1:public.*:t=16384",
        "replication:vedb_1:pub:x.t=16384",
    ] {
        assert!(publication(spec).is_err(), "{spec}");
    }
}
