use super::{Message, TIMEOUT, VOTERS, membership, slot};
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    client::verify_server_name,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    server::{ParsedCertificate, WebPkiClientVerifier},
};
use std::{
    env, io,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    path::Path,
    str::FromStr,
    sync::Arc,
};

const CA: &str = "VEDB_PEER_CA";
const CERT: &str = "VEDB_PEER_CERT";
const KEY: &str = "VEDB_PEER_KEY";

pub struct Peers {
    pub(super) addresses: [SocketAddr; 3],
    ids: Option<[u64; 3]>,
}

impl From<[u16; 3]> for Peers {
    fn from(ports: [u16; 3]) -> Self {
        Self {
            addresses: ports.map(|port| SocketAddr::from((Ipv4Addr::LOCALHOST, port))),
            ids: None,
        }
    }
}

impl FromStr for Peers {
    type Err = io::Error;

    fn from_str(raw: &str) -> io::Result<Self> {
        let fields: [&str; 3] = raw.split(',').collect::<Vec<_>>().try_into().map_err(|_| {
            io::Error::other("expected three VEDB_PEERS ports or ID@IP:PORT endpoints")
        })?;
        let mut ports = [0; 3];
        if !raw.contains('@') {
            for (p, value) in ports.iter_mut().zip(fields) {
                *p = value.parse().map_err(io::Error::other)?;
            }
            return Ok(ports.into());
        }
        let mut ids = VOTERS;
        let mut addresses = Peers::from(ports).addresses;
        for (i, field) in fields.into_iter().enumerate() {
            let (id, address) = field
                .split_once('@')
                .ok_or_else(|| io::Error::other("expected ID@IP:PORT"))?;
            ids[i] = id.parse().map_err(io::Error::other)?;
            if ids[i] == 0 || slot(ids[i]) != i {
                return Err(io::Error::other("member ID does not match endpoint slot"));
            }
            addresses[i] = address.parse().map_err(io::Error::other)?;
        }
        Ok(Self {
            addresses,
            ids: Some(ids),
        })
    }
}

impl Peers {
    // Kubernetes persists a stable Service address but binds the current
    // Pod IP. Never widen the plaintext, loopback-only transport.
    pub(super) fn listen_address(
        &self,
        ordinal: u64,
        host: Option<std::ffi::OsString>,
        port: Option<u16>,
    ) -> io::Result<SocketAddr> {
        let mut address = self.addresses[slot(ordinal)];
        if let Some(host) = host {
            if self.ids.is_none() {
                return Err(io::Error::other("VEDB_RAFT_HOST requires peer TLS"));
            }
            address.set_ip(
                host.to_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| io::Error::other("invalid VEDB_RAFT_HOST"))?,
            );
        }
        if let Some(port) = port {
            address.set_port(port);
        }
        Ok(address)
    }

    pub(super) fn validate(&self) -> io::Result<()> {
        for (i, address) in self.addresses.iter().enumerate() {
            if address.port() == 0
                || address.ip().is_unspecified()
                || self.addresses[..i].contains(address)
            {
                return Err(io::Error::other(
                    "expected three distinct nonzero peer endpoints",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn identity(
        &self,
        path: &Path,
        ordinal: u64,
        cluster: u64,
        bootstrap: bool,
    ) -> io::Result<(u64, String)> {
        let Some(ids) = self.ids else {
            return membership::identity(
                path,
                ordinal,
                self.addresses.map(|a| a.port()),
                cluster,
                bootstrap,
            );
        };
        let id = ids[slot(ordinal)];
        if !path.join("member").try_exists()? && bootstrap != (id == ordinal) {
            return Err(io::Error::other(
                "new volume requires bootstrap ID or fresh replacement ID",
            ));
        }
        // Pin the transport and routes to the volume. Replacing another
        // voter can change its permitted ID without changing our identity.
        Ok((
            id,
            format!("{id} {cluster} {ordinal} tls {:?}", self.addresses),
        ))
    }

    pub(super) fn tls(&self, ordinal: u64, cluster: u64) -> io::Result<Option<Arc<Tls>>> {
        let Some(ids) = self.ids else {
            if [CA, CERT, KEY].iter().any(|key| env::var_os(key).is_some()) {
                return Err(io::Error::other("TLS requires ID@IP:PORT peer endpoints"));
            }
            return Ok(None);
        };
        let required =
            |key| env::var_os(key).ok_or_else(|| io::Error::other(format!("missing {key}")));
        Self::load_tls(
            ids,
            ordinal,
            cluster,
            [required(CA)?, required(CERT)?, required(KEY)?],
        )
        .map(Some)
    }

    fn load_tls(
        ids: [u64; 3],
        ordinal: u64,
        cluster: u64,
        [ca, cert, key]: [impl AsRef<Path>; 3],
    ) -> io::Result<Arc<Tls>> {
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(ca).map_err(io::Error::other)? {
            roots
                .add(cert.map_err(io::Error::other)?)
                .map_err(io::Error::other)?;
        }
        let chain = CertificateDer::pem_file_iter(cert)
            .map_err(io::Error::other)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        let key = PrivateKeyDer::from_pem_file(key)
            .map_err(|_| io::Error::other("invalid peer private key"))?;
        let names = ids
            .map(|id| ServerName::try_from(format!("peer.{id}.cluster-{cluster}.vedb")).unwrap());
        check_name(&chain, &names[slot(ordinal)])?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), provider.clone())
                .build()
                .map_err(io::Error::other)?;
        // SQL enables TLS 1.2 in the shared rustls build. Keep peers on TLS 1.3.
        let versions = &[&rustls::version::TLS13];
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(versions)
            .map_err(io::Error::other)?
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(io::Error::other)?;
        // Each connection carries one frame. The sender closes without reading
        // post-handshake tickets, which can reset TCP before the frame arrives.
        server.send_tls13_tickets = 0;
        let client = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .map_err(io::Error::other)?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(io::Error::other)?;
        Ok(Arc::new(Tls {
            client: Arc::new(client),
            server: Arc::new(server),
            names,
            ids,
        }))
    }
}

fn check_name(chain: &[CertificateDer<'_>], name: &ServerName<'_>) -> io::Result<()> {
    let leaf = chain
        .first()
        .ok_or_else(|| io::Error::other("missing peer certificate"))?;
    let parsed = ParsedCertificate::try_from(leaf).map_err(io::Error::other)?;
    verify_server_name(&parsed, name)
        .map_err(|_| io::Error::other("peer certificate identity mismatch"))
}

pub(super) struct Tls {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
    names: [ServerName<'static>; 3],
    ids: [u64; 3],
}

pub(super) fn receive(socket: TcpStream, cluster: u64, tls: Option<&Tls>) -> io::Result<Message> {
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    let Some(tls) = tls else {
        return super::read_frame(socket, cluster);
    };
    let conn = ServerConnection::new(tls.server.clone()).map_err(io::Error::other)?;
    let mut stream = StreamOwned::new(conn, socket);
    let msg = super::read_frame(&mut stream, cluster)?;
    if msg.from == 0 || tls.ids[slot(msg.from)] != msg.from {
        return Err(io::Error::other("unconfigured member"));
    }
    check_name(
        stream.conn.peer_certificates().unwrap_or_default(),
        &tls.names[slot(msg.from)],
    )?;
    Ok(msg)
}

pub(super) fn send(
    socket: TcpStream,
    msg: &Message,
    cluster: u64,
    tls: Option<&Tls>,
) -> io::Result<()> {
    socket.set_write_timeout(Some(TIMEOUT))?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    let Some(tls) = tls else {
        return super::write_frame(socket, msg, cluster);
    };
    let conn = ClientConnection::new(tls.client.clone(), tls.names[slot(msg.to)].clone())
        .map_err(io::Error::other)?;
    super::write_frame(StreamOwned::new(conn, socket), msg, cluster)
}

#[test]
fn signed_client_cannot_speak_for_another_member() {
    let dir = tempfile::tempdir().unwrap();
    assert!(
        std::process::Command::new("python3")
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/peer_tls.py"))
            .arg("credentials")
            .current_dir(dir.path())
            .status()
            .unwrap()
            .success()
    );
    let load = |id| {
        Peers::load_tls(
            VOTERS,
            id,
            42,
            [
                dir.path().join("ca.pem"),
                dir.path().join(format!("{id}.pem")),
                dir.path().join(format!("{id}.key")),
            ],
        )
        .unwrap()
    };
    let server = load(1);
    let client = load(2);
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    for from in [2, 3, 5] {
        let identity = client.clone();
        let writer = std::thread::spawn(move || {
            let msg = Message {
                from,
                to: 1,
                term: 1,
                ..Default::default()
            };
            send(
                TcpStream::connect(address).unwrap(),
                &msg,
                42,
                Some(&identity),
            )
            .unwrap();
        });
        let result = receive(listener.accept().unwrap().0, 42, Some(&server));
        writer.join().unwrap();
        match from {
            2 => assert_eq!(result.unwrap().from, 2),
            3 => assert_eq!(
                result.unwrap_err().to_string(),
                "peer certificate identity mismatch"
            ),
            _ => assert_eq!(result.unwrap_err().to_string(), "unconfigured member"),
        }
    }
}

#[test]
fn bind_ip_is_local_to_authenticated_transport() {
    let peers: Peers = "1@10.1.0.1:5600,2@10.1.0.2:5600,3@10.1.0.3:5600"
        .parse()
        .unwrap();
    let host = Some("10.2.0.4".into());
    let bound = peers.listen_address(2, host.clone(), Some(5610)).unwrap();
    assert_eq!(bound.to_string(), "10.2.0.4:5610");
    assert_eq!(
        peers.listen_address(2, None, None).unwrap().to_string(),
        "10.1.0.2:5600"
    );
    assert!(peers.listen_address(2, Some("bad".into()), None).is_err());
    assert!(
        Peers::from([1, 2, 3])
            .listen_address(2, host, None)
            .is_err()
    );
}
