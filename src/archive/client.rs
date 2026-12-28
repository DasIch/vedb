//! Path-style S3. Reload the role's credentials before each transfer.
use aws_sdk_s3::config::{
    Intercept, RuntimeComponents, interceptors::BeforeDeserializationInterceptorContextMut,
};
use aws_sdk_s3::{
    config::{BehaviorVersion, Credentials, Region, retry::RetryConfig},
    primitives::ByteStream,
};
use aws_smithy_http_client::{
    Builder,
    tls::{Provider, TlsContext, TrustStore, rustls_provider::CryptoMode},
};
use aws_smithy_types::{body::SdkBody, config_bag::ConfigBag};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use std::{
    env, io,
    io::Read,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock, mpsc},
    time::Duration,
};

#[derive(Clone, Copy)]
pub(super) enum Role {
    Upload { seed: Option<u64> },
    Backup,
    Restore,
}

impl Role {
    fn file(self) -> &'static str {
        match self {
            Self::Upload { .. } => "VEDB_ARCHIVE_UPLOAD_NETRC",
            Self::Backup => "VEDB_ARCHIVE_BACKUP_NETRC",
            Self::Restore => "VEDB_ARCHIVE_RESTORE_NETRC",
        }
    }

    fn allows_put(self, key: &str) -> bool {
        let Some((index, suffix)) = key.split_once('.') else {
            return false;
        };
        match (self, suffix) {
            (Self::Upload { .. }, "wal") | (Self::Backup, "base" | "manifest") => true,
            (Self::Upload { seed: Some(seed) }, "base" | "manifest") => index == seed.to_string(),
            _ => false,
        }
    }
}

pub(super) struct Client {
    target: Target,
    cached: Mutex<Option<(Credentials, aws_sdk_s3::Client)>>,
}

enum Target {
    Emulator,
    Signed {
        endpoint: String,
        region: String,
        file: PathBuf,
        role: Role,
    },
}

// No userinfo, paths, alternate protocols, URL globbing or query strings.
fn valid_endpoint(endpoint: &str) -> bool {
    let Some(authority) = endpoint.strip_prefix("https://") else {
        return false;
    };
    let host = match authority.split_once(':') {
        Some((host, port)) if port.parse::<u16>().is_ok_and(|n| n != 0) => host,
        Some(_) => return false,
        None => authority,
    };
    host.split('.').all(|label| {
        !label.is_empty()
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

fn credentials(file: &Path, endpoint: &str) -> io::Result<Credentials> {
    let invalid = || io::Error::other("invalid archive credential file");
    let mut entry = String::new();
    std::fs::File::open(file)
        .map_err(|_| invalid())?
        .take(4097)
        .read_to_string(&mut entry)
        .map_err(|_| invalid())?;
    let host = endpoint
        .trim_start_matches("https://")
        .split(':')
        .next()
        .unwrap();
    let mut words = entry.split_ascii_whitespace();
    let [machine, name, login, id, password, secret] =
        std::array::from_fn(|_| words.next().unwrap_or(""));
    if entry.len() > 4096
        || machine != "machine"
        || name != host
        || login != "login"
        || id.is_empty()
        || !id.bytes().all(|b| b.is_ascii_alphanumeric())
        || password != "password"
        || secret.is_empty()
        || !secret
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+/=".contains(&b))
        || words.next().is_some()
    {
        return Err(invalid());
    }
    Ok(Credentials::new(id, secret, None, None, "archive"))
}

fn transport() -> io::Error {
    io::Error::other("archive transport failed")
}

impl Client {
    fn new(target: Target) -> Self {
        Self {
            target,
            cached: Mutex::new(None),
        }
    }

    pub(super) fn emulator() -> Self {
        Self::new(Target::Emulator)
    }

    pub(super) fn configured(role: Role) -> io::Result<Self> {
        let Some(endpoint) = env::var_os("VEDB_ARCHIVE_ENDPOINT") else {
            if [Role::Upload { seed: None }, Role::Backup, Role::Restore]
                .iter()
                .any(|r| env::var_os(r.file()).is_some())
                || env::var_os("VEDB_ARCHIVE_REGION").is_some()
            {
                return Err(io::Error::other("missing VEDB_ARCHIVE_ENDPOINT"));
            }
            return Ok(Self::emulator());
        };
        let endpoint = endpoint
            .to_str()
            .filter(|s| valid_endpoint(s))
            .ok_or_else(|| io::Error::other("invalid HTTPS archive endpoint"))?;
        let region = env::var("VEDB_ARCHIVE_REGION")
            .ok()
            .filter(|s| {
                !s.is_empty()
                    && s.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            })
            .ok_or_else(|| io::Error::other("invalid VEDB_ARCHIVE_REGION"))?;
        let file = env::var_os(role.file())
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or_else(|| io::Error::other(format!("expected absolute {}", role.file())))?;
        Ok(Self::new(Target::Signed {
            endpoint: endpoint.into(),
            region,
            file,
            role,
        }))
    }

    fn sdk(&self, key: &str, put: bool) -> io::Result<aws_sdk_s3::Client> {
        let emulator;
        let (endpoint, region, identity) = match &self.target {
            Target::Emulator => {
                let port = match env::var("VEDB_TEST_EMULATOR_PORT") {
                    Err(env::VarError::NotPresent) => 9297,
                    value => value
                        .ok()
                        .and_then(|s| s.parse::<u16>().ok())
                        .filter(|&port| port != 0)
                        .ok_or_else(|| io::Error::other("invalid VEDB_TEST_EMULATOR_PORT"))?,
                };
                emulator = format!("https://127.0.0.1:{port}");
                (
                    emulator.as_str(),
                    "us-east-1",
                    Credentials::new("test", "test", None, None, "emulator"),
                )
            }
            Target::Signed {
                endpoint,
                region,
                file,
                role,
            } => {
                if put && !role.allows_put(key) {
                    return Err(io::Error::other("archive role cannot publish object"));
                }
                (
                    endpoint.as_str(),
                    region.as_str(),
                    credentials(file, endpoint)?,
                )
            }
        };
        let mut cached = self.cached.lock().unwrap();
        if let Some((previous, client)) = &*cached
            && previous == &identity
        {
            return Ok(client.clone());
        }
        let mut config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(region.to_owned()))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .retry_config(RetryConfig::disabled())
            .credentials_provider(identity.clone());
        if let Some(path) = env::var_os("AWS_CA_BUNDLE") {
            let pem = std::fs::read(path).map_err(|_| transport())?;
            // Smithy expects every custom root to parse and panics on invalid DER.
            let mut roots = rustls::RootCertStore::empty();
            for cert in CertificateDer::pem_slice_iter(&pem) {
                roots
                    .add(cert.map_err(|_| transport())?)
                    .map_err(|_| transport())?;
            }
            if roots.is_empty() {
                return Err(transport());
            }
            let context = TlsContext::builder()
                .with_trust_store(TrustStore::empty().with_pem_certificate(pem))
                .build()
                .map_err(|_| transport())?;
            let http = Builder::new()
                .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
                .tls_context(context)
                .build_https();
            config = config.http_client(http);
        } else if matches!(self.target, Target::Emulator) {
            return Err(io::Error::other("missing AWS_CA_BUNDLE"));
        }
        let client = aws_sdk_s3::Client::from_conf(config.build());
        *cached = Some((identity, client.clone()));
        Ok(client)
    }

    pub(super) fn object(
        &self,
        bucket: &str,
        prefix: &str,
        key: &str,
        put: Option<&[u8]>,
        limit: u64,
    ) -> io::Result<Option<Vec<u8>>> {
        // Synchronous callers include both Tokio tasks and the archive worker.
        static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
        let runtime = RUNTIME.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("archive runtime")
        });
        let client = self.sdk(key, put.is_some())?;
        let bucket = bucket.to_owned();
        let key = format!("{prefix}/{key}");
        let body = put.map(|bytes| ByteStream::from(bytes.to_vec()));
        let (send, receive) = mpsc::channel();
        runtime.spawn(async move {
            let request = exchange(client, bucket, key, body, limit);
            let result = tokio::time::timeout(Duration::from_secs(10), request).await;
            let _ = send.send(result.unwrap_or_else(|_| Err(transport())));
        });
        receive.recv().map_err(|_| transport())?
    }
}

fn failure(status: Option<u16>) -> io::Error {
    match status {
        Some(code) => io::Error::other(format!("archive HTTP {code}")),
        None => transport(),
    }
}

// Smithy buffers PUT and error responses before returning from send().
#[derive(Debug)]
struct ResponseLimit {
    streaming: bool,
    bytes: usize,
}

impl Intercept for ResponseLimit {
    fn name(&self) -> &'static str {
        "ArchiveResponseLimit"
    }

    fn modify_before_deserialization(
        &self,
        context: &mut BeforeDeserializationInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let response = context.response_mut();
        if self.streaming && response.status().is_success() {
            return Ok(());
        }
        let body = std::mem::replace(response.body_mut(), SdkBody::taken());
        *response.body_mut() =
            SdkBody::from_body_1_x(http_body_util::Limited::new(body, self.bytes));
        Ok(())
    }
}

async fn exchange(
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    put: Option<ByteStream>,
    limit: u64,
) -> io::Result<Option<Vec<u8>>> {
    let bound = ResponseLimit {
        streaming: put.is_none(),
        bytes: limit.min(4096) as usize,
    };
    if let Some(body) = put {
        return match client
            .put_object()
            .bucket(bucket)
            .key(key)
            .if_none_match("*")
            .body(body)
            .customize()
            .interceptor(bound)
            .send()
            .await
        {
            Ok(_) => Ok(Some(Vec::new())),
            Err(error) => {
                if error.as_service_error().is_none() {
                    return Err(transport());
                }
                let status = error.raw_response().map(|r| r.status().as_u16());
                if status == Some(412) {
                    Ok(None)
                } else {
                    Err(failure(status))
                }
            }
        };
    }
    let mut body = match client
        .get_object()
        .bucket(bucket)
        .key(key)
        .customize()
        .interceptor(bound)
        .send()
        .await
    {
        Ok(response) => response.body,
        Err(error) => {
            if error.as_service_error().is_none() {
                return Err(transport());
            }
            let status = error.raw_response().map(|r| r.status().as_u16());
            if status == Some(404) && error.as_service_error().is_some_and(|e| e.is_no_such_key()) {
                return Ok(None);
            }
            return Err(failure(status));
        }
    };
    let mut output = Vec::new();
    while let Some(chunk) = body.try_next().await.map_err(|_| transport())? {
        if chunk.len() as u64 > limit - output.len() as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversize archive response",
            ));
        }
        output.extend_from_slice(&chunk);
    }
    Ok(Some(output))
}

#[test]
fn roles_are_scoped_to_their_own_objects() {
    let uploader = Role::Upload { seed: None };
    let seed = Role::Upload { seed: Some(3) };
    for key in [
        "1.wal",
        "3.base",
        "3.manifest",
        "1.base",
        "1.manifest",
        "1.other",
        "unknown",
    ] {
        assert!(!Role::Restore.allows_put(key));
        assert_eq!(uploader.allows_put(key), key == "1.wal");
        assert_eq!(
            seed.allows_put(key),
            matches!(key, "1.wal" | "3.base" | "3.manifest")
        );
        assert_eq!(
            Role::Backup.allows_put(key),
            matches!(key, "3.base" | "3.manifest" | "1.base" | "1.manifest")
        );
    }
}

#[test]
fn signed_client_checks_role_and_exact_identity_before_request() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("restore");
    let endpoint = "https://s3.us-east-1.amazonaws.com";
    assert!(valid_endpoint(endpoint));
    let client = Client::new(Target::Signed {
        role: Role::Restore,
        file: file.clone(),
        region: "us-east-1".into(),
        endpoint: endpoint.into(),
    });
    assert!(client.sdk("3.wal", true).is_err());
    assert!(client.sdk("3.wal", false).is_err());
    for text in [
        "machine s3.us-east-1.amazonaws.com login LOGIN password BAD!",
        "machine s3.us-east-1.amazonaws.com login LOGIN password VALUE default login OTHER password VALUE",
        "machine s3.us-east-1.amazonaws.com login LOGIN password",
        "machine s3.us-east-1.amazonaws.com login BAD! password VALUE",
        &"a".repeat(4097),
    ] {
        std::fs::write(&file, text).unwrap();
        assert!(credentials(&file, endpoint).is_err());
    }
    std::fs::write(
        &file,
        "machine s3.us-east-1.amazonaws.com login LOGIN password VALUE+123/=",
    )
    .unwrap();
    assert_eq!(
        credentials(&file, endpoint).unwrap().access_key_id(),
        "LOGIN"
    );
    assert!(client.sdk("3.wal", true).is_err());
}
