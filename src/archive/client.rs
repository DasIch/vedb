//! S3 archive transfers with SDK defaults and explicit loopback test configuration.
use aws_sdk_s3::config::{
    Intercept, RuntimeComponents,
    interceptors::{
        BeforeDeserializationInterceptorContextMut, BeforeTransmitInterceptorContextRef,
    },
};
use aws_sdk_s3::{
    config::{BehaviorVersion, Credentials, Region},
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
    sync::{Arc, OnceLock, mpsc},
    time::Duration,
};
use tokio::sync::OnceCell;

#[derive(Clone, Copy)]
pub(super) enum Role {
    Upload { seed: Option<u64> },
    Backup,
    Restore,
}

impl Role {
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

pub(super) struct Client(Arc<Connection>);

struct Connection {
    target: Target,
    cached: OnceCell<aws_sdk_s3::Client>,
}

enum Target {
    #[cfg(test)]
    Segment(String, Vec<u8>),
    Emulator,
    Signed {
        endpoint: Option<String>,
        region: Option<String>,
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

fn transport() -> io::Error {
    io::Error::other("archive transport failed")
}

impl Client {
    fn new(target: Target) -> Self {
        Self(Arc::new(Connection {
            target,
            cached: OnceCell::new(),
        }))
    }

    #[cfg(test)]
    pub(super) fn segment(index: u64, bytes: Vec<u8>) -> Self {
        Self::new(Target::Segment(format!("{index}.wal"), bytes))
    }

    pub(super) fn emulator() -> Self {
        Self::new(Target::Emulator)
    }

    pub(super) fn configured(role: Role) -> io::Result<Self> {
        let endpoint = env::var_os("VEDB_ARCHIVE_ENDPOINT")
            .map(|value| {
                value
                    .into_string()
                    .ok()
                    .filter(|s| valid_endpoint(s))
                    .ok_or_else(|| io::Error::other("invalid HTTPS archive endpoint"))
            })
            .transpose()?;
        if endpoint.is_none() && env::var_os("VEDB_TEST_EMULATOR_PORT").is_some() {
            return Ok(Self::emulator());
        }
        let region = env::var_os("VEDB_ARCHIVE_REGION")
            .map(|value| {
                value
                    .into_string()
                    .ok()
                    .filter(|s| {
                        !s.is_empty()
                            && s.bytes()
                                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                    })
                    .ok_or_else(|| io::Error::other("invalid VEDB_ARCHIVE_REGION"))
            })
            .transpose()?;
        Ok(Self::new(Target::Signed {
            endpoint,
            region,
            role,
        }))
    }
}

impl Connection {
    async fn connect(&self) -> io::Result<aws_sdk_s3::Client> {
        let mut loader = aws_config::defaults(BehaviorVersion::latest());
        let endpoint = match &self.target {
            #[cfg(test)]
            Target::Segment(..) => unreachable!("offline segment cannot connect"),
            Target::Emulator => {
                let port = env::var("VEDB_TEST_EMULATOR_PORT")
                    .ok()
                    .and_then(|s| s.parse::<u16>().ok())
                    .filter(|&port| port != 0)
                    .ok_or_else(|| io::Error::other("invalid VEDB_TEST_EMULATOR_PORT"))?;
                loader = loader
                    .region(Region::new("us-east-1"))
                    .credentials_provider(Credentials::new("test", "test", None, None, "emulator"));
                Some(format!("https://127.0.0.1:{port}"))
            }
            Target::Signed {
                endpoint, region, ..
            } => {
                if let Some(region) = region {
                    loader = loader.region(Region::new(region.clone()));
                }
                endpoint.clone()
            }
        };
        let shared = loader.load().await;
        let mut config = aws_sdk_s3::config::Builder::from(&shared);
        if let Some(endpoint) = endpoint {
            // Preserve path-style addressing for explicit archive origins.
            config = config.endpoint_url(endpoint).force_path_style(true);
        }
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
        Ok(aws_sdk_s3::Client::from_conf(config.build()))
    }
}

impl Client {
    pub(super) fn object(
        &self,
        bucket: &str,
        prefix: &str,
        key: &str,
        put: Option<&[u8]>,
        limit: u64,
    ) -> io::Result<Option<Vec<u8>>> {
        #[cfg(test)]
        if let Target::Segment(name, data) = &self.0.target {
            assert!(put.is_none());
            assert_eq!(key, name);
            if data.len() as u64 > limit {
                return Err(io::ErrorKind::InvalidData.into());
            }
            return Ok(Some(data.clone()));
        }
        // Synchronous callers include both Tokio tasks and the archive worker.
        static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
        let runtime = RUNTIME.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("archive runtime")
        });
        if put.is_some()
            && let Target::Signed { role, .. } = &self.0.target
            && !role.allows_put(key)
        {
            return Err(io::Error::other("archive role cannot publish object"));
        }
        let connection = Arc::clone(&self.0);
        let bucket = bucket.to_owned();
        let key = format!("{prefix}/{key}");
        let body = put.map(|bytes| ByteStream::from(bytes.to_vec()));
        let (send, receive) = mpsc::channel();
        runtime.spawn(async move {
            let request = async {
                let client = connection
                    .cached
                    .get_or_try_init(|| connection.connect())
                    .await?;
                exchange(client, bucket, key, body, limit).await
            };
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
struct TransferGuard {
    streaming: bool,
    bytes: usize,
}

impl Intercept for TransferGuard {
    fn name(&self) -> &'static str {
        "ArchiveTransferGuard"
    }

    // SDK endpoint overrides can also come from the environment or a profile.
    fn read_before_transmit(
        &self,
        context: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !context.request().uri().starts_with("https://") {
            return Err("archive requires HTTPS".into());
        }
        Ok(())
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
    client: &aws_sdk_s3::Client,
    bucket: String,
    key: String,
    put: Option<ByteStream>,
    limit: u64,
) -> io::Result<Option<Vec<u8>>> {
    let bound = TransferGuard {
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
fn restore_cannot_publish() {
    let client = Client::new(Target::Signed {
        role: Role::Restore,
        region: None,
        endpoint: None,
    });
    let error = client
        .object("bucket", "1/1", "3.wal", Some(&[]), 4096)
        .unwrap_err();
    assert_eq!(error.to_string(), "archive role cannot publish object");
}
