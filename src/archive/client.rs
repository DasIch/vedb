//! Path-style S3 with a single identity per process. Let curl load netrc on
//! each transfer, so atomic file replacement rotates keys without a restart.
use std::{
    env, io,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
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

pub(super) enum Client {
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

// curl can fall back to an unsigned request if the host is missing from
// netrc. Require exactly one complete entry, including after key rotation.
fn check_identity(file: &Path, endpoint: &str) -> io::Result<()> {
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
    if entry.len() > 4096
        || words.next() != Some("machine")
        || words.next() != Some(host)
        || words.next() != Some("login")
        || !words
            .next()
            .is_some_and(|s| s.bytes().all(|b| b.is_ascii_alphanumeric()))
        || words.next() != Some("password")
        || !words.next().is_some_and(|s| {
            s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"+/=".contains(&b))
        })
        || words.next().is_some()
    {
        return Err(invalid());
    }
    Ok(())
}

impl Client {
    pub(super) fn configured(role: Role) -> io::Result<Self> {
        let Some(endpoint) = env::var_os("VEDB_ARCHIVE_ENDPOINT") else {
            if [Role::Upload { seed: None }, Role::Backup, Role::Restore]
                .iter()
                .any(|r| env::var_os(r.file()).is_some())
                || env::var_os("VEDB_ARCHIVE_REGION").is_some()
            {
                return Err(io::Error::other("missing VEDB_ARCHIVE_ENDPOINT"));
            }
            return Ok(Self::Emulator);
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
        Ok(Self::Signed {
            endpoint: endpoint.into(),
            region,
            file,
            role,
        })
    }

    fn command(&self, path: &str, key: &str, put: bool) -> io::Result<Command> {
        let mut cmd = Command::new("curl");
        cmd.args([
            "-q",
            "-s",
            "--noproxy",
            "*",
            "--proto",
            "=https",
            "--globoff",
            "--max-time",
            "10",
        ])
        .env_remove("SSLKEYLOGFILE")
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
        if let Some(ca) = env::var_os("AWS_CA_BUNDLE") {
            cmd.arg("--cacert").arg(ca);
        } else if matches!(self, Self::Emulator) {
            return Err(io::Error::other("missing AWS_CA_BUNDLE"));
        }
        let emulator;
        let (endpoint, region) = match self {
            Self::Emulator => {
                cmd.args(["-u", "test:test"]);
                let port = match env::var("VEDB_TEST_EMULATOR_PORT") {
                    Err(env::VarError::NotPresent) => 9297,
                    value => value
                        .ok()
                        .and_then(|s| s.parse::<u16>().ok())
                        .filter(|&port| port != 0)
                        .ok_or_else(|| io::Error::other("invalid VEDB_TEST_EMULATOR_PORT"))?,
                };
                emulator = format!("https://127.0.0.1:{port}");
                (emulator.as_str(), "us-east-1")
            }
            Self::Signed {
                endpoint,
                region,
                file,
                role,
            } => {
                if put && !role.allows_put(key) {
                    return Err(io::Error::other("archive role cannot publish object"));
                }
                check_identity(file, endpoint)?;
                cmd.arg("--netrc-file").arg(file);
                (endpoint.as_str(), region.as_str())
            }
        };
        cmd.args([
            "--aws-sigv4",
            &format!("aws:amz:{region}:s3"),
            "-w",
            "%{http_code}",
            &format!("{endpoint}/{path}/{key}"),
        ]);
        if put {
            cmd.args(["-X", "PUT", "-H", "If-None-Match: *", "--data-binary", "@-"])
                .stdin(Stdio::piped());
        }
        Ok(cmd)
    }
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
    let client = Client::Signed {
        role: Role::Restore,
        file: file.clone(),
        region: "us-east-1".into(),
        endpoint: endpoint.into(),
    };
    assert!(client.command("bucket/1/1", "3.wal", true).is_err());
    assert!(client.command("bucket/1/1", "3.wal", false).is_err());
    for text in [
        "machine s3.us-east-1.amazonaws.com login LOGIN password BAD!",
        "machine s3.us-east-1.amazonaws.com login LOGIN password VALUE default login OTHER password VALUE",
        "machine s3.us-east-1.amazonaws.com login LOGIN password",
        "machine s3.us-east-1.amazonaws.com login BAD! password VALUE",
        &"a".repeat(4097),
    ] {
        std::fs::write(&file, text).unwrap();
        assert!(check_identity(&file, endpoint).is_err());
    }
    std::fs::write(
        &file,
        "machine s3.us-east-1.amazonaws.com login LOGIN password VALUE+123/=",
    )
    .unwrap();
    let cmd = client.command("bucket/1/1", "3.wal", false).unwrap();
    let args = format!("{cmd:?}");
    assert!(!args.contains("LOGIN") && !args.contains("VALUE"));
}

impl Client {
    pub(super) fn object(
        &self,
        path: &str,
        key: &str,
        put: Option<&[u8]>,
        limit: u64,
    ) -> io::Result<Option<Vec<u8>>> {
        let mut cmd = self.command(path, key, put.is_some())?;
        let mut output = exchange(&mut cmd, put, limit)?;
        let status = output.split_off(output.len() - 3);
        match status.as_slice() {
            b"200" => Ok(Some(output)),
            b"412" if put.is_some() => Ok(None),
            b"404" if put.is_none() && output.windows(9).any(|s| s == b"NoSuchKey") => Ok(None),
            _ => Err(io::Error::other(format!(
                "archive HTTP {}",
                String::from_utf8_lossy(&status)
            ))),
        }
    }
}
// One WAL frame bounds an entry. Allow the archive header, CRC and curl status.
// Close the pipe on overflow and reap curl even if writing its stdin failed.
fn exchange(cmd: &mut Command, put: Option<&[u8]>, limit: u64) -> io::Result<Vec<u8>> {
    let limit = limit + 3; // curl appends a three-digit HTTP status.
    let mut child = cmd.spawn()?;
    let mut output = Vec::new();
    let result = (|| {
        if let Some(bytes) = put {
            child.stdin.take().unwrap().write_all(bytes)?;
        }
        child
            .stdout
            .take()
            .unwrap()
            .take(limit + 1)
            .read_to_end(&mut output)?;
        if output.len() as u64 > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversize archive response",
            ));
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = child.kill();
    }
    let status = child.wait()?;
    result?;
    if !status.success() || output.len() < 3 {
        return Err(io::Error::other("archive transport failed"));
    }
    Ok(output)
}

#[test]
fn archive_reaps_early_exits() {
    for _ in 0..4 {
        let mut cmd = Command::new("false");
        cmd.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped());
        assert!(exchange(&mut cmd, Some(&vec![0; 1024 * 1024]), 4096).is_err());
    }
}
