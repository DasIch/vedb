//! Local operator control. One fixed-size request per connection. The
//! private directory and matching peer UID exclude ordinary SQL clients.
use std::{
    fs, io,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt},
    path::Path,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

fn uid() -> u32 {
    // SAFETY: geteuid has no arguments or preconditions.
    unsafe { libc::geteuid() }
}

pub fn bind(data: &Path) -> io::Result<UnixListener> {
    let dir = data.join("admin");
    if let Err(error) = fs::DirBuilder::new().mode(0o700).create(&dir)
        && error.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(error);
    }
    let metadata = fs::symlink_metadata(&dir)?;
    if !metadata.is_dir() || metadata.uid() != uid() || metadata.mode() & 0o077 != 0 {
        return Err(io::Error::other(
            "expected a private, server-owned admin directory",
        ));
    }
    let path = dir.join("transfer");
    // The voter owns the journal lock. Clean up after an unclean exit.
    if fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_socket()) {
        fs::remove_file(&path)?;
    }
    UnixListener::bind(path)
}

pub async fn serve(listener: UnixListener, cluster: &vedb::Cluster) -> io::Result<()> {
    let mut failures = 0;
    loop {
        let (mut client, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(error) => {
                let Some(delay) = super::accept_delay(&error, failures) else {
                    return Err(error);
                };
                failures = failures.saturating_add(1);
                tokio::time::sleep(delay).await;
                continue;
            }
        };
        failures = 0;
        if !client.peer_cred().is_ok_and(|cred| cred.uid() == uid()) {
            continue;
        }
        let request = async {
            let target = client.read_u64().await?;
            let result = cluster.transfer_leadership(target).await;
            client
                .write_all(result.err().unwrap_or("ok").as_bytes())
                .await
        };
        // A disconnected or slow operator cannot hold the listener forever.
        // Once dispatched the voter finishes independently of the client.
        let _ = timeout(Duration::from_secs(4), request).await;
    }
}

pub async fn request(data: &Path, target: u64) -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let mut client = UnixStream::connect(data.join("admin/transfer")).await?;
        client.write_u64(target).await?;
        let mut reply = String::new();
        client.take(128).read_to_string(&mut reply).await?;
        match reply.as_str() {
            "ok" => Ok(()),
            "" => Err(io::Error::other("transfer outcome unknown")),
            _ => Err(io::Error::other(reply)),
        }
    })
    .await
    .map_err(|_| io::Error::other("transfer outcome unknown"))?
}

#[tokio::test]
async fn control_requires_a_private_directory_and_preserves_unrelated_files() {
    use std::os::unix::fs::PermissionsExt;
    let data = tempfile::tempdir().unwrap();
    let dir = data.path().join("admin");
    let path = dir.join("transfer");
    drop(bind(data.path()).unwrap());
    drop(bind(data.path()).unwrap());
    fs::remove_file(&path).unwrap();
    fs::write(&path, "unrelated").unwrap();
    assert!(bind(data.path()).is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), "unrelated");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        bind(data.path())
            .unwrap_err()
            .to_string()
            .contains("private")
    );
}

#[cfg(test)]
mod tests;
