//! One immutable segment per Raft position gives every voter identical
//! boundaries, independent of Ready batching, elections and restart timing.
mod base;
mod client;
mod coverage;
pub(crate) mod replay;
mod restore;
pub(crate) mod upload;
use crate::core::{Core, Session};
pub use base::backup;
use client::{Client, Role};
pub use coverage::inspect_archive;
use protobuf::Message;
use raft::{
    GetEntriesContext, Storage,
    eraftpb::{Entry, EntryType},
    storage::MemStorage,
};
pub use replay::inspect_from;
use replay::{Cut, entry_redo, replay_staged, replay_to};
pub use restore::{restore, restore_time};
use std::{
    io::{self, Read, Write},
    process::Command,
    sync::mpsc,
    thread,
    time::Duration,
};
pub(crate) use upload::{Uploader, start};

const MAX_SEGMENT: u64 = crate::journal::SEGMENT + 28 + 4;

pub(crate) struct Archive {
    client: Client,
    bucket: String,
    cluster: u64,
    history: u64,
}

fn number(name: &str) -> io::Result<u64> {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|n| *n != 0)
        .ok_or_else(|| io::Error::other(format!("expected nonzero {name}")))
}

impl Archive {
    fn config(cluster: Option<u64>, role: Role) -> io::Result<Self> {
        let bucket = std::env::var("VEDB_ARCHIVE_BUCKET").map_err(io::Error::other)?;
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(io::Error::other("invalid archive bucket"));
        }
        Ok(Self {
            client: Client::configured(role)?,
            bucket,
            cluster: match cluster {
                Some(id) => id,
                None => number("VEDB_ARCHIVE_CLUSTER")?,
            },
            history: number("VEDB_ARCHIVE_HISTORY")?,
        })
    }

    fn header(&self, index: u64) -> Vec<u8> {
        let mut bytes = b"VEA1".to_vec();
        for n in [self.cluster, self.history, index] {
            bytes.extend(n.to_le_bytes());
        }
        bytes
    }

    fn seal(&self, entry: &Entry) -> io::Result<Vec<u8>> {
        let mut bytes = self.header(entry.index);
        entry.write_to_vec(&mut bytes)?;
        bytes.extend(crc32fast::hash(&bytes).to_le_bytes());
        Ok(bytes)
    }

    fn verify(&self, index: u64, bytes: &[u8]) -> io::Result<Entry> {
        let header = self.header(index);
        if bytes.len() < header.len() + 4 || !bytes.starts_with(&header) {
            return Err(io::Error::other(
                "wrong archive format, identity or position",
            ));
        }
        let (body, sum) = bytes.split_at(bytes.len() - 4);
        if crc32fast::hash(body).to_le_bytes() != sum {
            return Err(io::Error::other("archive checksum mismatch"));
        }
        let entry = Entry::parse_from_bytes(&body[header.len()..])?;
        if entry.index != index {
            return Err(io::Error::other("wrong Raft position"));
        }
        Ok(entry)
    }

    pub(crate) fn request(&self, index: u64, put: Option<&[u8]>) -> io::Result<Option<Vec<u8>>> {
        self.bounded_request(index, put, MAX_SEGMENT)
    }

    fn bounded_request(
        &self,
        index: u64,
        put: Option<&[u8]>,
        limit: u64,
    ) -> io::Result<Option<Vec<u8>>> {
        self.object(&format!("{index}.wal"), put, limit)
    }

    fn object(&self, key: &str, put: Option<&[u8]>, limit: u64) -> io::Result<Option<Vec<u8>>> {
        let path = format!("{}/{}/{}", self.bucket, self.cluster, self.history);
        let mut cmd = self.client.command(&path, key, put.is_some())?;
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

    #[cfg(test)]
    pub(crate) fn for_test(cluster: u64) -> Self {
        Self {
            client: Client::Emulator,
            bucket: std::env::var("VEDB_TEST_ARCHIVE_BUCKET").unwrap(),
            cluster,
            history: 1,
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

fn committed(store: &MemStorage, index: u64) -> io::Result<Option<Entry>> {
    if index > store.rl().hard_state().commit {
        return Ok(None);
    }
    // The committed prefix cannot be replaced. Release the storage lock
    // before encoding or doing any network I/O.
    Ok(store
        .entries(index, index + 1, None, GetEntriesContext::empty(false))
        .map_err(io::Error::other)?
        .pop())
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
