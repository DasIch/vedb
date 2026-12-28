//! One immutable segment per Raft position gives every voter identical
//! boundaries, independent of Ready batching, elections and restart timing.
use crate::core::{Core, Session};
use protobuf::Message;
use raft::{
    GetEntriesContext, Storage,
    eraftpb::{Entry, EntryType},
    storage::MemStorage,
};
use std::{
    io::{self, Write},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

struct Archive {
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
    fn config(cluster: Option<u64>) -> io::Result<Self> {
        let bucket = std::env::var("VEDB_ARCHIVE_BUCKET").map_err(io::Error::other)?;
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(io::Error::other("invalid archive bucket"));
        }
        Ok(Self {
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

    // Local AWS Emulator only. Never inherit a remote endpoint or AWS credentials.
    fn request(&self, index: u64, put: Option<&[u8]>) -> io::Result<Option<Vec<u8>>> {
        let url = format!(
            "https://127.0.0.1:9297/{}/{}/{}/{}.wal",
            self.bucket, self.cluster, self.history, index
        );
        let mut cmd = Command::new("curl");
        cmd.args([
            "-q",
            "-sS",
            "--noproxy",
            "*",
            "--max-time",
            "10",
            "--cacert",
        ])
        .arg(
            std::env::var_os("AWS_CA_BUNDLE")
                .ok_or_else(|| io::Error::other("missing AWS_CA_BUNDLE"))?,
        )
        .args([
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "-u",
            "test:test",
            "-w",
            "%{http_code}",
            &url,
        ])
        .stdout(Stdio::piped());
        if put.is_some() {
            cmd.args(["-X", "PUT", "-H", "If-None-Match: *", "--data-binary", "@-"])
                .stdin(Stdio::piped());
        }
        let mut child = cmd.spawn()?;
        if let Some(bytes) = put {
            child.stdin.take().unwrap().write_all(bytes)?;
        }
        let mut output = child.wait_with_output()?;
        if !output.status.success() || output.stdout.len() < 3 {
            return Err(io::Error::other("archive transport failed"));
        }
        let status = output.stdout.split_off(output.stdout.len() - 3);
        match status.as_slice() {
            b"200" => Ok(Some(output.stdout)),
            b"412" if put.is_some() => Ok(None),
            b"404" if put.is_none() && output.stdout.windows(9).any(|s| s == b"NoSuchKey") => {
                Ok(None)
            }
            _ => Err(io::Error::other(format!(
                "archive HTTP {}",
                String::from_utf8_lossy(&status)
            ))),
        }
    }

    fn upload(&self, entry: &Entry) -> io::Result<()> {
        let bytes = self.seal(entry)?;
        self.request(entry.index, Some(&bytes))?;
        // A successful PUT and a retry after a lost response both require
        // byte-for-byte readback before advancing.
        if self.request(entry.index, None)?.as_deref() != Some(&bytes) {
            return Err(io::Error::other("missing or conflicting archive segment"));
        }
        Ok(())
    }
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

pub(crate) fn start(
    store: &MemStorage,
    cluster: Option<u64>,
) -> io::Result<Option<mpsc::Sender<()>>> {
    if std::env::var_os("VEDB_ARCHIVE_BUCKET").is_none() {
        return Ok(None);
    }
    spawn(Archive::config(cluster)?, store.clone()).map(Some)
}

fn spawn(archive: Archive, store: MemStorage) -> io::Result<mpsc::Sender<()>> {
    let (stop, rx) = mpsc::channel();
    thread::Builder::new()
        .name("archive".into())
        .spawn(move || {
            let mut next = 1;
            loop {
                let delay = match committed(&store, next)
                    .and_then(|e| e.map(|entry| archive.upload(&entry)).transpose())
                {
                    Ok(Some(())) => {
                        next += 1;
                        Duration::ZERO
                    }
                    Ok(None) => Duration::from_millis(100),
                    Err(err) => {
                        eprintln!("archive position {next}: {err}");
                        Duration::from_secs(2)
                    }
                };
                if rx.recv_timeout(delay) != Err(mpsc::RecvTimeoutError::Timeout) {
                    break;
                }
            }
        })?;
    Ok(stop)
}

/// Replay from bootstrap through the requested position, or stop at the
/// first absent object when discovering the contiguous frontier.
pub fn inspect_archive(target: Option<u64>, query: Option<&str>) -> io::Result<()> {
    let archive = Archive::config(None)?;
    let mut core = Core::default();
    let mut position = 0;
    while target != Some(position) {
        let index = position + 1;
        let Some(bytes) = archive.request(index, None)? else {
            if target.is_some() {
                return Err(io::Error::other(format!("missing segment {index}")));
            }
            break;
        };
        let entry = archive.verify(index, &bytes)?;
        let redo = match entry.get_entry_type() {
            EntryType::EntryNormal => entry.data.as_ref(),
            EntryType::EntryConfChangeV2 => &[],
            _ => return Err(io::Error::other("unsupported membership entry")),
        };
        core.apply_committed(index, redo)
            .map_err(io::Error::other)?;
        position = index;
    }
    println!(
        "cluster={} history={} position={} open={}",
        archive.cluster,
        archive.history,
        position,
        core.open_count()
    );
    if let Some(sql) = query {
        let decision = core.decide(&Session::default(), sql, position + 1);
        let mut result = decision.reply.map_err(|e| io::Error::other(e.message))?;
        if decision.proposal.is_some() || result.column.is_none() {
            return Err(io::Error::other("expected SELECT"));
        }
        let mut rows = [0; 128];
        loop {
            let count = result.pull(&mut rows);
            if count == 0 {
                break;
            }
            for value in &rows[..count] {
                println!("{value}");
            }
        }
    }
    Ok(())
}

#[test]
fn archive_stops_at_commit_and_checks_coordinates() {
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let entries = [1, 2].map(|index| Entry {
        index,
        term: 1,
        ..Default::default()
    });
    store.wl().append(&entries).unwrap();
    store.wl().mut_hard_state().commit = 1;
    let first = committed(&store, 1).unwrap().unwrap();
    assert_eq!(first, entries[0]);
    assert!(committed(&store, 2).unwrap().is_none());
    let mut archive = Archive {
        bucket: "test".into(),
        cluster: 17,
        history: 9,
    };
    let mut bytes = archive.seal(&first).unwrap();
    assert_eq!(archive.verify(1, &bytes).unwrap(), first);
    assert!(archive.verify(2, &bytes).is_err());
    archive.cluster += 1;
    assert!(archive.verify(1, &bytes).is_err());
    archive.cluster -= 1;
    archive.history += 1;
    assert!(archive.verify(1, &bytes).is_err());
    archive.history -= 1;
    bytes[28] ^= 1;
    assert!(archive.verify(1, &bytes).is_err());
    bytes[3] = b'2';
    assert!(archive.verify(1, &bytes).is_err());
}

// The CI harness provisions a fresh AWS Emulator bucket for this test.
#[test]
#[ignore = "requires tests/archive.sh"]
fn competing_uploaders_cannot_replace_a_segment() {
    let bucket = std::env::var("VEDB_TEST_ARCHIVE_BUCKET").unwrap();
    let archive = || Archive {
        bucket: bucket.clone(),
        cluster: 7,
        history: 1,
    };
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let entries = [1, 2].map(|index| Entry {
        index,
        term: 1,
        ..Default::default()
    });
    store.wl().append(&entries).unwrap();
    store.wl().mut_hard_state().commit = 1;
    let _worker = spawn(archive(), store).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while archive().request(1, None).unwrap().is_none() {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(50));
    }
    archive().upload(&entries[0]).unwrap();
    let mut conflicting = entries[0].clone();
    conflicting.term += 1;
    assert!(
        archive()
            .upload(&conflicting)
            .unwrap_err()
            .to_string()
            .contains("conflicting")
    );
    assert_eq!(
        archive().request(1, None).unwrap().unwrap(),
        archive().seal(&entries[0]).unwrap()
    );
    assert!(archive().request(2, None).unwrap().is_none());
}
