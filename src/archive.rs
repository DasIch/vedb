//! One immutable segment per Raft position gives every voter identical
//! boundaries, independent of Ready batching, elections and restart timing.
mod base;
mod coverage;
use crate::core::{Core, Session};
pub use base::backup;
pub use coverage::inspect_archive;
use protobuf::Message;
use raft::{
    GetEntriesContext, Storage,
    eraftpb::{Entry, EntryType},
    storage::MemStorage,
};
use std::{
    io::{self, Read, Write},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

const MAX_SEGMENT: u64 = crate::journal::SEGMENT + 28 + 4;

pub(crate) struct Archive {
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
        let url = format!(
            "https://127.0.0.1:9297/{}/{}/{}/{key}",
            self.bucket, self.cluster, self.history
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

#[derive(Default)]
pub(crate) struct Cursor {
    pub(crate) verified: u64,
    // Bit n records a successful readback at verified + 1 + n.
    complete: u16,
    next: u32,
}

impl Cursor {
    // Completions are supplied by the shell. A failed PUT or readback leaves
    // the same entry pending, even if the store actually accepted the PUT.
    pub(crate) fn step(
        &mut self,
        archive: &Archive,
        store: &MemStorage,
        mut request: impl FnMut(u64, Option<&[u8]>, u64) -> io::Result<Option<Vec<u8>>>,
    ) -> io::Result<bool> {
        let offset = self.next_offset();
        let index = self.verified + 1 + u64::from(offset);
        let Some(entry) = committed(store, index)? else {
            self.next = 0;
            return Ok(false);
        };
        let bytes = archive.seal(&entry)?;
        // Allow small S3 error documents, but bound readback by the expected entry.
        let limit = (bytes.len() as u64).max(4096);
        request(index, Some(&bytes), 4096)?;
        if request(index, None, limit)?.as_deref() != Some(&bytes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("missing or conflicting archive segment {index}"),
            ));
        }
        self.record_readback(offset);
        Ok(true)
    }

    fn next_offset(&mut self) -> u32 {
        // Scan ahead after a failed request, then retry from the first gap.
        let offset = self.next + (self.complete >> self.next).trailing_ones();
        let offset = if offset == u16::BITS { 0 } else { offset };
        self.next = (offset + 1) % u16::BITS;
        offset
    }

    fn record_readback(&mut self, offset: u32) {
        self.complete |= 1 << offset;
        while self.complete & 1 != 0 {
            self.complete >>= 1;
            self.verified += 1;
            self.next = 0;
        }
    }
}

#[test]
fn every_window_of_upload_outcomes_recovers() {
    // Enumerate the first 16 completions, then let all retries succeed.
    // Model individual positions independently of the sliding bitmap.
    for failures in 0..=u16::MAX {
        let mut cursor = Cursor::default();
        let mut seen = [false; 48];
        for attempt in 0..48 {
            let offset = cursor.next_offset();
            let slot = cursor.verified as usize + offset as usize;
            assert!(!seen[slot]);
            if attempt >= 16 || failures & (1 << attempt) == 0 {
                seen[slot] = true;
                cursor.record_readback(offset);
            }
            let prefix = seen.iter().take_while(|&&done| done).count();
            assert_eq!(cursor.verified as usize, prefix, "failures={failures:#x}");
        }
        assert!(cursor.verified >= 32, "failures={failures:#x}");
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

pub(crate) struct Uploader {
    _stop: mpsc::Sender<()>,
    pub(crate) source: crate::core::ArchiveSource,
}

pub(crate) fn start(
    store: &MemStorage,
    cluster: Option<u64>,
    seed: Option<Vec<u8>>,
) -> io::Result<Option<Uploader>> {
    if std::env::var_os("VEDB_ARCHIVE_BUCKET").is_none() {
        return Ok(None);
    }
    let archive = Archive::config(cluster)?;
    let source = crate::core::ArchiveSource {
        cluster: archive.cluster,
        history: archive.history,
    };
    Ok(Some(Uploader {
        source,
        _stop: spawn(archive, store.clone(), seed, coverage::configured_base()?)?,
    }))
}

fn spawn(
    archive: Archive,
    store: MemStorage,
    seed: Option<Vec<u8>>,
    retained: Option<u64>,
) -> io::Result<mpsc::Sender<()>> {
    let origin = store.first_index().map_err(io::Error::other)? - 1;
    let verified = retained.unwrap_or(origin);
    let (stop, rx) = mpsc::channel();
    thread::Builder::new()
        .name("archive".into())
        .spawn(move || {
            let initialize = || match (retained, &seed) {
                (Some(index), _) => {
                    coverage::verify_local(&archive, &store, origin, seed.as_deref(), index)
                }
                (None, Some(image)) => base::publish_base(&archive, origin, image),
                (None, None) => Ok(()),
            };
            while let Err(error) = initialize() {
                eprintln!("archive base blocked at {verified}: {error}");
                if rx.recv_timeout(Duration::from_secs(2)) != Err(mpsc::RecvTimeoutError::Timeout) {
                    return;
                }
            }
            drop(seed);
            let mut cursor = Cursor {
                verified,
                ..Default::default()
            };
            loop {
                let delay = match cursor.step(&archive, &store, |i, put, limit| {
                    archive.bounded_request(i, put, limit)
                }) {
                    Ok(true) => Duration::ZERO,
                    Ok(false) => Duration::from_millis(100),
                    Err(err) => {
                        eprintln!("archive blocked at {}: {err}", cursor.verified + 1);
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

/// Bootstrap three new voters from an inclusive SQL commit.
pub fn restore(base: u64, target: u64, path: &std::path::Path, peers: [u16; 3]) -> io::Result<()> {
    restore_cut(base, Cut::Commit(target), path, peers)
}

pub fn restore_time(
    base: u64,
    micros: u64,
    path: &std::path::Path,
    peers: [u16; 3],
) -> io::Result<()> {
    restore_cut(base, Cut::Time(micros), path, peers)
}

enum Cut<'a> {
    Inspect(&'a mut Option<u64>),
    Replay(Option<u64>),
    Commit(u64),
    Time(u64),
}

fn restore_cut(base: u64, cut: Cut, path: &std::path::Path, peers: [u16; 3]) -> io::Result<()> {
    let archive = Archive::config(None)?;
    if matches!(cut, Cut::Commit(target) if target <= base) {
        return Err(io::Error::other("SQL commit must follow base"));
    }
    let budget = crate::config::restore_bytes()?;
    let initial = archive.load_bounded(base, budget)?;
    let (mut core, target) = replay_to(&archive, initial, cut)?;
    core.abort_open();
    let mut random = std::fs::File::open("/dev/urandom")?;
    let mut fresh = |old| loop {
        let mut bytes = [0; 8];
        random.read_exact(&mut bytes)?;
        let id = u64::from_le_bytes(bytes);
        if id != 0 && id != old {
            break Ok::<_, io::Error>(id);
        }
    };
    let cluster = fresh(archive.cluster)?;
    let history = fresh(archive.history)?;
    crate::database::Cluster::seed(
        path,
        peers,
        cluster,
        history,
        &core.checkpoint(budget)?,
        target,
    )?;
    println!(
        "cluster={cluster} history={history} position={target} open={}",
        core.open_count()
    );
    Ok(())
}

pub fn inspect_from(base: Option<u64>, target: Option<u64>, query: Option<&str>) -> io::Result<()> {
    let archive = Archive::config(None)?;
    let (core, position) = match base {
        None => replay(&archive, target)?,
        Some(b) => resume(&archive, archive.load(b)?, target)?,
    };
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
            let count = result.pull(&mut rows)?;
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

pub(crate) fn replay(archive: &Archive, target: Option<u64>) -> io::Result<(Core, u64)> {
    resume(archive, Core::default(), target)
}

fn resume(archive: &Archive, core: Core, target: Option<u64>) -> io::Result<(Core, u64)> {
    replay_to(archive, core, Cut::Replay(target))
}

fn entry_redo(entry: &Entry) -> io::Result<&[u8]> {
    match entry.get_entry_type() {
        EntryType::EntryNormal => Ok(entry.data.as_ref()),
        EntryType::EntryConfChangeV2 => Ok(&[]),
        _ => Err(io::Error::other("unsupported membership entry")),
    }
}

fn replay_to(archive: &Archive, core: Core, cut: Cut<'_>) -> io::Result<(Core, u64)> {
    replay_staged(archive, core, cut, None)
}

fn replay_staged(
    archive: &Archive,
    mut core: Core,
    mut cut: Cut<'_>,
    mut staging: Option<&mut base::Staging>,
) -> io::Result<(Core, u64)> {
    let target = match cut {
        Cut::Inspect(_) => None,
        Cut::Replay(index) => index,
        Cut::Commit(index) => Some(index),
        Cut::Time(t) if core.last_time == 0 || core.last_time > t => {
            return Err(io::Error::other(
                "no coverage from this base, need a timestamped base at or before target",
            ));
        }
        Cut::Time(_) => None,
    };
    let limit = match cut {
        Cut::Time(t) => Some(t),
        _ => None,
    };
    let mut position = core.applied;
    if target.is_some_and(|t| t < position) {
        return Err(io::Error::other("target precedes base"));
    }
    while target != Some(position) {
        let index = position + 1;
        let through = core.coverage();
        if limit.is_some_and(|t| through.is_some_and(|end| end >= t)) {
            break;
        }
        let coverage = || {
            format!(
                "unverified target, covered through utc-us:{}",
                through.unwrap()
            )
        };
        let checked = |error: io::Error| match cut {
            Cut::Time(_) => io::Error::other(format!("{}: {error}", coverage())),
            _ => error,
        };
        let request = match &mut staging {
            Some(budget) => budget.segment(archive, &core, index),
            None => archive.request(index, None),
        };
        let Some(bytes) = request.map_err(checked)? else {
            if matches!(cut, Cut::Time(_)) {
                return Err(io::Error::other(coverage()));
            }
            if target.is_some() {
                return Err(io::Error::other(format!("missing segment {index}")));
            }
            break;
        };
        let entry = archive.verify(index, &bytes).map_err(checked)?;
        let redo = entry_redo(&entry)?;
        if !core
            .apply_through(index, redo, limit)
            .map_err(io::Error::other)
            .map_err(checked)?
        {
            break;
        }
        let is_commit = || crate::core::redo::decode(redo).is_ok_and(|command| command.is_commit());
        match &mut cut {
            Cut::Inspect(last) if is_commit() => **last = Some(index),
            Cut::Commit(target) if *target == index && !is_commit() => {
                return Err(io::Error::other("target is not a SQL commit"));
            }
            _ => {}
        }
        position = index;
    }
    Ok((core, position))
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
    let archive = || Archive::for_test(7);
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let entries = [1, 2].map(|index| Entry {
        index,
        term: 1,
        ..Default::default()
    });
    store.wl().append(&entries).unwrap();
    store.wl().mut_hard_state().commit = 1;
    let _worker = spawn(archive(), store, None, None).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while archive().request(1, None).unwrap().is_none() {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(50));
    }
    let mut cursor = Cursor::default();
    let conflicting = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let mut other = entries[0].clone();
    other.term += 1;
    conflicting.wl().append(&[other]).unwrap();
    conflicting.wl().mut_hard_state().commit = 1;
    let error = cursor
        .step(&archive(), &conflicting, |i, p, limit| {
            archive().bounded_request(i, p, limit)
        })
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("conflicting"));
    assert_eq!(cursor.verified, 0);
    assert_eq!(
        archive().request(1, None).unwrap().unwrap(),
        archive().seal(&entries[0]).unwrap()
    );
    assert!(archive().request(2, None).unwrap().is_none());
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn oversized_conflict_preserves_object_and_frontier() {
    let archive = Archive::for_test(9);
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let mut entry = Entry {
        index: 1,
        term: 1,
        ..Default::default()
    };
    store.wl().append(std::slice::from_ref(&entry)).unwrap();
    store.wl().mut_hard_state().commit = 1;
    entry.data = vec![1; 8192].into();
    let existing = archive.seal(&entry).unwrap();
    assert!(archive.request(1, Some(&existing)).unwrap().is_some());

    let mut cursor = Cursor::default();
    let error = cursor
        .step(&archive, &store, |i, p, limit| {
            archive.bounded_request(i, p, limit)
        })
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(cursor.verified, 0);
    assert_eq!(archive.request(1, None).unwrap().unwrap(), existing);
}

#[test]
fn archive_reaps_early_exits() {
    for _ in 0..4 {
        let mut cmd = Command::new("false");
        cmd.stdin(Stdio::piped()).stdout(Stdio::piped());
        assert!(exchange(&mut cmd, Some(&vec![0; 1024 * 1024]), 4096).is_err());
    }
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn archive_fence_beyond_a_gap_does_not_close_time() {
    let archive = Archive::for_test(39);
    let put = |index, data: Vec<u8>| {
        let bytes = archive
            .seal(&Entry {
                index,
                term: 1,
                data: data.into(),
                ..Default::default()
            })
            .unwrap();
        archive.request(index, Some(&bytes)).unwrap();
    };
    let restore = |target| {
        let mut core = Core::default();
        core.apply_committed(1, &crate::core::redo::fence(10))
            .unwrap();
        replay_to(&archive, core, Cut::Time(target))
    };

    put(3, crate::core::redo::fence(20));
    let err = restore(20).err().unwrap();
    assert!(err.to_string().contains("covered through utc-us:10"));
    put(2, vec![]);
    assert_eq!(restore(19).unwrap().1, 2);
    assert_eq!(restore(20).unwrap().1, 3);
    let err = restore(21).err().unwrap();
    assert!(err.to_string().contains("covered through utc-us:20"));
}
