use crate::config::byte_setting;
use crate::voter::{Resume, Voter, replay};
pub(crate) mod checkpoint;
use raft::storage::MemStorage;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

pub(crate) const OVERHEAD: u64 = 8192;
pub(crate) const SEGMENT: u64 = 16 * 1024 * 1024;
const HEADER: usize = 16;

pub(crate) trait Wal {
    fn resume(&mut self) -> Resume {
        Resume::default()
    }
    fn checkpoint(&mut self, _core: &crate::core::Core, _voter: &Voter) -> io::Result<()> {
        Ok(())
    }
    fn permits(&self, forward: u64, rollback: u64, index: u64) -> bool;
    fn append(&mut self, frame: &[u8]) -> io::Result<()>;
    fn sync(&mut self) -> io::Result<()>;
}

pub(crate) struct DirectoryLock(File);

impl DirectoryLock {
    pub(crate) fn acquire(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        file.try_lock()?;
        Ok(Self(file))
    }

    pub(crate) fn sync_all(&self) -> io::Result<()> {
        self.0.sync_all()
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // A concurrent spawn may retain the open file description until exec.
        // Closing our descriptor alone would leave the next opener locked out.
        if let Err(error) = self.0.unlock() {
            eprintln!("directory unlock failed: {error}");
        }
    }
}

pub struct Journal {
    pub(crate) root: Option<DirectoryLock>,
    checkpoints: checkpoint::Checkpoints,
    used: u64,
    pub(crate) recycle: checkpoint::Recycle,
    limit: u64,
    reserve: u64,
    engine: u64,
    dir: DirectoryLock,
    path: PathBuf,
    number: u64,
    file: File,
}

fn segment(path: &Path, n: u64) -> PathBuf {
    path.join(format!("{n:016x}.wal"))
}

fn remove_obsolete(p: &Path) -> io::Result<()> {
    let anchor = p.with_extension("anchor");
    if anchor.try_exists()? {
        fs::remove_file(anchor)?;
    }
    fs::remove_file(p)
}

fn segments(path: &Path, first: u64) -> io::Result<(Vec<PathBuf>, Vec<PathBuf>)> {
    let mut obsolete = Vec::new();
    let mut names = Vec::new();
    for entry in fs::read_dir(path)? {
        let p = entry?.path();
        if p.extension().is_some_and(|s| s == "wal") {
            if p < segment(path, first) {
                let n = p
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| u64::from_str_radix(s, 16).ok());
                if n.is_some_and(|n| n < first && p == segment(path, n)) {
                    obsolete.push(p);
                    continue;
                }
            }
            names.push(p);
        }
    }
    names.sort();
    for (i, p) in names.iter().enumerate() {
        if *p
            != segment(
                path,
                first
                    .checked_add(i as u64)
                    .ok_or_else(|| io::Error::other("segment overflow"))?,
            )
        {
            return Err(io::Error::other("missing WAL segment"));
        }
    }
    Ok((names, obsolete))
}

impl Journal {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn sync_directory(&self) -> io::Result<()> {
        self.root.as_ref().unwrap_or(&self.dir).sync_all()
    }

    pub(crate) fn room_for_snapshot(&self, bytes: u64, writers: u64) -> io::Result<()> {
        if available(&self.dir.0)?.saturating_sub(self.reserve)
            < bytes.saturating_add(writers.saturating_add(1).saturating_mul(OVERHEAD))
        {
            return Err(io::Error::other("insufficient disk headroom for snapshot"));
        }
        Ok(())
    }

    pub fn open(path: &Path, store: &MemStorage) -> io::Result<Self> {
        Self::open_member(path, store, None)
    }

    pub(crate) fn open_member(
        path: &Path,
        store: &MemStorage,
        identity: Option<&str>,
    ) -> io::Result<Self> {
        if !path.exists() {
            fs::create_dir(path)?;
            File::open(path.canonicalize()?.parent().unwrap())?.sync_all()?;
        }
        let dir = DirectoryLock::acquire(path)?;
        let mut checkpoints = checkpoint::Checkpoints::open(path, identity)?;
        let recycle = checkpoints.bootstrap(path, store)?;
        let (names, obsolete) = segments(path, recycle.first)?;
        if recycle.first != 0 && names.is_empty() {
            return Err(io::Error::other("missing active WAL"));
        }
        // An unmarked existing journal belongs to a standalone server.
        let member = path.join("member");
        match (identity, member.try_exists()?) {
            (None, false) => {}
            (Some(id), false) if names.is_empty() => {
                let temp = path.join("member.tmp");
                let mut file = File::create(&temp)?;
                file.write_all(id.as_bytes())?;
                file.sync_all()?;
                fs::rename(temp, member)?;
                dir.sync_all()?;
            }
            (Some(id), true) if fs::read_to_string(&member)? == id => {}
            _ => return Err(io::Error::other("Raft membership mismatch")),
        }
        let mut used = 0;
        for (i, p) in names.iter().enumerate() {
            recover(
                File::options().read(true).write(true).open(p)?,
                i + 1 == names.len(),
                store,
                &mut checkpoints,
            )?;
            used += p.metadata()?.len();
        }
        checkpoints.validate(store)?;
        let number = recycle.first + names.len().saturating_sub(1) as u64;
        let file = File::options()
            .append(true)
            .create(true)
            .open(segment(path, number))?;
        dir.sync_all()?;
        // A process can die between the checkpoint rename and directory
        // sync. Stabilize the validated generation before resuming deletion.
        if !obsolete.is_empty() {
            for p in obsolete {
                remove_obsolete(&p)?;
            }
            dir.sync_all()?;
        }
        let heap = crate::config::HeapBudget::configured()?;
        Ok(Self {
            root: None,
            checkpoints,
            recycle,
            used,
            limit: byte_setting("VEDB_WAL_BYTES", 1024 * 1024 * 1024)?,
            reserve: byte_setting("VEDB_DISK_RESERVE_BYTES", 64 * 1024 * 1024)?
                .saturating_add(heap.dirty)
                .saturating_add(crate::core::SIZE as u64),
            engine: byte_setting("VEDB_ENGINE_BYTES", crate::config::DEFAULT_ENGINE)?
                .saturating_sub(heap.capacity),
            dir,
            path: path.into(),
            number,
            file,
        })
    }
}

#[allow(clippy::unnecessary_cast)] // statvfs field widths vary by platform
fn available(dir: &File) -> io::Result<u64> {
    use std::os::fd::AsRawFd;
    let mut stat = std::mem::MaybeUninit::uninit();
    // SAFETY: dir stays open and fstatvfs initializes stat on success.
    if unsafe { libc::fstatvfs(dir.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful fstatvfs call above initialized stat.
    let stat = unsafe { stat.assume_init() };
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

impl Wal for Journal {
    fn resume(&mut self) -> Resume {
        self.take_resume()
    }
    fn checkpoint(&mut self, core: &crate::core::Core, voter: &Voter) -> io::Result<()> {
        self.periodic(core, voter)
    }
    fn permits(&self, forward: u64, rollback: u64, index: u64) -> bool {
        let needed = forward.saturating_add(rollback);
        // Charge only the resident suffix. Allow for heap images, metadata
        // and Vec growth even for tiny entries such as read barriers.
        let retained = self
            .used
            .saturating_add(needed)
            .saturating_mul(4)
            .saturating_add(index.saturating_sub(self.recycle.index).saturating_mul(512));
        self.recycle.permits(index)
            && retained <= self.engine
            && needed <= self.limit.saturating_sub(self.used)
            && available(&self.dir.0).is_ok_and(|free| needed <= free.saturating_sub(self.reserve))
    }

    fn append(&mut self, frame: &[u8]) -> io::Result<()> {
        if self.file.metadata()?.len() >= SEGMENT {
            self.number += 1;
            self.file = File::create_new(segment(&self.path, self.number))?;
            self.dir.sync_all()?;
        }
        self.file.write_all(frame)?;
        self.checkpoints.observe(frame)?;
        self.used += frame.len() as u64;
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }
}

pub(crate) fn encode(bytes: &[u8]) -> io::Result<Vec<u8>> {
    if bytes.len() as u64 > SEGMENT {
        return Err(io::Error::other("oversize WAL frame"));
    }
    let len = bytes.len() as u32;
    let mut frame = Vec::with_capacity(HEADER + bytes.len());
    frame.extend(b"VED2");
    frame.extend(len.to_le_bytes());
    frame.extend((!len).to_le_bytes());
    frame.extend(crc32fast::hash(bytes).to_le_bytes());
    frame.extend(bytes);
    Ok(frame)
}

// None means a short final write. Never treat a bad checksum as a short write.
fn decode<'a>(frame: &'a [u8], magic: &[u8; 4]) -> io::Result<Option<&'a [u8]>> {
    if frame.len() >= 4 && &frame[..4] != magic {
        return Err(io::Error::other(if frame.starts_with(b"VED1") {
            "VED1 requires offline upgrade"
        } else {
            "unsupported WAL version"
        }));
    }
    if frame.len() < HEADER {
        return Ok(None);
    }
    let word = |i| u32::from_le_bytes(frame[i..i + 4].try_into().unwrap());
    let len = word(4);
    if len != !word(8) || len as u64 > SEGMENT {
        return Err(io::Error::other("invalid WAL header"));
    }
    let Some(bytes) = frame.get(HEADER..HEADER + len as usize) else {
        return Ok(None);
    };
    if crc32fast::hash(bytes) != word(12) {
        return Err(io::Error::other("WAL checksum mismatch"));
    }
    Ok(Some(bytes))
}

pub(crate) fn replay_segment(segment: &[u8], last: bool, store: &MemStorage) -> io::Result<usize> {
    let mut pos = 0;
    while let Some(bytes) = decode(&segment[pos..], b"VED2")? {
        replay(store, bytes)?;
        pos += HEADER + bytes.len();
    }
    if pos != segment.len() && !last {
        return Err(io::Error::other("truncated interior WAL segment"));
    }
    Ok(pos)
}

fn read_segment(mut file: &File) -> io::Result<Vec<u8>> {
    // Rotation happens before append, so the final frame can cross the limit.
    let max = 2 * SEGMENT + HEADER as u64;
    if file.metadata()?.len() > max {
        return Err(io::Error::other("oversize WAL segment"));
    }
    let mut segment = Vec::new();
    file.read_to_end(&mut segment)?;
    Ok(segment)
}

fn recover(
    file: File,
    last: bool,
    store: &MemStorage,
    checkpoints: &mut checkpoint::Checkpoints,
) -> io::Result<()> {
    let segment = read_segment(&file)?;
    let valid = replay_segment(&segment, last, store)?;
    checkpoints.observe(&segment[..valid])?;
    if valid != segment.len() {
        file.set_len(valid as u64)?;
        file.sync_all()?;
    }
    Ok(())
}

/// Convert a stopped VED1 volume into a new directory. Never modify the source.
pub fn upgrade(source: &Path, target: &Path) -> io::Result<()> {
    let _source_lock = DirectoryLock::acquire(source)?;
    let (names, _) = segments(source, 0)?;
    if names.is_empty() {
        return Err(io::Error::other("no source journal"));
    }
    fs::create_dir(target)?;
    let dir = DirectoryLock::acquire(target)?;
    // Both generations reject a non-numeric WAL name after interruption.
    let marker = target.join("incomplete.wal");
    File::create_new(&marker)?.sync_all()?;
    dir.sync_all()?;
    let member = source.join("member");
    if member.try_exists()? {
        let mut out = File::create_new(target.join("member"))?;
        out.write_all(&fs::read(member)?)?;
        out.sync_all()?;
    }
    let mut journal = Journal {
        root: None,
        checkpoints: Default::default(),
        used: 0,
        recycle: Default::default(),
        limit: 0,
        reserve: 0,
        engine: 0,
        file: File::create_new(segment(target, 0))?,
        number: 0,
        path: target.into(),
        dir,
    };
    let store = MemStorage::new();
    for (i, path) in names.iter().enumerate() {
        let bytes = read_segment(&File::open(path)?)?;
        let mut rest = bytes.as_slice();
        while let Some(batch) = decode(rest, b"VED1")? {
            let upgraded = crate::voter::upgrade_batch(batch)?;
            replay(&store, &upgraded)?;
            journal.append(&encode(&upgraded)?)?;
            journal.sync()?;
            rest = &rest[HEADER + batch.len()..];
        }
        if !rest.is_empty() && i + 1 != names.len() {
            return Err(io::Error::other("truncated interior WAL segment"));
        }
    }
    journal.dir.sync_all()?;
    fs::remove_file(marker)?;
    journal.dir.sync_all()?;
    File::open(target.canonicalize()?.parent().unwrap())?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[hegel::test]
    fn frame_round_trip_and_damage(tc: TestCase) {
        let payload = tc.draw(gs::binary().min_size(1).max_size(8192));
        let mut frame = encode(&payload).unwrap();
        assert_eq!(decode(&frame, b"VED2").unwrap(), Some(payload.as_slice()));
        let cut = tc.draw(gs::integers::<usize>().max_value(frame.len() - 1));
        assert_eq!(decode(&frame[..cut], b"VED2").unwrap(), None);
        frame[cut] ^= 1;
        assert!(decode(&frame, b"VED2").is_err());
    }
}

#[test]
fn unknown_versions_prevent_tail_repair_and_campaign() {
    use protobuf::Message as _;
    use raft::eraftpb::{Entry, HardState};
    let dir = tempfile::tempdir().unwrap();
    let wal = segment(dir.path(), 0);
    for offset in [0, 1, 18] {
        let mut data = vec![0; 19 + 4096];
        data[0] = 1;
        data[1] = 1;
        data[18] = 1;
        data[offset] = 99;
        let mut batch = Vec::new();
        HardState {
            term: 1,
            ..Default::default()
        }
        .write_length_delimited_to_vec(&mut batch)
        .unwrap();
        Entry {
            index: 1,
            term: 1,
            data: data.into(),
            ..Default::default()
        }
        .write_length_delimited_to_vec(&mut batch)
        .unwrap();
        let mut bytes = encode(&batch).unwrap();
        bytes.extend(b"VED");
        fs::write(&wal, &bytes).unwrap();
        assert!(crate::Database::open(dir.path()).is_err());
        assert_eq!(fs::read(&wal).unwrap(), bytes);
    }
}

#[test]
fn disk_watermark_and_retained_wal_gate_growth_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = crate::Database::open(dir.path()).unwrap();
    db.execute("create table t(v int)").unwrap();
    drop(db);
    let mut wal = Journal::open(dir.path(), &MemStorage::new()).unwrap();
    assert!(wal.used > 4096);
    wal.limit = wal.used + 100;
    assert!(wal.permits(50, 50, 3));
    assert!(!wal.permits(50, 51, 3));
    wal.reserve = u64::MAX;
    assert!(!wal.permits(1, 0, 3));
}

#[test]
fn journal_releases_lock_even_with_an_inherited_descriptor() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Journal::open(dir.path(), &MemStorage::new());
    let owner = open().unwrap();
    // Model a child holding the same open file description between fork and exec.
    let inherited = owner.dir.0.try_clone().unwrap();
    assert!(matches!(open(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    drop(owner);
    let next = open().unwrap();
    drop(inherited);
    assert!(matches!(open(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    drop(next);
}
