use crate::voter::replay;
use raft::storage::MemStorage;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const SEGMENT: u64 = 16 * 1024 * 1024;
const HEADER: usize = 16;

pub(crate) trait Wal {
    fn append(&mut self, frame: &[u8]) -> io::Result<()>;
    fn sync(&mut self) -> io::Result<()>;
}

pub struct Journal {
    dir: File,
    path: PathBuf,
    number: u64,
    file: File,
}

fn segment(path: &Path, n: u64) -> PathBuf {
    path.join(format!("{n:016x}.wal"))
}

impl Journal {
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
        let dir = File::open(path)?;
        dir.try_lock()?;
        let mut names = Vec::new();
        for entry in fs::read_dir(path)? {
            let p = entry?.path();
            if p.extension().is_some_and(|s| s == "wal") {
                names.push(p);
            }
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
        names.sort();
        for (i, p) in names.iter().enumerate() {
            if *p != segment(path, i as u64) {
                return Err(io::Error::other("missing WAL segment"));
            }
            recover(
                File::options().read(true).write(true).open(p)?,
                i + 1 == names.len(),
                store,
            )?;
        }
        let number = names.len().saturating_sub(1) as u64;
        let file = File::options()
            .append(true)
            .create(true)
            .open(segment(path, number))?;
        dir.sync_all()?;
        Ok(Self {
            dir,
            path: path.into(),
            number,
            file,
        })
    }
}

impl Wal for Journal {
    fn append(&mut self, frame: &[u8]) -> io::Result<()> {
        if self.file.metadata()?.len() >= SEGMENT {
            self.number += 1;
            self.file = File::create_new(segment(&self.path, self.number))?;
            self.dir.sync_all()?;
        }
        self.file.write_all(frame)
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
    frame.extend(b"VED1");
    frame.extend(len.to_le_bytes());
    frame.extend((!len).to_le_bytes());
    frame.extend(crc32fast::hash(bytes).to_le_bytes());
    frame.extend(bytes);
    Ok(frame)
}

// None means a short final write. Never treat a bad checksum as a short write.
fn decode(frame: &[u8]) -> io::Result<Option<&[u8]>> {
    if frame.len() < HEADER {
        return Ok(None);
    }
    let word = |i| u32::from_le_bytes(frame[i..i + 4].try_into().unwrap());
    let len = word(4);
    if &frame[..4] != b"VED1" || len != !word(8) || len as u64 > SEGMENT {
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
    while let Some(bytes) = decode(&segment[pos..])? {
        replay(store, bytes)?;
        pos += HEADER + bytes.len();
    }
    if pos != segment.len() && !last {
        return Err(io::Error::other("truncated interior WAL segment"));
    }
    Ok(pos)
}

fn recover(mut file: File, last: bool, store: &MemStorage) -> io::Result<()> {
    // Rotation happens before append, so the final frame can cross the limit.
    let max = 2 * SEGMENT + HEADER as u64;
    if file.metadata()?.len() > max {
        return Err(io::Error::other("oversize WAL segment"));
    }
    let mut segment = Vec::new();
    file.read_to_end(&mut segment)?;
    let valid = replay_segment(&segment, last, store)?;
    if valid != segment.len() {
        file.set_len(valid as u64)?;
        file.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[hegel::test]
    fn frame_round_trip_and_damage(tc: TestCase) {
        let payload = tc.draw(gs::binary().min_size(1).max_size(8192));
        let mut frame = encode(&payload).unwrap();
        assert_eq!(decode(&frame).unwrap(), Some(payload.as_slice()));
        let cut = tc.draw(gs::integers::<usize>().max_value(frame.len() - 1));
        assert_eq!(decode(&frame[..cut]).unwrap(), None);
        frame[cut] ^= 1;
        assert!(decode(&frame).is_err());
    }
}
