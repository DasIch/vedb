use crate::voter::replay;
use raft::storage::MemStorage;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const SEGMENT: u64 = 16 * 1024 * 1024;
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

    pub fn persist(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        if self.file.metadata()?.len() >= SEGMENT {
            self.number += 1;
            self.file = File::create_new(segment(&self.path, self.number))?;
            self.dir.sync_all()?;
        }
        let len = bytes.len() as u32;
        self.file.write_all(b"VED1")?;
        self.file.write_all(&len.to_le_bytes())?;
        self.file.write_all(&(!len).to_le_bytes())?;
        self.file.write_all(&crc32fast::hash(bytes).to_le_bytes())?;
        self.file.write_all(bytes)?;
        self.file.sync_all()
    }
}

fn recover(mut file: File, last: bool, store: &MemStorage) -> io::Result<()> {
    let size = file.metadata()?.len();
    let mut pos = 0;
    while size - pos >= 16 {
        let mut header = [0; 16];
        file.read_exact(&mut header)?;
        let word = |i| u32::from_le_bytes(header[i..i + 4].try_into().unwrap());
        let len = word(4);
        if &header[..4] != b"VED1" || len != !word(8) || len as u64 > SEGMENT {
            return Err(io::Error::other("invalid WAL header"));
        }
        if size - pos - 16 < len as u64 {
            break;
        }
        let mut bytes = vec![0; len as usize];
        file.read_exact(&mut bytes)?;
        if crc32fast::hash(&bytes) != word(12) {
            return Err(io::Error::other("WAL checksum mismatch"));
        }
        replay(store, &bytes)?;
        pos += 16 + len as u64;
    }
    if pos != size {
        if !last {
            return Err(io::Error::other("truncated interior WAL segment"));
        }
        file.set_len(pos)?;
        file.sync_all()?;
    }
    Ok(())
}
