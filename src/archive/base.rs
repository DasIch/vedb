use super::{Archive, Core, replay};
use std::io;

// VEM1, cluster, history, applied index, image length, image CRC, manifest CRC.
const MANIFEST: usize = 44;

pub fn backup(index: u64, budget: u64) -> io::Result<()> {
    let archive = Archive::config(None)?;
    let (core, _) = replay(&archive, Some(index))?;
    let image = core.checkpoint(budget.saturating_sub(MANIFEST as u64))?;
    publish_base(&archive, index, &image)
}

pub(super) fn publish_base(archive: &Archive, index: u64, image: &[u8]) -> io::Result<()> {
    let mut manifest = b"VEM1".to_vec();
    for n in [archive.cluster, archive.history, index, image.len() as u64] {
        manifest.extend(n.to_le_bytes());
    }
    manifest.extend(crc32fast::hash(image).to_le_bytes());
    manifest.extend(crc32fast::hash(&manifest).to_le_bytes());
    archive.publish(&format!("{index}.base"), image)?;
    archive.publish(&format!("{index}.manifest"), &manifest)?;
    archive.load_bounded(index, image.len() as u64)?;
    Ok(())
}

impl Archive {
    fn required(&self, key: &str, limit: u64) -> io::Result<Vec<u8>> {
        self.object(key, None, limit.max(4096))?
            .ok_or_else(|| io::Error::other(format!("missing {key}")))
    }

    // A retry can reuse a previous interrupted upload only after readback.
    fn publish(&self, key: &str, data: &[u8]) -> io::Result<()> {
        self.object(key, Some(data), 4096)?;
        if self.required(key, data.len() as u64)? != data {
            return Err(io::Error::other("backup readback mismatch"));
        }
        Ok(())
    }

    pub(super) fn load(&self, index: u64) -> io::Result<Core> {
        self.load_bounded(index, isize::MAX as u64)
    }

    pub(super) fn load_bounded(&self, index: u64, limit: u64) -> io::Result<Core> {
        let m = self.required(&format!("{index}.manifest"), MANIFEST as u64)?;
        if m.len() != MANIFEST
            || &m[..4] != b"VEM1"
            || m[4..28] != self.header(index)[4..]
            || crc32fast::hash(&m[..40]).to_le_bytes() != m[40..]
        {
            return Err(io::Error::other("invalid backup manifest"));
        }
        let length = u64::from_le_bytes(m[28..36].try_into().unwrap());
        if length > isize::MAX as u64 {
            return Err(io::Error::other("invalid backup length"));
        }
        if length > limit {
            return Err(io::Error::other("backup exceeds restore staging budget"));
        }
        let image = self.required(&format!("{index}.base"), length)?;
        if image.len() as u64 != length || crc32fast::hash(&image).to_le_bytes() != m[36..40] {
            return Err(io::Error::other("backup checksum mismatch"));
        }
        Core::restore(index, &image)
    }
}
