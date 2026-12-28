//! Local snapshots accelerate committed apply only. The retained journal
//! still populates MemStorage for replication, format validation and archive.
use super::*;
use crate::{
    core::{Core, buffer::Pages},
    voter::{Resume, Voter},
};
use protobuf::Message as _;
use raft::{Storage, eraftpb::ConfState};
use sha2::{Digest, Sha256};
use std::os::unix::fs::OpenOptionsExt;

// VLC1, byte count and hash of member + WAL, applied index and term,
// length-prefixed ConfState, retired IDs, Core image, SHA-256 over all fields.
const NAME: &str = "checkpoint.v1";
const TEMP: &str = "checkpoint.tmp";
const METADATA: u64 = 1 << 20;

fn invalid() -> io::Error {
    io::Error::other("invalid local checkpoint or mismatched journal")
}

fn word(bytes: &mut &[u8]) -> io::Result<u64> {
    let mut field = [0; 8];
    bytes.read_exact(&mut field)?;
    Ok(u64::from_le_bytes(field))
}

struct Pending {
    remaining: u64,
    prefix: [u8; 32],
    bytes: Vec<u8>,
    image_offset: usize,
}

impl Pending {
    fn read(path: &Path, budget: u64) -> io::Result<Option<Self>> {
        let path = path.join(NAME);
        if !path.try_exists()? {
            return Ok(None);
        }
        let file = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let meta = file.metadata()?;
        let size = meta.len();
        if !meta.is_file() || size > budget || size > isize::MAX as u64 {
            return Err(io::Error::other(
                "expected regular local checkpoint within staging budget",
            ));
        }
        let mut bytes = vec![0; size as usize];
        file.take(size).read_exact(&mut bytes)?;
        Self::decode(bytes).map(Some)
    }

    fn decode(mut bytes: Vec<u8>) -> io::Result<Self> {
        let (payload, digest) = bytes.split_at(bytes.len().checked_sub(32).ok_or_else(invalid)?);
        if Sha256::digest(payload).as_slice() != digest {
            return Err(invalid());
        }
        let mut fields = payload.strip_prefix(b"VLC1").ok_or_else(invalid)?;
        let remaining = word(&mut fields)?;
        if remaining == 0 {
            return Err(invalid());
        }
        let mut prefix = [0; 32];
        fields.read_exact(&mut prefix)?;
        bytes.truncate(bytes.len() - 32);
        Ok(Self {
            remaining,
            prefix,
            bytes,
            image_offset: 0,
        })
    }
}

#[derive(Default)]
pub(super) struct Checkpoints {
    hash: Sha256,
    pending: Option<Pending>,
    resume: Resume,
    interval: u64,
    next: u64,
    budget: u64,
}

impl Checkpoints {
    pub(super) fn open(path: &Path, identity: Option<&str>) -> io::Result<Self> {
        let interval = match std::env::var("VEDB_CHECKPOINT_ENTRIES") {
            Err(std::env::VarError::NotPresent) => 1024,
            value => value
                .ok()
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| io::Error::other("invalid VEDB_CHECKPOINT_ENTRIES"))?,
        };
        let budget = byte_setting("VEDB_CHECKPOINT_BYTES", 64 << 20)?;
        let mut hash = Sha256::new();
        let identity = identity.unwrap_or_default();
        hash.update((identity.len() as u64).to_le_bytes());
        hash.update(identity.as_bytes());
        Ok(Self {
            hash,
            interval,
            budget,
            pending: Pending::read(path, budget)?,
            ..Default::default()
        })
    }

    pub(super) fn observe(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut rest = bytes;
        if let Some(pending) = &mut self.pending
            && pending.remaining != 0
        {
            let n = pending.remaining.min(bytes.len() as u64);
            self.hash.update(&bytes[..n as usize]);
            pending.remaining -= n;
            if pending.remaining == 0 && self.hash.clone().finalize().as_slice() != pending.prefix {
                return Err(invalid());
            }
            rest = &bytes[n as usize..];
        }
        self.hash.update(rest);
        Ok(())
    }

    pub(super) fn validate(&mut self, store: &MemStorage) -> io::Result<()> {
        let committed = store.rl().hard_state().commit;
        self.next = committed.saturating_add(1);
        let Some(pending) = &mut self.pending else {
            return Ok(());
        };
        if pending.remaining != 0 {
            return Err(invalid());
        }
        // Pending::decode verified the fixed prefix through the WAL hash.
        let mut fields = &pending.bytes[4 + 8 + 32..];
        let index = word(&mut fields)?;
        let term = word(&mut fields)?;
        if index < store.first_index().map_err(io::Error::other)?
            || store.term(index).map_err(io::Error::other)? != term
        {
            return Err(invalid());
        }
        let len = usize::try_from(word(&mut fields)?).map_err(|_| invalid())?;
        let (conf, rest) = fields.split_at_checked(len).ok_or_else(invalid)?;
        let conf = ConfState::parse_from_bytes(conf)?;
        fields = rest;
        for _ in 0..word(&mut fields)? {
            if !self.resume.retired.insert(word(&mut fields)?) {
                return Err(invalid());
            }
        }
        self.resume.index = index;
        self.next = self.next.max(index.saturating_add(self.interval));
        pending.image_offset = pending.bytes.len() - fields.len();
        // A single voter's light Ready can advance the committed frontier
        // before the next HardState frame. The synced snapshot proves it.
        let mut storage = store.wl();
        storage.mut_hard_state().commit = committed.max(index);
        storage.set_conf_state(conf);
        Ok(())
    }
}

impl Journal {
    pub(crate) fn restore(&mut self, pages: Pages, seed: Option<(u64, &[u8])>) -> io::Result<Core> {
        if let Some(local) = self.checkpoints.pending.take() {
            Core::restore_into(
                self.checkpoints.resume.index,
                &local.bytes[local.image_offset..],
                pages,
            )
        } else if let Some((index, image)) = seed {
            Core::restore_into(index, image, pages)
        } else {
            Ok(Core::with_pages(pages))
        }
    }

    pub(crate) fn publish(
        &self,
        core: &Core,
        voter: &Voter,
        mut after: impl FnMut(Step) -> io::Result<()>,
    ) -> io::Result<()> {
        let budget = self.checkpoints.budget;
        let size = core.checkpoint_size().saturating_add(METADATA);
        // Every unapplied entry could add a new rollback obligation.
        let pending = voter.next_index() - 1 - core.applied;
        let rollback = core
            .open_count()
            .saturating_add(pending)
            .saturating_mul(OVERHEAD);
        if size > budget
            || size.saturating_add(rollback) > available(&self.dir.0)?.saturating_sub(self.reserve)
        {
            return Err(io::Error::other(
                "local checkpoint exceeds staging or disk budget",
            ));
        }
        let conf = voter.membership().write_to_bytes()?;
        let retired = voter.retired_ids();
        if 128 + conf.len() as u64 + retired.len() as u64 * 8 > METADATA {
            return Err(io::Error::other("local checkpoint metadata exceeds budget"));
        }
        let mut header = b"VLC1".to_vec();
        header.extend(self.used.to_le_bytes());
        header.extend(self.checkpoints.hash.clone().finalize());
        for n in [
            core.applied,
            voter.term_at(core.applied)?,
            conf.len() as u64,
        ] {
            header.extend(n.to_le_bytes());
        }
        header.extend(conf);
        header.extend((retired.len() as u64).to_le_bytes());
        for id in retired {
            header.extend(id.to_le_bytes());
        }
        let image = core.checkpoint(budget - METADATA)?;
        let digest = Sha256::new()
            .chain_update(&header)
            .chain_update(&image)
            .finalize();
        let temp = self.path.join(TEMP);
        if temp.try_exists()? {
            fs::remove_file(&temp)?;
        }
        let mut file = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)?;
        after(Step::Create)?;
        file.write_all(&header)?;
        after(Step::Header)?;
        file.write_all(&image)?;
        after(Step::Image)?;
        file.write_all(&digest)?;
        after(Step::Digest)?;
        file.sync_all()?;
        after(Step::Sync)?;
        fs::rename(temp, self.path.join(NAME))?;
        after(Step::Rename)?;
        self.dir.sync_all()?;
        after(Step::Directory)
    }

    pub(super) fn periodic(&mut self, core: &Core, voter: &Voter) -> io::Result<()> {
        let interval = self.checkpoints.interval;
        if interval == 0 || core.applied < self.checkpoints.next.max(interval) {
            return Ok(());
        }
        self.checkpoints.next = core.applied.saturating_add(interval);
        core.sync_heap(crate::core::buffer::SyncPoint::Checkpoint)?;
        if let Err(error) = self.publish(core, voter, |_| Ok(())) {
            eprintln!("Skipped local checkpoint at {}: {error}", core.applied);
        }
        Ok(())
    }

    pub(crate) fn snapshot_resume(&mut self, resume: Resume) {
        if self.checkpoints.pending.is_none() {
            self.checkpoints.resume = resume;
        }
    }

    pub(super) fn take_resume(&mut self) -> Resume {
        std::mem::take(&mut self.checkpoints.resume)
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Step {
    Create,
    Header,
    Image,
    Digest,
    Sync,
    Rename,
    Directory,
}

#[cfg(test)]
#[hegel::test]
fn damaged_envelope_never_reaches_restore(tc: hegel::TestCase) {
    use hegel::generators as gs;
    let mut bytes = b"VLC1".to_vec();
    bytes.extend(1u64.to_le_bytes());
    bytes.extend([0; 32]);
    bytes.extend(tc.draw(gs::binary().max_size(8192)));
    bytes.extend(Sha256::digest(&bytes));
    assert!(Pending::decode(bytes.clone()).is_ok());
    let offset = tc.draw(gs::integers::<usize>().max_value(bytes.len() - 1));
    assert!(Pending::decode(bytes[..offset].to_vec()).is_err());
    bytes[offset] ^= 1;
    assert!(Pending::decode(bytes).is_err());
}
