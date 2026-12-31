//! VLC1 accelerates apply. VLR1 is a mandatory restart boundary that
//! additionally identifies the first retained segment and Raft hard state.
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
    boundary: Option<[u64; 4]>,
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
        let mut fields = payload.get(4..).ok_or_else(invalid)?;
        let (remaining, boundary) = match &payload[..4] {
            b"VLC1" => {
                let n = word(&mut fields)?;
                if n == 0 {
                    return Err(invalid());
                }
                (n, None)
            }
            b"VLR1" => (
                0,
                Some([
                    word(&mut fields)?,
                    word(&mut fields)?,
                    word(&mut fields)?,
                    word(&mut fields)?,
                ]),
            ),
            _ => return Err(invalid()),
        };
        let mut prefix = [0; 32];
        fields.read_exact(&mut prefix)?;
        bytes.truncate(bytes.len() - 32);
        Ok(Self {
            boundary,
            remaining,
            prefix,
            bytes,
            image_offset: 0,
        })
    }
}

#[derive(Default)]
pub(super) struct Checkpoints {
    identity: [u8; 32],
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
        let budget = byte_setting("VEDB_CHECKPOINT_BYTES", crate::config::DEFAULT_CHECKPOINT)?;
        let mut hash = Sha256::new();
        let identity = identity.unwrap_or_default();
        hash.update((identity.len() as u64).to_le_bytes());
        hash.update(identity.as_bytes());
        Ok(Self {
            identity: hash.clone().finalize().into(),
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

    pub(super) fn bootstrap(&mut self, path: &Path, store: &MemStorage) -> io::Result<Recycle> {
        let mut recycle = Recycle {
            threshold: byte_setting("VEDB_RECYCLE_BYTES", u64::MAX)?,
            lag_limit: match std::env::var("VEDB_ARCHIVE_LAG_ENTRIES") {
                Err(std::env::VarError::NotPresent) => None,
                value => Some(
                    value
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .filter(|&n| n > 0)
                        .ok_or_else(|| {
                            io::Error::other("expected positive VEDB_ARCHIVE_LAG_ENTRIES")
                        })?,
                ),
            },
            index: store.first_index().map_err(io::Error::other)? - 1,
            ..Default::default()
        };
        if let Some(pending) = &self.pending
            && let Some([first, term, vote, base]) = pending.boundary
        {
            if first == 0 || first == u64::MAX || pending.prefix != self.identity {
                return Err(invalid());
            }
            let mut anchor = [0; 32];
            let mut file = File::options()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(segment(path, first).with_extension("anchor"))?;
            let metadata = file.metadata()?;
            if !metadata.is_file() || metadata.len() != 32 {
                return Err(invalid());
            }
            file.read_exact(&mut anchor)?;
            if Sha256::digest(&pending.bytes).as_slice() != anchor {
                return Err(invalid());
            }
            recycle.first = first;
            recycle.base = Some(base);
            self.load(store, Some((term, vote)))?;
            recycle.index = self.resume.index;
        }
        Ok(recycle)
    }
    pub(super) fn validate(&mut self, store: &MemStorage) -> io::Result<()> {
        if self.pending.as_ref().is_some_and(|p| p.boundary.is_some()) {
            return Ok(());
        }
        self.load(store, None)
    }
    fn load(&mut self, store: &MemStorage, hard: Option<(u64, u64)>) -> io::Result<()> {
        let committed = store.rl().hard_state().commit;
        self.next = committed.saturating_add(1);
        let Some(pending) = &mut self.pending else {
            return Ok(());
        };
        if pending.remaining != 0 {
            return Err(invalid());
        }
        // Pending::decode verified the fixed prefix through the WAL hash.
        let mut fields = &pending.bytes[4 + if hard.is_some() { 32 } else { 8 } + 32..];
        let index = word(&mut fields)?;
        let term = word(&mut fields)?;
        if hard.is_none()
            && (index < store.first_index().map_err(io::Error::other)?
                || store.term(index).map_err(io::Error::other)? != term)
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
        if let Some((current, vote)) = hard {
            if current < term || term == 0 || index == u64::MAX || index <= committed {
                return Err(invalid());
            }
            let mut snapshot = raft::eraftpb::Snapshot::default();
            let meta = snapshot.mut_metadata();
            meta.index = index;
            meta.term = term;
            meta.set_conf_state(conf.clone());
            storage.apply_snapshot(snapshot).map_err(io::Error::other)?;
            storage.mut_hard_state().term = current;
            storage.mut_hard_state().vote = vote;
        }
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
        if self.recycle.first > 0 {
            return Err(invalid());
        }
        self.write_image(core, voter, None, &mut after)
    }
    fn write_image(
        &self,
        core: &Core,
        voter: &Voter,
        boundary: Option<u64>,
        mut after: impl FnMut(Step) -> io::Result<()>,
    ) -> io::Result<()> {
        let budget = self.checkpoints.budget;
        let free = available(&self.dir.0)?.saturating_sub(self.reserve);
        check_image_space(core, voter, budget, free)?;
        let conf = voter.membership().write_to_bytes()?;
        let retired = voter.retired_ids();
        if 128 + conf.len() as u64 + retired.len() as u64 * 8 > METADATA {
            return Err(io::Error::other("local checkpoint metadata exceeds budget"));
        }
        let mut header = Vec::new();
        if let Some(first) = boundary {
            header.extend(b"VLR1");
            let store = voter.storage().rl();
            let hs = store.hard_state();
            for n in [
                first,
                hs.term,
                hs.vote,
                self.recycle.base.unwrap_or_default(),
            ] {
                header.extend(n.to_le_bytes())
            }
            header.extend(self.checkpoints.identity);
        } else {
            header.extend(b"VLC1");
            header.extend(self.used.to_le_bytes());
            header.extend(self.checkpoints.hash.clone().finalize());
        }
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
        if let Some(first) = boundary {
            let mut anchor = File::create_new(segment(&self.path, first).with_extension("anchor"))?;
            anchor.write_all(&digest)?;
            anchor.sync_all()?;
            self.dir.sync_all()?;
        }
        fs::rename(temp, self.path.join(NAME))?;
        after(Step::Rename)?;
        self.dir.sync_all()?;
        after(Step::Directory)
    }

    pub(super) fn periodic(&mut self, core: &Core, voter: &Voter) -> io::Result<()> {
        if self.used > 0 && self.used >= self.recycle.threshold {
            let size = core.checkpoint_size().saturating_add(METADATA);
            let blocked = size > self.checkpoints.budget
                || self.room_for_snapshot(size, core.open_count()).is_err();
            if blocked && !self.recycle.staging_blocked {
                eprintln!(
                    "Journal recycling needs checkpoint staging space at {}",
                    core.applied
                );
            }
            self.recycle.staging_blocked = blocked;
        }
        if self.used > 0
            && self.used >= self.recycle.threshold
            && !self.recycle.staging_blocked
            && core.applied > self.recycle.index
            && voter.next_index() == core.applied + 1
            && self.recycle.covered(voter, core.applied)
        {
            return self.rotate(core, voter, |_| Ok(()));
        }
        if self.recycle.first != 0 {
            return Ok(());
        }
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

#[derive(Default)]
pub(crate) struct Recycle {
    pub(super) first: u64,
    pub(crate) index: u64,
    threshold: u64,
    lag_limit: Option<u64>,
    staging_blocked: bool,
    base: Option<u64>,
    archive: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
}

impl Recycle {
    #[cfg(test)]
    pub(crate) fn test_archive_base(&mut self, base: u64) {
        self.base = Some(base);
    }

    #[cfg(test)]
    pub(crate) fn test_limits(
        &mut self,
        threshold: u64,
        archive: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    ) {
        self.threshold = threshold;
        self.lag_limit = Some(16);
        self.archive = archive;
    }

    pub(crate) fn attach(&mut self, archive: Option<&crate::archive::Uploader>) {
        self.archive = archive.map(|a| a.verified.clone());
    }
    pub(super) fn permits(&self, index: u64) -> bool {
        if self.staging_blocked {
            return false;
        }
        let (Some(frontier), Some(limit)) = (&self.archive, self.lag_limit) else {
            return true;
        };
        let verified = frontier.load(std::sync::atomic::Ordering::Acquire);
        verified != u64::MAX && index.saturating_sub(verified) <= limit
    }

    fn covered(&self, voter: &Voter, index: u64) -> bool {
        match &self.archive {
            Some(frontier) => {
                let verified = frontier.load(std::sync::atomic::Ordering::Acquire);
                verified != u64::MAX
                    && verified >= index
                    && (voter.membership().voters.len() == 1
                        || self.base.is_some_and(|n| n != 0 && n <= index))
            }
            None => voter.replicated() >= index,
        }
    }
}

impl Journal {
    pub(crate) fn archive_seed(
        &mut self,
        image: Option<Vec<u8>>,
        installed: Option<u64>,
    ) -> io::Result<(Option<Vec<u8>>, Option<u64>)> {
        if std::env::var_os("VEDB_ARCHIVE_BUCKET").is_none() {
            return Ok((image, installed));
        }
        self.recycle.base = crate::archive::configured_base()?
            .or(installed)
            .or(self.recycle.base);
        if self.recycle.first == 0 {
            return Ok((image, installed));
        }
        let pending = self.checkpoints.pending.as_ref().ok_or_else(invalid)?;
        Ok((
            Some(pending.bytes[pending.image_offset..].to_vec()),
            self.recycle.base,
        ))
    }

    pub(crate) fn rotate(
        &mut self,
        core: &Core,
        voter: &Voter,
        after: impl FnMut(Step) -> io::Result<()>,
    ) -> io::Result<()> {
        core.sync_heap(crate::core::buffer::SyncPoint::Checkpoint)?;
        let index = core.applied;
        let mut snapshot = raft::eraftpb::Snapshot::default();
        let meta = snapshot.mut_metadata();
        meta.index = index;
        meta.term = voter.term_at(index)?;
        meta.set_conf_state(voter.membership());
        let first = self.number.checked_add(1).ok_or_else(invalid)?;
        // Before the atomic rename the extra empty segment is a valid
        // continuation of the old WAL. After it, lower files are garbage.
        let file = File::create_new(segment(&self.path, first))?;
        file.sync_all()?;
        self.dir.sync_all()?;
        self.write_image(core, voter, Some(first), after)?;
        {
            let mut storage = voter.storage().wl();
            let hard = storage.hard_state().clone();
            *storage = Default::default();
            storage.apply_snapshot(snapshot).map_err(io::Error::other)?;
            storage.set_hardstate(hard);
        }
        self.file = file;
        self.number = first;
        self.used = 0;
        self.recycle.index = index;
        let old = std::mem::replace(&mut self.recycle.first, first);
        for n in old..first {
            remove_obsolete(&segment(&self.path, n))?;
        }
        self.dir.sync_all()
    }
}

fn check_image_space(core: &Core, voter: &Voter, budget: u64, free: u64) -> io::Result<()> {
    let size = core.checkpoint_size().saturating_add(METADATA);
    // Every unapplied entry could add a new rollback obligation.
    let pending = voter.next_index() - 1 - core.applied;
    let writers = core.open_count().saturating_add(pending);
    if size > budget || !fits_disk(free, size, writers) {
        return Err(io::Error::other(
            "local checkpoint exceeds staging or disk budget",
        ));
    }
    Ok(())
}

#[test]
fn checkpoint_charges_only_the_unapplied_suffix() {
    let mut voter = Voter::new(1, vec![1]).unwrap();
    voter.campaign().unwrap();
    let mut core = Core::default();
    let exact = core.checkpoint_size() + METADATA;
    // The election no-op is still pending. Before apply, even this entry
    // must be provisioned as a possible writer.
    let pending = exact + cleanup_disk(1);
    check_image_space(&core, &voter, exact, pending).unwrap();
    assert!(check_image_space(&core, &voter, exact, pending - 1).is_err());
    let ticket = voter.pending().unwrap().unwrap().0;
    let entry = voter
        .flushed(ticket)
        .unwrap()
        .unwrap()
        .committed
        .pop()
        .unwrap();
    core.apply_committed(entry.index, &entry.data).unwrap();
    check_image_space(&core, &voter, exact, exact).unwrap();
    assert!(check_image_space(&core, &voter, exact, exact - 1).is_err());
}

#[test]
fn checkpoint_requires_both_staging_and_disk_headroom() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = Journal::open(dir.path(), &MemStorage::new()).unwrap();
    let voter = Voter::new(1, vec![1]).unwrap();
    let core = Core::default();
    let exact = core.checkpoint_size() + METADATA;
    journal.reserve = u64::MAX;
    assert!(journal.room_for_snapshot(exact, 1).is_err());
    journal.reserve = 0;
    journal.room_for_snapshot(exact, 1).unwrap();
    for (budget, reserve) in [(exact - 1, 0), (exact, u64::MAX)] {
        journal.checkpoints.budget = budget;
        journal.reserve = reserve;
        let error = journal
            .publish(&core, &voter, |_| panic!("unexpected staging"))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "local checkpoint exceeds staging or disk budget"
        );
    }
}
