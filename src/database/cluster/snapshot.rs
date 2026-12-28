//! Archive-backed state transfer. The leader exports only a trusted commitment
//! to its applied state. The offline receiver verifies a contiguous archive
//! against it, then atomically switches its own member file to a new directory.
use super::*;
use crate::{core::ArchiveSource, journal::DirectoryLock, voter::Resume};
use raft::{
    Storage,
    eraftpb::{Snapshot, SnapshotMetadata},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    os::unix::fs::OpenOptionsExt,
};

const LIMIT: u64 = 1 << 20;

fn invalid() -> io::Error {
    io::Error::other("invalid snapshot handoff or receiver identity")
}

struct Handoff {
    source: ArchiveSource,
    metadata: SnapshotMetadata,
    retired: BTreeSet<u64>,
    digest: [u8; 32],
}

impl<W: Wal> Replica<W> {
    pub(super) fn handoff(&self) -> io::Result<Vec<u8>> {
        let v = &self.node.voter;
        let index = self.node.core.applied;
        if v.leader_term().is_none() || index == 0 || self.transfer.is_some() {
            return Err(io::Error::other("snapshot requires an active primary"));
        }
        let source = self
            .node
            .archive_source
            .ok_or_else(|| io::Error::other("archive disabled"))?;
        let mut metadata = SnapshotMetadata {
            index,
            term: v.term_at(index)?,
            ..Default::default()
        };
        metadata.set_conf_state(v.membership());
        let meta = metadata.write_to_bytes()?;
        if 92 + meta.len() + 8 * v.retired_ids().len() > LIMIT as usize {
            return Err(io::Error::other("snapshot membership exceeds budget"));
        }
        let image = self.node.core.checkpoint(crate::config::restore_bytes()?)?;
        let mut data = b"VSH1".to_vec();
        for n in [source.cluster, source.history, meta.len() as u64] {
            data.extend(n.to_le_bytes());
        }
        data.extend(meta);
        for id in v.retired_ids() {
            data.extend(id.to_le_bytes());
        }
        data.extend(Sha256::digest(image));
        data.extend(Sha256::digest(&data));
        Ok(data)
    }
}

fn bounded(path: &Path, budget: u64) -> io::Result<Vec<u8>> {
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() > budget.min(isize::MAX as u64) {
        return Err(io::Error::other(
            "snapshot exceeds staging budget or is not a regular file",
        ));
    }
    let mut bytes = vec![0; meta.len() as usize];
    file.take(meta.len()).read_exact(&mut bytes)?;
    Ok(bytes)
}

impl Handoff {
    fn decode(data: &[u8], cluster: u64) -> io::Result<Self> {
        if data.len() < 92 || !data.starts_with(b"VSH1") || data.len() > LIMIT as usize {
            return Err(invalid());
        }
        let (body, hash) = data.split_at(data.len() - 32);
        if Sha256::digest(body).as_slice() != hash {
            return Err(invalid());
        }
        let (fields, image) = body.split_at(body.len() - 32);
        let word = |b: &[u8]| u64::from_le_bytes(b[..8].try_into().unwrap());
        let history = word(&fields[12..]);
        if cluster == 0 || cluster != word(&fields[4..]) || history == 0 {
            return Err(invalid());
        }
        let len = usize::try_from(word(&fields[20..])).map_err(|_| invalid())?;
        let (meta, ids) = fields[28..].split_at_checked(len).ok_or_else(invalid)?;
        let metadata = SnapshotMetadata::parse_from_bytes(meta)?;
        let conf = metadata.get_conf_state();
        let retired: BTreeSet<_> = ids
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(u64::from_le_bytes)
            .collect();
        if metadata.index == 0
            || metadata.index == u64::MAX
            || metadata.term == 0
            || conf.voters.len() != 3
            || retired.len() * 8 != ids.len()
            || retired.contains(&0)
            || conf
                .voters
                .iter()
                .chain(&conf.voters_outgoing)
                .chain(&conf.learners)
                .any(|id| *id == 0 || retired.contains(id))
        {
            return Err(invalid());
        }
        Ok(Self {
            source: ArchiveSource { cluster, history },
            metadata,
            retired,
            digest: image.try_into().unwrap(),
        })
    }

    fn verify(&self, image: &[u8]) -> io::Result<()> {
        if Sha256::digest(image).as_slice() != self.digest {
            return Err(io::Error::other(
                "archive conflicts with committed snapshot",
            ));
        }
        Ok(())
    }
}

pub(super) struct Volume {
    pub(super) store: MemStorage,
    pub(super) journal: Journal,
    pub(super) index: u64,
    pub(super) image: Option<Vec<u8>>,
    pub(super) installed: Option<u64>,
}

impl Volume {
    pub(super) fn open(path: &Path, identity: &str, cluster: u64) -> io::Result<Self> {
        let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
        let member = path.join("member");
        if !member.try_exists()? || !fs::read_to_string(&member)?.contains(" snapshot ") {
            let mut identity = identity.to_owned();
            let (index, image) = Cluster::load_seed(path, &mut identity, &store)?;
            let journal = Journal::open_member(path, &store, Some(&identity))?;
            return Ok(Self {
                store,
                journal,
                index,
                image,
                installed: None,
            });
        }
        let root = DirectoryLock::acquire(path)?;
        let marker = fs::read_to_string(member)?;
        let fields = marker
            .strip_prefix(identity)
            .and_then(|s| s.strip_prefix(" snapshot "))
            .ok_or_else(invalid)?;
        let mut words = fields.split_whitespace();
        let mut next = || {
            words
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(invalid)
        };
        let (index, base, term, vote) = (next()?, next()?, next()?, next()?);
        let dir = path.join(format!("snapshot.{index}"));
        if !fs::symlink_metadata(&dir)?.is_dir() {
            return Err(invalid());
        }
        let data = bounded(&dir.join("handoff"), LIMIT)?;
        if marker != Self::marker(identity, index, base, term, vote, &data)
            || !dir.join("member").is_file()
        {
            return Err(invalid());
        }
        let handoff = Handoff::decode(&data, cluster)?;
        if handoff.metadata.index != index
            || term < handoff.metadata.term
            || base == 0
            || base > index
        {
            return Err(invalid());
        }
        if std::env::var_os("VEDB_ARCHIVE_BUCKET").is_some()
            && std::env::var("VEDB_ARCHIVE_HISTORY").ok()
                != Some(handoff.source.history.to_string())
        {
            return Err(io::Error::other("installed archive history mismatch"));
        }
        let image = bounded(&dir.join("state"), crate::config::restore_bytes()?)?;
        handoff.verify(&image)?;
        let mut snapshot = Snapshot::default();
        snapshot.set_metadata(handoff.metadata);
        {
            let mut storage = store.wl();
            storage.apply_snapshot(snapshot).map_err(io::Error::other)?;
            let hs = storage.mut_hard_state();
            hs.term = term;
            hs.vote = vote;
        }
        let mut journal = Journal::open_member(&dir, &store, Some(&marker))?;
        journal.root = Some(root);
        journal.snapshot_resume(Resume {
            index,
            retired: handoff.retired,
        });
        Ok(Self {
            store,
            journal,
            index,
            image: Some(image),
            installed: Some(base),
        })
    }

    fn marker(identity: &str, index: u64, base: u64, term: u64, vote: u64, data: &[u8]) -> String {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        let digest = STANDARD.encode(Sha256::digest(data));
        format!("{identity} snapshot {index} {base} {term} {vote} {digest}")
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Step {
    State,
    Handoff,
    Directory,
    Marker,
    Rename,
    Sync,
}

fn persist(path: &Path, data: &[u8]) -> io::Result<()> {
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(data)?;
    file.sync_all()
}

struct Receiver<'a> {
    path: &'a Path,
    id: u64,
    identity: String,
    volume: Volume,
}

impl Receiver<'_> {
    fn activate(
        &self,
        base: u64,
        data: &[u8],
        handoff: Handoff,
        core: Core,
        mut after: impl FnMut(Step) -> io::Result<()>,
    ) -> io::Result<()> {
        let index = handoff.metadata.index;
        let old = &self.volume.store;
        let hs = old.rl().hard_state().clone();
        let conf = handoff.metadata.get_conf_state();
        if index <= hs.commit
            || index < old.last_index().map_err(io::Error::other)?
            || base == 0
            || base > index
            || handoff.retired.contains(&self.id)
            || hs.commit == 0
                && (conf.voters.contains(&self.id) || conf.voters_outgoing.contains(&self.id))
            || core.applied != index
        {
            return Err(io::Error::other("stale snapshot or ineligible receiver"));
        }
        let image = core.checkpoint(crate::config::restore_bytes()?)?;
        handoff.verify(&image)?;
        self.volume
            .journal
            .room_for_snapshot(image.len() as u64 + data.len() as u64, core.open_count())?;
        let (term, vote) = if hs.term >= handoff.metadata.term {
            (hs.term, hs.vote)
        } else {
            (handoff.metadata.term, 0)
        };
        let marker = Volume::marker(&self.identity, index, base, term, vote, data);

        // Only a strictly newer, inactive generation can be left by a retry.
        let dir = self.path.join(format!("snapshot.{index}"));
        if dir.try_exists()? {
            if !fs::symlink_metadata(&dir)?.is_dir() {
                return Err(invalid());
            }
            for name in ["state", "handoff", "member"] {
                let file = dir.join(name);
                if file.try_exists()? {
                    fs::remove_file(file)?;
                }
            }
            fs::remove_dir(&dir)?;
        }
        fs::create_dir(&dir)?;
        persist(&dir.join("state"), &image)?;
        after(Step::State)?;
        persist(&dir.join("handoff"), data)?;
        after(Step::Handoff)?;
        persist(&dir.join("member"), marker.as_bytes())?;
        File::open(&dir)?.sync_all()?;
        self.volume.journal.sync_directory()?;
        after(Step::Directory)?;
        let temp = self.path.join("snapshot.tmp");
        if temp.try_exists()? {
            fs::remove_file(&temp)?;
        }
        persist(&temp, marker.as_bytes())?;
        after(Step::Marker)?;
        fs::rename(temp, self.path.join("member"))?;
        after(Step::Rename)?;
        self.volume.journal.sync_directory()?;
        after(Step::Sync)
    }
}

impl Cluster {
    pub async fn snapshot_handoff(&self) -> io::Result<Vec<u8>> {
        let (reply, rx) = oneshot::channel();
        self.events
            .as_ref()
            .unwrap()
            .try_send(Event::Handoff(reply))
            .map_err(|_| io::Error::other("voter busy or unavailable"))?;
        rx.await.map_err(|_| io::Error::other("voter stopped"))?
    }

    pub fn install_snapshot(
        path: &Path,
        ordinal: u64,
        peers: Peers,
        cluster: u64,
        base: u64,
        file: &Path,
    ) -> io::Result<()> {
        let data = bounded(file, LIMIT)?;
        let plan = Install {
            path,
            ordinal,
            peers,
            cluster,
            base,
        };
        let (id, index) = plan.run(&data, crate::archive::snapshot, |_| Ok(()))?;
        println!("member={id} position={index}");
        Ok(())
    }
}

pub(super) struct Install<'a> {
    pub(super) path: &'a Path,
    pub(super) ordinal: u64,
    pub(super) peers: Peers,
    pub(super) cluster: u64,
    pub(super) base: u64,
}

impl Install<'_> {
    pub(super) fn run(
        &self,
        data: &[u8],
        load: impl FnOnce(ArchiveSource, u64, u64) -> io::Result<Core>,
        after: impl FnMut(Step) -> io::Result<()>,
    ) -> io::Result<(u64, u64)> {
        let Self {
            path,
            ordinal,
            ref peers,
            cluster,
            base,
        } = *self;
        if !VOTERS.contains(&ordinal) {
            return Err(invalid());
        }
        peers.validate()?;
        let handoff = Handoff::decode(data, cluster)?;
        let index = handoff.metadata.index;
        let core = load(handoff.source, base, index)?;
        let (id, identity) = peers.identity(path, ordinal, cluster, false)?;
        let volume = Volume::open(path, &identity, cluster)?;
        let receiver = Receiver {
            path,
            id,
            identity,
            volume,
        };
        receiver.activate(base, data, handoff, core, after)?;
        Ok((id, index))
    }
}

#[cfg(test)]
#[hegel::test]
fn damaged_or_foreign_handoff(tc: hegel::TestCase) {
    use hegel::generators as gs;
    let mut meta = SnapshotMetadata {
        index: 10,
        term: 2,
        ..Default::default()
    };
    meta.mut_conf_state().voters = vec![1, 5, 3];
    let bytes = meta.write_to_bytes().unwrap();
    let mut body = b"VSH1".to_vec();
    for n in [17, 9, bytes.len() as u64] {
        body.extend(n.to_le_bytes());
    }
    body.extend(bytes);
    body.extend(2u64.to_le_bytes());
    body.extend([7; 32]);
    body.extend(Sha256::digest(&body));
    let handoff = Handoff::decode(&body, 17).unwrap();
    assert!(handoff.retired.contains(&2));
    assert!(Handoff::decode(&body, 18).is_err());
    let offset = tc.draw(gs::integers::<usize>().max_value(body.len() - 1));
    assert!(Handoff::decode(&body[..offset], 17).is_err());
    body[offset] ^= 1;
    assert!(Handoff::decode(&body, 17).is_err());
}
