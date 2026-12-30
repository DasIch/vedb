use super::{Archive, Core, Cut, replay_staged};
use std::io;

// VEM1, cluster, history, applied index, image length, image CRC, manifest CRC.
const MANIFEST: usize = 44;

// The builder has one synchronous operation in flight. Reserve by phase,
// including the live heap and transient copies. The high water mark is
// charged staging, not process RSS. All sizes below are bytes.
pub(super) struct Staging {
    limit: u64,
    peak: u64,
}

// Fixed page/codec scratch, manifest, HTTP status and small S3 error bodies.
const SCRATCH: u64 = 128 * 1024;
// Per checkpoint byte: 32 for decoded B-trees, catalog and page ordering
// (smallest record is a 16-byte outcome), 4 for the image, SDK upload
// and growing readback buffer. Includes reloading the published image.
const IMAGE: u64 = 36;
// Envelope, growing response buffer and protobuf decoding, including
// potential expansion of short unknown fields into separate map entries.
const WAL: u64 = 256;

impl Staging {
    pub(super) fn reserve(&mut self, image: u64, wal: u64) -> io::Result<()> {
        let need = u128::from(SCRATCH)
            + u128::from(image) * u128::from(IMAGE)
            + u128::from(wal) * u128::from(WAL);
        if need > u128::from(self.limit) {
            return Err(io::Error::other("backup exceeds staging budget"));
        }
        self.peak = self.peak.max(need as u64);
        Ok(())
    }

    pub(super) fn segment(
        &mut self,
        archive: &Archive,
        core: &Core,
        index: u64,
    ) -> io::Result<Option<Vec<u8>>> {
        let image = core.checkpoint_size() + Core::MAX_CHECKPOINT_GROWTH;
        self.reserve(image, 0)?;
        let limit = ((self.limit - SCRATCH - image * IMAGE) / WAL).min(super::MAX_SEGMENT);
        let bytes = archive.bounded_request(index, None, limit).map_err(|e| {
            if limit < super::MAX_SEGMENT && e.kind() == io::ErrorKind::InvalidData {
                io::Error::other("archive segment exceeds staging budget")
            } else {
                e
            }
        })?;
        if let Some(data) = &bytes {
            self.reserve(image, data.len() as u64)?;
        }
        Ok(bytes)
    }
}

pub fn backup(base: Option<u64>, index: u64, budget: u64) -> io::Result<()> {
    let archive = Archive::config(None, super::Role::Backup)?;
    let mut staging = Staging {
        limit: budget,
        peak: 0,
    };
    staging.reserve(0, 0)?;
    let initial = match base {
        Some(a) if a > index => return Err(io::Error::other("target precedes base")),
        Some(a) => archive.load_admitted(a, |length| staging.reserve(length, 0))?,
        None => Core::default(),
    };
    let (core, _) = replay_staged(
        &archive,
        initial,
        Cut::Replay(Some(index)),
        Some(&mut staging),
    )?;
    staging.reserve(core.checkpoint_size(), 0)?;
    let image = core.checkpoint(budget)?;
    drop(core);
    publish_base(&archive, index, &image)?;
    println!("position={index} peak_staging_bytes={}", staging.peak);
    Ok(())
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
        self.load_admitted(index, |length| {
            if length > limit {
                return Err(io::Error::other("backup exceeds restore staging budget"));
            }
            Ok(())
        })
    }

    fn load_admitted(
        &self,
        index: u64,
        admit: impl FnOnce(u64) -> io::Result<()>,
    ) -> io::Result<Core> {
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
        admit(length)?;
        let image = self.required(&format!("{index}.base"), length)?;
        if image.len() as u64 != length || crc32fast::hash(&image).to_le_bytes() != m[36..40] {
            return Err(io::Error::other("backup checksum mismatch"));
        }
        Core::restore(index, &image)
    }
}

#[cfg(test)]
#[hegel::test]
fn staging_exhaustion_and_retry(tc: hegel::TestCase) {
    use hegel::generators as gs;
    let image = tc.draw(gs::integers::<u64>().max_value(1 << 32));
    let wal = tc.draw(gs::integers::<u64>().max_value(super::MAX_SEGMENT));
    let required = SCRATCH + IMAGE * image + WAL * wal;
    let mut budget = Staging {
        limit: required - 1,
        peak: 0,
    };
    assert!(budget.reserve(image, wal).is_err());
    assert_eq!(budget.peak, 0);
    budget.limit += 1;
    budget.reserve(image, wal).unwrap();
    budget.reserve(0, 0).unwrap();
    assert_eq!(budget.peak, required);
    budget.limit = u64::MAX;
    assert!(budget.reserve(u64::MAX, wal).is_err());
}

#[test]
fn staged_replay_reserves_index_growth_before_apply() {
    use crate::core::{Session, redo};

    let mut archive = Archive {
        client: super::Client::emulator(),
        bucket: "test".into(),
        cluster: 17,
        history: 9,
    };
    let mut core = Core::default();
    for sql in ["create table t(k int,v int)", "insert into t values(3,0)"] {
        let index = core.applied + 1;
        let data = core
            .decide(&Session::default(), sql, index)
            .proposal
            .unwrap();
        core.apply_committed(index, &data).unwrap();
    }
    // Before activation the index is reconstructed from the heap. Activation
    // stages the entire index. Later entries need room for changed leaves.
    for (data, growth) in [
        (&[][..], 0),
        (redo::ACTIVATE_INDEX, core.index_size()),
        (&[][..], Core::MAX_INDEX_GROWTH),
    ] {
        let index = core.applied + 1;
        let segment = archive
            .seal(&super::Entry {
                index,
                term: 1,
                data: data.to_vec().into(),
                ..Default::default()
            })
            .unwrap();
        let image = core.checkpoint(u64::MAX).unwrap();
        let limit = SCRATCH
            + IMAGE * (image.len() as u64 + Core::MAX_CHECKPOINT_GROWTH + growth)
            + WAL * segment.len() as u64;
        archive.client = super::Client::segment(index, segment);
        let mut staging = Staging {
            limit: limit - 1,
            peak: 0,
        };
        let replay = |staging: &mut Staging| {
            let base = Core::restore(index - 1, &image).unwrap();
            replay_staged(&archive, base, Cut::Replay(Some(index)), Some(staging))
        };
        let error = replay(&mut staging).err().unwrap();
        assert!(error.to_string().contains("staging budget"));
        staging.limit = limit;
        let (restored, position) = replay(&mut staging).unwrap();
        assert_eq!(position, index);
        assert_eq!(staging.peak, limit);
        core = restored;
    }
    assert!(core.index_active);
}
