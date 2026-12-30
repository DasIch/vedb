//! Shared heap frames. A pin owns one strong reference in addition to the
//! directory's. Dropping the pin releases it, including on early returns.
use super::{DatabaseId, InvalidRedo, Page};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) trait Backing: Send + Sync {
    fn read(&self, id: usize, page: &mut Page) -> Result<(), InvalidRedo>;
    fn write(&self, id: usize, page: &Page) -> Result<(), InvalidRedo>;
    fn sync(&self, index: &[u8]) -> Result<(), InvalidRedo>;
    // Only during replay. Missing or partial pages can always be rebuilt.
    fn matches(&self, _id: usize, _image: &Page) -> Result<bool, InvalidRedo> {
        Ok(false)
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum SyncPoint {
    RestoredSeed,
    Checkpoint,
    EndOfRecovery,
    AppliedBatch,
}

pub(super) type Pin = Arc<Page>;

struct Frame {
    page: Pin,
    dirty: bool,
    hot: bool,
    used: u64,
}

impl Frame {
    fn pinned(&self) -> bool {
        Arc::strong_count(&self.page) > 1
    }
}

#[derive(Default)]
struct Pool {
    frames: BTreeMap<usize, Frame>,
    dirty: usize,
    peak: usize,
    peak_dirty: usize,
    accesses: u64,
    evictions: u64,
    reads: u64,
    writes: u64,
    reused: u64,
    syncs: u64,
    first_images: u64,
    pending: usize,
    synced_through: u64,
}

struct Limits {
    capacity: usize,
    dirty: usize,
    backing: Box<dyn Backing>,
    recovering: bool,
}

fn lsn(page: &Page) -> u64 {
    u64::from_le_bytes(page[..8].try_into().unwrap())
}

struct Meta {
    owner: DatabaseId,
    checksum: u32,
    lsn: u64,
    // The full image that starts redo for this page after the last sync.
    // Eviction does not advance this boundary.
    first_image: u64,
}

// Page numbers are allocated globally. Keep identity and checksum outside
// replaceable frames, so a stale, torn or misdirected read cannot be used.
#[derive(Default)]
pub(crate) struct Pages {
    directory: Vec<Meta>,
    pool: Pool,
    // Offline archive replay has its own staging policy and no data file.
    limits: Option<Limits>,
}

impl Pages {
    #[cfg(test)]
    pub(super) fn accesses(&self) -> u64 {
        self.pool.accesses
    }

    pub(crate) fn buffered(capacity: usize, dirty: usize, backing: Box<dyn Backing>) -> Self {
        assert!((1..=capacity).contains(&dirty));
        Self {
            limits: Some(Limits {
                capacity,
                dirty,
                backing,
                recovering: true,
            }),
            ..Self::default()
        }
    }

    pub(super) fn lsn(&self, id: usize) -> u64 {
        self.directory[id].lsn
    }

    pub(super) fn len(&self) -> usize {
        self.directory.len()
    }

    pub(super) fn database(&self, id: usize) -> DatabaseId {
        self.directory[id].owner
    }

    pub(super) fn stats(&self) -> String {
        let pool = &self.pool;
        let pins: usize = pool
            .frames
            .values()
            .map(|f| Arc::strong_count(&f.page) - 1)
            .sum();
        format!(
            "pages={} resident={} peak={} dirty={} peak_dirty={} pins={} evictions={} reads={} writes={} reused={} syncs={} first_images={}",
            self.len(),
            pool.frames.len(),
            pool.peak,
            pool.dirty,
            pool.peak_dirty,
            pins,
            pool.evictions,
            pool.reads,
            pool.writes,
            pool.reused,
            pool.syncs,
            pool.first_images
        )
    }

    pub(super) fn pin(
        &mut self,
        db: DatabaseId,
        id: usize,
        scan: bool,
    ) -> Result<Pin, InvalidRedo> {
        let meta = self.directory.get(id).ok_or("missing page")?;
        if meta.owner != db {
            return Err("wrong database for page");
        }
        let pool = &mut self.pool;
        if !pool.frames.contains_key(&id) {
            let limits = self.limits.as_ref().expect("only buffered pages evict");
            pool.make_room(limits, &self.directory)?;
            let mut page = [0; super::SIZE];
            limits.backing.read(id, &mut page)?;
            if lsn(&page) != meta.lsn {
                return Err("heap page LSN mismatch");
            }
            if crc32fast::hash(&page) != meta.checksum {
                return Err("heap page checksum mismatch");
            }
            pool.reads += 1;
            pool.frames.insert(
                id,
                Frame {
                    page: Arc::new(page),
                    dirty: false,
                    hot: false,
                    used: 0,
                },
            );
        }
        pool.accesses += 1;
        let used = pool.accesses;
        let frame = pool.frames.get_mut(&id).unwrap();
        frame.hot |= !scan;
        frame.used = used;
        Ok(frame.page.clone())
    }

    // A data flush is not permission to discard journal history. On
    // restart the complete committed prefix still supplies page identities,
    // checksums, first images and transaction outcomes.
    pub(super) fn sync(
        &mut self,
        applied: u64,
        point: SyncPoint,
        secondary: &super::secondary::Secondary,
    ) -> Result<(), InvalidRedo> {
        const GROUP: usize = 256;
        let Some(limits) = &mut self.limits else {
            return Ok(());
        };
        let pool = &mut self.pool;
        if point == SyncPoint::AppliedBatch && (limits.recovering || pool.pending < GROUP) {
            return Ok(());
        }
        if pool.pending != 0 {
            let dirty: Vec<_> = pool
                .frames
                .iter()
                .filter_map(|(&id, frame)| frame.dirty.then_some(id))
                .collect();
            for id in dirty {
                pool.flush(limits, id, &self.directory[id])?;
            }
            // Only materialize the bounded leaf stream at a real flush.
            // Like the heap, this image comes solely from committed replay.
            let mut index = Vec::with_capacity(secondary.size());
            secondary.write(&mut index);
            limits.backing.sync(&index)?;
            pool.syncs += 1;
            pool.synced_through = applied;
            pool.pending = 0;
        }
        if point == SyncPoint::EndOfRecovery {
            limits.recovering = false;
        }
        Ok(())
    }

    // Only called by committed replay (including validated seeds). Proposed
    // images are private copies and never enter the writeback set.
    pub(super) fn install(
        &mut self,
        db: DatabaseId,
        id: usize,
        page: Page,
    ) -> Result<(), InvalidRedo> {
        let pool = &mut self.pool;
        let position = lsn(&page);
        let old = self.directory.get(id);
        if old.is_some_and(|meta| position <= meta.lsn) {
            return Err("non-increasing heap page LSN");
        }
        let previous = pool.frames.get(&id);
        if previous.is_some_and(Frame::pinned) {
            return Err("cannot replace pinned page");
        }
        let new = previous.is_none();
        let clean = previous.is_none_or(|f| !f.dirty);
        if let Some(limits) = &self.limits {
            if new {
                pool.make_room(limits, &self.directory)?;
            }
            if clean && pool.dirty == limits.dirty {
                let victim = pool.victim(true)?;
                pool.flush(limits, victim, &self.directory[victim])?;
            }
        }
        // VED2 uses complete images for subsequent appends too. Only the
        // first committed one in a generation is the repair anchor.
        let first_image = match old {
            Some(meta) if meta.lsn > pool.synced_through => meta.first_image,
            _ => {
                pool.first_images += 1;
                position
            }
        };
        let meta = Meta {
            owner: db,
            checksum: crc32fast::hash(&page),
            lsn: position,
            first_image,
        };
        pool.pending += 1;
        if id == self.directory.len() {
            self.directory.push(meta);
        } else {
            self.directory[id] = meta;
        }
        pool.accesses += 1;
        if let Some(frame) = pool.frames.get_mut(&id) {
            // The pin check above ensures exclusive ownership.
            *Arc::get_mut(&mut frame.page).unwrap() = page;
            frame.hot = true;
            frame.dirty = true;
            frame.used = pool.accesses;
        } else {
            pool.frames.insert(
                id,
                Frame {
                    page: Arc::new(page),
                    dirty: true,
                    hot: true,
                    used: pool.accesses,
                },
            );
        }
        pool.dirty += usize::from(clean);
        pool.peak = pool.peak.max(pool.frames.len());
        pool.peak_dirty = pool.peak_dirty.max(pool.dirty);
        Ok(())
    }
}

impl Pool {
    // Bulk scans recycle cold frames before disturbing point reads.
    fn victim(&self, dirty_only: bool) -> Result<usize, InvalidRedo> {
        self.frames
            .iter()
            .filter(|(_, f)| !f.pinned() && (!dirty_only || f.dirty))
            .min_by_key(|(_, f)| (f.hot, f.used))
            .map(|(&id, _)| id)
            .ok_or("all eligible frames pinned")
    }

    fn flush(&mut self, limits: &Limits, id: usize, meta: &Meta) -> Result<(), InvalidRedo> {
        let frame = self.frames.get_mut(&id).unwrap();
        if frame.dirty {
            if meta.first_image <= self.synced_through || meta.first_image > meta.lsn {
                return Err("missing first-dirty image");
            }
            if lsn(&frame.page) != meta.lsn {
                return Err("uncommitted heap page");
            }
            if limits.recovering && limits.backing.matches(id, &frame.page)? {
                self.reused += 1;
            } else {
                limits.backing.write(id, &frame.page)?;
                self.writes += 1;
            }
            frame.dirty = false;
            self.dirty -= 1;
        }
        Ok(())
    }

    fn make_room(&mut self, limits: &Limits, directory: &[Meta]) -> Result<(), InvalidRedo> {
        if self.frames.len() == limits.capacity {
            let id = self.victim(false)?;
            self.flush(limits, id, &directory[id])?;
            self.frames.remove(&id);
            self.evictions += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
