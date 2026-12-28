//! Shared heap frames. A pin owns one strong reference in addition to the
//! directory's. Dropping the pin releases it, including on early returns.
use super::{DatabaseId, InvalidRedo, Page};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) trait Backing: Send + Sync {
    fn read(&self, id: usize, page: &mut Page) -> Result<(), InvalidRedo>;
    fn write(&self, id: usize, page: &Page) -> Result<(), InvalidRedo>;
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
}

struct Limits {
    capacity: usize,
    dirty: usize,
    backing: Box<dyn Backing>,
}

// Page numbers are allocated globally. Keep identity and checksum outside
// replaceable frames, so a stale, torn or misdirected read cannot be used.
#[derive(Default)]
pub(crate) struct Pages {
    directory: Vec<(DatabaseId, u32)>,
    pool: Pool,
    // Offline archive replay has its own staging policy and no data file.
    limits: Option<Limits>,
}

impl Pages {
    pub(crate) fn buffered(capacity: usize, dirty: usize, backing: Box<dyn Backing>) -> Self {
        assert!((1..=capacity).contains(&dirty));
        Self {
            limits: Some(Limits {
                capacity,
                dirty,
                backing,
            }),
            ..Self::default()
        }
    }

    pub(super) fn len(&self) -> usize {
        self.directory.len()
    }

    pub(super) fn database(&self, id: usize) -> DatabaseId {
        self.directory[id].0
    }

    pub(super) fn stats(&self) -> String {
        let pool = &self.pool;
        let pins: usize = pool
            .frames
            .values()
            .map(|f| Arc::strong_count(&f.page) - 1)
            .sum();
        format!(
            "pages={} resident={} peak={} dirty={} peak_dirty={} pins={} evictions={} reads={} writes={}",
            self.len(),
            pool.frames.len(),
            pool.peak,
            pool.dirty,
            pool.peak_dirty,
            pins,
            pool.evictions,
            pool.reads,
            pool.writes
        )
    }

    pub(super) fn pin(
        &mut self,
        db: DatabaseId,
        id: usize,
        scan: bool,
    ) -> Result<Pin, InvalidRedo> {
        let &(owner, checksum) = self.directory.get(id).ok_or("missing page")?;
        if owner != db {
            return Err("wrong database for page");
        }
        let pool = &mut self.pool;
        if !pool.frames.contains_key(&id) {
            let limits = self.limits.as_ref().expect("only buffered pages evict");
            pool.make_room(limits)?;
            let mut page = [0; super::SIZE];
            limits.backing.read(id, &mut page)?;
            if crc32fast::hash(&page) != checksum {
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

    // Only called by committed replay (including validated seeds). Proposed
    // images are private copies and never enter the writeback set.
    pub(super) fn install(
        &mut self,
        db: DatabaseId,
        id: usize,
        page: Page,
    ) -> Result<(), InvalidRedo> {
        let pool = &mut self.pool;
        let previous = pool.frames.get(&id);
        if previous.is_some_and(Frame::pinned) {
            return Err("cannot replace pinned page");
        }
        let new = previous.is_none();
        let clean = previous.is_none_or(|f| !f.dirty);
        if let Some(limits) = &self.limits {
            if new {
                pool.make_room(limits)?;
            }
            if clean && pool.dirty == limits.dirty {
                let victim = pool.victim(true)?;
                pool.flush(limits, victim)?;
            }
        }
        let meta = (db, crc32fast::hash(&page));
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

    fn flush(&mut self, limits: &Limits, id: usize) -> Result<(), InvalidRedo> {
        let frame = self.frames.get_mut(&id).unwrap();
        if frame.dirty {
            limits.backing.write(id, &frame.page)?;
            frame.dirty = false;
            self.dirty -= 1;
            self.writes += 1;
        }
        Ok(())
    }

    fn make_room(&mut self, limits: &Limits) -> Result<(), InvalidRedo> {
        if self.frames.len() == limits.capacity {
            let id = self.victim(false)?;
            self.flush(limits, id)?;
            self.frames.remove(&id);
            self.evictions += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
