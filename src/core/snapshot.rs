//! Transaction snapshots are local to the applying heap. The last session
//! or portal dropping its Arc releases the pin, including on disconnect.
use super::*;
use std::sync::Weak;

pub(super) struct Snapshot {
    heap: Weak<Mutex<Heap>>,
    pub frontier: u64,
    pages: usize,
    bounds: Mutex<BTreeMap<usize, usize>>,
}

impl Snapshot {
    pub fn expired(&self, core: &Core) -> bool {
        !self.heap.ptr_eq(&Arc::downgrade(&core.heap))
    }

    fn includes(&self, page: usize, slot: usize) -> bool {
        page < self.pages
            && self
                .bounds
                .lock()
                .unwrap()
                .get(&page)
                .is_none_or(|&end| slot < end)
    }
}

impl Heap {
    pub(super) fn pin_snapshot(&mut self, core: &Core) -> Arc<Snapshot> {
        let pin = Arc::new(Snapshot {
            heap: Arc::downgrade(&core.heap),
            frontier: core.applied,
            pages: self.pages.len(),
            bounds: Default::default(),
        });
        self.snapshots.retain(|p| p.strong_count() != 0);
        self.snapshots.push(Arc::downgrade(&pin));
        pin
    }

    // Autocommit inserts have no writer and overwrite the page LSN.
    // Remember only the first append to each pre-existing tail page.
    pub(super) fn record_append(&mut self, page: usize, slot: usize) {
        self.snapshots.retain(|weak| {
            let Some(pin) = weak.upgrade() else {
                return false;
            };
            if page < pin.pages {
                pin.bounds.lock().unwrap().entry(page).or_insert(slot);
            }
            true
        });
    }

    pub(super) fn visible_insert(
        &self,
        db: DatabaseId,
        home: update::Home,
        owner: Option<u64>,
        frontier: u64,
        pin: Option<&Snapshot>,
    ) -> bool {
        let (page, slot) = home;
        if let Some(&writer) = self.writers.get(&(db, page, slot)) {
            return owner == Some(writer)
                || matches!(self.outcomes[&writer], Outcome::Committed(at) if at <= frontier);
        }
        pin.is_none_or(|s| s.includes(page, slot))
    }
}
