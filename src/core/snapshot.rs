//! Transaction snapshots are local to the applying heap. The last session
//! or portal dropping its Arc releases the pin, including on disconnect.
use super::*;
use std::sync::Weak;

pub(super) struct Snapshot {
    heap: Weak<Mutex<Heap>>,
    pub frontier: u64,
    pages: usize,
    bounds: Mutex<Vec<u16>>,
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
                .get(page)
                .is_some_and(|&end| slot < usize::from(end))
    }
}

impl Heap {
    pub(super) fn pin_snapshot(&mut self, core: &Core) -> Option<Arc<Snapshot>> {
        // Reserve every watermark up front. Applying a committed append must
        // never allocate per reader or depend on local admission success.
        const PIN_LIMIT: usize = 128;
        const WATERMARKS: usize = 4 * 1024 * 1024; // 8 MiB per heap
        self.snapshots.retain(|p| p.strong_count() != 0);
        let used: usize = self
            .snapshots
            .iter()
            .filter_map(Weak::upgrade)
            .map(|p| p.pages)
            .sum();
        let pages = self.pages.len();
        if self.snapshots.len() >= PIN_LIMIT || pages > WATERMARKS - used {
            return None;
        }
        let mut bounds = Vec::new();
        bounds.try_reserve_exact(pages).ok()?;
        bounds.resize(pages, u16::MAX);
        let pin = Arc::new(Snapshot {
            heap: Arc::downgrade(&core.heap),
            frontier: core.applied,
            pages,
            bounds: Mutex::new(bounds),
        });
        self.snapshots.push(Arc::downgrade(&pin));
        Some(pin)
    }

    // Autocommit inserts have no writer and overwrite the page LSN.
    // Remember only the first append to each pre-existing tail page.
    pub(super) fn record_append(&mut self, page: usize, slot: usize) {
        self.snapshots.retain(|weak| {
            let Some(pin) = weak.upgrade() else {
                return false;
            };
            if page < pin.pages {
                let mut bounds = pin.bounds.lock().unwrap();
                // A slot fits in a 4 KiB page.
                bounds[page] = bounds[page].min(slot as u16);
            }
            true
        });
    }

    // A rewritten relation has a new physical incarnation. A snapshot
    // older than its commit sees only inserts by the current transaction.
    pub(super) fn after_snapshot(&self, binding: &Binding, session: &Session) -> bool {
        matches!((binding.rewrite_writer,session.snapshot.as_ref()),(Some(writer),Some(pin))
            if matches!(self.outcomes[&writer],Outcome::Committed(at) if at>pin.frontier))
    }

    pub(super) fn visible_insert(
        &self,
        db: DatabaseId,
        home: update::Home,
        owner: Option<u64>,
        frontier: u64,
        pin: Option<&Snapshot>,
        only_own: bool,
    ) -> bool {
        let (page, slot) = home;
        if let Some(&writer) = self.writers.get(&(db, page, slot)) {
            let Some(writer) = self.markers.owner(writer) else {
                return false;
            };
            return owner == Some(writer)
                || !only_own
                    && matches!(self.outcomes[&writer], Outcome::Committed(at) if at <= frontier);
        }
        !only_own
            && self
                .purge
                .births
                .get(&home)
                .is_none_or(|&at| at <= frontier)
            && pin.is_none_or(|s| s.includes(page, slot))
    }
}
