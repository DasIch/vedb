//! Transaction snapshots are local to the applying heap. The last session
//! or portal dropping its Arc releases the pin, including on disconnect.
use super::*;
use std::sync::Weak;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RewriteVisibility {
    Original,
    OwnRewrite,
    OtherRewrite,
}

impl RewriteVisibility {
    // Rewriting under AccessExclusive copies the latest committed rows plus
    // own writes. Only this relation uses the command frontier afterwards.
    pub(super) fn pin(self, pin: Option<&Snapshot>) -> Option<&Snapshot> {
        pin.filter(|_| self != Self::OwnRewrite)
    }
}

pub(super) struct Snapshot {
    heap: Weak<Mutex<Heap>>,
    pub frontier: u64,
    pub(super) local_rows: unlogged::Images,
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
        self.purge
            .pin_snapshot(core, self.pages.len(), &self.local_rows)
    }
}
impl purge::Retention {
    fn pin_snapshot(
        &mut self,
        core: &Core,
        pages: usize,
        local_rows: &unlogged::Images,
    ) -> Option<Arc<Snapshot>> {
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

        if self.snapshots.len() >= PIN_LIMIT || pages > WATERMARKS - used {
            return None;
        }
        let mut bounds = Vec::new();
        bounds.try_reserve_exact(pages).ok()?;
        bounds.resize(pages, u16::MAX);
        let pin = Arc::new(Snapshot {
            heap: Arc::downgrade(&core.heap),
            frontier: core.applied,
            local_rows: local_rows.clone(),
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
}
impl Heap {
    pub(super) fn rewrite_visibility(
        &self,
        binding: &Binding,
        session: &Session,
    ) -> RewriteVisibility {
        let (Some(writer), Some(pin)) = (
            binding.rewrite_writer,
            session.transaction.snapshot.as_ref(),
        ) else {
            return RewriteVisibility::Original;
        };
        if Some(writer) == session.transaction.state.writer() {
            RewriteVisibility::OwnRewrite
        } else if matches!(self.transactions.outcomes[&writer],Outcome::Committed(at) if at>pin.frontier)
        {
            RewriteVisibility::OtherRewrite
        } else {
            RewriteVisibility::Original
        }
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
        if let Some(&writer) = self.transactions.writers.get(&(db, page, slot)) {
            let Some(writer) = self.transactions.markers.owner(writer) else {
                return false;
            };
            return owner == Some(writer)
                || !only_own
                    && matches!(self.transactions.outcomes[&writer], Outcome::Committed(at) if at <= frontier);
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

#[test]
fn snapshot_bounds_track_only_autocommit_appends() {
    let mut core = Core::default();
    let mut session = Session::default();
    tests::step(&mut core, &mut session, "create table t(v int)").unwrap();
    let pin = core.heap.lock().unwrap().pin_snapshot(&core).unwrap();

    // Replaying the same slots at a newer LSN does not append a row.
    let page = catalog::empty_page(2, "t", "v");
    core.apply_committed(
        2,
        &Command::Image(session.database, 0, &page, None).encode(),
    )
    .unwrap();
    assert!(pin.includes(0, 0));

    // Provisional inserts use writer visibility, leaving the bound unchanged.
    for sql in ["begin", "insert into t values(1)", "commit"] {
        tests::step(&mut core, &mut session, sql).unwrap();
    }
    assert!(pin.includes(0, 0));
    tests::step(&mut core, &mut session, "insert into t values(2)").unwrap();
    assert!(pin.includes(0, 0));
    assert!(!pin.includes(0, 1));
}
