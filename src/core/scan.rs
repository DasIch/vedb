use super::*;
pub(crate) enum Rows {
    Empty,
    Metadata(std::vec::IntoIter<sql::Row>),
    View(
        sql::View,
        Box<sql::typed::Plan>,
        std::vec::IntoIter<sql::Row>,
    ),
    Single(sql::Row),
    Constant(Box<sql::typed::Plan>),
    Point(Box<Point>),
    Scan(Box<Scan>),
    Join(Box<join::Join>),
}

pub(crate) struct Point {
    pub(super) heap: Arc<Mutex<Heap>>,
    pub(super) pin: Arc<u64>,
    pub(super) database: DatabaseId,
    pub(super) target: Option<update::Home>,
    pub(super) fields: Vec<sql::Field>,
    pub(super) defaults: Option<Vec<i64>>,
    pub(super) plan: sql::typed::Plan,
}

impl Point {
    pub(crate) fn pull(&mut self) -> Result<Option<sql::Row>, Diagnostic> {
        let Some((id, slot)) = self.target.take() else {
            return Ok(None);
        };
        let row = {
            let mut heap = self.heap.lock().unwrap();
            heap.check_pin(*self.pin)?;
            let page = heap
                .pages
                .pin(self.database, id, false)
                .map_err(storage_error)?;
            alter::decode(
                &page,
                slot,
                &self.fields,
                self.defaults.as_deref(),
                |col, ty, r| {
                    if self.plan.reads_column(col) {
                        heap.overflow.resolve(ty, r)
                    } else {
                        Ok(sql::Scalar::Null)
                    }
                },
            )
            .map_err(storage_error)?
        };
        // An old key retained by the index may no longer match.
        self.plan.project(&row)
    }
}

pub(crate) struct Scan {
    pub(super) visibility: RewriteVisibility,
    pub(super) heap: Arc<Mutex<Heap>>,
    pub(super) pin: Arc<u64>,
    pub(super) table: Relation,
    pub(super) fields: Vec<sql::Field>,
    pub(super) defaults: Option<Vec<i64>>,
    pub(crate) plan: Option<sql::typed::Plan>,
    pub(super) pages: usize,
    pub(super) last_count: usize,
    pub(super) snapshot: Option<Arc<Snapshot>>,
    pub(super) frontier: u64,
    pub(super) writer: Option<u64>,
    pub(super) page: usize,
    pub(super) slot: usize,
    pub(super) locked: Option<sql::Candidates>,
    pub(super) candidates: Option<Vec<bool>>,
}

#[cfg(any(test, feature = "scan-bench"))]
fn benchmark_batch(eligible: bool, mode: Option<&str>) -> bool {
    eligible && mode != Some("scalar")
}

#[test]
fn scalar_override_only_disables_batching() {
    for eligible in [false, true] {
        assert_eq!(benchmark_batch(eligible, None), eligible);
        assert_eq!(benchmark_batch(eligible, Some("batch")), eligible);
        assert!(!benchmark_batch(eligible, Some("scalar")));
    }
}

impl Scan {
    pub(crate) fn pull_page(
        &mut self,
        buffer: &mut [sql::Row],
    ) -> Result<Option<usize>, Diagnostic> {
        let database = self.table.0;
        let mut written = 0;
        if self.page < self.pages {
            // Even a long run of invisible rows releases the lock between pages.
            let mut heap = self.heap.lock().unwrap();
            heap.check_pin(*self.pin)?;
            let id = heap.tables[&self.table][self.page];
            let tail = (self.page + 1 == self.pages).then_some(self.last_count);
            if self.slot == 0 {
                self.candidates = self.plan.as_ref().and_then(|plan| {
                    if let Some(hits) = &plan.text_hits {
                        let mut slots = Vec::new();
                        for &(_, slot) in hits[hits.partition_point(|&(page, _)| page < id)..]
                            .iter()
                            .take_while(|&&(page, _)| page == id)
                        {
                            slots.resize(slot + 1, false);
                            slots[slot] = true;
                        }
                        return Some(slots);
                    }
                    let column = secondary::column(&self.fields)?;
                    // Old rows may have no physical posting for a newly added key.
                    if self
                        .defaults
                        .as_ref()
                        .is_some_and(|d| column >= self.fields.len() - d.len())
                    {
                        return None;
                    }
                    if let Some((_, ranges)) = &plan.partitions {
                        let mut union = Vec::new();
                        for range in ranges {
                            let slots = heap.secondary.candidates(id, tail, range.clone())?;
                            union.resize(union.len().max(slots.len()), false);
                            for (bit, hit) in union.iter_mut().zip(slots) {
                                *bit |= hit;
                            }
                        }
                        return Some(union);
                    }
                    let range = plan.integer_range(column)?;
                    heap.secondary.candidates(id, tail, range)
                });
            }
            let end = match (&self.candidates, tail) {
                (Some(slots), _) => slots.len(),
                (None, Some(n)) => n,
                (None, None) => count(&*heap.pages.pin(database, id, true).map_err(storage_error)?),
            };
            let mut pinned = None;
            // Bound expensive predicates even if no row matches.
            let mut evaluated = 0;
            let batch = self.plan.as_ref().is_some_and(|p| p.can_batch());
            #[cfg(feature = "scan-bench")]
            let batch = benchmark_batch(batch, option_env!("VEDB_SCAN_BENCH"));
            // A compacted prefix may survive several fills of the remaining buffer.
            let mut projected = 0;
            while self.slot < end && evaluated < 128 {
                let i = self.slot;
                self.slot += 1;
                // Home IDs and slots increase in probe order. Recheck
                // only the frozen selection, even after an insert during a wait.
                if self
                    .locked
                    .as_ref()
                    .is_some_and(|homes| homes.as_slice().binary_search(&(id, i)).is_err())
                {
                    continue;
                }
                if self.candidates.as_ref().is_some_and(|slots| !slots[i]) {
                    continue;
                }
                let pin = self.visibility.pin(self.snapshot.as_deref());
                let frontier = pin.map_or(self.frontier, |s| s.frontier);
                if !heap.visible_insert(
                    database,
                    (id, i),
                    self.writer,
                    frontier,
                    pin,
                    self.visibility == RewriteVisibility::OtherRewrite,
                ) {
                    continue;
                }
                evaluated += 1;
                let Some((target, slot)) =
                    heap.version((id, i), self.writer, frontier, self.frontier)
                else {
                    continue;
                };
                // Yield when the direct target changes. A one-frame pool
                // can evict the home before fetching a relocated tuple.
                if pinned.as_ref().is_some_and(|(page, _)| *page != target) {
                    self.slot -= 1;
                    break;
                }
                if pinned.is_none() {
                    pinned = Some((
                        target,
                        heap.pages
                            .pin(database, target, self.pages > 1 || target != id)
                            .map_err(storage_error)?,
                    ));
                }
                let (_, p) = pinned.as_ref().unwrap();
                let row = alter::decode(
                    p,
                    slot,
                    &self.fields,
                    self.defaults.as_deref(),
                    |col, ty, r| {
                        if self.plan.as_ref().is_none_or(|p| p.reads_column(col)) {
                            heap.overflow.resolve(ty, r)
                        } else {
                            Ok(sql::Scalar::Null)
                        }
                    },
                )
                .map_err(storage_error)?;
                if batch {
                    buffer[written] = row;
                    written += 1;
                    if written == buffer.len() {
                        // A narrow output buffer must not force a scheduler
                        // yield before the normal page or evaluation bound.
                        projected += self
                            .plan
                            .as_mut()
                            .unwrap()
                            .consume_batch(&mut buffer[projected..])?;
                        written = projected;
                        if written == buffer.len() {
                            return Ok(Some(written));
                        }
                    }
                    continue;
                }
                let row = if let Some(plan) = &mut self.plan {
                    let Some(projected) = plan.consume(row)? else {
                        continue;
                    };
                    projected
                } else {
                    row
                };
                buffer[written] = row;
                written += 1;
                if written == buffer.len() {
                    return Ok(Some(written));
                }
            }
            if batch && projected != written {
                written = projected
                    + self
                        .plan
                        .as_mut()
                        .unwrap()
                        .consume_batch(&mut buffer[projected..written])?;
            }
            if self.slot == end {
                self.page += 1;
                self.slot = 0;
            }
        }
        if written == 0
            && self.page == self.pages
            && let Some(plan) = &mut self.plan
        {
            return plan.drain_groups(buffer).map(Some);
        }
        Ok((written != 0 || self.page == self.pages).then_some(written))
    }
}
