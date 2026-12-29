use super::*;
pub(crate) enum Rows {
    Empty,
    Single(sql::Row),
    Constant(Box<sql::typed::Plan>),
    Scan(Box<Scan>),
}

pub(crate) struct Scan {
    pub(super) source: HeapInput,
    pub(super) plan: sql::typed::Plan,
    pub(crate) ordered: sql::typed::Ordered,
}

impl Scan {
    pub(crate) fn pull_page(
        &mut self,
        buffer: &mut [sql::Row],
    ) -> Result<Option<usize>, Diagnostic> {
        let Some(n) = self.ordered.pull(&self.plan.order, buffer, |dest| {
            self.source.pull_filtered(&self.plan, dest)
        })?
        else {
            return Ok(None);
        };
        for row in &mut buffer[..n] {
            *row = self.plan.project_matching(row)?;
        }
        Ok(Some(n))
    }
}

pub(super) struct HeapInput {
    pub(super) heap: Arc<Mutex<Heap>>,
    pub(super) table: Relation,
    pub(super) fields: Vec<sql::Field>,
    pub(super) pages: usize,
    pub(super) last_count: usize,
    pub(super) frontier: u64,
    pub(super) writer: Option<u64>,
    pub(super) page: usize,
    pub(super) slot: usize,
}

impl HeapInput {
    fn pull_filtered(
        &mut self,
        plan: &sql::typed::Plan,
        buffer: &mut [sql::Row],
    ) -> Result<Option<usize>, Diagnostic> {
        let database = self.table.0;
        let mut written = 0;
        if self.page < self.pages {
            // Even a long run of invisible rows releases the lock between pages.
            let mut heap = self.heap.lock().unwrap();
            let id = heap.tables[&self.table][self.page];
            let end = if self.page + 1 == self.pages {
                self.last_count
            } else {
                count(&*heap.pages.pin(database, id, true).map_err(storage_error)?)
            };
            let mut pinned = None;
            // Bound expensive predicates even if no row matches.
            let mut evaluated = 0;
            while self.slot < end && evaluated < 128 {
                let i = self.slot;
                self.slot += 1;
                if let Some(&writer) = heap.writers.get(&(database, id, i))
                    && self.writer != Some(writer)
                    && !matches!(heap.outcomes[&writer], Outcome::Committed(at) if at <= self.frontier)
                {
                    continue;
                }
                evaluated += 1;
                let (target, slot) = heap.version((id, i), self.writer, self.frontier);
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
                let row = tuple::read(p, slot, &self.fields).map_err(storage_error)?;
                if !plan.matches(&row)? {
                    continue;
                }
                buffer[written] = row;
                written += 1;
                if written == buffer.len() {
                    return Ok(Some(written));
                }
            }
            if self.slot == end {
                self.page += 1;
                self.slot = 0;
            }
        }
        Ok((written != 0 || self.page == self.pages).then_some(written))
    }
}
