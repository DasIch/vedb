use super::*;
pub(crate) enum Rows {
    Empty,
    Scalar(i32),
    Scan(Scan),
}

pub(crate) struct Scan {
    pub(super) heap: Arc<Mutex<Heap>>,
    pub(super) table: (DatabaseId, String),
    pub(super) pages: usize,
    pub(super) last_count: usize,
    pub(super) frontier: u64,
    pub(super) writer: Option<u64>,
    pub(super) page: usize,
    pub(super) slot: usize,
}

impl Scan {
    pub(crate) fn pull_page(&mut self, buffer: &mut [i32]) -> Result<Option<usize>, InvalidRedo> {
        let database = self.table.0;
        let mut written = 0;
        if self.page < self.pages {
            // Even a long run of invisible rows releases the lock between pages.
            let mut heap = self.heap.lock().unwrap();
            let id = heap.tables[&self.table][self.page];
            let p = heap.pages.pin(database, id, self.pages > 1)?;
            let end = if self.page + 1 == self.pages {
                self.last_count
            } else {
                count(&p)
            };
            while self.slot < end {
                let i = self.slot;
                self.slot += 1;
                if let Some(&writer) = heap.writers.get(&(database, id, i))
                    && self.writer != Some(writer)
                    && !matches!(heap.outcomes[&writer], Outcome::Committed(at) if at <= self.frontier)
                {
                    continue;
                }
                let at = tuple(i);
                buffer[written] = i32::from_le_bytes(p[at..at + 4].try_into().unwrap());
                written += 1;
                if written == buffer.len() {
                    return Ok(Some(written));
                }
            }
            self.page += 1;
            self.slot = 0;
        }
        Ok((written != 0 || self.page == self.pages).then_some(written))
    }
}
