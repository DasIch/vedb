//! Retire a complete update batch and install its replacement atomically.
//! Only the proposer consults reader pins. Replay validates the durable
//! dependencies again, and fences any older local snapshots before reuse.
use super::*;
use std::sync::Weak;

const WINDOW: usize = 15;

// Keep the anchor posting while its original tuple is part of the
// checkpoint, even if its key disappears from the update history.
pub(super) struct Retired {
    cutoff: u64,
    generation: u64,
    keys: Vec<(update::Home, i64, bool)>,
}

#[derive(Default)]
pub(super) struct Retention {
    pub selections: Arc<()>,
    statements: Vec<Weak<u64>>,
    pub(super) snapshots: Vec<Weak<Snapshot>>,
    cursors: BTreeMap<DatabaseId, usize>,
    pub floor: u64,
    pub births: BTreeMap<update::Home, u64>,
    pub refs: BTreeMap<u64, usize>,
    pub anchored: BTreeSet<u64>,
    pub postings: BTreeMap<(update::Home, i64), usize>,
    reused_homes: u64,
    recycled: u64,
    conflicts: u64,
}

impl Retention {
    pub(super) fn statement_pin(&mut self, frontier: u64) -> Arc<u64> {
        let pin = Arc::new(frontier);
        self.statements.retain(|p| p.strong_count() != 0);
        self.statements.push(Arc::downgrade(&pin));
        pin
    }

    pub(super) fn check_pin(&self, frontier: u64) -> Result<(), Diagnostic> {
        if frontier < self.floor {
            return Err(Diagnostic {
                code: "40001",
                message: "snapshot canceled by recovery conflict",
                position: 0,
            });
        }
        Ok(())
    }

    pub(super) fn oldest(&self) -> Option<u64> {
        self.snapshots
            .iter()
            .filter_map(Weak::upgrade)
            .map(|p| p.frontier)
            .chain(self.statements.iter().filter_map(Weak::upgrade).map(|p| *p))
            .filter(|&f| f >= self.floor)
            .min()
    }
}
impl Heap {
    // Only the newest physical version can prove a predecessor obsolete.
    // Open writers, including savepoint groups, retain the whole predecessor
    // path until their outcome is durable.
    pub(super) fn reclaim_at(&self, db: DatabaseId, id: usize, applied: u64) -> Option<u64> {
        let old = self.updates.batches.get(&id)?;
        if self.pages.database(id) != db {
            return None;
        }
        if let Some(segment) = old.writer {
            let Some(w) = self.transactions.markers.owner(segment) else {
                return Some(applied);
            };
            match self.transactions.outcomes[&w] {
                Outcome::Open => return None,
                Outcome::Aborted => return Some(applied),
                Outcome::Committed(_) => {}
            }
        }
        let mut cutoff = 0;
        for home in &old.homes {
            let (_, &(last, _)) = self.updates.targets.get(home)?.last_key_value()?;
            if last == id {
                return None;
            }
            let at = match self.updates.batches[&last].writer {
                None => self.pages.lsn(last),
                Some(w) => match self.transactions.outcomes[&self.transactions.markers.owner(w)?] {
                    Outcome::Committed(at) => at,
                    _ => return None,
                },
            };
            cutoff = cutoff.max(at);
        }
        Some(cutoff)
    }

    // Advance independently of heap growth. A miss must eventually move
    // past a run of live pages even if every miss adds another page.
    pub(super) fn advance_sweep(&mut self, db: DatabaseId, id: usize, reused: bool) {
        let start = self.purge.cursors.entry(db).or_default();
        let next = self
            .updates
            .batches
            .range(*start..)
            .nth(WINDOW - 1)
            .map(|(&page, _)| page + 1);
        *start = if reused && id >= *start && next.is_none_or(|end| id < end) {
            id + 1
        } else {
            next.unwrap_or(0)
        };
    }

    // Sweep one window per applied update. A miss appends as before.
    // Re-deciding an uncommitted command must not advance any cursor.
    pub(super) fn replacement(
        &self,
        db: DatabaseId,
        home: update::Home,
        applied: u64,
    ) -> redo::Destination {
        let n = self.pages.len();
        // The home page itself cannot be an update batch.
        let first = home.0;
        let horizon = self.purge.oldest().unwrap_or(applied);
        let start = first.max(self.purge.cursors.get(&db).copied().unwrap_or_default());
        let batches = &self.updates.batches;
        // Reserve one check for the immediately superseded version
        // of a hot home. Passing a cold window need not grow the file.
        let predecessor = self
            .updates
            .targets
            .get(&home)
            .and_then(|chain| chain.values().nth_back(1))
            .map(|&(id, _)| id);
        for id in batches
            .range(start..)
            .chain(batches.range(first..start))
            .take(WINDOW)
            .map(|(&id, _)| id)
            .chain(predecessor)
        {
            if self
                .reclaim_at(db, id, applied)
                .is_some_and(|at| at <= horizon)
            {
                return redo::Destination {
                    id,
                    reuse: true,
                    reinsert: false,
                };
            }
        }
        redo::Destination::append(n)
    }

    pub(super) const VACANCY_BUDGET: usize = 1024;

    // A long discarded suffix is not proof of vacancy. Keep the home
    // reserved if the newest committed row or a pending writer could
    // fall beyond the probe limit. Replay uses the same per-home rule.
    pub(super) fn vacant(&self, db: DatabaseId, home: update::Home, budget: &mut usize) -> bool {
        const LIMIT: usize = 16;
        let discarded = if let Some(&segment) = self.transactions.writers.get(&(db, home.0, home.1))
        {
            match self
                .transactions
                .markers
                .owner(segment)
                .map(|w| &self.transactions.outcomes[&w])
            {
                Some(Outcome::Open) => return false,
                Some(Outcome::Committed(_)) => false,
                _ => true,
            }
        } else {
            false
        };
        let Some(chain) = self.updates.targets.get(&home) else {
            return discarded;
        };
        let check_pending = !self.transactions.open.is_empty();
        if check_pending && chain.len() > LIMIT {
            return false;
        }
        let mut deleted = None;
        for &(page, _) in chain.values().rev().take(LIMIT) {
            if *budget == 0 {
                return false;
            }
            *budget -= 1;
            if let Some(segment) = self.updates.batches[&page].writer {
                match self
                    .transactions
                    .markers
                    .owner(segment)
                    .map(|w| &self.transactions.outcomes[&w])
                {
                    Some(Outcome::Open) => return false,
                    Some(Outcome::Committed(_)) => {}
                    _ => continue,
                }
            }
            deleted.get_or_insert_with(|| self.updates.deletions.contains(&page));
            if !check_pending {
                break;
            }
        }
        discarded || deleted == Some(true)
    }

    // Checkpoint recovery validates the physical page at its last append
    // LSN. Reusing the final slot erases that append's writer. Keep the
    // slot until a later append if its layout was still provisional then.
    pub(super) fn needs_append_writer(
        &self,
        db: DatabaseId,
        home: update::Home,
        page: &Page,
    ) -> bool {
        home.1 + 1 == count(page)
            && self
                .transactions
                .writers
                .contains_key(&(db, home.0, home.1))
            && self.check_layout(db, page, None).is_err()
    }

    pub(super) fn vacant_slot(&self, db: DatabaseId, page: usize, anchor: &Page) -> Option<usize> {
        if Arc::strong_count(&self.purge.selections) > 1
            || self.purge.oldest().is_some()
            || self.updates.deletions.is_empty() && self.transactions.writers.is_empty()
        {
            return None;
        }
        let mut budget = Self::VACANCY_BUDGET;
        (0..count(anchor)).find(|&slot| {
            self.vacant(db, (page, slot), &mut budget)
                && !self.needs_append_writer(db, (page, slot), anchor)
        })
    }

    pub(super) fn reinsert(&mut self, db: DatabaseId, home: update::Home, lsn: u64) {
        let owner = self.transactions.writers.remove(&(db, home.0, home.1));
        let discarded = owner.is_some_and(|s| {
            self.transactions
                .markers
                .owner(s)
                .is_none_or(|w| self.transactions.outcomes[&w] == Outcome::Aborted)
        });
        if let Some(w) = owner {
            self.unref(w);
        }
        self.purge.reused_homes += 1;
        // A discarded insert was invisible to every replica reader. A
        // small local overlay can keep it invisible until that pin drains.
        // Never keep unbounded per-reader history during replay.
        let oldest = self.purge.oldest().unwrap_or(lsn);
        self.purge.births.retain(|_, at| *at > oldest);
        if discarded && self.purge.births.len() < 128 {
            if oldest < lsn {
                self.purge.births.insert(home, lsn);
            }
        } else {
            self.fence(lsn);
            self.purge.births.clear();
        }
    }

    fn unref(&mut self, w: u64) {
        let refs = self.purge.refs.get_mut(&w).unwrap();
        *refs -= 1;
        if *refs == 0 {
            self.purge.refs.remove(&w);
            if !self.purge.anchored.contains(&w) {
                self.transactions.outcomes.remove(&w);
            }
        }
    }

    pub(super) fn retire_keys(
        &mut self,
        db: DatabaseId,
        id: usize,
        applied: u64,
    ) -> Result<Retired, InvalidRedo> {
        let at = self
            .reclaim_at(db, id, applied)
            .ok_or("live update batch")?;
        let keys = tuple::validate(&*self.pages.pin(db, id, true)?, 0)?;
        let mut retired = Vec::new();
        for (&home, key) in self.updates.batches[&id].homes.iter().zip(keys) {
            if let Some(key) = key {
                let page = self.pages.pin(db, home.0, true)?;
                let fields = tuple::fields(name(&page, 74)?)?;
                let row = tuple::inline_fields(&page, home.1, &fields)?;
                let original = secondary::column(&fields).and_then(|i| secondary::key(&row[i]));
                retired.push((home, key, original == Some(key)));
            }
        }
        Ok(Retired {
            cutoff: at,
            generation: self.pages.lsn(id),
            keys: retired,
        })
    }

    pub(super) fn fence(&mut self, at: u64) {
        if self.purge.oldest().is_some_and(|p| p < at) {
            self.purge.conflicts += 1;
        }
        self.purge.floor = self.purge.floor.max(at);
    }
    pub(super) fn retire(
        &mut self,
        id: usize,
        Retired {
            cutoff: at,
            generation,
            keys,
        }: Retired,
    ) {
        self.fence(at);
        self.overflow.retire(id);
        self.purge.recycled += 1;
        let batch = self.updates.batches.remove(&id).unwrap();
        self.updates.slots -= batch.homes.len();
        self.updates.deletions.remove(&id);
        for home in batch.homes {
            let chain = self.updates.targets.get_mut(&home).unwrap();
            chain.remove(&generation);
            if chain.is_empty() {
                self.updates.targets.remove(&home);
            }
        }
        if let Some(w) = batch.writer {
            self.unref(w);
        }
        for (home, key, original) in keys {
            let entry = (home, key);
            let refs = self.purge.postings.get_mut(&entry).unwrap();
            *refs -= 1;
            if *refs == 0 {
                self.purge.postings.remove(&entry);
                if !original {
                    self.secondary.forget(home, key);
                }
            }
        }
    }

    pub(super) fn retention_stats(&self, applied: u64) -> String {
        let oldest = self.purge.oldest();
        let horizon = oldest.unwrap_or(applied);
        let batches = &self.updates.batches;
        // Cap diagnostic work under the heap lock. Unsampled pages count
        // as retained so reported reusable capacity is a lower bound.
        let mut sampled = 0;
        let mut homes = 0;
        let mut reusable = 0;
        for (&id, batch) in batches.iter().take(512) {
            homes += batch.homes.len();
            if homes > 1024 {
                break;
            }
            sampled += 1;
            if self
                .reclaim_at(self.pages.database(id), id, applied)
                .is_some_and(|at| at <= horizon)
            {
                reusable += 1;
            }
        }
        format!(
            "{} horizon={} horizon_age={} oldest_reader={} oldest_writer={} frozen_selections={} retained_bytes={} reusable_bytes={} purge_backlog={} sampled_batches={sampled} total_batches={} recycled_batches={} reused_homes={} replay_delay_ms=0 replay_conflicts={} overflow_bytes={} overflow_reads={} overflow_written={}",
            self.pages.stats(),
            horizon,
            applied - horizon,
            oldest.unwrap_or(0),
            self.transactions.open.first().copied().unwrap_or(0),
            Arc::strong_count(&self.purge.selections) - 1,
            (batches.len() - reusable) * SIZE,
            reusable * SIZE,
            reusable,
            batches.len(),
            self.purge.recycled,
            self.purge.reused_homes,
            self.purge.conflicts,
            self.overflow.bytes,
            self.overflow.reads.get(),
            self.overflow.written
        )
    }
}

#[test]
fn purge_sweep_resumes_after_the_examined_window() {
    // When the hot predecessor lies outside the window, jumping to it
    // can keep skipping the same cold pages forever. A hit inside the
    // window must instead preserve every still-unexamined successor.
    let db = DatabaseId::default();
    for (start, reused, expected) in [
        (0, None, 16),
        (31, None, 0),
        (0, Some(3), 4),
        (0, Some(16), 16),
        (16, Some(2), 31),
        (0, Some(36), 16),
    ] {
        let mut h = Heap::default();
        h.purge.cursors.insert(db, start);
        for id in 1..=42 {
            if Some(id) != reused {
                h.updates.batches.insert(
                    id,
                    update::Batch {
                        writer: None,
                        homes: vec![(0, id)],
                    },
                );
            }
        }
        h.advance_sweep(db, reused.unwrap_or(43), reused.is_some());
        assert_eq!(
            h.purge.cursors[&db], expected,
            "start {start}, reused {reused:?}"
        );
    }
}

#[cfg(test)]
impl Core {
    pub(crate) fn has_reclaimed(&self) -> bool {
        let heap = self.heap.lock().unwrap();
        heap.purge.recycled != 0 || heap.purge.reused_homes != 0
    }
}
