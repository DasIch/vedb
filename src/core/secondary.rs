//! A bounded, derived secondary index on the first integer field. Each
//! partition belongs to one globally unique home page. Redo and checkpoint
//! restore both rebuild it from the validated images, including relocations.
//! Entries are candidates only: neither rollback nor a later key change can
//! remove a key that may still be needed by another statement.
use super::*;

const PAGE_LIMIT: usize = 1024;
const ENTRY_LIMIT: usize = 65536;
const PARTITION_LIMIT: usize = 2048;

#[derive(Default)]
pub(super) struct Secondary {
    pages: BTreeMap<usize, Partition>,
    entries: usize,
}

#[derive(Default)]
struct Partition {
    keys: BTreeSet<(i64, usize)>,
    // At most one flag per validated home slot. Once a key cannot fit,
    // recheck this home for every predicate, including after rollback.
    recheck: Vec<bool>,
}

fn mark(slots: &mut Vec<bool>, slot: usize) {
    if slot >= slots.len() {
        slots.resize(slot + 1, false);
    }
    slots[slot] = true;
}

pub(super) fn column(fields: &[sql::Field]) -> Option<usize> {
    fields
        .iter()
        .position(|f| matches!(f.ty, sql::Type::Int2 | sql::Type::Int4 | sql::Type::Int8))
}

impl Secondary {
    pub(super) fn append(&mut self, id: usize, first: usize, keys: Vec<Option<i64>>) {
        // New pages fall back to heap scans once the global budget is full.
        if first == 0
            && !keys.is_empty()
            && self.pages.len() < PAGE_LIMIT
            && self.entries < ENTRY_LIMIT
        {
            self.pages.entry(id).or_default();
        }
        for (slot, key) in (first..).zip(keys) {
            self.record((id, slot), key);
        }
    }

    pub(super) fn record(&mut self, (id, slot): update::Home, key: Option<i64>) {
        let (Some(partition), Some(key)) = (self.pages.get_mut(&id), key) else {
            return;
        };
        let entry = (key, slot);
        if self.entries == ENTRY_LIMIT || partition.keys.len() == PARTITION_LIMIT {
            // At capacity even a temporary insertion could split the tree.
            // Recheck only homes with a previously unseen key.
            if !partition.keys.contains(&entry) {
                mark(&mut partition.recheck, slot);
            }
        } else if partition.keys.insert(entry) {
            // Build from redo in one traversal per key. A repeated key for
            // the same home consumes no additional entry or budget.
            self.entries += 1;
        }
    }

    pub(super) fn candidates(
        &self,
        id: usize,
        end: Option<usize>,
        range: std::ops::RangeInclusive<i64>,
    ) -> Option<Vec<bool>> {
        let partition = self.pages.get(&id)?;
        // Unset trailing bits need no storage. A miss can advance past
        // this partition without even loading its home page.
        let flags = &partition.recheck;
        let mut slots = flags[..end.unwrap_or(flags.len()).min(flags.len())].to_vec();
        for &(_, slot) in partition
            .keys
            .range((*range.start(), 0)..=(*range.end(), usize::MAX))
        {
            if end.is_some_and(|n| slot >= n) {
                continue;
            }
            mark(&mut slots, slot);
        }
        Some(slots)
    }
}

#[test]
fn secondary_saturation_rechecks_only_overflowing_homes() {
    let mut index = Secondary::default();
    index.append(3, 0, vec![Some(1), None, Some(1)]);
    index.record((3, 0), Some(1));
    assert_eq!(index.entries, 2);
    for n in 1..PARTITION_LIMIT as i64 {
        index.record((3, 0), Some(n));
    }
    assert_eq!(index.entries, PARTITION_LIMIT);
    index.record((3, 0), Some(1));
    assert_eq!(
        index.candidates(3, Some(3), 1..=1).unwrap(),
        [true, false, true]
    );
    assert!(index.candidates(3, None, 0..=0).unwrap().is_empty());
    index.record((3, 0), Some(0));
    index.append(3, 3, vec![Some(4)]);
    assert_eq!(index.entries, PARTITION_LIMIT);
    assert_eq!(
        index.candidates(3, None, 0..=0).unwrap(),
        [true, false, false, true]
    );
    assert_eq!(index.candidates(3, Some(2), 1..=1).unwrap(), [true, false]);
}

#[cfg(test)]
impl Secondary {
    // Use unrelated pages for the pressure fixture. Fill the final
    // partition only up to the exact global boundary.
    pub(super) fn fill_budget(&mut self, first_page: usize) {
        for id in first_page..first_page + ENTRY_LIMIT.div_ceil(PARTITION_LIMIT) {
            self.append(id, 0, vec![Some(0)]);
            for key in 1..PARTITION_LIMIT as i64 {
                if self.entries == ENTRY_LIMIT {
                    return;
                }
                self.record((id, 0), Some(key));
            }
        }
        assert_eq!(self.entries, ENTRY_LIMIT);
    }
}

#[test]
fn secondary_global_capacity_keeps_indexed_homes() {
    let mut index = Secondary::default();
    index.fill_budget(0);
    index.record((3, 0), Some(-1));
    index.append(3, 1, vec![None, Some(4)]);
    assert_eq!(index.entries, ENTRY_LIMIT);
    assert_eq!(
        index.candidates(3, None, -1..=-1).unwrap(),
        [true, false, true]
    );
    assert_eq!(index.candidates(3, Some(1), 4..=4).unwrap(), [true]);
    index.append(100, 0, vec![Some(4)]);
    assert!(index.candidates(100, None, 4..=4).is_none());
}

#[test]
fn secondary_page_limit_preserves_the_last_admitted_page() {
    let mut index = Secondary::default();
    for id in 0..=PAGE_LIMIT {
        index.append(id, 0, vec![Some(1)]);
    }
    assert!(index.candidates(PAGE_LIMIT, None, 1..=1).is_none());
    index.append(PAGE_LIMIT - 1, 1, vec![Some(2)]);
    assert_eq!(
        index.candidates(PAGE_LIMIT - 1, None, 2..=2).unwrap(),
        [false, true]
    );
}
