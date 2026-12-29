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
        if first == 0 && !keys.is_empty() && self.pages.len() < PAGE_LIMIT {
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
        if partition.keys.contains(&(key, slot)) {
            return;
        }
        if self.entries == ENTRY_LIMIT {
            // Never use an incomplete partition. Existing cursors keep
            // only the candidate bitmap for their frozen page bounds.
            self.entries -= partition.keys.len();
            self.pages.remove(&id);
            return;
        }
        if partition.keys.len() == PARTITION_LIMIT {
            mark(&mut partition.recheck, slot);
            return;
        }
        partition.keys.insert((key, slot));
        self.entries += 1;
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

#[test]
fn secondary_global_capacity_discards_whole_partition() {
    let mut index = Secondary::default();
    for id in 0..ENTRY_LIMIT / PARTITION_LIMIT {
        index.append(id, 0, vec![Some(0)]);
        for key in 1..PARTITION_LIMIT as i64 {
            index.record((id, 0), Some(key));
        }
    }
    assert_eq!(index.entries, ENTRY_LIMIT);
    index.record((3, 0), Some(-1));
    assert_eq!(index.entries, ENTRY_LIMIT - PARTITION_LIMIT);
    index.append(3, 3, vec![Some(4)]);
    assert!(index.candidates(3, Some(4), 4..=4).is_none());
}
