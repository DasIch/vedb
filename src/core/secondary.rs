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
    pages: BTreeMap<usize, BTreeSet<(i64, usize)>>,
    entries: usize,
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
        let (Some(tree), Some(key)) = (self.pages.get_mut(&id), key) else {
            return;
        };
        if tree.contains(&(key, slot)) {
            return;
        }
        if self.entries == ENTRY_LIMIT || tree.len() == PARTITION_LIMIT {
            // Never use an incomplete partition. Existing cursors keep
            // only the candidate bitmap for their frozen page bounds.
            self.entries -= tree.len();
            self.pages.remove(&id);
            return;
        }
        tree.insert((key, slot));
        self.entries += 1;
    }

    pub(super) fn candidates(
        &self,
        id: usize,
        end: Option<usize>,
        range: std::ops::RangeInclusive<i64>,
    ) -> Option<Vec<bool>> {
        let tree = self.pages.get(&id)?;
        // Unset trailing bits need no storage. A miss can advance past
        // this partition without even loading its home page.
        let mut slots = Vec::new();
        for &(_, slot) in tree.range((*range.start(), 0)..=(*range.end(), usize::MAX)) {
            if end.is_some_and(|n| slot >= n) {
                continue;
            }
            if slot >= slots.len() {
                slots.resize(slot + 1, false);
            }
            slots[slot] = true;
        }
        Some(slots)
    }
}

#[test]
fn secondary_capacity_discards_whole_partition() {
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
    index.record((3, 0), Some(0));
    assert_eq!(index.entries, 0);
    index.append(3, 3, vec![Some(4)]);
    assert!(index.candidates(3, Some(4), 4..=4).is_none());
}
