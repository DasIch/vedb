//! A bounded, non-unique secondary index on the first integer field. Each
//! partition belongs to one globally unique home page. Legacy records
//! derive keys from heap images. Activated histories carry sorted leaves.
//! Entries are candidates only: neither rollback nor a later key change can
//! remove a key that may still be needed by another statement.
use super::*;
mod pages;
pub(super) use pages::{Leaf, Source};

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
    overflow: Option<Overflow>,
}

// A single interval per partition bounds all unindexed versions, including
// rolled-back ones. Only overlapping queries need the per-home rechecks.
struct Overflow {
    low: i64,
    high: i64,
    slots: Vec<bool>,
}

fn mark(slots: &mut Vec<bool>, slot: usize) {
    if slot >= slots.len() {
        slots.resize(slot + 1, false);
    }
    slots[slot] = true;
}

pub(super) fn key(value: &sql::Scalar) -> Option<i64> {
    match value {
        sql::Scalar::Integer(n) => Some(*n),
        _ => None,
    }
}

pub(super) fn column(fields: &[sql::Field]) -> Option<usize> {
    fields
        .iter()
        .position(|f| matches!(f.ty, sql::Type::Int2 | sql::Type::Int4 | sql::Type::Int8))
}

impl Secondary {
    pub(super) fn forget(&mut self, (id, slot): update::Home, key: i64) {
        // At global saturation a later partition may have been omitted.
        // Keep the full tree until checkpoint validation can distinguish it.
        if self.entries < ENTRY_LIMIT
            && let Some(partition) = self.pages.get_mut(&id)
            && partition.keys.remove(&(key, slot))
        {
            self.entries -= 1;
        }
    }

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
            // A covered home needs no tree lookup or rewrite, even if a
            // later update introduces another key inside the interval.
            if let Some(o) = &partition.overflow
                && o.slots.get(slot) == Some(&true)
                && (o.low..=o.high).contains(&key)
            {
                return;
            }
            // At capacity even a temporary insertion could split the tree.
            // Recheck only homes with a previously unseen key.
            if !partition.keys.contains(&entry) {
                let overflow = partition.overflow.get_or_insert_with(|| Overflow {
                    low: key,
                    high: key,
                    slots: vec![],
                });
                overflow.low = overflow.low.min(key);
                overflow.high = overflow.high.max(key);
                mark(&mut overflow.slots, slot);
            }
        } else if partition.keys.insert(entry) {
            // Build from redo in one traversal per key. A repeated key for
            // the same home consumes no additional entry or budget.
            self.entries += 1;
        }
    }

    // A definitive miss and a single candidate need no bitmap or tail pin.
    // Reused keys can have several historical homes. Leave those, incomplete
    // partitions and overlapping overflow masks to the regular range path.
    pub(super) fn point(&self, ids: &[usize], key: i64) -> Option<Option<update::Home>> {
        let mut home = None;
        for &id in ids {
            let partition = self.pages.get(&id)?;
            if partition
                .overflow
                .as_ref()
                .is_some_and(|o| (o.low..=o.high).contains(&key))
            {
                return None;
            }
            for &(_, slot) in partition.keys.range((key, 0)..=(key, usize::MAX)) {
                if home.replace((id, slot)).is_some() {
                    return None;
                }
            }
        }
        Some(home)
    }

    pub(super) fn interval_candidates(
        &self,
        id: usize,
        tail: Option<usize>,
        ranges: &[std::ops::RangeInclusive<i64>],
    ) -> Option<Vec<bool>> {
        let mut union = Vec::new();
        for range in ranges {
            let slots = self.candidates(id, tail, range.clone())?;
            union.resize(union.len().max(slots.len()), false);
            for (bit, hit) in union.iter_mut().zip(slots) {
                *bit |= hit;
            }
        }
        Some(union)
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
        let mut slots = match &partition.overflow {
            Some(o) if o.low <= *range.end() && o.high >= *range.start() => {
                let n = o.slots.len();
                o.slots[..end.unwrap_or(n).min(n)].to_vec()
            }
            _ => Vec::new(),
        };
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
    assert!(index.candidates(3, None, i64::MIN..=-1).unwrap().is_empty());
    let limit = PARTITION_LIMIT as i64;
    assert!(
        index
            .candidates(3, None, limit..=i64::MAX)
            .unwrap()
            .is_empty()
    );
    // Unchanged keys already in the tree must not widen the overflow range.
    let last = limit - 1;
    index.record((3, 0), Some(last));
    assert_eq!(index.candidates(3, None, last..=last).unwrap(), [true]);
    index.record((3, 0), Some(i64::MAX));
    index.record((3, 0), Some(i64::MIN));
    for n in [i64::MIN, 0, 4, i64::MAX] {
        assert_eq!(
            index.candidates(3, None, n..=n).unwrap(),
            [true, false, false, true]
        );
    }
}

#[cfg(test)]
#[hegel::test]
fn secondary_overflow_covers_every_historical_key(tc: hegel::TestCase) {
    use hegel::generators as gs;
    let mut index = Secondary::default();
    let keys = tc.draw(gs::vecs(gs::integers::<i64>()).min_size(1).max_size(32));
    index.append(3, 0, vec![Some(0), None, None, None]);
    // Model the global limit reached by unrelated partitions.
    index.entries = ENTRY_LIMIT;
    for (i, &key) in keys.iter().enumerate() {
        index.record((3, i % 4), Some(key));
    }
    let a = tc.draw(gs::integers::<i64>());
    let b = tc.draw(gs::integers::<i64>());
    let tail = tc.draw(gs::integers::<usize>().max_value(4));
    let range = a.min(b)..=a.max(b);
    let slots = index.candidates(3, Some(tail), range.clone()).unwrap();
    assert!(slots.len() <= tail);
    for (i, key) in keys.iter().enumerate().chain(std::iter::once((0, &0))) {
        if i % 4 < tail && range.contains(key) {
            assert_eq!(slots.get(i % 4), Some(&true));
        }
    }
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
    // An omitted partition makes the global saturation marker sticky.
    index.forget((0, 0), 0);
    assert_eq!(index.entries, ENTRY_LIMIT);
    assert_eq!(index.candidates(0, None, 0..=0).unwrap(), [true]);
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
