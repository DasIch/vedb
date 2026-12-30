//! Compact sorted leaves. In a checkpoint the partition supplies the
//! home page and each slot is a home slot. In redo a slot refers to the
//! accompanying heap image, whose home list resolves relocated rows.
use super::*;

// This is an on-disk limit, independent of future batch tuning.
const LIMIT: usize = 64;
const _: () = assert!(update::MAX_ROWS <= LIMIT);
const WIDTH: usize = 10;
const INVALID: &str = "invalid secondary index page";

#[derive(Default)]
pub(in crate::core) struct Leaf(Vec<(i64, usize)>);

impl Leaf {
    pub(in crate::core) fn push(&mut self, slot: usize, key: i64) {
        self.0.push((key, slot));
    }

    pub(in crate::core) fn write(mut self, bytes: &mut Vec<u8>) {
        self.0.sort_unstable();
        bytes.push(self.0.len() as u8);
        for (key, slot) in self.0 {
            bytes.extend(key.to_le_bytes());
            bytes.extend((slot as u16).to_le_bytes());
        }
    }

    pub(in crate::core) fn read(input: &mut &[u8]) -> Result<Self, InvalidRedo> {
        let n = usize::from(input.split_off_first().copied().ok_or(INVALID)?);
        if n > LIMIT {
            return Err(INVALID);
        }
        let bytes = input.split_off(..n * WIDTH).ok_or(INVALID)?;
        let mut leaf = Self::default();
        for pair in bytes.as_chunks::<WIDTH>().0 {
            let key = redo::word(pair) as i64;
            let slot = u16::from_le_bytes([pair[8], pair[9]]) as usize;
            if slot >= (SIZE - HEADER) / 3 || leaf.0.last() >= Some(&(key, slot)) {
                return Err(INVALID);
            }
            leaf.push(slot, key);
        }
        Ok(leaf)
    }

    // Reject a missing or misdirected posting before installing either
    // image. Only an existing key on the same home may be omitted.
    fn validated(
        self,
        keys: &[Option<i64>],
        mut covered: impl FnMut(usize, i64) -> bool,
    ) -> Result<Vec<Option<i64>>, InvalidRedo> {
        let mut postings = vec![None; keys.len()];
        for (key, i) in self.0 {
            if keys.get(i) != Some(&Some(key)) {
                return Err(INVALID);
            }
            postings[i] = Some(key);
        }
        for (i, &key) in keys.iter().enumerate() {
            if let Some(key) = key
                && postings[i].is_none()
                && !covered(i, key)
            {
                return Err(INVALID);
            }
        }
        Ok(postings)
    }
}

pub(in crate::core) enum Source {
    Derived,
    Checkpoint,
    Redo(Leaf),
}

impl Secondary {
    pub(in crate::core) fn validated(
        &self,
        source: Source,
        keys: Vec<Option<i64>>,
        homes: Option<&[update::Home]>,
        id: usize,
    ) -> Result<Vec<Option<i64>>, InvalidRedo> {
        match source {
            Source::Derived => Ok(keys),
            Source::Redo(leaf) => leaf.validated(&keys, |i, key| {
                homes.is_some_and(|h| self.covers(h[i], key))
            }),
            Source::Checkpoint => {
                if homes.is_none() {
                    if let Some(p) = self.pages.get(&id) {
                        if keys.is_empty()
                            || p.keys.iter().any(|&(_, i)| i >= keys.len())
                            || p.overflow
                                .as_ref()
                                .is_some_and(|o| o.slots.len() > keys.len())
                        {
                            return Err(INVALID);
                        }
                    } else if !keys.is_empty()
                        && self.pages.len() < PAGE_LIMIT
                        && self.entries < ENTRY_LIMIT
                    {
                        return Err(INVALID);
                    }
                }
                for (i, key) in keys.into_iter().enumerate() {
                    let home = homes.map_or((id, i), |h| h[i]);
                    if key.is_some_and(|k| !self.covers(home, k)) {
                        return Err(INVALID);
                    }
                }
                // The checkpoint already installed the tree. Never fill
                // missing postings from the heap during validation.
                Ok(Vec::new())
            }
        }
    }

    pub(in crate::core) fn valid_homes(&self, heap: &Heap) -> bool {
        self.pages
            .keys()
            .all(|&id| id < heap.pages.len() && !heap.updates.batches.contains_key(&id))
    }

    fn covers(&self, (id, slot): update::Home, key: i64) -> bool {
        self.pages.get(&id).is_none_or(|p| {
            p.keys.contains(&(key, slot))
                || p.overflow.as_ref().is_some_and(|o| {
                    (o.low..=o.high).contains(&key) && o.slots.get(slot) == Some(&true)
                })
        })
    }

    pub(in crate::core) fn size(&self) -> usize {
        4 + 2
            + self.entries * WIDTH
            + self
                .pages
                .values()
                .map(|p| {
                    8 + 2
                        + p.keys.len().div_ceil(LIMIT)
                        + 2
                        + p.overflow.as_ref().map_or(0, |o| 16 + o.slots.len())
                })
                .sum::<usize>()
    }

    pub(in crate::core) fn write(&self, bytes: &mut Vec<u8>) {
        bytes.extend(b"VSI1");
        bytes.extend((self.pages.len() as u16).to_le_bytes());
        for (&id, p) in &self.pages {
            bytes.extend((id as u64).to_le_bytes());
            bytes.extend((p.keys.len() as u16).to_le_bytes());
            let mut keys = p.keys.iter().copied();
            for _ in 0..p.keys.len().div_ceil(LIMIT) {
                Leaf(keys.by_ref().take(LIMIT).collect()).write(bytes);
            }
            if let Some(o) = &p.overflow {
                bytes.extend((o.slots.len() as u16).to_le_bytes());
                bytes.extend(o.low.to_le_bytes());
                bytes.extend(o.high.to_le_bytes());
                bytes.extend(o.slots.iter().copied().map(u8::from));
            } else {
                bytes.extend(0u16.to_le_bytes());
            }
        }
    }

    pub(in crate::core) fn read(input: &mut &[u8]) -> Result<Self, InvalidRedo> {
        fn length(input: &mut &[u8]) -> Result<usize, InvalidRedo> {
            Ok(
                u16::from_le_bytes(input.split_off(..2).ok_or(INVALID)?.try_into().unwrap())
                    as usize,
            )
        }
        fn word(input: &mut &[u8]) -> Result<u64, InvalidRedo> {
            Ok(redo::word(input.split_off(..8).ok_or(INVALID)?))
        }
        let mut index = Self::default();
        let pages = length(input)?;
        if pages > PAGE_LIMIT {
            return Err(INVALID);
        }
        for _ in 0..pages {
            let id = usize::try_from(word(input)?).map_err(|_| INVALID)?;
            if index
                .pages
                .last_key_value()
                .is_some_and(|(&last, _)| id <= last)
            {
                return Err(INVALID);
            }
            let mut p = Partition::default();
            let mut n = length(input)?;
            index.entries += n;
            if n > PARTITION_LIMIT || index.entries > ENTRY_LIMIT {
                return Err(INVALID);
            }
            while n != 0 {
                let Leaf(keys) = Leaf::read(input)?;
                if keys.len() != n.min(LIMIT) || p.keys.last() >= keys.first() {
                    return Err(INVALID);
                }
                n -= keys.len();
                p.keys.extend(keys);
            }
            let n = length(input)?;
            if n > (SIZE - HEADER) / 3 {
                return Err(INVALID);
            }
            if n > 0 {
                let low = word(input)? as i64;
                let high = word(input)? as i64;
                let slots = input.split_off(..n).ok_or(INVALID)?;
                if low > high || slots.last() != Some(&1) || slots.iter().any(|&v| v > 1) {
                    return Err(INVALID);
                }
                p.overflow = Some(Overflow {
                    low,
                    high,
                    slots: slots.iter().map(|&v| v == 1).collect(),
                });
            }
            index.pages.insert(id, p);
        }
        Ok(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[hegel::test]
    fn secondary_leaf_boundaries_and_key_order(tc: TestCase) {
        let keys = tc.draw(gs::vecs(gs::integers::<i64>()).min_size(1).max_size(150));
        let mut index = Secondary::default();
        for (i, &key) in keys.iter().enumerate() {
            index.append(3, i, vec![Some(key)]);
        }
        let mut bytes = vec![];
        index.write(&mut bytes);
        assert_eq!(bytes.len(), index.size());
        let mut input = &bytes[4..];
        let restored = Secondary::read(&mut input).unwrap();
        assert!(input.is_empty());
        assert_eq!(restored.pages[&3].keys, index.pages[&3].keys);
        let cut = tc.draw(gs::integers::<usize>().max_value(bytes.len() - 5));
        assert!(Secondary::read(&mut &bytes[4..4 + cut]).is_err());
    }

    #[test]
    fn secondary_restore_bounds_one_leaf_and_preserves_strict_order() {
        let read = |items| {
            let mut bytes = vec![];
            Leaf(items).write(&mut bytes);
            Leaf::read(&mut bytes.as_slice())
        };
        let largest = (SIZE - HEADER) / 3 - 1;
        let mut keys = (0..LIMIT).map(|i| (i as i64, largest)).collect::<Vec<_>>();
        assert_eq!(read(keys.clone()).unwrap().0, keys);
        keys.push((i64::MAX, largest));
        assert!(read(keys).is_err());
        assert!(read(vec![(0, largest + 1)]).is_err());
        assert!(read(vec![(0, 0), (0, 0)]).is_err());
    }

    #[test]
    fn secondary_checkpoint_checks_home_slot_bounds() {
        let mut index = Secondary::default();
        index.append(3, 0, vec![None]);
        let validate =
            |index: &Secondary, n| index.validated(Source::Checkpoint, vec![None; n], None, 3);
        // A NULL key still has a home. A page with no homes cannot own a partition.
        assert!(validate(&index, 1).is_ok());
        assert!(validate(&index, 0).is_err());

        // Old postings can outlive the current key, but never their home slot.
        index.record((3, 1), Some(7));
        assert!(validate(&index, 2).is_ok());
        assert!(validate(&index, 1).is_err());
        index.pages.get_mut(&3).unwrap().overflow = Some(Overflow {
            low: 8,
            high: 9,
            slots: vec![false, false, true],
        });
        assert!(validate(&index, 3).is_ok());
        assert!(validate(&index, 2).is_err());
    }

    #[test]
    fn secondary_replay_reserves_one_partition_and_a_full_batch_of_masks() {
        let mut index = Secondary::default();
        for id in 0..update::MAX_ROWS {
            index.append(id, 0, vec![None]);
        }
        let mut before = vec![];
        index.write(&mut before);
        // Model the staging allowance by encoding a new partition and
        // one maximum-width overflow mask per home in the update batch.
        index.append(update::MAX_ROWS, 0, vec![None]);
        for id in 0..update::MAX_ROWS {
            index.pages.get_mut(&id).unwrap().overflow = Some(Overflow {
                low: i64::MIN,
                high: i64::MAX,
                slots: vec![true; (SIZE - HEADER) / 3],
            });
        }
        let mut after = vec![];
        index.write(&mut after);
        assert_eq!(after.len(), index.size());
        assert_eq!((after.len() - before.len()) as u64, Core::MAX_INDEX_GROWTH);
    }

    #[test]
    fn secondary_checkpoint_rejects_split_short_leaf() {
        let mut bytes = vec![];
        bytes.extend(1u16.to_le_bytes());
        bytes.extend(0u64.to_le_bytes());
        bytes.extend(2u16.to_le_bytes());
        // Both postings belong in a single leaf, even though each
        // individual leaf is valid and the keys are in order.
        Leaf(vec![(1, 0)]).write(&mut bytes);
        Leaf(vec![(2, 1)]).write(&mut bytes);
        bytes.extend(0u16.to_le_bytes());
        assert!(Secondary::read(&mut bytes.as_slice()).is_err());
    }

    #[test]
    fn secondary_checkpoint_requires_partitions_until_capacity() {
        let mut index = Secondary::default();
        let omitted = |index: &Secondary| {
            index.validated(Source::Checkpoint, vec![Some(7)], None, PAGE_LIMIT)
        };
        assert!(index.validated(Source::Checkpoint, vec![], None, 0).is_ok());
        assert!(omitted(&index).is_err());
        for id in 0..PAGE_LIMIT {
            index.append(id, 0, vec![None]);
        }
        assert!(omitted(&index).is_ok());
        index.pages.remove(&(PAGE_LIMIT - 1));
        assert!(omitted(&index).is_err());
        for key in 0..ENTRY_LIMIT {
            index.record((key / PARTITION_LIMIT, 0), Some(key as i64));
        }
        assert!(omitted(&index).is_ok());
    }

    #[test]
    fn secondary_checkpoint_rejects_home_past_heap_end() {
        let mut index = Secondary::default();
        let heap = Heap::default();
        assert!(index.valid_homes(&heap));
        index.append(0, 0, vec![None]);
        assert!(!index.valid_homes(&heap));
    }

    #[test]
    fn secondary_checkpoint_enforces_partition_and_total_limits() {
        fn restore(index: &Secondary) -> Result<Secondary, InvalidRedo> {
            let mut bytes = vec![];
            index.write(&mut bytes);
            Secondary::read(&mut &bytes[4..])
        }
        let mut index = Secondary::default();
        for page in 0..PAGE_LIMIT {
            index.append(page, 0, vec![None]);
        }
        assert_eq!(restore(&index).unwrap().pages.len(), PAGE_LIMIT);
        index.pages.insert(PAGE_LIMIT, Partition::default());
        assert!(restore(&index).is_err());
        index.pages.remove(&PAGE_LIMIT);
        for key in 0..PARTITION_LIMIT {
            index.record((0, 0), Some(key as i64));
        }
        index.pages.get_mut(&0).unwrap().keys.insert((-1, 0));
        assert!(restore(&index).is_err());
        index.pages.get_mut(&0).unwrap().keys.remove(&(-1, 0));
        for n in PARTITION_LIMIT..ENTRY_LIMIT {
            index.record((n / PARTITION_LIMIT, 0), Some(n as i64));
        }
        let overflow = ENTRY_LIMIT / PARTITION_LIMIT;
        index.record((overflow, (SIZE - HEADER) / 3 - 1), Some(42));
        let copy = restore(&index).unwrap();
        assert_eq!(copy.entries, ENTRY_LIMIT);
        assert!(copy.covers((overflow, (SIZE - HEADER) / 3 - 1), 42));
        assert!(!copy.covers((overflow, 0), 42));
        assert!(!copy.covers((overflow, (SIZE - HEADER) / 3 - 1), 43));
        index.pages.get_mut(&overflow).unwrap().keys.insert((1, 0));
        assert!(restore(&index).is_err());
    }

    #[test]
    fn secondary_checkpoint_rejects_malformed_overflow() {
        let read = |low: i64, high: i64, slots: &[u8]| {
            let mut bytes = vec![];
            bytes.extend(1u16.to_le_bytes()); // one home
            bytes.extend(0u64.to_le_bytes()); // page zero
            bytes.extend(0u16.to_le_bytes()); // no postings
            bytes.extend((slots.len() as u16).to_le_bytes());
            bytes.extend(low.to_le_bytes());
            bytes.extend(high.to_le_bytes());
            bytes.extend(slots);
            Secondary::read(&mut bytes.as_slice())
        };
        assert!(read(-1, 1, &[0, 1]).is_ok());
        assert!(read(1, -1, &[0, 1]).is_err());
        assert!(read(-1, 1, &[1, 0]).is_err());
        assert!(read(-1, 1, &[2, 1]).is_err());
        assert!(read(-1, 1, &[1; (SIZE - HEADER) / 3 + 1]).is_err());
    }
}
