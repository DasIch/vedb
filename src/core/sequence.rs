//! Sequence definitions belong to immutable catalog roots. Only reservation
//! endpoints survive recovery. Session caches are scoped to one live heap.
use super::*;
use sql::{Field, Sequence};

pub(super) fn descriptor(
    fields: &[Field],
    sequence: Option<Sequence>,
) -> Result<String, Diagnostic> {
    let base = tuple::descriptor(fields)?;
    let Some(seq) = sequence else { return Ok(base) };
    let column = seq.identity.map_or(0, |(i, always)| {
        if always {
            -(i as i64 + 1)
        } else {
            i as i64 + 1
        }
    });
    let text = format!("!@{column}/{}/{}/{};{base}", seq.start, seq.step, seq.cache);
    if text.len() > 63 {
        return Err(error("54000", "sequence descriptor exceeds 63 bytes"));
    }
    Ok(text)
}

pub(super) fn decode(text: &str) -> Result<(Vec<Field>, Sequence), InvalidRedo> {
    let invalid = "invalid sequence descriptor";
    let (meta, base) = text
        .strip_prefix("!@")
        .and_then(|s| s.split_once(';'))
        .ok_or(invalid)?;
    let mut parts = meta.split('/');
    let mut number = || {
        parts
            .next()
            .and_then(|v| v.parse::<i64>().ok())
            .ok_or(invalid)
    };
    let col = number()?;
    let identity = if col == 0 {
        None
    } else {
        Some((
            usize::try_from(col.unsigned_abs() - 1).map_err(|_| invalid)?,
            col < 0,
        ))
    };
    let seq = Sequence {
        start: number()?,
        step: number()?,
        cache: number()?,
        identity,
    };
    if parts.next().is_some() || base.starts_with("!@") || base.starts_with("!A") {
        return Err(invalid);
    }
    let fields = tuple::nested_fields(base)?;
    let ty = fields.get(identity.map_or(0, |v| v.0)).ok_or(invalid)?.ty;
    seq.limit(ty).map_err(|_| invalid)?;
    Ok((fields, seq))
}

pub(super) struct Allocator {
    pub definition: Sequence,
    pub last: Option<i64>,
    limit: i64,
}

impl Allocator {
    pub fn new(text: &str) -> Result<Self, InvalidRedo> {
        let (fields, definition) = decode(text)?;
        let ty = fields[definition.identity.map_or(0, |v| v.0)].ty;
        let limit = definition.limit(ty).map_err(|_| "invalid sequence")?;
        Ok(Self {
            definition,
            last: None,
            limit,
        })
    }
    // Compute in i128 to handle i64::MIN increments and large CACHE
    // without iterating or allocating memory proportional to CACHE.
    fn remaining(&self, first: i64) -> Option<i128> {
        let step = i128::from(self.definition.step);
        let distance = i128::from(self.limit) - i128::from(first);
        if distance != 0 && distance.signum() != step.signum() {
            return None;
        }
        Some(distance / step)
    }

    pub fn reservation(&self) -> Option<(i64, i64)> {
        let seq = self.definition;
        let first = match self.last {
            Some(v) => v.checked_add(seq.step)?,
            None => seq.start,
        };
        let count = self.remaining(first)?.min(i128::from(seq.cache) - 1);
        Some((
            first,
            (i128::from(first) + count * i128::from(seq.step)) as i64,
        ))
    }

    pub fn restore(&mut self, last: i64) -> Result<(), InvalidRedo> {
        let seq = self.definition;
        let delta = i128::from(last) - i128::from(seq.start);
        let step = i128::from(seq.step);
        if self.last.is_some()
            || self.remaining(last).is_none()
            || delta % step != 0
            || delta / step < 0
            || ((delta / step + 1) % i128::from(seq.cache) != 0 && self.remaining(last) != Some(0))
        {
            return Err("invalid sequence high water mark");
        }
        self.last = Some(last);
        Ok(())
    }
}

fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}

#[derive(Clone, Copy, Default)]
struct Cache {
    current: Option<i64>,
    range: Option<(i64, i64)>,
}

#[derive(Clone, Default)]
pub(super) struct Values {
    heap: std::sync::Weak<Mutex<Heap>>,
    entries: Arc<BTreeMap<Relation, Cache>>,
    epoch: Option<(u64, u64)>,
}

impl Session {
    // Embedded clients can submit a session without admission metadata.
    // They too must abandon ranges across a term change or transfer.
    pub(crate) fn fence_sequences(&mut self, epoch: (u64, u64)) {
        if self.values.epoch != Some(epoch) {
            self.values = Values {
                epoch: Some(epoch),
                ..Values::default()
            };
        }
    }
}

impl Values {
    pub fn for_heap(&self, core: &Core) -> Self {
        let heap = Arc::downgrade(&core.heap);
        if self.heap.ptr_eq(&heap) {
            self.clone()
        } else {
            Self {
                heap,
                epoch: self.epoch,
                ..Self::default()
            }
        }
    }

    pub fn current(&self, id: Relation) -> Result<i64, Diagnostic> {
        self.entries
            .get(&id)
            .and_then(|v| v.current)
            .ok_or_else(|| error("55000", "currval is not yet defined in this session"))
    }

    // None requests an independent proposal. This decision's private cache
    // becomes usable only when the driver has applied that proposal.
    pub fn next(&mut self, id: Relation, seq: &Allocator) -> Result<Option<i64>, Diagnostic> {
        // Bound both per-session storage and copy-on-write decision cost.
        if self.entries.len() >= 256 && !self.entries.contains_key(&id) {
            return Err(error("54000", "too many sequences in this session"));
        }
        // An exhausted sequence must not claim a new session slot.
        let mut entry = self.entries.get(&id).copied().unwrap_or_default();
        let issued = if let Some((first, last)) = entry.range {
            entry.current = Some(first);
            entry.range = if first == last {
                None
            } else {
                Some((first + seq.definition.step, last))
            };
            Some(first)
        } else {
            entry.range = Some(
                seq.reservation()
                    .ok_or_else(|| error("2200H", "sequence limit reached"))?,
            );
            None
        };
        Arc::make_mut(&mut self.entries).insert(id, entry);
        Ok(issued)
    }
}

impl Heap {
    pub(super) fn sequence(&self, session: &Session, name: &str) -> Result<Relation, Diagnostic> {
        // An identity sequence in an earlier schema shadows even a
        // standalone sequence with the same spelling later on the path.
        for schema in session.path(self) {
            let lookup = |key: &str| {
                self.lookup(
                    session.database,
                    &catalog::relation_key(schema, key),
                    session.transaction.state.writer(),
                )
            };
            if let Some(binding) = lookup(name) {
                if self
                    .sequences
                    .get(&binding.relation)
                    .is_none_or(|s| s.definition.identity.is_some())
                {
                    return Err(error("42809", "not a sequence"));
                }
                binding.check_owner(session)?;
                return Ok(binding.relation);
            }
            // Identity names use the supported table_column_seq spelling.
            if let Some(prefix) = name.strip_suffix("_seq") {
                for (at, _) in prefix.match_indices('_') {
                    if let Some(binding) = lookup(&prefix[..at])
                        && let Some(seq) = self.sequences.get(&binding.relation)
                        && let Some((col, _)) = seq.definition.identity
                        && tuple::fields(&binding.descriptor).map_err(storage_error)?[col].name
                            == prefix[at + 1..]
                    {
                        binding.check_owner(session)?;
                        return Ok(binding.relation);
                    }
                }
            }
        }
        Err(error("42P01", "unknown sequence"))
    }
}

#[test]
fn sequence_reserves_the_exact_smallint_limit_once() {
    for (start, step, limit) in [(32765, 1, 32767), (-32766, -1, -32768)] {
        let mut allocator = Allocator::new(&format!("!@0/{start}/{step}/2;!sv")).unwrap();
        assert_eq!(allocator.reservation(), Some((start, start + step)));
        allocator.last = Some(start + step);
        assert_eq!(allocator.reservation(), Some((limit, limit)));
        allocator.last = Some(limit);
        assert_eq!(allocator.reservation(), None);
    }
}
