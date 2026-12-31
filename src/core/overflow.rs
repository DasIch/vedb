//! Immutable payloads. A command owns the bytes for every new reference in
//! its image. The identity (Raft index, ordinal) survives page recycling.
//! Checkpoints store each payload once and rebuild its owners from tuples.
use super::*;
use sql::{Scalar, Type};
use std::cell::Cell;
use update::Home;

pub(super) const INLINE: usize = 3072;
const CHUNK: usize = 1024;
pub(super) const MAX_RECORD: usize = 12 * CHUNK;
const CAPACITY: usize = 8 * 1024 * CHUNK;
const INVALID: &str = "invalid overflow payload";
const TAG: u8 = 6;
pub(super) const GROWTH: u64 = (12 + MAX_RECORD + 3 * 11) as u64;

pub(super) fn limit() -> Diagnostic {
    Diagnostic {
        code: "54000",
        message: "overflow storage limit exceeded",
        position: 0,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Reference {
    generation: u64,
    ordinal: u8,
    pub len: u16,
}
impl Reference {
    pub(super) fn write(self, out: &mut Vec<u8>) {
        out.extend(u16::MAX.to_le_bytes());
        self.encode(out);
    }
    fn encode(self, out: &mut Vec<u8>) {
        out.extend(self.generation.to_le_bytes());
        out.push(self.ordinal);
        out.extend(self.len.to_le_bytes());
    }
    pub(super) fn read(input: &mut &[u8]) -> Result<Self, InvalidRedo> {
        let (bytes, rest) = input.split_at_checked(11).ok_or(INVALID)?;
        *input = rest;
        let r = Self {
            generation: redo::word(bytes),
            ordinal: bytes[8],
            len: u16::from_le_bytes([bytes[9], bytes[10]]),
        };
        if r.generation == 0
            || !(INLINE + 1..=MAX_RECORD).contains(&(r.len as usize))
            || r.ordinal >= 3
        {
            return Err(INVALID);
        }
        Ok(r)
    }
}

fn scalar(ty: Type, bytes: Vec<u8>) -> Result<Scalar, InvalidRedo> {
    match ty {
        Type::Bytea => Ok(Scalar::Bytea(bytes)),
        Type::Text => String::from_utf8(bytes)
            .map(Scalar::Text)
            .map_err(|_| INVALID),
        _ => Err(INVALID),
    }
}

pub(super) struct Staged {
    generation: u64,
    data: Vec<Vec<u8>>,
    size: usize,
}

impl Staged {
    pub(super) fn new(generation: u64) -> Self {
        Self {
            generation,
            data: vec![],
            size: 0,
        }
    }
    pub(super) fn mark(&self) -> (usize, usize) {
        (self.data.len(), self.size)
    }
    pub(super) fn rollback(&mut self, mark: (usize, usize)) {
        self.data.truncate(mark.0);
        self.size = mark.1;
    }
    pub(super) fn push(&mut self, data: Vec<u8>) -> Result<Reference, Diagnostic> {
        if self.size + data.len() > MAX_RECORD {
            return Err(limit());
        }
        let r = Reference {
            generation: self.generation,
            ordinal: self.data.len() as u8,
            len: data.len() as u16,
        };
        self.size += data.len();
        self.data.push(data);
        Ok(r)
    }
    pub(super) fn resolve(
        &self,
        store: &Store,
        ty: Type,
        r: Reference,
    ) -> Result<Scalar, InvalidRedo> {
        if r.generation == self.generation {
            scalar(
                ty,
                self.data.get(r.ordinal as usize).ok_or(INVALID)?.clone(),
            )
        } else {
            store.resolve(ty, r)
        }
    }
}

#[derive(Default)]
pub(super) struct Envelope<'a> {
    horizon: u64,
    payloads: Vec<&'a [u8]>,
}

pub(super) fn split(input: &[u8]) -> Result<(Option<Envelope<'_>>, &[u8]), InvalidRedo> {
    let Some(rest) = input.strip_prefix(&[TAG]) else {
        return Ok((None, input));
    };
    let (header, mut input) = rest.split_at_checked(9).ok_or(INVALID)?;
    let mut envelope = Envelope {
        horizon: redo::word(header),
        payloads: vec![],
    };
    let mut left = MAX_RECORD;
    for _ in 0..header[8] {
        let (len, rest) = input.split_at_checked(2).ok_or(INVALID)?;
        let n = u16::from_le_bytes(len.try_into().unwrap()) as usize;
        if n <= INLINE || n > left {
            return Err(INVALID);
        }
        left -= n;
        let (data, rest) = rest.split_at_checked(n).ok_or(INVALID)?;
        input = rest;
        envelope.payloads.push(data);
    }
    Ok((Some(envelope), input))
}

type Owner = (Home, usize, Type);
struct Payload {
    chunks: Vec<Box<[u8]>>,
    owner: Option<Owner>,
}
#[derive(Default)]
pub(super) struct Store {
    blobs: BTreeMap<Reference, Payload>,
    // Physical slots, unlike logical homes, disappear on page reuse.
    slots: BTreeMap<Home, Vec<Reference>>,
    pub bytes: usize,
    pub reads: Cell<u64>,
    pub written: u64,
}
impl Store {
    pub(super) fn admit(&self, staged: &Staged) -> Result<(), Diagnostic> {
        if self.bytes + staged.size > CAPACITY {
            return Err(limit());
        }
        Ok(())
    }
    pub(super) fn retire(&mut self, id: usize) {
        for slot in 0..update::MAX_ROWS {
            self.slots.remove(&(id, slot));
        }
    }
    pub(super) fn row(
        &self,
        page: &Page,
        slot: usize,
        fields: &[sql::Field],
    ) -> Result<sql::Row, InvalidRedo> {
        tuple::decode(page, slot, fields, |_, ty, r| self.resolve(ty, r))
    }
    pub(super) fn resolve(&self, ty: Type, r: Reference) -> Result<Scalar, InvalidRedo> {
        let blob = self.blobs.get(&r).ok_or(INVALID)?;
        self.reads.set(self.reads.get() + 1);
        let mut bytes = Vec::with_capacity(r.len as usize);
        for chunk in &blob.chunks {
            bytes.extend_from_slice(chunk);
        }
        scalar(ty, bytes)
    }
    fn insert(&mut self, r: Reference, data: &[u8], owner: Option<Owner>) {
        let chunks = data.chunks(CHUNK).map(Box::from).collect();
        self.blobs.insert(r, Payload { chunks, owner });
        self.bytes += data.len();
        self.written += data.len() as u64;
    }
    pub(super) fn size(&self) -> usize {
        12 + self.bytes + 11 * self.blobs.len()
    }
    pub(super) fn write(&self, out: &mut Vec<u8>) {
        out.extend(b"VEO1");
        out.extend((self.blobs.len() as u64).to_le_bytes());
        for (r, blob) in &self.blobs {
            r.encode(out);
            for chunk in &blob.chunks {
                out.extend_from_slice(chunk);
            }
        }
    }
    pub(super) fn read(input: &mut &[u8], position: u64) -> Result<Self, InvalidRedo> {
        let (header, rest) = input.split_at_checked(8).ok_or(INVALID)?;
        *input = rest;
        let mut store = Self::default();
        for _ in 0..redo::word(header) {
            let r = Reference::read(input)?;
            let (data, rest) = input.split_at_checked(r.len as usize).ok_or(INVALID)?;
            if r.generation > position
                || store.bytes + data.len() > CAPACITY
                || store.blobs.last_key_value().is_some_and(|(prev, _)| {
                    (prev.generation, prev.ordinal) >= (r.generation, r.ordinal)
                })
            {
                return Err(INVALID);
            }
            *input = rest;
            store.insert(r, data, None);
        }
        store.written = 0;
        Ok(store)
    }
}

pub(super) struct Change<'a> {
    new: Vec<(Reference, Owner, &'a [u8])>,
    refs: Vec<(Home, Reference)>,
    horizon: u64,
}

impl Heap {
    pub(super) fn with_overflow(&self, redo: Vec<u8>, staged: Staged, applied: u64) -> Vec<u8> {
        if staged.data.is_empty() && self.overflow.blobs.is_empty() {
            return redo;
        }
        let mut out = vec![TAG];
        out.extend(self.oldest().unwrap_or(applied).to_le_bytes());
        out.push(staged.data.len() as u8);
        for data in staged.data {
            out.extend((data.len() as u16).to_le_bytes());
            out.extend(data);
        }
        out.extend(redo);
        out
    }

    pub(super) fn check_overflow<'a>(
        &mut self,
        lsn: u64,
        cmd: &Command<'_>,
        envelope: Option<Envelope<'a>>,
    ) -> Result<Change<'a>, InvalidRedo> {
        let wrapped = envelope.is_some();
        let Envelope { horizon, payloads } = envelope.unwrap_or_default();
        let mut change = Change {
            new: vec![],
            refs: vec![],
            horizon,
        };
        let (id, page, homes, first) = match cmd {
            Command::Update(_, dest, page, _, homes) => (dest.id, *page, Some(homes), 0),
            Command::Image(db, id, page, _) => {
                let page: &Page = (*page).try_into().unwrap();
                let id = *id as usize;
                let first = if tuple::typed(page) && id < self.pages.len() {
                    count(&*self.pages.pin(*db, id, false)?)
                } else {
                    0
                };
                (id, page, None, first)
            }
            _ if wrapped => return Err(INVALID),
            _ => return Ok(change),
        };
        if horizon >= lsn
            || self.overflow.bytes + payloads.iter().map(|d| d.len()).sum::<usize>() > CAPACITY
            || count(page) > (SIZE - HEADER) / 3
        {
            return Err(INVALID);
        }
        if tuple::typed(page) && count(page) > 0 {
            let fields = tuple::fields(name(page, 74)?)?;
            for i in first..count(page) {
                let mut bytes = 0;
                let home = match homes {
                    Some(h) => *h.get(i).ok_or(INVALID)?,
                    None => (id, i),
                };
                tuple::decode(page, i, &fields, |col, ty, r| {
                    bytes += r.len as usize;
                    if bytes > MAX_RECORD {
                        return Err(INVALID);
                    }
                    let owner = (home, col, ty);
                    if r.generation == lsn {
                        let data = *payloads.get(change.new.len()).ok_or(INVALID)?;
                        if r.ordinal as usize != change.new.len()
                            || r.len as usize != data.len()
                            || ty == Type::Text && std::str::from_utf8(data).is_err()
                        {
                            return Err(INVALID);
                        }
                        change.new.push((r, owner, data));
                    } else if !wrapped
                        || self.overflow.blobs.get(&r).and_then(|b| b.owner) != Some(owner)
                    {
                        return Err(INVALID);
                    }
                    change.refs.push(((id, i), r));
                    Ok(Scalar::Null)
                })?;
            }
        }
        if payloads.len() != change.new.len() {
            return Err(INVALID);
        }
        Ok(change)
    }

    // Open writers can roll back to their predecessor. Only a committed
    // successor below the advertised horizon makes that predecessor dead.
    fn obsolete(&self, slot: Home, home: Home, horizon: u64, applied: u64) -> bool {
        let (generation, segment) = if let Some(batch) = self.updates.batches.get(&slot.0) {
            (self.pages.lsn(slot.0), batch.writer)
        } else {
            (
                0,
                self.writers
                    .get(&(self.pages.database(slot.0), slot.0, slot.1))
                    .copied(),
            )
        };
        if let Some(w) = segment {
            match self.markers.owner(w).map(|w| &self.outcomes[&w]) {
                Some(Outcome::Open) => return false,
                Some(Outcome::Committed(_)) => {}
                _ => return horizon >= applied,
            }
        }
        if generation >= horizon {
            return false;
        }
        self.updates.targets.get(&home).is_some_and(|chain| {
            chain
                .range((generation + 1)..=horizon)
                .any(|(_, &(id, _))| match self.updates.batches[&id].writer {
                    None => true,
                    Some(w) => self.markers.owner(w).is_some_and(
                        |w| matches!(self.outcomes[&w],Outcome::Committed(end) if end<=horizon),
                    ),
                })
        })
    }

    pub(super) fn install_overflow(&mut self, change: Change<'_>, lsn: u64) {
        for (r, owner, data) in change.new {
            self.overflow.insert(r, data, Some(owner));
        }
        for (slot, r) in change.refs {
            self.overflow.slots.entry(slot).or_default().push(r);
        }
        if change.horizon == 0 {
            return;
        }
        let mut live = BTreeSet::new();
        let mut dead = vec![];
        for (&slot, refs) in &self.overflow.slots {
            let home = self.overflow.blobs[&refs[0]].owner.unwrap().0;
            if self.obsolete(slot, home, change.horizon, lsn - 1) {
                dead.push(slot);
            } else {
                live.extend(refs.iter().copied());
            }
        }
        if !dead.is_empty() {
            self.fence(change.horizon);
        }
        for slot in dead {
            self.overflow.slots.remove(&slot);
        }
        self.overflow.blobs.retain(|r, _| {
            if live.contains(r) {
                return true;
            }
            self.overflow.bytes -= r.len as usize;
            false
        });
    }

    pub(super) fn restore_overflow(
        &mut self,
        position: u64,
        active: bool,
    ) -> Result<(), InvalidRedo> {
        for id in 0..self.pages.len() {
            let db = self.pages.database(id);
            let page = self.pages.pin(db, id, true)?;
            if !tuple::typed(&*page) {
                continue;
            }
            let fields = tuple::fields(name(&page, 74)?)?;
            for i in 0..count(&page) {
                let home = self
                    .updates
                    .batches
                    .get(&id)
                    .map_or((id, i), |b| b.homes[i]);
                let mut bytes = 0;
                tuple::decode(&page, i, &fields, |col, ty, r| {
                    bytes += r.len as usize;
                    if !active || bytes > MAX_RECORD {
                        return Err(INVALID);
                    }
                    let owner = (home, col, ty);
                    if r.generation > redo::word(&*page) {
                        return Err(INVALID);
                    }
                    if !self.overflow.blobs.contains_key(&r) {
                        if !self.obsolete((id, i), home, position, position) {
                            return Err(INVALID);
                        }
                        return Ok(Scalar::Null);
                    }
                    let blob = self.overflow.blobs.get_mut(&r).unwrap();
                    if blob.owner.replace(owner).is_some_and(|prev| prev != owner) {
                        return Err(INVALID);
                    }
                    self.overflow.slots.entry((id, i)).or_default().push(r);
                    Ok(Scalar::Null)
                })?;
            }
        }
        for (&r, blob) in &self.overflow.blobs {
            if blob.owner.ok_or(INVALID)?.2 == Type::Text {
                self.overflow.resolve(Type::Text, r)?;
            }
        }
        self.overflow.reads.set(0);
        Ok(())
    }
}

#[test]
fn reference_requires_a_generation_ordinal_and_wide_length() {
    for generation in [0u64, 1] {
        for ordinal in [0u8, 2, 3] {
            for len in [0u16, 3072, 3073, 12288, 12289] {
                let mut encoded = vec![];
                Reference {
                    generation,
                    ordinal,
                    len,
                }
                .encode(&mut encoded);
                let mut input = encoded.as_slice();
                assert_eq!(
                    Reference::read(&mut input).is_ok(),
                    generation == 1 && ordinal < 3 && (3073..=12288).contains(&len)
                );
                assert!(input.is_empty());
            }
        }
    }
}
