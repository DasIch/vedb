use super::{Change, DatabaseId, InvalidRedo, SIZE};

const VERSION: u8 = 1;
const PAGE_VERSION: u8 = 1;
const AUTO: u8 = 1;
const PROVISIONAL: u8 = 2;
const MARK: u8 = 6;
const COMMIT: u8 = 3;
const ABORT: u8 = 4;
const DATABASE: u8 = 34;

const RESERVE: u8 = 48;
const UPDATE: u8 = 40;
const PENDING_UPDATE: u8 = 41;
// DELETE reuses UPDATE's home list and immutable page allocation. An
// empty typed page represents one tombstone for each listed home.
const DELETE: u8 = 42;
const PENDING_DELETE: u8 = 43;
const REPLACE: u8 = 44;
const REMOVE: u8 = 45;
const REINSERT: u8 = 46;
const RECYCLE_INSERT: u8 = 47;
const PENDING_REPLACE: u8 = 49;
const PENDING_REMOVE: u8 = 50;

pub(crate) struct Destination {
    pub id: usize,
    pub reuse: bool,
    pub reinsert: bool,
}
impl Destination {
    pub(super) fn append(id: usize) -> Self {
        Self {
            id,
            reuse: false,
            reinsert: false,
        }
    }
}

const CATALOG: u8 = 32;
const PENDING_CATALOG: u8 = 33;

pub(crate) enum Command<'a> {
    Noop,
    Database(super::namespace::Change),

    Reserve(super::Relation, i64, i64),
    Catalog(Change, Option<u64>),
    Mark(u64, u64),
    Outcome(u64, bool),
    Update(
        DatabaseId,
        Destination,
        &'a super::Page,
        Option<u64>,
        Vec<super::update::Home>,
    ),
    Image(DatabaseId, u64, &'a [u8], Option<u64>),
}

pub(super) fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

impl Command<'_> {
    pub(crate) fn recycles(&self) -> bool {
        matches!(self, Self::Update(_,d,..) if d.reuse || d.reinsert)
    }
    pub(crate) fn unlogged(&self) -> bool {
        matches!(self, Self::Catalog(c,_) if c.descriptor.starts_with("!L"))
    }
    pub(crate) fn partition(&self) -> bool {
        matches!(self, Self::Catalog(c,_) if super::partition::descriptor(&c.descriptor))
    }
    pub(crate) fn alter(&self) -> bool {
        matches!(self, Self::Catalog(c,_) if c.descriptor.starts_with("!A"))
    }
    pub(crate) fn collation(&self) -> bool {
        matches!(self, Self::Catalog(c,_) if c.descriptor.starts_with("!C"))
    }
    pub(crate) fn unique(&self) -> bool {
        matches!(self, Self::Catalog(c,_) if super::unique::constraint(&c.descriptor).is_some())
    }
    pub(crate) fn delete(&self) -> bool {
        matches!(self, Self::Update(_,_,page,..) if super::count(page) == 0)
    }
    pub(crate) fn schema(&self) -> bool {
        matches!(self, Self::Catalog(c,_) if c.qualified())
    }
    pub(crate) fn sequence(&self) -> bool {
        matches!(self, Self::Reserve(..))
            || matches!(self,Self::Catalog(c,_) if c.descriptor.starts_with("!@"))
    }
    pub(crate) fn numeric(&self) -> bool {
        self.has_field(&['n'])
    }
    pub(crate) fn temporal(&self) -> bool {
        self.has_field(&['d', 'u'])
    }
    fn has_field(&self, codes: &[char]) -> bool {
        let descriptor = match self {
            Self::Update(_, _, page, ..) => super::name(page, 74).unwrap_or_default(),
            Self::Image(_, _, page, _) => {
                super::name((*page).try_into().expect("decoded page"), 74).unwrap_or_default()
            }
            Self::Catalog(change, _) => &change.descriptor,
            _ => return false,
        };
        // Identity metadata precedes the ordinary field descriptor.
        let descriptor = descriptor
            .split_once(';')
            .map_or(descriptor, |(_, fields)| fields);
        let descriptor = descriptor
            .strip_prefix("!R")
            .or_else(|| descriptor.strip_prefix("!L"))
            .unwrap_or(descriptor);
        let descriptor = super::unique::split(descriptor).map_or(descriptor, |(_, base)| base);
        descriptor
            .strip_prefix('!')
            .is_some_and(|fields| fields.split(',').any(|field| field.starts_with(codes)))
    }

    pub(crate) fn typed(&self) -> bool {
        match self {
            Self::Update(..) => true,
            Self::Image(_, _, page, _) => super::tuple::typed(page),
            Self::Catalog(change, _) => change.descriptor.starts_with('!'),
            _ => false,
        }
    }

    pub(crate) fn is_commit(&self) -> bool {
        matches!(
            self,
            Self::Database(_)
                | Self::Reserve(..)
                | Self::Update(_, _, _, None, _)
                | Self::Catalog(_, None)
                | Self::Outcome(_, true)
                | Self::Image(_, _, _, None)
        )
    }

    pub(super) fn encode(self) -> Vec<u8> {
        match self {
            Self::Mark(writer, cut) => {
                let mut data = vec![VERSION, MARK];
                data.extend(writer.to_le_bytes());
                data.extend(cut.to_le_bytes());
                data
            }
            Self::Noop => vec![],
            Self::Database(change) => {
                let mut data = vec![VERSION, DATABASE];
                change.encode(&mut data);
                data
            }
            Self::Reserve(super::Relation(db, root), first, last) => {
                let mut data = vec![VERSION, RESERVE];
                data.extend(db.0.to_le_bytes());
                data.extend((root as u64).to_le_bytes());
                data.extend(first.to_le_bytes());
                data.extend(last.to_le_bytes());
                data
            }
            Self::Catalog(change, writer) => {
                let mut data = vec![
                    VERSION,
                    if writer.is_some() {
                        PENDING_CATALOG
                    } else {
                        CATALOG
                    },
                ];
                if let Some(writer) = writer {
                    data.extend(writer.to_le_bytes());
                }
                change.encode(&mut data);
                data
            }
            Self::Outcome(writer, commit) => {
                let mut data = vec![VERSION, if commit { COMMIT } else { ABORT }];
                data.extend(writer.to_le_bytes());
                data
            }
            Self::Update(db, id, page, writer, homes) => {
                let mut data = vec![
                    VERSION,
                    if id.reinsert {
                        if id.reuse { RECYCLE_INSERT } else { REINSERT }
                    } else if id.reuse {
                        match (super::count(page) == 0, writer.is_some()) {
                            (true, true) => PENDING_REMOVE,
                            (true, false) => REMOVE,
                            (false, true) => PENDING_REPLACE,
                            (false, false) => REPLACE,
                        }
                    } else {
                        match (super::count(page) == 0, writer.is_some()) {
                            (true, true) => PENDING_DELETE,
                            (true, false) => DELETE,
                            (false, true) => PENDING_UPDATE,
                            (false, false) => UPDATE,
                        }
                    },
                    homes.len() as u8,
                ];
                data.extend(db.0.to_le_bytes());
                data.extend((id.id as u64).to_le_bytes());
                data.extend(writer.unwrap_or_default().to_le_bytes());
                data.extend(page);
                for (id, slot) in homes {
                    data.extend((id as u64).to_le_bytes());
                    data.extend((slot as u16).to_le_bytes());
                }
                data
            }
            Self::Image(db, id, page, writer) => {
                let mut data = vec![VERSION, if writer.is_some() { PROVISIONAL } else { AUTO }];
                data.extend(db.0.to_le_bytes());
                data.extend(id.to_le_bytes());
                data.push(PAGE_VERSION + u8::from(super::tuple::typed(page)));
                data.extend(page);
                if let Some(writer) = writer {
                    data.extend(writer.to_le_bytes());
                }
                data
            }
        }
    }
}

pub(crate) const ACTIVATE_LOGICAL: &[u8] = &[VERSION, 30, 4];
const INDEXED: u8 = 5;
pub(crate) const ACTIVATE_INDEX: &[u8] = &[VERSION, 30, 3];

pub(super) fn indexed(data: Vec<u8>, leaf: super::secondary::Leaf) -> Vec<u8> {
    let mut bytes = vec![INDEXED];
    leaf.write(&mut bytes);
    bytes.extend(data);
    bytes
}

pub(super) fn unwrap_index(
    mut data: &[u8],
) -> Result<(Option<super::secondary::Leaf>, &[u8]), InvalidRedo> {
    if let Some(rest) = data.strip_prefix(&[INDEXED]) {
        data = rest;
        let leaf = super::secondary::Leaf::read(&mut data)?;
        if !matches!(
            data,
            [
                VERSION,
                AUTO | PROVISIONAL
                    | UPDATE
                    | PENDING_UPDATE
                    | REPLACE
                    | REINSERT
                    | RECYCLE_INSERT
                    | PENDING_REPLACE,
                ..
            ]
        ) {
            return Err("invalid secondary index command");
        }
        Ok((Some(leaf), data))
    } else {
        Ok((None, data))
    }
}

const TIMED: u8 = 2;
const FENCE: u8 = 3;
pub(super) const CHECKED: u8 = 4;
pub(crate) const ACTIVATE: &[u8] = &[VERSION, 30, 2];

pub(crate) fn fence(time: u64) -> Vec<u8> {
    [&[FENCE][..], &time.to_le_bytes()].concat()
}

pub(crate) fn is_fence(data: &[u8]) -> bool {
    matches!(data, [FENCE, ..])
}

pub(crate) fn stamp(data: Vec<u8>, floor: u64, now: u64, activated: bool) -> Vec<u8> {
    if !decode(&data).is_ok_and(|command| command.is_commit()) {
        return data;
    }
    let time = now.max(floor).max(1);
    if activated {
        let sum = crc32fast::hash(&data);
        [
            &[CHECKED][..],
            &time.to_le_bytes(),
            &sum.to_le_bytes(),
            &data,
        ]
        .concat()
    } else {
        [&[TIMED][..], &time.to_le_bytes(), &data].concat()
    }
}

pub(super) struct Envelope<'a> {
    pub logical: Option<&'a [u8]>,
    pub overflow: Option<super::overflow::Envelope<'a>>,
    pub time: Option<u64>,
    pub leaf: Option<super::secondary::Leaf>,
    pub inner: &'a [u8],
}

pub(super) fn split(data: &[u8]) -> Result<Envelope<'_>, InvalidRedo> {
    if let [FENCE, body @ ..] = data {
        if body.len() != 8 || matches!(word(body), 0 | u64::MAX) {
            return Err("invalid time fence");
        }
        return Ok(Envelope {
            time: Some(word(body)),
            logical: None,
            overflow: None,
            leaf: None,
            inner: &[],
        });
    }
    if let [tag @ (TIMED | CHECKED), body @ ..] = data {
        let (time, inner) = body.split_at_checked(8).ok_or("short commit time")?;
        let inner = if *tag == CHECKED {
            let (sum, body) = inner.split_at_checked(4).ok_or("short commit checksum")?;
            if sum != crc32fast::hash(body).to_le_bytes() {
                return Err("invalid commit checksum");
            }
            body
        } else {
            inner
        };
        let (logical, inner) = super::logical::split(inner)?;
        let (overflow, inner) = super::overflow::split(inner)?;
        let (leaf, inner) = unwrap_index(inner)?;
        if word(time) == 0
            || !matches!(
                inner,
                [
                    VERSION,
                    AUTO | COMMIT
                        | CATALOG
                        | DATABASE
                        | UPDATE
                        | DELETE
                        | RESERVE
                        | REPLACE
                        | REMOVE
                        | REINSERT
                        | RECYCLE_INSERT,
                    ..
                ]
            )
        {
            return Err("invalid timed commit");
        }
        return Ok(Envelope {
            time: Some(word(time)),
            logical,
            overflow,
            leaf,
            inner,
        });
    }
    let (logical, data) = super::logical::split(data)?;
    let (overflow, data) = super::overflow::split(data)?;
    let (leaf, inner) = unwrap_index(data)?;
    Ok(Envelope {
        time: None,
        logical,
        overflow,
        leaf,
        inner,
    })
}

pub(super) fn checkpoint_record_size(data: &[u8]) -> usize {
    match data {
        [
            VERSION,
            UPDATE | PENDING_UPDATE | DELETE | PENDING_DELETE,
            n,
            ..,
        ] => 27 + SIZE + 10 * usize::from(*n),
        _ => 19 + SIZE,
    }
}

pub(crate) fn logical(data: &[u8]) -> bool {
    split(data).is_ok_and(|e| e.logical.is_some())
}

pub(crate) fn overflow(data: &[u8]) -> bool {
    split(data).is_ok_and(|e| e.overflow.is_some())
}

pub(crate) fn decode(data: &[u8]) -> Result<Command<'_>, InvalidRedo> {
    decode_inner(split(data)?.inner)
}

pub(super) fn decode_inner(data: &[u8]) -> Result<Command<'_>, InvalidRedo> {
    match data {
        [] | ACTIVATE | ACTIVATE_INDEX | ACTIVATE_LOGICAL => Ok(Command::Noop),
        [VERSION, MARK, body @ ..] if body.len() == 16 => {
            Ok(Command::Mark(word(body), word(&body[8..])))
        }
        [VERSION, DATABASE, body @ ..] => {
            Ok(Command::Database(super::namespace::Change::decode(body)?))
        }

        [VERSION, RESERVE, body @ ..] if body.len() == 32 => Ok(Command::Reserve(
            super::Relation(
                DatabaseId(word(body)),
                word(&body[8..])
                    .try_into()
                    .map_err(|_| "invalid sequence root")?,
            ),
            word(&body[16..]) as i64,
            word(&body[24..]) as i64,
        )),
        [
            VERSION,
            op @ (UPDATE | PENDING_UPDATE | DELETE | PENDING_DELETE | REPLACE | REMOVE | REINSERT
            | PENDING_REPLACE | PENDING_REMOVE | RECYCLE_INSERT),
            n,
            body @ ..,
        ] if body.len() == 24 + SIZE + 10 * usize::from(*n) => {
            let writer = word(&body[16..]);
            let page = body[24..24 + SIZE].try_into().unwrap();
            let id = usize::try_from(word(&body[8..])).map_err(|_| "invalid batch id")?;
            if (writer != 0)
                != matches!(
                    *op,
                    PENDING_UPDATE | PENDING_DELETE | PENDING_REPLACE | PENDING_REMOVE
                )
                || (super::count(page) == 0)
                    != matches!(*op, DELETE | PENDING_DELETE | REMOVE | PENDING_REMOVE)
                || *n == 0
                || usize::from(*n) > super::update::MAX_ROWS
            {
                return Err("invalid update header");
            }
            let homes = body[24 + SIZE..]
                .as_chunks::<10>()
                .0
                .iter()
                .map(|item| {
                    (
                        word(item) as usize,
                        u16::from_le_bytes(item[8..].try_into().unwrap()) as usize,
                    )
                })
                .collect();
            Ok(Command::Update(
                DatabaseId(word(body)),
                Destination {
                    id,
                    reuse: matches!(
                        *op,
                        REPLACE | REMOVE | RECYCLE_INSERT | PENDING_REPLACE | PENDING_REMOVE
                    ),
                    reinsert: matches!(*op, REINSERT | RECYCLE_INSERT),
                },
                page,
                (writer != 0).then_some(writer),
                homes,
            ))
        }
        [VERSION, CATALOG, body @ ..] => Ok(Command::Catalog(Change::decode(body)?, None)),
        [VERSION, PENDING_CATALOG, body @ ..] if body.len() >= 8 => Ok(Command::Catalog(
            Change::decode(&body[8..])?,
            Some(word(body)),
        )),
        [VERSION, op @ (COMMIT | ABORT), body @ ..] if body.len() == 8 => {
            Ok(Command::Outcome(word(body), *op == COMMIT))
        }
        [VERSION, op @ (AUTO | PROVISIONAL), body @ ..] if body.len() >= 17 => {
            if body.len() < 17 + SIZE
                || body[16] != PAGE_VERSION + u8::from(super::tuple::typed(&body[17..]))
            {
                return Err("unsupported heap page version");
            }
            let writer = match (*op, body.get(17 + SIZE..)) {
                (AUTO, Some([])) => None,
                (PROVISIONAL, Some(w)) if w.len() == 8 => Some(word(w)),
                _ => return Err("invalid image length"),
            };
            Ok(Command::Image(
                DatabaseId(word(body)),
                word(&body[8..]),
                &body[17..17 + SIZE],
                writer,
            ))
        }
        [VERSION, ..] => Err("invalid redo command"),
        _ => Err("unsupported redo version"),
    }
}

// Only the offline VED1 reader may infer a command from its length.
pub(crate) fn upgrade(data: &[u8]) -> Result<Vec<u8>, InvalidRedo> {
    let command = match data {
        [] => Command::Noop,
        outcome if outcome.len() == 14 => Command::Outcome(
            word(data),
            match &data[8..] {
                b"COMMIT" => true,
                b"ABORT!" => false,
                _ => return Err("invalid legacy outcome"),
            },
        ),
        _ => {
            let (db, body) = match data.get(16 + SIZE..) {
                Some(tag) if matches!(tag.len(), 6 | 8) => (DatabaseId(word(data)), &data[8..]),
                _ => (DatabaseId::default(), data),
            };
            let writer = match body.get(8 + SIZE..) {
                Some(b"COMMIT") => None,
                Some(w) if w.len() == 8 => Some(word(w)),
                _ => return Err("invalid legacy image"),
            };
            Command::Image(db, word(body), &body[8..8 + SIZE], writer)
        }
    };
    Ok(command.encode())
}

pub(crate) fn reserved(bytes: &[u8]) -> bool {
    matches!(
        split(bytes),
        Ok(Envelope {
            inner: [VERSION, RESERVE, ..],
            ..
        })
    )
}
