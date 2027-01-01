//! Version one stores FULL before and after rows as length-prefixed PG binary
//! fields. A decoder can project an old key or the full row without access
//! to the buffer pool, overflow store or current catalog.
use super::*;

const TAG: u8 = 7;
const VERSION: u8 = 1;
pub(super) const LIMIT: usize = 48 * 1024;
const INVALID: &str = "invalid logical input";
const TOO_LARGE: &str = "logical batch exceeds 48 KiB";

pub(super) fn split(data: &[u8]) -> Result<(Option<&[u8]>, &[u8]), InvalidRedo> {
    let Some(rest) = data.strip_prefix(&[TAG]) else {
        return Ok((None, data));
    };
    let (size, rest) = rest.split_at_checked(2).ok_or(INVALID)?;
    let len = u16::from_le_bytes(size.try_into().unwrap()) as usize;
    let (input, rest) = rest.split_at_checked(len).ok_or(INVALID)?;
    if len > LIMIT || input.first() != Some(&VERSION) {
        return Err(INVALID);
    }
    Ok((Some(input), rest))
}

fn append(bytes: &mut Vec<u8>, fields: &[sql::Field], row: sql::Row) -> Result<(), InvalidRedo> {
    for (field, value) in fields.iter().zip(row) {
        if value == sql::Scalar::Null {
            bytes.extend(u16::MAX.to_le_bytes());
        } else {
            let data = value.binary(field.ty);
            bytes.extend((data.len() as u16).to_le_bytes());
            bytes.extend(data);
        }
        if bytes.len() > LIMIT {
            return Err(TOO_LARGE);
        }
    }
    Ok(())
}

// Every physical row needs at least a two-byte slot and one byte
// of tuple data. Check this before looking up the final insert slot.
// Deletes have no rows and inserts have no update homes.
fn valid_batch(rows: usize, homes: usize) -> bool {
    rows <= (SIZE - HEADER) / 3 && (homes == 0 || rows == 0 || rows == homes)
}

#[test]
fn logical_capture_checks_batch_shape_before_tuple_access() {
    let full = (SIZE - HEADER) / (size_of::<u16>() + 1);
    assert!(valid_batch(full, 0));
    assert!(!valid_batch(full + 1, 0));
    assert!(valid_batch(0, 2));
    assert!(valid_batch(2, 2));
    assert!(!valid_batch(1, 2));
    assert!(!valid_batch(2, 1));
}

impl Heap {
    pub(super) fn capture(&mut self, data: Vec<u8>, index: u64) -> Result<Vec<u8>, Diagnostic> {
        let mut encode = || {
            let envelope = redo::split(&data)?;
            self.logical_input(
                index,
                &redo::decode_inner(envelope.inner)?,
                envelope.overflow.as_ref(),
            )
        };
        let Some(input) = encode().map_err(|message| {
            if message == TOO_LARGE {
                Diagnostic {
                    code: "54000",
                    message,
                    position: 0,
                }
            } else {
                storage_error(message)
            }
        })?
        else {
            return Ok(data);
        };
        Ok([
            &[TAG][..],
            &(input.len() as u16).to_le_bytes(),
            &input,
            &data,
        ]
        .concat())
    }

    pub(super) fn logical_input(
        &mut self,
        index: u64,
        command: &Command<'_>,
        overflow: Option<&overflow::Envelope<'_>>,
    ) -> Result<Option<Vec<u8>>, InvalidRedo> {
        let (db, page, writer, homes) = match command {
            Command::Image(db, _, page, writer) => {
                let page: &Page = (*page).try_into().map_err(|_| INVALID)?;
                if count(page) == 0 {
                    return Ok(None);
                }
                (*db, page, *writer, &[][..])
            }
            Command::Update(db, dest, page, writer, homes) => (
                *db,
                *page,
                *writer,
                if dest.reinsert {
                    &[][..]
                } else {
                    homes.as_slice()
                },
            ),
            _ => return Ok(None),
        };
        if !valid_batch(count(page), homes.len()) {
            return Err(INVALID);
        }
        let physical = name(page, 10)?;
        let root = if let Some(id) = physical.strip_prefix('#') {
            id.parse::<usize>().map_err(|_| INVALID)?
        } else {
            self.catalog.legacy_root(db, physical).ok_or(INVALID)?
        };
        let binding = self
            .visible_bindings(db, writer)
            .find(|b| b.relation.1 == root)
            .ok_or(INVALID)?;
        let fields = tuple::fields(&binding.descriptor)?;
        let defaults = binding.defaults();
        let mut bytes = vec![VERSION];
        bytes.extend(db.0.to_le_bytes());
        bytes.extend((root as u64).to_le_bytes());
        bytes.extend(binding.version.to_le_bytes());
        bytes.push(binding.descriptor.len() as u8);
        bytes.extend(binding.descriptor.as_bytes());
        let op = if homes.is_empty() {
            b'I'
        } else if count(page) == 0 {
            b'D'
        } else {
            b'U'
        };
        bytes.push(op);
        bytes.push(homes.len().max(1) as u8);
        for i in 0..homes.len().max(1) {
            if let Some(&home) = homes.get(i) {
                let (id, slot) = self
                    .version(home, writer, u64::MAX, u64::MAX)
                    .ok_or(INVALID)?;
                let old = self.pages.pin(db, id, true)?;
                if slot >= count(&old) {
                    return Err(INVALID);
                }
                let row = alter::decode(&old, slot, &fields, defaults.as_deref(), |_, ty, r| {
                    self.overflow.resolve(ty, r)
                })?;
                append(&mut bytes, &fields, row)?;
            }
            if op != b'D' {
                let slot = if homes.is_empty() {
                    count(page).checked_sub(1).ok_or(INVALID)?
                } else {
                    i
                };
                let row = alter::decode(page, slot, &fields, defaults.as_deref(), |_, ty, r| {
                    overflow::resolve_input(overflow, &self.overflow, ty, r, index)
                })?;
                append(&mut bytes, &fields, row)?;
            }
        }
        Ok(Some(bytes))
    }
}

// Validate each image while borrowing fields from a single retained batch.
// The visitor gets a row at a time, including both images of an update.
pub(super) fn walk<'a>(
    mut bytes: &'a [u8],
    mut visit: impl FnMut(&[u8], &str, u8, &[Option<&'a [u8]>]),
) -> Result<(), InvalidRedo> {
    let header = bytes.split_off(..26).ok_or(INVALID)?;
    if header[0] != VERSION {
        return Err(INVALID);
    }
    let descriptor =
        std::str::from_utf8(bytes.split_off(..usize::from(header[25])).ok_or(INVALID)?)
            .map_err(|_| INVALID)?;
    let fields = tuple::fields(descriptor)?;
    let [op @ (b'I' | b'U' | b'D'), n @ 1..=64] = *bytes.split_off(..2).ok_or(INVALID)? else {
        return Err(INVALID);
    };
    if op == b'I' && n != 1 {
        return Err(INVALID);
    }
    let mut row = Vec::with_capacity(fields.len() * 2);
    for _ in 0..n {
        row.clear();
        for _ in 0..if op == b'U' { 2 } else { 1 } {
            for field in &fields {
                let len =
                    u16::from_le_bytes(bytes.split_off(..2).ok_or(INVALID)?.try_into().unwrap());
                if len == u16::MAX {
                    row.push(None);
                    continue;
                }
                let size = usize::from(len);
                if usize::try_from(field.ty.size()).is_ok_and(|fixed| fixed != size) {
                    return Err(INVALID);
                }
                row.push(Some(bytes.split_off(..size).ok_or(INVALID)?));
            }
        }
        visit(header, descriptor, op, &row);
    }
    if !bytes.is_empty() {
        return Err(INVALID);
    }
    Ok(())
}
