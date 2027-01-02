//! Version one has a bare int4 column name and fixed-width slots. Version
//! two packs a NULL bitmap and network-order fields behind the slot array.
//! The high count bit preserves the page version in the buffer pool.
use super::*;
use sql::{Field, Row, Scalar, Type};

pub(super) fn descriptor(fields: &[Field]) -> Result<String, Diagnostic> {
    let error = |code, message| Diagnostic {
        code,
        message,
        position: 0,
    };
    if let [
        Field {
            name,
            ty: Type::Int4,
        },
    ] = fields
    {
        return Ok(name.clone());
    }
    let mut out = String::from("!");
    for (i, field) in fields.iter().enumerate() {
        if fields[..i].iter().any(|f| f.name == field.name) {
            return Err(error("42701", "duplicate column name"));
        }
        if i != 0 {
            out.push(',');
        }
        out.push(match field.ty {
            Type::Char
            | Type::YesOrNo
            | Type::Varchar
            | Type::Name
            | Type::Oid
            | Type::Inet
            | Type::Xid
            | Type::Xid8
            | Type::PgLsn => {
                return Err(error("0A000", "catalog type cannot be stored"));
            }
            Type::Int2 => 's',
            Type::Int4 => 'i',
            Type::Int8 => 'l',
            Type::Numeric => 'n',
            Type::Timestamp => 'd',
            Type::Timestamptz => 'u',
            Type::Bool => 'b',
            Type::Text => 't',
            Type::Bytea => 'x',
            Type::Regclass
            | Type::PgNodeTree
            | Type::Regproc
            | Type::Float4
            | Type::Regtype
            | Type::Json
            | Type::Int2Vector
            | Type::OidVector
            | Type::BoolArray
            | Type::NameArray
            | Type::Int2Array
            | Type::Int4Array
            | Type::TextArray
            | Type::VarcharArray
            | Type::Record
            | Type::OidArray => return Err(error("0A000", "catalog type cannot be stored")),
        });
        out.push_str(&field.name);
    }
    if out.len() > 63 {
        return Err(error("54000", "table descriptor exceeds 63 bytes"));
    }
    Ok(out)
}

// Reader activation depends on partition metadata being outermost.
pub(super) fn nested_fields(base: &str) -> Result<Vec<Field>, InvalidRedo> {
    if partition::descriptor(base) || base.starts_with("!L") {
        return Err("nested partition descriptor");
    }
    fields(base)
}

pub(super) fn fields(descriptor: &str) -> Result<Vec<Field>, InvalidRedo> {
    if let Some(base) = descriptor.strip_prefix("!L") {
        let plain = unique::split(base).map_or(base, |(_, b)| b);
        if ["!@", "!C", "!A", "!L", "!R", "!B"]
            .iter()
            .any(|prefix| plain.starts_with(prefix))
        {
            return Err("invalid unlogged descriptor");
        }
        return fields(base);
    }
    if partition::descriptor(descriptor) {
        return partition::fields(descriptor);
    }
    if let Some((list, base)) = alter::split(descriptor) {
        return alter::fields(list, base);
    }
    if let Some((_, base)) = collation::State::split(descriptor) {
        if !base.starts_with("!t") || base.contains(',') {
            return Err("invalid collated field");
        }
        return fields(base);
    }
    if let Some((_, base)) = unique::split(descriptor) {
        if unique::split(base).is_some() || base.starts_with("!@") || base.starts_with("!A") {
            return Err("invalid constrained descriptor");
        }
        let fields = nested_fields(base)?;
        secondary::column(&fields).ok_or("missing integer index")?;
        return Ok(fields);
    }
    if descriptor.starts_with("!@") {
        return sequence::decode(descriptor).map(|d| d.0);
    }
    let invalid = "invalid table descriptor";
    if let Some(rest) = descriptor.strip_prefix('!') {
        let mut fields = vec![];
        for item in rest.split(',') {
            let (code, name) = item.split_at_checked(1).ok_or(invalid)?;
            let ty = match code {
                "s" => Type::Int2,
                "i" => Type::Int4,
                "l" => Type::Int8,
                "n" => Type::Numeric,
                "d" => Type::Timestamp,
                "u" => Type::Timestamptz,
                "b" => Type::Bool,
                "t" => Type::Text,
                "x" => Type::Bytea,
                _ => return Err(invalid),
            };
            if !sql::typed::identifier(name) || fields.iter().any(|f: &Field| f.name == name) {
                return Err(invalid);
            }
            fields.push(Field {
                name: name.into(),
                ty,
            });
        }
        Ok(fields)
    } else if sql::typed::identifier(descriptor) {
        Ok(vec![Field {
            name: descriptor.into(),
            ty: Type::Int4,
        }])
    } else {
        Err(invalid)
    }
}

pub(super) fn typed(page: &[u8]) -> bool {
    page[9] & 0x80 != 0
}

pub(super) struct Encoded {
    pub key: Option<i64>,
    bytes: Vec<u8>,
    typed: bool,
}

impl Encoded {
    #[cfg(test)]
    pub(super) fn new(page: &Page, fields: &[Field], row: Row) -> Result<Self, Diagnostic> {
        Self::encode(page, fields, row, &mut overflow::Staged::new(1), &[])
    }
    pub(super) fn encode(
        page: &Page,
        fields: &[Field],
        row: Row,
        staged: &mut overflow::Staged,
        carry: &[(usize, overflow::Reference)],
    ) -> Result<Self, Diagnostic> {
        let key = secondary::column(fields).and_then(|i| secondary::key(&row[i]));
        if !typed(page)
            && let [Scalar::Integer(n)] = row.as_slice()
        {
            return Ok(Self {
                key,
                bytes: (*n as i32).to_le_bytes().to_vec(),
                typed: false,
            });
        }
        let mut bytes = vec![0; fields.len().div_ceil(8)];
        // Measure the actual serialized fields, including variable-length
        // prefixes. A reference replaces a length prefix plus its payload
        // with the same prefix width and eleven reference bytes.
        let mut encoded = vec![Vec::new(); fields.len()];
        let mut spill = vec![false; fields.len()];
        let mut candidates = Vec::new();
        let mut size = bytes.len();
        for (i, (field, v)) in fields.iter().zip(row).enumerate() {
            let part = &mut encoded[i];
            if let Some((_, reference)) = carry.iter().find(|(col, _)| *col == i) {
                reference.write(part);
            } else if v == Scalar::Null {
                bytes[i / 8] |= 1 << (i % 8);
            } else {
                let data = if field.ty == Type::Numeric {
                    v.text().into_bytes()
                } else {
                    v.binary(field.ty)
                };
                if field.ty.size().is_negative() {
                    let len = u16::try_from(data.len()).map_err(|_| overflow::limit())?;
                    part.extend(len.to_le_bytes());
                }
                if matches!(field.ty, Type::Text | Type::Bytea) {
                    if data.len() > overflow::INLINE {
                        spill[i] = true;
                        size += 13;
                        *part = data;
                        continue;
                    }
                    if let Some(savings) =
                        std::num::NonZeroUsize::new(data.len().saturating_sub(11))
                    {
                        candidates.push((std::cmp::Reverse(savings), i));
                    }
                }
                part.extend(data);
            }
            size += part.len();
        }
        // Choose by savings, breaking ties in column order. Assign redo
        // ordinals only after selection, in tuple decoding order.
        candidates.sort_unstable();
        let mut candidates = candidates.into_iter();
        while size > SIZE - slot(1) {
            let (std::cmp::Reverse(savings), i) = candidates.next().ok_or(Diagnostic {
                code: "54000",
                message: "row exceeds inline page capacity",
                position: 0,
            })?;
            size -= savings.get();
            spill[i] = true;
            encoded[i].drain(..2);
        }
        let mut wide = carry.iter().map(|(_, r)| r.len as usize).sum::<usize>();
        for (part, external) in encoded.into_iter().zip(spill) {
            if external {
                wide += part.len();
                if wide > overflow::MAX_RECORD {
                    return Err(overflow::limit());
                }
                staged.push(part)?.write(&mut bytes);
            } else {
                bytes.extend(part);
            }
        }
        debug_assert_eq!(size, bytes.len());
        Ok(Self {
            key,
            bytes,
            typed: true,
        })
    }

    // Relocated values always use the typed representation. Legacy
    // fixed-width int4 values need a one-byte, all-present NULL bitmap.
    pub(super) fn relocated(mut self) -> Self {
        if !self.typed {
            self.typed = true;
            self.bytes.reverse();
            self.bytes.insert(0, 0);
        }
        self
    }

    pub(super) fn fits(&self, page: &Page) -> bool {
        let n = count(page);
        self.typed == typed(page) && slot(n + 1) + self.bytes.len() <= offset(page, n)
    }

    pub(super) fn append(self, page: &mut Page) -> bool {
        let mut n = count(page);
        let mut end = offset(page, n);
        let new = !self.fits(page);
        if new {
            page[HEADER..].fill(0);
            n = 0;
            end = SIZE;
        }
        let start = end - self.bytes.len();
        let size = (n + 1) as u16 | if self.typed { 0x8000 } else { 0 };
        page[8..10].copy_from_slice(&size.to_le_bytes());
        page[slot(n)..slot(n + 1)].copy_from_slice(&(start as u16).to_le_bytes());
        page[start..end].copy_from_slice(&self.bytes);
        new
    }
}

fn offset(page: &Page, n: usize) -> usize {
    if n == 0 {
        SIZE
    } else {
        u16::from_le_bytes(page[slot(n - 1)..slot(n)].try_into().unwrap()) as usize
    }
}

// For page validation and integer index extraction only. Never project these rows.
pub(super) fn inline_fields(page: &Page, i: usize, fields: &[Field]) -> Result<Row, InvalidRedo> {
    decode(page, i, fields, |_, _, _| Ok(Scalar::Null))
}

pub(super) fn decode(
    page: &Page,
    i: usize,
    fields: &[Field],
    mut resolve: impl FnMut(usize, Type, overflow::Reference) -> Result<Scalar, InvalidRedo>,
) -> Result<Row, InvalidRedo> {
    let invalid = "invalid heap slot";
    let at = offset(page, i + 1);
    let mut bytes = page.get(at..offset(page, i)).ok_or(invalid)?;
    if at < slot(count(page)) {
        return Err(invalid);
    }
    if !typed(page) {
        let n = i32::from_le_bytes(bytes.try_into().map_err(|_| invalid)?);
        return Ok(vec![Scalar::Integer(n.into())]);
    }
    let (nulls, body) = bytes
        .split_at_checked(fields.len().div_ceil(8))
        .ok_or(invalid)?;
    let used = fields.len() % 8;
    if used != 0 && nulls[nulls.len() - 1] >> used != 0 {
        return Err(invalid);
    }
    bytes = body;
    let mut row = Row::with_capacity(fields.len());
    for (i, field) in fields.iter().enumerate() {
        if nulls[i / 8] & (1 << (i % 8)) != 0 {
            row.push(Scalar::Null);
            continue;
        }
        let size = if field.ty.size() < 0 {
            let (len, rest) = bytes.split_at_checked(2).ok_or(invalid)?;
            bytes = rest;
            u16::from_le_bytes(len.try_into().unwrap()) as usize
        } else {
            field.ty.size() as usize
        };
        if size == u16::MAX as usize && matches!(field.ty, Type::Text | Type::Bytea) {
            row.push(resolve(
                i,
                field.ty,
                overflow::Reference::read(&mut bytes)?,
            )?);
            continue;
        }
        let (data, rest) = bytes.split_at_checked(size).ok_or(invalid)?;
        bytes = rest;
        row.push(match field.ty {
            Type::Regclass
            | Type::PgNodeTree
            | Type::Regproc
            | Type::Float4
            | Type::Regtype
            | Type::Json
            | Type::Int2Vector
            | Type::OidVector
            | Type::BoolArray
            | Type::NameArray
            | Type::Int2Array
            | Type::Int4Array
            | Type::TextArray
            | Type::VarcharArray
            | Type::Record
            | Type::OidArray => return Err(invalid),
            Type::Bool => Scalar::Bool(match data[0] {
                0 => false,
                1 => true,
                _ => return Err(invalid),
            }),
            Type::Int2 => Scalar::Integer(i16::from_be_bytes(data.try_into().unwrap()).into()),
            Type::Int4 => Scalar::Integer(i32::from_be_bytes(data.try_into().unwrap()).into()),
            Type::Int8 => Scalar::Integer(i64::from_be_bytes(data.try_into().unwrap())),
            Type::Numeric => Scalar::decode_numeric(data).ok_or(invalid)?,
            Type::Timestamp | Type::Timestamptz => {
                Scalar::decode_timestamp(field.ty, data).ok_or(invalid)?
            }
            Type::Text => Scalar::Text(std::str::from_utf8(data).map_err(|_| invalid)?.into()),
            Type::Bytea => Scalar::Bytea(data.to_vec()),
            Type::Char
            | Type::YesOrNo
            | Type::Varchar
            | Type::Name
            | Type::Oid
            | Type::Inet
            | Type::Xid
            | Type::Xid8
            | Type::PgLsn => {
                return Err(invalid);
            }
        });
    }
    if !bytes.is_empty() {
        return Err(invalid);
    }
    Ok(row)
}

// A replacement image may only append slots. The secondary index
// retains keys for all previously installed homes on this page.
pub(super) fn extends(previous: &Page, page: &Page) -> bool {
    let n = count(previous);
    let at = offset(previous, n);
    count(page) >= n
        && previous[HEADER..slot(n)] == page[HEADER..slot(n)]
        && previous[at..] == page[at..]
}

// Extract new keys during the validation pass. Only publish them after
// the image has passed all remaining checks and installation succeeded.
pub(super) fn validate(page: &Page, first: usize) -> Result<Vec<Option<i64>>, InvalidRedo> {
    let descriptor = name(page, 74)?;
    let fields = fields(descriptor)?;
    if descriptor.starts_with('!') && !typed(page) {
        return Err("missing typed page flag");
    }
    let column = secondary::column(&fields);
    let mut keys = Vec::new();
    for i in 0..count(page) {
        if typed(page) {
            let row = inline_fields(page, i, &fields)?;
            if i >= first
                && let Some(col) = column
            {
                keys.push(secondary::key(&row[col]));
            }
        } else {
            let at = offset(page, i + 1);
            if at != SIZE - 4 * (i + 1) {
                return Err("invalid heap slot");
            }
            if i >= first {
                keys.push(Some(
                    i32::from_le_bytes(page[at..at + 4].try_into().unwrap()).into(),
                ));
            }
        }
    }
    Ok(keys)
}
