//! SQL value and output contract shared by the heap, executor and protocol.
use super::{Diagnostic, numeric::Numeric};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Type {
    Bool = 16,
    Bytea = 17,
    Int8 = 20,
    Int2 = 21,
    Int4 = 23,
    Text = 25,
    Numeric = 1700,
}

impl Type {
    pub fn size(self) -> i16 {
        match self {
            Self::Bool => 1,
            Self::Int2 => 2,
            Self::Int4 => 4,
            Self::Int8 => 8,
            _ => -1,
        }
    }

    pub(super) fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "bool" | "boolean" => Self::Bool,
            "smallint" | "int2" => Self::Int2,
            "integer" | "int" | "int4" => Self::Int4,
            "bigint" | "int8" => Self::Int8,
            "decimal" | "numeric" => Self::Numeric,
            "text" => Self::Text,
            "bytea" => Self::Bytea,
            _ => return None,
        })
    }

    pub(super) fn numeric(self) -> bool {
        self.integer() || self == Self::Numeric
    }
    pub(super) fn integer(self) -> bool {
        matches!(self, Self::Int2 | Self::Int4 | Self::Int8)
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Bytea => "bytea",
            Self::Int2 => "int2",
            Self::Int4 => "int4",
            Self::Int8 => "int8",
            Self::Text => "text",
            Self::Numeric => "numeric",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub ty: Type,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scalar {
    Null,
    Bool(bool),
    Integer(i64),
    Numeric(Numeric),
    Text(String),
    Bytea(Vec<u8>),
}

pub type Row = Vec<Scalar>;

pub(super) fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}

fn bytea(s: &str) -> Result<Vec<u8>, Diagnostic> {
    let bad = || error("22P02", "invalid input syntax for bytea");
    let mut out = vec![];
    if let Some(hex) = s.strip_prefix("\\x") {
        let mut bytes = hex.bytes();
        while let Some(b) = bytes.next() {
            if b.is_ascii_whitespace() {
                continue;
            }
            let digit = |b: u8| {
                (b as char)
                    .to_digit(16)
                    .ok_or_else(|| error("22023", "invalid hexadecimal input"))
            };
            let upper = digit(b)?;
            let lower = digit(
                bytes
                    .next()
                    .ok_or_else(|| error("22023", "odd number of digits"))?,
            )?;
            out.push((16 * upper + lower) as u8);
        }
    } else {
        let mut bytes = s.bytes();
        while let Some(b) = bytes.next() {
            if b != b'\\' {
                out.push(b);
                continue;
            }
            match bytes.next() {
                Some(b'\\') => out.push(b'\\'),
                Some(n @ b'0'..=b'3') => {
                    let mut v = n - b'0';
                    for _ in 0..2 {
                        let Some(n @ b'0'..=b'7') = bytes.next() else {
                            return Err(bad());
                        };
                        v = v * 8 + (n - b'0');
                    }
                    out.push(v);
                }
                _ => return Err(bad()),
            }
        }
    }
    Ok(out)
}

impl Scalar {
    pub(crate) fn decode_numeric(data: &[u8]) -> Option<Self> {
        let s = std::str::from_utf8(data).ok()?;
        if s.contains(['e', 'E']) {
            return None;
        }
        let n = Numeric::parse(s).ok()?;
        (n.text() == s).then_some(Self::Numeric(n))
    }

    pub fn text(&self) -> String {
        match self {
            Self::Null => "NULL".into(),
            Self::Bool(v) => if *v { "t" } else { "f" }.into(),
            Self::Integer(n) => n.to_string(),
            Self::Numeric(n) => n.text(),
            Self::Text(s) => s.clone(),
            Self::Bytea(b) => {
                use std::fmt::Write;
                let mut s = String::from("\\x");
                for v in b {
                    write!(s, "{v:02x}").unwrap();
                }
                s
            }
        }
    }

    /// The caller encodes NULL separately. The binder guarantees the width.
    pub fn binary(&self, ty: Type) -> Vec<u8> {
        match self {
            Self::Bool(b) => vec![*b as u8],
            Self::Numeric(n) => n.binary(),
            Self::Integer(n) => n.to_be_bytes()[8 - ty.size() as usize..].to_vec(),
            Self::Text(s) => s.as_bytes().to_vec(),
            Self::Bytea(b) => b.clone(),
            Self::Null => vec![],
        }
    }

    // The binder admits mixed integer and decimal keys. Coerce only the
    // comparison operands so projected fields retain their original types.
    pub(crate) fn matches_key(&self, other: &Self) -> Result<bool, Diagnostic> {
        Ok(match (self, other) {
            (Self::Integer(_), Self::Numeric(_)) => self.clone().cast(Type::Numeric)? == *other,
            (Self::Numeric(_), Self::Integer(_)) => *self == other.clone().cast(Type::Numeric)?,
            (Self::Null, _) | (_, Self::Null) => false,
            _ => self == other,
        })
    }

    pub(super) fn cast(self, ty: Type) -> Result<Self, Diagnostic> {
        let overflow = || error("22003", "integer out of range");
        Ok(match (self, ty) {
            (Self::Null, _) => Self::Null,
            (Self::Bool(v), Type::Text) => Self::Text(v.to_string()),
            (v, Type::Text) => Self::Text(v.text()),
            (v, Type::Numeric) => Self::Numeric(Numeric::parse(&v.text())?),
            (Self::Numeric(n), ty) if ty.integer() => return Self::Integer(n.integer()?).cast(ty),
            (Self::Text(s), Type::Bytea) => Self::Bytea(bytea(&s)?),
            (Self::Text(s), Type::Bool) => {
                let s = s.trim_ascii().to_ascii_lowercase();
                let yes = ["true", "1", "yes", "on"].iter().any(|v| v.starts_with(&s));
                let no = ["false", "0", "no", "off"]
                    .iter()
                    .any(|v| v.starts_with(&s));
                if yes == no {
                    return Err(error("22P02", "invalid boolean"));
                }
                Self::Bool(yes)
            }
            (Self::Text(s), _) => {
                let n = s.trim_ascii().parse::<i64>().map_err(|e| match e.kind() {
                    std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                        overflow()
                    }
                    _ => error("22P02", "invalid integer"),
                })?;
                return Self::Integer(n).cast(ty);
            }
            (Self::Bool(b), Type::Int4) => Self::Integer(i64::from(b)),
            (Self::Integer(n), Type::Bool) => Self::Bool(n != 0),
            (Self::Integer(n), Type::Int2) if i16::try_from(n).is_err() => return Err(overflow()),
            (Self::Integer(n), Type::Int4) if i32::try_from(n).is_err() => return Err(overflow()),
            (v, _) => v,
        })
    }
}
