//! SQL value and output contract shared by the heap, executor and protocol.
use super::{Diagnostic, numeric::Numeric};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Type {
    Regproc = 24,
    Record = 2249,
    Regclass = 2205,
    PgNodeTree = 194,
    Float4 = 700,
    Regtype = 2206,
    Json = 114,
    Int2Vector = 22,
    OidVector = 30,
    BoolArray = 1000,
    NameArray = 1003,
    Int2Array = 1005,
    Int4Array = 1007,
    TextArray = 1009,
    VarcharArray = 1015,
    OidArray = 1028,
    Char = 18,
    Name = 19,
    Oid = 26,
    Xid = 28,
    Xid8 = 5069,
    Inet = 869,
    Varchar = 1043,
    YesOrNo = 13726,
    Bool = 16,
    Bytea = 17,
    Int8 = 20,
    Int2 = 21,
    Int4 = 23,
    Text = 25,
    Numeric = 1700,
    Timestamp = 1114,
    Timestamptz = 1184,
    PgLsn = 3220,
}

impl Type {
    pub fn size(self) -> i16 {
        match self {
            Self::Bool | Self::Char => 1,
            Self::Regclass | Self::Regtype | Self::Regproc | Self::Float4 => 4,
            Self::Name => 64,
            Self::Int2 => 2,
            Self::Int4 | Self::Oid | Self::Xid => 4,
            Self::Int8 | Self::Timestamp | Self::Timestamptz | Self::PgLsn | Self::Xid8 => 8,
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
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::Timestamptz,
            "text" => Self::Text,
            "bytea" => Self::Bytea,
            _ => return None,
        })
    }

    pub(super) fn numeric(self) -> bool {
        self.integer() || self == Self::Numeric
    }
    pub(crate) fn integer(self) -> bool {
        matches!(self, Self::Int2 | Self::Int4 | Self::Int8)
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Regclass => "regclass",
            Self::PgNodeTree => "pg_node_tree",
            Self::Regtype => "regtype",
            Self::Regproc => "regproc",
            Self::Record => "record",
            Self::Float4 => "float4",
            Self::Json => "json",
            Self::Int2Vector => "int2vector",
            Self::OidVector => "oidvector",
            Self::BoolArray => "bool[]",
            Self::NameArray => "name[]",
            Self::Int2Array => "int2[]",
            Self::Int4Array => "int4[]",
            Self::TextArray => "text[]",
            Self::VarcharArray => "varchar[]",
            Self::OidArray => "oid[]",
            Self::Char => "char",
            Self::Name => "name",
            Self::Oid => "oid",
            Self::Xid => "xid",
            Self::Xid8 => "xid8",
            Self::PgLsn => "pg_lsn",
            Self::Inet => "inet",
            Self::YesOrNo => "yes_or_no",
            Self::Varchar => "character varying",
            Self::Bool => "bool",
            Self::Bytea => "bytea",
            Self::Int2 => "int2",
            Self::Int4 => "int4",
            Self::Int8 => "int8",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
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

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scalar {
    Null,
    Bool(bool),
    Integer(i64),
    /// An OID alias carries both the wire identity and snapshot-specific spelling.
    Registered(u32, String),
    Numeric(Numeric),
    Timestamp(chrono::NaiveDateTime),
    Timestamptz(chrono::DateTime<chrono_tz::Tz>),
    Text(String),
    Bytea(Vec<u8>),
    Lsn(u64),
    Xid8(u64),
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
            Self::Xid8(n) => n.to_string(),
            Self::Lsn(n) => format!("{:X}/{:X}", n >> 32, *n as u32),
            Self::Bool(v) => if *v { "t" } else { "f" }.into(),
            Self::Integer(n) => n.to_string(),
            Self::Numeric(n) => n.text(),
            Self::Timestamp(t) => super::temporal::display(*t),
            Self::Timestamptz(t) => super::temporal::display_instant(t),
            Self::Text(s) | Self::Registered(_, s) => s.clone(),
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
        if matches!(self, Self::Text(_))
            && let Some(data) = self.array_binary(ty)
        {
            return data;
        }
        match self {
            Self::Bool(b) => vec![*b as u8],
            Self::Xid8(n) | Self::Lsn(n) => n.to_be_bytes().to_vec(),
            Self::Registered(oid, _) => oid.to_be_bytes().to_vec(),
            // The inventory has only integral costs and row estimates.
            Self::Integer(n) if ty == Type::Float4 => (*n as f32).to_be_bytes().to_vec(),
            Self::Numeric(n) => n.binary(),
            Self::Integer(n) => n.to_be_bytes()[8 - ty.size() as usize..].to_vec(),
            Self::Timestamp(t) => super::temporal::binary(*t),
            Self::Timestamptz(t) => super::temporal::binary(t.naive_utc()),
            Self::Text(s) if ty == Type::Inet => {
                // Activity exposes only host addresses, never networks.
                match s.parse::<std::net::IpAddr>().expect("socket address") {
                    std::net::IpAddr::V4(ip) => [&[2, 32, 0, 4][..], &ip.octets()].concat(),
                    std::net::IpAddr::V6(ip) => [&[3, 128, 0, 16][..], &ip.octets()].concat(),
                }
            }
            Self::Text(s) => s.as_bytes().to_vec(),
            Self::Bytea(b) => b.clone(),
            Self::Null => vec![],
        }
    }

    pub(crate) fn cast(self, ty: Type, zone: chrono_tz::Tz) -> Result<Self, Diagnostic> {
        let overflow = || error("22003", "integer out of range");
        Ok(match (self, ty) {
            (Self::Timestamp(t), Type::Timestamptz) => {
                Self::Timestamptz(super::temporal::instant(t, zone)?)
            }
            (Self::Timestamptz(t), Type::Timestamp) => {
                Self::Timestamp(t.with_timezone(&zone).naive_local())
            }
            (Self::Timestamptz(t), Type::Text) => {
                Self::Text(Self::Timestamptz(t.with_timezone(&zone)).text())
            }
            (Self::Text(s), Type::Timestamp | Type::Timestamptz) => {
                super::temporal::parse(&s, ty, zone)?
            }
            (Self::Null, _) => Self::Null,
            (Self::Bool(v), Type::Text) => Self::Text(v.to_string()),
            (v, Type::Text) => Self::Text(v.text()),
            (v, Type::Numeric) => Self::Numeric(Numeric::parse(&v.text())?),
            (Self::Numeric(n), ty) if ty.integer() => {
                return Self::Integer(n.integer()?).cast(ty, zone);
            }
            (Self::Text(s), Type::Name) => Self::Text(s),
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
                return Self::Integer(n).cast(ty, zone);
            }
            (Self::Bool(b), Type::Int4) => Self::Integer(i64::from(b)),
            (Self::Integer(n), Type::Bool) => Self::Bool(n != 0),
            (Self::Integer(n), Type::Int2) if i16::try_from(n).is_err() => return Err(overflow()),
            (Self::Integer(n), Type::Int4) if i32::try_from(n).is_err() => return Err(overflow()),
            (v, _) => v,
        })
    }
}
