//! Exact decimal arithmetic. Scale belongs to the presentation of a value,
//! but is ignored by equality and ordering, including after a heap round trip.
use super::{Diagnostic, types::error};
use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive, Zero};
use std::cmp::Ordering;

#[derive(Clone, Debug)]
pub struct Numeric {
    // None represents PostgreSQL's single NaN, ordered after all finite values.
    coefficient: Option<BigInt>,
    scale: u32,
}

fn overflow() -> Diagnostic {
    error("22003", "numeric field overflow")
}
fn ten(n: u32) -> BigInt {
    BigInt::from(10).pow(n)
}

// Division with ties rounded away from zero.
fn rounded(n: BigInt, d: BigInt) -> BigInt {
    let half = d.abs() / 2;
    if n.is_negative() {
        (n - half) / d
    } else {
        (n + half) / d
    }
}

impl Numeric {
    fn finite(n: BigInt, scale: u32) -> Result<Self, Diagnostic> {
        if scale > 16383 || n.magnitude().to_str_radix(10).len() > 131072 + scale as usize {
            return Err(overflow());
        }
        Ok(Self {
            coefficient: Some(n),
            scale,
        })
    }

    pub(super) fn parse(text: &str) -> Result<Self, Diagnostic> {
        let invalid = || error("22P02", "invalid input syntax for numeric");
        let text = text.trim_ascii();
        if text.eq_ignore_ascii_case("nan") {
            return Ok(Self {
                coefficient: None,
                scale: 0,
            });
        }
        let (base, exp) = match text.split_once(['e', 'E']) {
            Some((b, e)) => (
                b,
                e.parse::<i32>().map_err(|e| match e.kind() {
                    std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                        overflow()
                    }
                    _ => invalid(),
                })?,
            ),
            None => (text, 0),
        };
        let digits = base.strip_prefix(['+', '-']).unwrap_or(base);
        let (whole, fract) = digits.split_once('.').unwrap_or((digits, ""));
        if !whole
            .bytes()
            .chain(fract.bytes())
            .all(|b| b.is_ascii_digit())
        {
            return Err(invalid());
        }
        let scale = fract.len() as i64 - i64::from(exp);
        if !(-131072..=16383).contains(&scale) {
            return Err(overflow());
        }
        let mut n =
            BigInt::parse_bytes(format!("{whole}{fract}").as_bytes(), 10).ok_or_else(invalid)?;
        if base.starts_with('-') {
            n = -n;
        }
        if scale < 0 {
            n *= ten((-scale) as u32);
        }
        Self::finite(n, scale.max(0) as u32)
    }

    pub(super) fn integer(&self) -> Result<i64, Diagnostic> {
        let n = self
            .coefficient
            .clone()
            .ok_or_else(|| error("0A000", "cannot convert NaN to integer"))?;
        rounded(n, ten(self.scale)).to_i64().ok_or_else(overflow)
    }

    pub(super) fn abs(mut self) -> Self {
        self.coefficient = self.coefficient.map(|value| value.abs());
        self
    }

    pub(super) fn negate(mut self) -> Self {
        self.coefficient = self.coefficient.map(std::ops::Neg::neg);
        self
    }

    pub(super) fn round(self, scale: i32) -> Result<Self, Diagnostic> {
        let Some(n) = self.coefficient else {
            return Ok(self);
        };
        let scale = scale.clamp(-131073, 16383);
        let shift = scale - self.scale as i32;
        let mut n = if shift < 0 {
            rounded(n, ten((-shift) as u32))
        } else {
            n * ten(shift as u32)
        };
        if scale < 0 && !n.is_zero() {
            n *= ten((-scale) as u32);
        }
        Self::finite(n, scale.max(0) as u32)
    }

    fn align(&self, other: &Self) -> Option<(BigInt, BigInt, u32)> {
        let scale = self.scale.max(other.scale);
        let scaled = |x: &Self| x.coefficient.as_ref().map(|n| n * ten(scale - x.scale));
        Some((scaled(self)?, scaled(other)?, scale))
    }

    pub(super) fn arithmetic(&self, op: u8, rhs: &Self) -> Result<Self, Diagnostic> {
        let Some((a, b, scale)) = self.align(rhs) else {
            return Ok(Self {
                coefficient: None,
                scale: 0,
            });
        };
        match op {
            b'+' => Self::finite(a + b, scale),
            b'-' => Self::finite(a - b, scale),
            b'*' => Self::finite(
                self.coefficient.as_ref().unwrap() * rhs.coefficient.as_ref().unwrap(),
                self.scale + rhs.scale,
            ),
            _ if b.is_zero() => Err(error("22012", "division by zero")),
            b'%' => Self::finite(a % b, scale),
            b'/' => {
                // PG selects at least 16 significant digits from an estimate
                // of the quotient weight in base 10000.
                let (wa, da, _) = self.groups();
                let (wb, db, _) = rhs.groups();
                let weight = wa - wb - i32::from(da.first() <= db.first());
                let scale = (16 - 4 * weight).max(scale as i32).min(1000) as u32;
                Self::finite(rounded(a * ten(scale), b), scale)
            }
            _ => unreachable!(),
        }
    }

    pub(super) fn text(&self) -> String {
        let Some(n) = &self.coefficient else {
            return "NaN".into();
        };
        let scale = self.scale as usize;
        let mut s = format!("{:0width$}", n.magnitude(), width = scale + 1);
        if scale > 0 {
            s.insert(s.len() - scale, '.');
        }
        if n.is_negative() {
            s.insert(0, '-');
        }
        s
    }

    fn groups(&self) -> (i32, Vec<u16>, u16) {
        let Some(n) = &self.coefficient else {
            return (0, vec![], 0xc000);
        };
        if n.is_zero() {
            return (0, vec![], 0);
        }
        let pad = (4 - self.scale % 4) % 4;
        let mut v = (n.magnitude() * 10u32.pow(pad)).to_str_radix(10);
        let mut groups = Vec::new();
        while !v.is_empty() {
            let at = v.len().saturating_sub(4);
            groups.push(v[at..].parse().unwrap());
            v.truncate(at);
        }
        let weight = groups.len() as i32 - 1 - self.scale.div_ceil(4) as i32;
        groups.reverse();
        while groups.last() == Some(&0) {
            groups.pop();
        }
        (weight, groups, if n.is_negative() { 0x4000 } else { 0 })
    }

    pub(super) fn binary(&self) -> Vec<u8> {
        let (weight, groups, sign) = self.groups();
        [groups.len() as u16, weight as u16, sign, self.scale as u16]
            .into_iter()
            .chain(groups)
            .flat_map(u16::to_be_bytes)
            .collect()
    }
}

impl std::hash::Hash for Numeric {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        // Canonical base-10000 digits omit trailing zeros and display scale.
        self.groups().hash(state);
    }
}

impl Ord for Numeric {
    fn cmp(&self, rhs: &Self) -> Ordering {
        match self.align(rhs) {
            Some((a, b, _)) => a.cmp(&b),
            None => self.coefficient.is_none().cmp(&rhs.coefficient.is_none()),
        }
    }
}
impl PartialOrd for Numeric {
    fn partial_cmp(&self, rhs: &Self) -> Option<Ordering> {
        Some(self.cmp(rhs))
    }
}
impl PartialEq for Numeric {
    fn eq(&self, rhs: &Self) -> bool {
        self.cmp(rhs).is_eq()
    }
}
impl Eq for Numeric {}

pub(super) fn literal(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_digit() || c == '.')
        && (s.contains(['.', 'e', 'E']) || s.parse::<i64>().is_err())
}
