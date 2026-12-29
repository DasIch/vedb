use super::{Diagnostic, Type, types::error};

#[derive(Clone, Copy)]
pub(crate) struct Sequence {
    pub start: i64,
    pub step: i64,
    pub cache: i64,
    pub identity: Option<(usize, bool)>, // column, GENERATED ALWAYS
}

impl Sequence {
    pub fn limit(self, ty: Type) -> Result<i64, Diagnostic> {
        let (min, max) = match ty {
            Type::Int2 => (i16::MIN.into(), i16::MAX.into()),
            Type::Int4 => (i32::MIN.into(), i32::MAX.into()),
            Type::Int8 => (i64::MIN, i64::MAX),
            _ => return Err(error("22023", "identity column must have an integer type")),
        };
        let range = if self.step > 0 { 1..=max } else { min..=-1 };
        if self.step == 0 || self.cache <= 0 || !range.contains(&self.start) {
            return Err(error("22023", "invalid sequence options"));
        }
        Ok(if self.step > 0 { max } else { min })
    }
}
