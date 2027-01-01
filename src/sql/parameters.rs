//! Inputs visible to SQL binding. Execution progress and lock grants stay
//! with the statement driver.
use super::{Diagnostic, Scalar, Span, diagnostic};

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    AbortFailed,
    Simple,
    Describe,
    Execute(Option<i32>),
}

#[derive(Clone, Copy)]
pub(crate) struct Parameters<'a> {
    pub sql: &'a str,
    pub phase: Phase,
    pub zone: chrono_tz::Tz,
    pub infer_insert: bool,
}
impl Parameters<'_> {
    pub(crate) fn parameter(&self, span: Span) -> Result<Scalar, Diagnostic> {
        match self.phase {
            Phase::Describe | Phase::Execute(None) => Ok(Scalar::Null),
            Phase::Execute(Some(value)) => Ok(Scalar::Integer(value.into())),
            _ => Err(diagnostic(self.sql, &span, "42P02", "missing parameter")),
        }
    }
}
