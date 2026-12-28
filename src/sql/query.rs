use super::*;
use std::sync::Arc;
/// Dispatch the same SQL through the ordinary admission and quorum gates.
/// Parameters travel as typed values, never as interpolated SQL.
#[derive(Clone)]
pub struct Query {
    pub(crate) sql: Arc<str>,
    pub(crate) grantee: Option<crate::RoleId>,
    pub(crate) granted: bool,
    pub(crate) phase: Phase,
}

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    Simple,
    Describe,
    Execute(Option<i32>),
}

impl<T: AsRef<str> + ?Sized> From<&T> for Query {
    fn from(sql: &T) -> Self {
        Self {
            sql: sql.as_ref().into(),
            granted: false,
            grantee: None,
            phase: Phase::Simple,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Lock,
    Setting,
    Read,
    Insert,
    Ddl,
    Begin,
    End,
    Empty,
}

impl Query {
    /// Check the admitted parameter signature before catalog resolution.
    pub fn prepare(sql: &str, oid: Option<u32>) -> Result<(Self, Kind, bool), Diagnostic> {
        let syntax = parse(sql)?;
        let error = |message| diagnostic(sql, &syntax.span, "0A000", message);
        if !matches!(oid, None | Some(0 | 23)) {
            return Err(error("only int4 parameters are supported"));
        }
        let cast = matches!(syntax.statement, Statement::Parameter(_, true));
        let (kind, slot) = match syntax.statement {
            Statement::Begin => (Kind::Begin, None),
            Statement::Commit | Statement::Rollback => (Kind::End, None),
            Statement::Lock(..) => (Kind::Lock, None),
            Statement::ResetTimeout | Statement::Timeout(..) => (Kind::Setting, None),
            Statement::ShowTimeout
            | Statement::Blockers(_)
            | Statement::Scan(..)
            | Statement::HeapStats
            | Statement::LastCommit
            | Statement::AppliedIndex => (Kind::Read, None),
            Statement::Parameter(v, _) => (Kind::Read, Some(v)),
            Statement::Scalar(_) | Statement::Setting(..) => (Kind::Read, None),
            Statement::Empty => (Kind::Empty, None),
            Statement::Insert(_, _, v) => (Kind::Insert, Some(v)),
            Statement::Access(..)
            | Statement::Create(..)
            | Statement::Rename(..)
            | Statement::Drop(..) => (Kind::Ddl, None),
        };
        let parameter = slot.is_some_and(|r| sql[r].starts_with('$'));
        if parameter && kind == Kind::Read && oid != Some(23) && !cast {
            return Err(error("specify int4 for SELECT parameters"));
        }
        if !parameter && oid == Some(0) {
            return Err(diagnostic(
                sql,
                &syntax.span,
                "42P18",
                "could not determine parameter type",
            ));
        }
        Ok((
            Self {
                sql: sql.into(),
                granted: false,
                grantee: None,
                phase: Phase::Describe,
            },
            kind,
            parameter || oid.is_some(),
        ))
    }

    pub fn references_relation(&self) -> bool {
        parse(&self.sql).is_ok_and(|s| {
            matches!(
                s.statement,
                Statement::Insert(..)
                    | Statement::Scan(..)
                    | Statement::Access(..)
                    | Statement::Lock(..)
                    | Statement::Drop(..)
                    | Statement::Rename(..)
            )
        })
    }

    /// Check explicit locks and table administration before queueing.
    /// The actual operation binds again under the granted lock.
    pub fn before_wait(&self) -> Option<Self> {
        matches!(
            parse(&self.sql).ok()?.statement,
            Statement::Lock(..)
                | Statement::Drop(..)
                | Statement::Rename(..)
                | Statement::Access(..)
        )
        .then(|| Self {
            phase: Phase::Describe,
            ..self.clone()
        })
    }

    /// Resolve named roles in the SQL shell, never during replay.
    pub fn target_role(&self) -> Option<String> {
        if let Statement::Access(access) = parse(&self.sql).ok()?.statement {
            access.role
        } else {
            None
        }
    }

    pub fn with_grantee(mut self, id: crate::RoleId) -> Self {
        self.grantee = Some(id);
        self
    }

    pub fn bind(&self, value: Option<i32>) -> Self {
        Self {
            sql: self.sql.clone(),
            granted: false,
            grantee: None,
            phase: Phase::Execute(value),
        }
    }

    pub(crate) fn value(&self, span: Span) -> Result<i32, Diagnostic> {
        if self.sql[span.clone()].starts_with('$') {
            match self.phase {
                Phase::Describe => Ok(0), // Type check only. No execution or proposal.
                Phase::Execute(Some(value)) => Ok(value),
                _ => Err(diagnostic(&self.sql, &span, "42P02", "missing parameter")),
            }
        } else {
            int4(&self.sql, span)
        }
    }
}
