use super::*;
use std::sync::Arc;

// One frozen statement selection, shared by every provisional page.
// Only the cursor advances. A wide UPDATE must not copy the unconsumed
// tail on every proposal.
#[derive(Clone, Default)]
pub(crate) struct Candidates {
    selection: Selection,
    pub(crate) pin: Option<Arc<()>>,
    start: usize,
}

// Local row identities never enter the physical row-lock namespace.
#[derive(Clone, Default)]
enum Selection {
    #[default]
    Empty,
    Homes(Arc<[(usize, usize)]>),
    Local(Arc<[usize]>),
    Copy(Arc<crate::core::CopySource>),
}

impl Candidates {
    pub(crate) fn copy(source: Arc<crate::core::CopySource>) -> Self {
        Self {
            selection: Selection::Copy(source),
            ..Self::default()
        }
    }

    pub(crate) fn copy_source(&self) -> Option<&Arc<crate::core::CopySource>> {
        match &self.selection {
            Selection::Copy(source) => Some(source),
            _ => None,
        }
    }

    pub(crate) fn local(ids: Vec<usize>) -> Self {
        Self {
            selection: Selection::Local(ids.into()),
            ..Self::default()
        }
    }

    pub(crate) fn local_ids(&self) -> Option<&[usize]> {
        match &self.selection {
            Selection::Local(ids) => Some(ids),
            _ => None,
        }
    }

    pub fn new(homes: Vec<(usize, usize)>) -> Self {
        Self {
            selection: Selection::Homes(homes.into()),
            pin: None,
            start: 0,
        }
    }

    pub fn as_slice(&self) -> &[(usize, usize)] {
        match &self.selection {
            Selection::Homes(homes) => &homes[self.start..],
            _ => &[],
        }
    }

    pub fn skip(&self, n: usize) -> Self {
        Self {
            selection: self.selection.clone(),
            pin: self.pin.clone(),
            start: self.start + n,
        }
    }
}

/// Dispatch the same SQL through the ordinary admission and quorum gates.
/// Parameters travel as typed values, never as interpolated SQL.
#[derive(Clone)]
pub struct Query {
    pub(crate) unique_keys: Arc<[(usize, i64)]>,
    pub(crate) text_value: Option<Arc<str>>,
    pub(crate) probe: bool,
    pub(crate) update_count: Option<usize>,
    pub(crate) candidates: Option<Candidates>,
    pub(crate) zone: chrono_tz::Tz,
    pub(crate) sql: Arc<str>,
    pub(crate) grantee: Option<crate::RoleId>,
    pub(crate) granted: bool,
    pub(crate) private_source: bool,
    pub(crate) infer_insert: bool,
    pub(crate) phase: Phase,
}

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    AbortFailed,
    Simple,
    Describe,
    Execute(Option<i32>),
}

impl<T: AsRef<str> + ?Sized> From<&T> for Query {
    fn from(sql: &T) -> Self {
        Self {
            sql: sql.as_ref().into(),
            zone: Default::default(),
            unique_keys: Default::default(),
            granted: false,
            private_source: false,
            text_value: None,
            probe: false,
            update_count: None,
            candidates: None,
            grantee: None,
            infer_insert: false,
            phase: Phase::Simple,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Lock,
    Setting,
    Read,
    Update,
    Insert,
    Ddl,
    AutocommitDdl,
    Savepoint,
    Begin,
    End,
    Empty,
}

impl Query {
    /// Check the admitted parameter signature before catalog resolution.
    pub fn prepare(sql: &str, oid: Option<u32>) -> Result<(Self, Kind, bool), Diagnostic> {
        let syntax = parse(sql)?;
        let error = |message| diagnostic(sql, &syntax.span, "0A000", message);
        let text = matches!(&syntax.statement,Statement::Metadata(plan) if plan.text_parameter());
        if text && !matches!(oid, None | Some(0 | 25)) {
            return Err(error("expected a text parameter"));
        }
        if !text && !matches!(oid, None | Some(0 | 23)) {
            return Err(error("only int4 parameters are supported"));
        }
        let cast = matches!(syntax.statement, Statement::Parameter(_, true));
        let (kind, slot) = match syntax.statement {
            Statement::Savepoint(_) => (Kind::Savepoint, None),
            Statement::Begin(_) => (Kind::Begin, None),
            Statement::Commit | Statement::Rollback => (Kind::End, None),
            Statement::Lock(..) => (Kind::Lock, None),
            Statement::SearchPath(_)
            | Statement::Zone(..)
            | Statement::ResetTimeout
            | Statement::Timeout(..) => (Kind::Setting, None),
            Statement::ShowZone
            | Statement::ShowTimeout
            | Statement::Metadata(..)
            | Statement::View(..)
            | Statement::Blockers(_)
            | Statement::Join(_)
            | Statement::Sequence(..)
            | Statement::Scan(..)
            | Statement::HeapStats
            | Statement::LastCommit
            | Statement::AppliedIndex => (Kind::Read, None),
            Statement::Parameter(v, _) => (Kind::Read, Some(v)),
            Statement::Scalar(_) | Statement::Setting(..) => (Kind::Read, None),
            Statement::Empty => (Kind::Empty, None),
            Statement::Update(..) => (Kind::Update, None),
            Statement::Insert(..) | Statement::CopyFromTemp(..) => (Kind::Insert, None),
            Statement::Database(..) | Statement::Collation(..) => (Kind::AutocommitDdl, None),
            Statement::Schema(_)
            | Statement::Access(..)
            | Statement::Unlogged(..)
            | Statement::Temporary(..)
            | Statement::Create(..)
            | Statement::Range(..)
            | Statement::Partition(..)
            | Statement::Alter(..)
            | Statement::Rename(..)
            | Statement::Drop(..) => (Kind::Ddl, None),
        };
        let parameter =
            slot.is_some() || scan::tokens(sql)?.iter().any(|s| &sql[s.clone()] == "$1");
        if parameter
            && !text
            && matches!(kind, Kind::Read | Kind::Update)
            && oid != Some(23)
            && !cast
        {
            return Err(error("specify int4 for query parameters"));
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
                unique_keys: Default::default(),
                zone: Default::default(),
                granted: false,
                private_source: false,
                text_value: None,
                probe: false,
                update_count: None,
                candidates: None,
                grantee: None,
                infer_insert: kind == Kind::Insert && parameter && oid != Some(23),
                phase: Phase::Describe,
            },
            kind,
            parameter || oid.is_some(),
        ))
    }

    pub fn text(&self) -> &str {
        &self.sql
    }

    pub fn expects_text(&self) -> bool {
        parse(&self.sql)
            .is_ok_and(|s| matches!(s.statement,Statement::Metadata(plan) if plan.text_parameter()))
    }
    pub fn bind_text(&self, value: Option<&str>) -> Self {
        Self {
            text_value: value.map(Arc::from),
            ..self.bind(None)
        }
    }
    pub fn retains_snapshot(&self) -> bool {
        // A locking portal also retains up to 4096 frozen home handles.
        parse(&self.sql).is_ok_and(|s| match s.statement {
            Statement::Metadata(..) | Statement::View(..) => true,
            Statement::Scan(_, select) => select.key_share,
            _ => false,
        })
    }
    pub fn references_relation(&self) -> bool {
        parse(&self.sql).is_ok_and(|s| {
            matches!(
                s.statement,
                Statement::Insert(..)
                    | Statement::CopyFromTemp(..)
                    | Statement::Join(_)
                    | Statement::Update(..)
                    | Statement::Scan(Some(_), _)
                    | Statement::Access(..)
                    | Statement::Lock(..)
                    | Statement::Drop(..)
                    | Statement::Collation(..)
                    | Statement::Alter(..)
                    | Statement::Partition(..)
                    | Statement::Rename(..)
            )
        })
    }

    pub fn with_unique_grants(mut self, result: ResultSet) -> Self {
        self.unique_keys = result.unique_keys.into();
        self
    }

    /// Resume under the same row locks and transaction. If a batch opens
    /// an implicit transaction the caller must finish it before replying.
    pub fn update_batch(mut self, previous: ResultSet) -> Self {
        // A copy probe starts at zero. Every continuation after that must
        // advance by one source row and leave another row in the table.
        #[cfg(test)]
        if let Some(offset) = self.update_count
            && matches!(
                parse(&self.sql).unwrap().statement,
                Statement::CopyFromTemp(..)
            )
        {
            assert!(previous.copy_more, "copy continued after the final row");
            assert_eq!(previous.update_count, offset + 1, "copy did not advance");
            assert!(
                previous.update_count < 4096,
                "copy exceeds temporary row limit"
            );
        }
        self.update_count = Some(previous.update_count);
        self.recheck(previous)
    }

    pub fn recheck(mut self, probe: ResultSet) -> Self {
        self.candidates = Some(probe.candidates);
        self
    }

    /// Check explicit locks and table administration before queueing.
    /// The actual operation binds again under the granted lock.
    pub fn before_wait(&self) -> Option<Self> {
        matches!(
            parse(&self.sql).ok()?.statement,
            Statement::Lock(..)
                | Statement::Drop(..)
                | Statement::Collation(..)
                | Statement::Alter(..)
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
            unique_keys: Default::default(),
            zone: Default::default(),
            granted: false,
            private_source: false,
            text_value: None,
            probe: false,
            update_count: None,
            candidates: None,
            grantee: None,
            infer_insert: self.infer_insert,
            phase: Phase::Execute(value),
        }
    }

    pub(crate) fn parameter(&self, span: Span) -> Result<Scalar, Diagnostic> {
        match self.phase {
            Phase::Describe | Phase::Execute(None) => Ok(Scalar::Null),
            Phase::Execute(Some(value)) => Ok(Scalar::Integer(value.into())),
            _ => Err(diagnostic(&self.sql, &span, "42P02", "missing parameter")),
        }
    }
}

#[test]
fn only_locking_table_scans_retain_a_home_snapshot() {
    assert!(!Query::from("select * from t").retains_snapshot());
    assert!(Query::from("select * from t for key share").retains_snapshot());
}
