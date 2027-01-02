use super::{Candidates, Continuation, Output};
use crate::sql::*;
use std::sync::Arc;

/// Per-execution grants and cursor. A new Bind always starts without
/// any lock grants or row selections from an earlier execution.
#[derive(Clone, Default)]
pub(crate) struct ExecutionContext {
    pub(crate) applied: u64,
    pub(crate) start: Option<chrono::DateTime<chrono_tz::Tz>>,
    pub(crate) slot_info: Option<crate::core::SlotInfo>,
    pub(crate) unique_keys: Arc<[(usize, i64)]>,
    pub(crate) probe: bool,
    pub(crate) update_count: Option<usize>,
    pub(crate) candidates: Option<Candidates>,
    pub(crate) granted: bool,
    pub(crate) private_source: bool,
}

impl Query {
    pub fn set_transaction_start(&mut self, start: Option<chrono::DateTime<chrono_tz::Tz>>) {
        self.context.start = start;
    }
    pub(crate) fn probe(&self) -> Self {
        let mut query = self.clone();
        query.context.probe = true;
        query
    }
}

/// Dispatch the same SQL through the ordinary admission and quorum gates.
/// Parameters travel as typed values, never as interpolated SQL.
#[derive(Clone)]
pub struct Query {
    pub(crate) slot: Option<crate::SlotRequest>,
    pub(crate) context: ExecutionContext,
    pub(crate) catalog_params: Arc<[Option<Type>]>,
    pub(crate) text_values: Arc<[Option<Arc<str>>]>,
    pub(crate) zone: chrono_tz::Tz,
    pub(crate) sql: Arc<str>,
    pub(crate) grantee: Option<crate::RoleId>,
    pub(crate) infer_insert: bool,
    pub(crate) phase: Phase,
}

impl<T: AsRef<str> + ?Sized> From<&T> for Query {
    fn from(sql: &T) -> Self {
        Self {
            slot: None,
            sql: sql.as_ref().into(),
            zone: Default::default(),
            context: Default::default(),
            catalog_params: Default::default(),
            text_values: Default::default(),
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
        Self::prepare_typed(sql, oid.as_slice())
    }

    pub fn prepare_typed(sql: &str, oids: &[u32]) -> Result<(Self, Kind, bool), Diagnostic> {
        let oid = oids.first().copied();
        let mut initial = Self::from(sql);
        initial.declare_catalog_types(oids)?;
        let syntax = parse_with_types(sql, &initial.catalog_params)?;
        let error = |message| diagnostic(sql, &syntax.span, "0A000", message);
        let text = matches!(&syntax.statement,Statement::Metadata(plan) if plan.text_count() != 0);
        if text
            && !matches!(oid, None | Some(0 | 25 | 1043))
            && !matches!(&syntax.statement,Statement::Metadata(plan) if plan.select.is_some())
        {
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
            Statement::SetParameter(_)
            | Statement::SearchPath(_)
            | Statement::Zone(..)
            | Statement::ResetTimeout
            | Statement::Timeout(..) => (Kind::Setting, None),
            Statement::ShowParameter(_)
            | Statement::ShowIsolation
            | Statement::ShowZone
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
                slot: None,
                context: Default::default(),
                zone: Default::default(),
                catalog_params: initial.catalog_params,
                text_values: Default::default(),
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

    pub fn text_count(&self) -> usize {
        match parse_with_types(&self.sql, &self.catalog_params).map(|s| s.statement) {
            Ok(Statement::Metadata(plan)) => plan.text_count(),
            _ => 0,
        }
    }

    pub fn declare_catalog_types(&mut self, oids: &[u32]) -> Result<(), Diagnostic> {
        use Type::*;
        self.catalog_params = oids
            .iter()
            .map(|&oid| {
                if oid == 0 {
                    return Ok(None);
                }
                [
                    Bool,
                    Name,
                    Int8,
                    Int2,
                    Int4,
                    Text,
                    Oid,
                    Regproc,
                    Regclass,
                    PgNodeTree,
                    Regtype,
                    Varchar,
                    Int2Array,
                    Int4Array,
                    TextArray,
                    VarcharArray,
                    OidArray,
                ]
                .into_iter()
                .find(|ty| *ty as u32 == oid)
                .map(Some)
                .ok_or(Diagnostic {
                    code: "0A000",
                    message: "unsupported catalog parameter",
                    position: 0,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(())
    }
    pub fn catalog_types(&self) -> Option<Vec<u32>> {
        let Statement::Metadata(plan) = parse_with_types(&self.sql, &self.catalog_params)
            .ok()?
            .statement
        else {
            return None;
        };
        Some(
            plan.select?
                .params
                .into_iter()
                .map(|ty| ty as u32)
                .collect(),
        )
    }

    pub fn bind_texts(&self, values: &[Option<&str>]) -> Self {
        Self {
            catalog_params: self.catalog_params.clone(),
            text_values: values.iter().map(|v| v.map(Arc::from)).collect(),
            ..self.bind(None)
        }
    }
    pub fn retains_snapshot(&self) -> bool {
        // A derived column can require its declared parameter type to bind.
        if !self.catalog_params.is_empty()
            && parse_with_types(&self.sql, &self.catalog_params)
                .is_ok_and(|s| matches!(s.statement, Statement::Metadata(..)))
        {
            return true;
        }
        // A locking portal also retains up to 4096 frozen home handles.
        parse(&self.sql).is_ok_and(|s| match s.statement {
            // Monitoring rows acquire their own credit in ResultSet::observe.
            Statement::Metadata(..) => true,
            Statement::Scan(_, select) => select.key_share,
            _ => false,
        })
    }
    pub fn references_relation(&self) -> bool {
        parse_with_types(&self.sql, &self.catalog_params).is_ok_and(|s| {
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

    pub fn with_unique_grants(mut self, result: Output) -> Self {
        self.context.unique_keys = result.unique_keys.into();
        self
    }

    /// Resume under the same row locks and transaction. If a batch opens
    /// an implicit transaction the caller must finish it before replying.
    pub fn update_batch(self, previous: Output) -> Self {
        // A copy probe starts at zero. Every continuation after that must
        // advance by one source row and leave another row in the table.
        #[cfg(test)]
        if let Some(offset) = self.context.update_count
            && matches!(
                parse_with_types(&self.sql, &self.catalog_params)
                    .unwrap()
                    .statement,
                Statement::CopyFromTemp(..)
            )
        {
            assert!(
                previous.continuation.copy_more,
                "copy continued after the final row"
            );
            assert_eq!(
                previous.continuation.count,
                offset + 1,
                "copy did not advance"
            );
            assert!(
                previous.continuation.count < 4096,
                "copy exceeds temporary row limit"
            );
        }
        self.resume(previous.continuation)
    }

    pub(crate) fn resume(mut self, progress: Continuation) -> Self {
        self.context.update_count = Some(progress.count);
        self.context.candidates = Some(progress.candidates);
        self
    }

    pub fn recheck(mut self, probe: Output) -> Self {
        self.context.candidates = Some(probe.continuation.candidates);
        self
    }

    /// Check explicit locks and table administration before queueing.
    /// The actual operation binds again under the granted lock.
    pub fn before_wait(&self) -> Option<Self> {
        matches!(
            parse_with_types(&self.sql, &self.catalog_params)
                .ok()?
                .statement,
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
        if let Statement::Access(access) = parse_with_types(&self.sql, &self.catalog_params)
            .ok()?
            .statement
        {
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
            slot: None,
            context: Default::default(),
            zone: Default::default(),
            catalog_params: Default::default(),
            text_values: Default::default(),
            grantee: None,
            infer_insert: self.infer_insert,
            phase: Phase::Execute(value),
        }
    }

    pub(crate) fn inputs(&self) -> Parameters<'_> {
        Parameters {
            sql: &self.sql,
            phase: self.phase,
            zone: self.zone,
            infer_insert: self.infer_insert,
        }
    }
}

#[test]
fn only_locking_table_scans_retain_a_home_snapshot() {
    assert!(!Query::from("select * from t").retains_snapshot());
    assert!(Query::from("select * from t for key share").retains_snapshot());
}

#[test]
fn parameter_types_alone_do_not_require_a_portal_snapshot() {
    let (scalar, _, _) = Query::prepare("select $1", Some(23)).unwrap();
    let (catalog, _, _) = Query::prepare("select v.x from (select $1 as x) v", Some(23)).unwrap();
    assert!(!scalar.retains_snapshot());
    assert!(catalog.retains_snapshot());
}
