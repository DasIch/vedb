use super::*;
#[derive(Default)]
pub struct Session {
    pub(super) temp: Box<temp::Storage>,
    pub(super) rewound: bool,
    pub(super) savepoints: Arc<Vec<savepoint::Savepoint>>,
    pub(super) search_path: Option<Arc<str>>,
    pub(super) pending_path: Option<Arc<str>>,
    pub(super) values: sequence::Values,
    pub(super) zone: chrono_tz::Tz,
    pub(super) pending_zone: Option<chrono_tz::Tz>,
    pub(super) local_zone: Option<chrono_tz::Tz>,
    pub(super) timeout: u32,
    pub(super) pending_timeout: Option<u32>,
    pub(super) local_timeout: Option<u32>,
    pub(super) admin: bool,
    pub(super) role: Option<RoleId>,
    pub(crate) last_commit: Option<(ArchiveSource, u64)>,
    pub(super) database: DatabaseId,
    pub(crate) lease: Option<Arc<()>>,
    pub(super) repeatable: bool,
    pub(super) snapshot: Option<Arc<Snapshot>>,
    pub(super) state: State,
    pub(crate) replica: bool,
    pub(crate) term: u64,
    pub(crate) admission: Option<(u64, u64)>,
}

#[derive(Clone, Copy, Default)]
pub(super) enum State {
    #[default]
    Idle,
    Active(Option<u64>),
    Failed(Option<u64>),
}

impl Session {
    pub(super) fn path(&self) -> impl Iterator<Item = &str> {
        self.pending_path
            .as_deref()
            .or(self.search_path.as_deref())
            .unwrap_or("public")
            .split(',')
    }
    /// Only a single search-path entry uniquely qualifies an unqualified
    /// lock request without a catalog lookup.
    pub fn lock_relation(&self, name: String) -> String {
        if name.contains('.') {
            return name;
        }
        let mut path = self.path();
        match (path.next(), path.next()) {
            (Some(schema), None) => format!("{schema}.{name}"),
            _ => name,
        }
    }
    pub fn lock_timeout(&self) -> u32 {
        self.local_timeout
            .or(self.pending_timeout)
            .unwrap_or(self.timeout)
    }

    pub fn permits_table_lock(&self, mode: sql::Mode) -> bool {
        !self.replica || matches!(mode, sql::Mode::AccessShare | sql::Mode::RowShare)
    }

    pub fn lock_scope(&self) -> (DatabaseId, Option<(u64, u64)>) {
        (self.database, self.admission)
    }

    pub fn authenticated(mut self, role: RoleId) -> Self {
        self.admin = false;
        self.role = Some(role);
        self
    }
    pub fn administrator(mut self, role: RoleId) -> Self {
        self.role = Some(role);
        self.admin = true;
        self
    }

    pub fn can_inspect(&self, role: Option<RoleId>) -> bool {
        self.admin || self.role == role
    }

    pub fn role(&self) -> Option<RoleId> {
        self.role
    }

    pub fn new(database: DatabaseId) -> Self {
        Self {
            database,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn replica() -> Self {
        Self {
            replica: true,
            ..Self::default()
        }
    }

    pub fn cancel_statement(&mut self) -> Diagnostic {
        self.fail();
        Diagnostic {
            code: "57014",
            message: "canceling statement due to user request",
            position: 1,
        }
    }

    /// Resolve provisional writes before releasing listener grants. The
    /// failed SQL block survives until the client ends it explicitly.
    pub fn failed_rollback(&self) -> Option<sql::Query> {
        if let Some(target) = self.savepoints.last() {
            return (self.status() == b'E' && !self.rewound).then(|| sql::Query {
                phase: sql::Phase::AbortFailed,
                ..sql::Query::from(format!("ROLLBACK TO {}", target.name).as_str())
            });
        }
        matches!(self.state, State::Failed(Some(_))).then(|| self.failed_abort())
    }

    /// Spend the protected outcome reservation when no foreground WAL
    /// remains for the savepoint marker. Preserve failed-block status.
    pub fn cleanup_fallback(&self, error: Diagnostic) -> Result<sql::Query, Diagnostic> {
        if error.code != "53100" || self.savepoints.is_empty() {
            return Err(error);
        }
        Ok(self.failed_abort())
    }

    fn failed_abort(&self) -> sql::Query {
        sql::Query {
            phase: sql::Phase::AbortFailed,
            ..sql::Query::from("ROLLBACK")
        }
    }

    pub fn fail(&mut self) {
        self.last_commit = None;
        if self.savepoints.is_empty() {
            self.repeatable = false;
            self.snapshot = None;
        }
        if let State::Active(writer) = self.state {
            self.state = State::Failed(writer);
        }
    }

    pub(crate) fn finishing(&self, query: &sql::Query) -> bool {
        // Extended Parse binds transaction commands without executing them.
        // Only a phase that can resolve the writer may spend its barrier.
        self.state.writer().is_some()
            && matches!(
                query.phase,
                sql::Phase::Simple | sql::Phase::Execute(_) | sql::Phase::AbortFailed
            )
            && sql::parse(&query.sql)
                .is_ok_and(|s| matches!(s.statement, Statement::Commit | Statement::Rollback))
    }

    pub fn status(&self) -> u8 {
        match self.state {
            State::Idle => b'I',
            State::Active(_) => b'T',
            State::Failed(_) => b'E',
        }
    }
}

impl State {
    // All provisional data and catalog changes share one outcome.
    pub(super) fn begin_write(&mut self, index: u64) -> Option<u64> {
        if let State::Active(writer) = self {
            Some(*writer.get_or_insert(index))
        } else {
            None
        }
    }

    pub(super) fn writer(&self) -> Option<u64> {
        match self {
            Self::Idle => None,
            Self::Active(id) | Self::Failed(id) => *id,
        }
    }
}
