use super::*;
/// Public attributes copied from the registry at authentication.
pub struct LoginRole {
    pub id: RoleId,
    pub name: String,
    pub admin: bool,
    pub replication: bool,
}

#[derive(Default)]
pub struct Session {
    pub(super) roles: Arc<[LoginRole]>,
    pub(crate) slot_active: bool,
    pub(crate) login: Option<Arc<str>>,
    pub(crate) database_name: Option<Arc<str>>,
    pub(crate) publication: Option<Arc<Publication>>,
    pub(super) transaction: Transaction,
    pub(super) temp: Box<temp::Storage>,
    pub(super) parameters: sql::settings::Values,
    pub(super) search_path: Option<Arc<str>>,
    pub(super) values: sequence::Values,
    pub(super) zone: chrono_tz::Tz,
    pub(super) timeout: u32,
    pub(super) admin: bool,
    pub(super) role: Option<RoleId>,
    pub(crate) last_commit: Option<(ArchiveSource, u64)>,
    pub(super) database: DatabaseId,
    pub(crate) lease: Option<Arc<()>>,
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

#[derive(Clone, Default)]
pub(super) struct TransactionSettings {
    pub(super) parameters: Option<sql::settings::Values>,
    pub(super) pending_path: Option<Arc<str>>,
    pub(super) pending_zone: Option<chrono_tz::Tz>,
    pub(super) local_zone: Option<chrono_tz::Tz>,
    pub(super) pending_timeout: Option<u32>,
    pub(super) local_timeout: Option<u32>,
}

#[derive(Clone, Default)]
pub(super) struct Transaction {
    pub(super) settings: TransactionSettings,
    pub(super) rewound: bool,
    pub(super) savepoints: Arc<Vec<savepoint::Savepoint>>,
    pub(super) isolation: sql::Isolation,
    pub(super) snapshot: Option<Arc<Snapshot>>,
    pub(super) state: State,
}

impl Session {
    // A speculative session must remain private until its decision applies.
    pub(super) fn with_transaction(&self, transaction: Transaction) -> Self {
        Self {
            transaction,
            roles: self.roles.clone(),
            login: self.login.clone(),
            database_name: self.database_name.clone(),
            publication: self.publication.clone(),
            lease: self.lease.clone(),
            search_path: self.search_path.clone(),
            values: self.values.clone(),
            temp: self.temp.clone(),
            ..*self
        }
    }

    pub(super) fn expired(&self) -> Self {
        Self {
            transaction: Default::default(),
            last_commit: None,
            roles: self.roles.clone(),
            login: self.login.clone(),
            database_name: self.database_name.clone(),
            publication: self.publication.clone(),
            lease: self.lease.clone(),
            search_path: self.search_path.clone(),
            values: self.values.clone(),
            temp: self.temp.expired_state(),
            ..*self
        }
    }

    pub(super) fn finish_transaction(&mut self, commit: bool) {
        let changes = std::mem::take(&mut self.transaction.settings);
        if commit {
            if let Some(values) = changes.parameters {
                self.parameters = values;
            }
            if let Some(ms) = changes.pending_timeout {
                self.timeout = ms;
            }
            if let Some(zone) = changes.pending_zone {
                self.zone = zone;
            }
            if let Some(path) = changes.pending_path {
                self.search_path = Some(path);
            }
        }
        self.temp.finish(commit);
        self.transaction = Transaction {
            state: self.transaction.state,
            ..Default::default()
        };
    }

    pub(super) fn configured_path(&self) -> &str {
        self.transaction
            .settings
            .pending_path
            .as_deref()
            .or(self.search_path.as_deref())
            .unwrap_or(sql::DEFAULT_SEARCH_PATH)
    }

    pub(super) fn path<'a>(&'a self, heap: &'a Heap) -> impl Iterator<Item = &'a str> {
        // Expand after splitting so a login can never inject extra entries.
        self.configured_path()
            .split(',')
            .filter_map(move |schema| match schema {
                "" => None,
                "$user" => self
                    .login
                    .as_deref()
                    .filter(|s| heap.schema_visible(self, s)),
                name => Some(name),
            })
    }

    pub fn lock_relation(&self, name: String) -> String {
        if name.contains('.') {
            return name;
        }
        let path = self.configured_path();
        if !path.contains(',') {
            return format!("{path}.{name}");
        }
        // Only a writer can have a private destination. Resolve its exact
        // key under the catalog guard, preserving the shared basename lock
        // for unresolved names and every non-private destination.
        if self.transaction.state.writer().is_some()
            && let Some(heap) = self.temp.heap.upgrade()
            && let Some((key, _)) = heap.lock().unwrap().resolve_relation(self, &name)
        {
            return if key.contains('.') {
                key
            } else {
                format!("public.{key}")
            };
        }
        name
    }

    pub fn lock_timeout(&self) -> u32 {
        self.transaction
            .settings
            .local_timeout
            .or(self.transaction.settings.pending_timeout)
            .unwrap_or(self.timeout)
    }

    pub fn permits_table_lock(&self, mode: sql::Mode) -> bool {
        !self.replica || matches!(mode, sql::Mode::AccessShare | sql::Mode::RowShare)
    }

    pub fn database_name(&self) -> Option<&str> {
        self.database_name.as_deref()
    }

    pub fn database_oid(&self) -> Option<u32> {
        u32::try_from(self.database.0).ok()?.checked_add(1)
    }

    pub fn role_oid(&self) -> Option<u32> {
        self.role.and_then(|id| u32::try_from(id.0.get()).ok())
    }

    pub fn lock_scope(&self) -> (DatabaseId, Option<(u64, u64)>) {
        (self.database, self.admission)
    }

    pub fn publication(&self) -> Option<&Publication> {
        self.publication.as_deref()
    }

    pub fn set_slot_active(&mut self, active: bool) {
        self.slot_active = active;
    }

    pub fn set_login(&mut self, user: &str, database: &str, publication: Option<Arc<Publication>>) {
        self.login = Some(user.into());
        self.database_name = Some(database.into());
        self.publication = publication;
    }

    pub fn set_roles(&mut self, roles: Arc<[LoginRole]>) {
        self.roles = roles;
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
        if let Some(target) = self.transaction.savepoints.last() {
            return (self.status() == b'E' && !self.transaction.rewound).then(|| sql::Query {
                phase: sql::Phase::AbortFailed,
                ..sql::Query::from(
                    format!("ROLLBACK TO \"{}\"", target.name.replace('"', "\"\"")).as_str(),
                )
            });
        }
        matches!(self.transaction.state, State::Failed(Some(_))).then(|| self.failed_abort())
    }

    /// Spend the protected outcome reservation when no foreground WAL
    /// remains for the savepoint marker. Preserve failed-block status.
    pub fn cleanup_fallback(&self, error: Diagnostic) -> Result<sql::Query, Diagnostic> {
        if error.code != "53100" || self.transaction.savepoints.is_empty() {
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
        if self.transaction.savepoints.is_empty() {
            self.transaction.isolation = sql::Isolation::default();
            self.transaction.snapshot = None;
        }
        if let State::Active(writer) = self.transaction.state {
            self.transaction.state = State::Failed(writer);
        }
    }

    pub(crate) fn finishing(&self, query: &sql::Query) -> bool {
        // Extended Parse binds transaction commands without executing them.
        // Only a phase that can resolve the writer may spend its barrier.
        self.transaction.state.writer().is_some()
            && matches!(
                query.phase,
                sql::Phase::Simple | sql::Phase::Execute(_) | sql::Phase::AbortFailed
            )
            && sql::parse(&query.sql)
                .is_ok_and(|s| matches!(s.statement, Statement::Commit | Statement::Rollback))
    }

    pub fn status(&self) -> u8 {
        match self.transaction.state {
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

#[test]
fn monitoring_snapshot_preserves_login_across_database_recreation() {
    // Recreating a database changes its incarnation even if the login and
    // database names are unchanged. Only the database OID should change.
    for (incarnation, expected) in [(41, 42), (73, 74)] {
        let mut session =
            Session::new(DatabaseId(incarnation)).authenticated(RoleId::new(17).unwrap());
        session.set_login("analyst", "reports", None);
        assert_eq!(session.database_name(), Some("reports"));
        assert_eq!(session.database_oid(), Some(expected));
        assert_eq!(session.role_oid(), Some(17));
    }

    // Exhausted OID ranges must never alias a live database or role.
    let outside = Session::new(DatabaseId(u32::MAX.into()))
        .authenticated(RoleId::new(u64::from(u32::MAX) + 1).unwrap());
    assert_eq!(outside.database_oid(), None);
    assert_eq!(outside.role_oid(), None);
}
