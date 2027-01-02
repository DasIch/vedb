//! Private tables have no page files, catalog records or redo. The proposed
//! session holds the next image until the permanent decision is accepted.
//! Savepoints retain the same immutable images as the statement planner.
use super::*;
use sql::{Constraint, OnCommit, Row, Scalar, typed::BindContext};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) const IMAGE: u32 = 1024 * 1024;
type Tables = Arc<BTreeMap<String, Arc<Table>>>;

#[derive(Default, Clone)]
pub(super) struct Storage {
    pool: Option<Arc<Semaphore>>,
    embedded: std::sync::Weak<Semaphore>,
    pub(super) heap: std::sync::Weak<Mutex<Heap>>,
    epoch: Option<(u64, u64)>,
    committed: Tables,
    current: Tables,
    pub(super) shared: unlogged::Pending,
    // Only the statement selection owns the source. Cancellation or an
    // error drops the image even if the session remains in a transaction.
    pub(super) copying: std::sync::Weak<CopySource>,
    generation: usize,
}

pub(crate) struct CopySource {
    pub(super) id: Relation,
    pub(super) table: Arc<Table>,
    pub(super) epoch: Option<(u64, u64)>,
}

#[derive(Clone)]
pub(super) struct Table {
    pub(super) _credit: Arc<OwnedSemaphorePermit>,
    pub fields: Vec<sql::Field>,
    pub rows: Vec<Row>,
    pub(super) versions: unlogged::Versions,
    pub(super) constraint: Option<Constraint>,
    pub(super) action: OnCommit,
    pub(super) generation: usize,
}

fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 1,
    }
}

fn name(raw: &str) -> Option<String> {
    let (schema, table) = sql::relation_parts(raw);
    schema
        .is_none_or(|s| s.eq_ignore_ascii_case("pg_temp"))
        .then(|| table.to_ascii_lowercase())
}

impl Storage {
    pub(super) fn tables(&self) -> impl Iterator<Item = (&str, &Table)> {
        self.current
            .iter()
            .map(|(name, table)| (name.as_str(), table.as_ref()))
    }

    pub(super) fn rewind(&mut self, snapshot: &Self) {
        // Keep relation generations unique across rollback and re-creation.
        self.current = snapshot.current.clone();
        self.shared = snapshot.shared.clone();
        self.copying = Default::default();
    }

    pub(super) fn expired(&self, core: &Core, epoch: Option<(u64, u64)>) -> bool {
        (self.generation != 0 || !self.shared.empty())
            && (!self.heap.ptr_eq(&Arc::downgrade(&core.heap)) || self.epoch != epoch)
    }

    pub(super) fn source(&self, raw: &str) -> Result<&Table, Diagnostic> {
        name(raw)
            .and_then(|n| self.current.get(&n))
            .map(AsRef::as_ref)
            .ok_or_else(|| error("42P01", "unknown temporary table"))
    }

    pub(super) fn has(&self, raw: &str) -> bool {
        !self.current.is_empty() && self.source(raw).is_ok()
    }

    pub(super) fn expired_state(&self) -> Box<Self> {
        Box::new(Self {
            pool: self.pool.clone(),
            // The node attaches its own embedded pool on every request.
            ..Self::default()
        })
    }

    pub(super) fn catalog_credit(&self) -> Result<Option<Arc<OwnedSemaphorePermit>>, Diagnostic> {
        self.pool
            .clone()
            .or_else(|| self.embedded.upgrade())
            .map(|pool| {
                pool.try_acquire_many_owned(2 * 1024 * 1024)
                    .map(Arc::new)
                    .map_err(|_| error("53300", "catalog snapshot memory exhausted"))
            })
            .transpose()
    }

    pub(super) fn reserve(&self) -> Result<Arc<OwnedSemaphorePermit>, Diagnostic> {
        let pool = self
            .pool
            .clone()
            .or_else(|| self.embedded.upgrade())
            .ok_or_else(|| error("53300", "local table pool unavailable"))?;
        pool.try_acquire_many_owned(IMAGE)
            .map(Arc::new)
            .map_err(|_| error("53300", "local table memory exhausted"))
    }

    pub(super) fn resolves(&self, heap: &Heap, session: &Session, raw: &str) -> bool {
        if !self.has(raw) {
            return false;
        }
        if sql::relation_parts(raw).0.is_some() || !session.path(heap).any(|s| s == "pg_temp") {
            return true;
        }
        let table = raw.to_ascii_lowercase();
        for schema in session.path(heap) {
            if schema == "pg_temp" {
                return true;
            }
            let key = catalog::relation_key(schema, &table);
            if heap
                .lookup(session.database, &key, session.transaction.state.writer())
                .is_some()
            {
                return false;
            }
        }
        false
    }

    pub(super) fn handles(
        &self,
        heap: &Heap,
        session: &Session,
        query: &str,
        stmt: &Statement,
    ) -> bool {
        match stmt {
            Statement::Create(t, ..) | Statement::Unlogged(t, ..) => {
                match sql::relation_parts(&query[t.clone()]).0 {
                    Some(schema) => schema.eq_ignore_ascii_case("pg_temp"),
                    None => {
                        session.path(heap).find(|&s| {
                            matches!(s, "public" | "pg_temp")
                                || heap
                                    .lookup(
                                        session.database,
                                        &format!(".{s}"),
                                        session.transaction.state.writer(),
                                    )
                                    .is_some()
                        }) == Some("pg_temp")
                    }
                }
            }
            Statement::Scan(Some(t), _)
            | Statement::Insert(t, ..)
            | Statement::Drop(t)
            | Statement::Update(t, _)
            | Statement::Rename(t, _)
            | Statement::Lock(t, ..)
            | Statement::Alter(t, _)
            | Statement::Collation(t, _) => self.resolves(heap, session, &query[t.clone()]),
            Statement::Access(access) => self.resolves(heap, session, &query[access.table.clone()]),
            Statement::Join(join) => join
                .tables
                .iter()
                .any(|t| self.resolves(heap, session, &query[t.clone()])),
            _ => false,
        }
    }

    pub(super) fn finish(&mut self, commit: bool) {
        self.copying = Default::default();
        if !commit {
            self.shared = Default::default();
        }
        if commit {
            if self
                .current
                .values()
                .any(|t| t.action != OnCommit::Preserve)
            {
                Arc::make_mut(&mut self.current).retain(|_, t| match t.action {
                    OnCommit::Drop => false,
                    OnCommit::Delete => {
                        if !t.rows.is_empty() {
                            *t = Arc::new(Table {
                                fields: t.fields.clone(),
                                constraint: t.constraint,
                                action: t.action,
                                generation: t.generation,
                                rows: Vec::new(),
                                versions: Default::default(),
                                _credit: t._credit.clone(),
                            });
                        }
                        true
                    }
                    OnCommit::Preserve => true,
                });
            }
            self.committed = self.current.clone();
        } else {
            self.current = self.committed.clone();
        }
    }
}

impl Session {
    pub(crate) fn attach_embedded_pool(&mut self, pool: &Arc<Semaphore>) {
        self.temp.embedded = Arc::downgrade(pool);
    }

    pub(crate) fn monitoring_credit(&self) -> Result<Arc<OwnedSemaphorePermit>, Diagnostic> {
        // At most 256 lock rows with 17 Scalars, 3 strings and a row header
        // each. Allow another 128 KiB for the bounded name set and OID map.
        // 128 activity rows with 22 Scalars and 256-byte queries fit as well.
        self.temp
            .pool
            .clone()
            .ok_or_else(|| error("53300", "monitoring pool unavailable"))?
            .try_acquire_many_owned(512 * 1024)
            .map(Arc::new)
            .map_err(|_| error("53300", "monitoring snapshot memory exhausted"))
    }

    pub fn set_temp_pool(&mut self, pool: Arc<Semaphore>) {
        self.temp.pool = Some(pool);
    }

    pub fn private_relation(&self, name: &str) -> bool {
        self.temp.has(name)
            && self
                .temp
                .heap
                .upgrade()
                .is_some_and(|heap| self.temp.resolves(&heap.lock().unwrap(), self, name))
    }

    /// The listener must never acquire shared relation or row locks for a
    /// private name, even when it shadows a permanent relation.
    pub fn private_statement(&self, request: &sql::Query) -> bool {
        (!self.temp.current.is_empty() || self.configured_path().split(',').any(|s| s == "pg_temp"))
            && sql::parse(request.text()).is_ok_and(|s| {
                self.temp.heap.upgrade().is_some_and(|heap| {
                    self.temp
                        .handles(&heap.lock().unwrap(), self, request.text(), &s.statement)
                })
            })
    }
}

fn charge(bytes: &mut usize, row: &[Scalar]) -> Result<(), Diagnostic> {
    *bytes += std::mem::size_of_val(row) + row.iter().map(sql::typed::bytes).sum::<usize>();
    if *bytes > 256 * 1024 {
        return Err(error("54000", "local table budget exceeded"));
    }
    Ok(())
}

impl Table {
    // All edits in the private image belong to the same next publication.
    fn next_revision(&self) -> usize {
        self.generation + 1
    }

    pub(super) fn validate(&self) -> Result<(), Diagnostic> {
        self.validate_image(true)
    }
    pub(super) fn validate_image(&self, check_keys: bool) -> Result<(), Diagnostic> {
        if self.rows.len() > 4096 {
            return Err(error("54000", "too many local rows"));
        }
        let mut bytes = 0;
        let mut keys = BTreeSet::new();
        for row in &self.rows {
            charge(&mut bytes, row)?;
            if let Some(kind) = self.constraint.filter(|_| check_keys) {
                let key = &row[secondary::column(&self.fields).unwrap()];
                if *key == Scalar::Null {
                    if kind == Constraint::Primary {
                        return Err(error("23502", "null primary key"));
                    }
                } else if !keys.insert(key) {
                    return Err(error("23505", "duplicate key"));
                }
            }
        }
        Ok(())
    }
}

pub(super) struct Change {
    result: Output,
    shared: Option<(Relation, Arc<Table>)>,
    edit: Option<(String, Option<Table>)>,
}

impl Change {
    pub(super) fn apply(self, core: &Core, session: &mut Session, request: &sql::Query) -> Output {
        if !matches!(request.phase, sql::Phase::Describe)
            && let Some((key, value)) = self.edit
        {
            let storage = &mut session.temp;
            storage.heap = Arc::downgrade(&core.heap);
            storage.epoch = session.admission;
            if let Some((id, base)) = self.shared {
                storage.shared.stage(id, base, value.unwrap());
                return self.result;
            }
            let tables = Arc::make_mut(&mut storage.current);
            if let Some(table) = value {
                storage.generation = storage.generation.max(table.generation);
                tables.insert(key, Arc::new(table));
            } else {
                tables.remove(&key);
            }
            if matches!(session.transaction.state, State::Idle) {
                storage.finish(true);
            }
        }
        self.result
    }
}

impl Heap {
    pub(super) fn local(
        &self,
        session: &Session,
        request: &sql::Query,
        stmt: Statement,
    ) -> Result<Bound, Diagnostic> {
        self.local_image(session, request, stmt, None)
    }

    pub(super) fn local_image(
        &self,
        session: &Session,
        request: &sql::Query,
        stmt: Statement,
        shared: Option<(Relation, Arc<Table>)>,
    ) -> Result<Bound, Diagnostic> {
        let sql = request.text();
        let storage = &session.temp;
        let schema = self.schema_lookup(session);
        let context = BindContext::new(request.inputs(), &schema);
        let describe = matches!(request.phase, sql::Phase::Describe);
        let mut result = Output::empty();
        let source = |t: sql::Span| match &shared {
            Some((_, table)) => Ok(table.as_ref()),
            None => storage.source(&sql[t]),
        };
        let set = |t: sql::Span, table: Table| {
            if let Some((id, base)) = &shared {
                if !describe {
                    storage.shared.check(self, storage, *id, base, &table)?;
                }
                return Ok(Some((String::new(), Some(table))));
            }
            let key = name(&sql[t])
                .ok_or_else(|| error("42P16", "temporary table requires a private schema"))?;
            if !describe {
                table.validate()?;
            }
            Ok::<_, Diagnostic>(Some((key, Some(table))))
        };
        let edit = match stmt {
            Statement::Temporary(t, fields, constraint, action) => {
                if storage.has(&sql[t.clone()]) {
                    return Err(error("42P07", "table already exists"));
                }
                if storage.current.len() >= 16 {
                    return Err(error("54000", "too many temporary tables"));
                }
                unique::descriptor(&fields, None, constraint)?;
                result.tag = "CREATE TABLE".into();
                set(
                    t,
                    Table {
                        _credit: storage.reserve()?,
                        fields,
                        constraint,
                        action,
                        rows: vec![],
                        versions: Default::default(),
                        generation: storage.generation + 1,
                    },
                )?
            }
            Statement::Drop(t) => {
                result.tag = "DROP TABLE".into();
                Some((name(&sql[t]).unwrap(), None))
            }
            Statement::Insert(t, cols, values) => {
                let credit = storage.reserve()?;
                let mut table = source(t.clone())?.clone();
                table._credit = credit;
                let (row, _) = sql::typed::insert(context, &table.fields, cols, values, &[], None)?;
                if shared.is_some() {
                    table.versions.insert(table.next_revision());
                }
                table.rows.push(row);
                result.tag = "INSERT 0 1".into();
                set(t, table)?
            }
            Statement::Update(t, update) => {
                let original = source(t.clone())?;
                let delete = update.delete;
                let (mut plan, _) = update.bind(context, &original.fields, None, None)?;
                if request.context.probe && shared.is_some() {
                    let mut selected = Vec::new();
                    for (i, row) in original.rows.iter().enumerate() {
                        if plan.matches(row)? {
                            selected.push(original.versions.rows[i].id);
                        }
                    }
                    result.continuation.candidates = crate::execution::Candidates::local(selected);
                    return Ok(Bound::Local(Box::new(Change {
                        result,
                        edit: None,
                        shared: None,
                    })));
                }
                let credit = storage.reserve()?;
                let mut table = original.clone();
                table._credit = credit;
                let mut affected = 0;
                let mut bytes = 0;
                if !describe {
                    let key = table
                        .constraint
                        .and_then(|_| secondary::column(&table.fields));
                    let mut keys = BTreeSet::new();
                    if let Some(i) = key {
                        if let Some((id, source)) = &shared {
                            let latest = storage.shared.key_source(self, storage, *id, source)?;
                            keys.extend(latest.rows.iter().map(|r| r[i].clone()));
                        } else {
                            keys.extend(table.rows.iter().map(|r| r[i].clone()));
                        }
                    }
                    table.versions.rows.clear();
                    let selection = request
                        .context
                        .candidates
                        .as_ref()
                        .and_then(|c| c.local_ids());
                    for (position, row) in std::mem::take(&mut table.rows).into_iter().enumerate() {
                        let stamp = shared.as_ref().map(|_| original.versions.rows[position]);
                        let excluded = stamp
                            .zip(selection)
                            .is_some_and(|(s, ids)| ids.binary_search(&s.id).is_err());
                        if excluded || !plan.matches(&row)? {
                            table.rows.push(row);
                            table.versions.rows.extend(stamp);
                            continue;
                        }
                        affected += 1;
                        if !delete {
                            let replacement = plan.project(&row)?.unwrap();
                            charge(&mut bytes, &replacement)?;
                            if let Some(i) = key {
                                if let (Some((id, source)), Some(stamp)) = (&shared, stamp) {
                                    storage.shared.check_target(self, *id, source, stamp)?;
                                }
                                keys.remove(&row[i]);
                                if replacement[i] != Scalar::Null
                                    && !keys.insert(replacement[i].clone())
                                {
                                    return Err(error("23505", "duplicate key"));
                                }
                            }
                            if let Some(mut stamp) = stamp {
                                stamp.revision = table.next_revision();
                                table.versions.rows.push(stamp);
                            }
                            table.rows.push(replacement);
                        }
                    }
                }
                let verb = if delete { "DELETE" } else { "UPDATE" };
                result.tag = format!("{verb} {affected}");
                if affected == 0 && shared.is_some() {
                    None
                } else {
                    set(t, table)?
                }
            }
            Statement::Scan(Some(t), select) => {
                let table = source(t.clone())?;
                let prefix = sql::relation_parts(&sql[t]).1;
                let mut fields = table.fields.clone();
                for f in &mut fields {
                    f.name = format!("{prefix}.{}", f.name);
                }
                let plan = select.bind(context, &fields)?;
                result.relations.push(shared.as_ref().map_or_else(
                    || Relation(session.database, usize::MAX - table.generation),
                    |(id, _)| *id,
                ));
                result.fields = plan.output.clone();
                if !describe {
                    result.tag = "SELECT".into();
                    result.set_order(&plan, &[]);
                    result.temp_credit = Some(storage.reserve()?);
                    result.rows = Rows::View(None, Box::new(plan), table.rows.clone().into_iter());
                }
                None
            }
            _ => return Err(error("0A000", "unsupported temporary table operation")),
        };
        Ok(Bound::Local(Box::new(Change {
            result,
            edit,
            shared,
        })))
    }
}

#[test]
fn temporary_image_budget_includes_slots_and_variable_payloads() {
    let mut bytes = 0;
    let row = [Scalar::Text("x".repeat(1024)), Scalar::Bytea(vec![0; 128])];
    charge(&mut bytes, &row).unwrap();
    let used = std::mem::size_of_val(&row) + 1152;
    assert_eq!(bytes, used);
    let remaining = 262144 - used - std::mem::size_of::<Scalar>();
    charge(&mut bytes, &[Scalar::Bytea(vec![0; remaining])]).unwrap();
    assert_eq!(bytes, 262144);
    assert_eq!(
        charge(&mut bytes, &[Scalar::Null]).unwrap_err().code,
        "54000"
    );
}

#[test]
fn temporary_row_limit_is_inclusive() {
    let pool = Arc::new(Semaphore::new(IMAGE as usize));
    let mut table = Table {
        _credit: Arc::new(pool.try_acquire_many_owned(IMAGE).unwrap()),
        fields: vec![sql::Field {
            name: "v".into(),
            ty: sql::Type::Int4,
        }],
        rows: vec![vec![Scalar::Integer(1)]; 4096],
        versions: Default::default(),
        constraint: None,
        action: OnCommit::Preserve,
        generation: 1,
    };
    table.validate().unwrap();
    table.rows.push(vec![Scalar::Integer(2)]);
    assert_eq!(table.validate().unwrap_err().code, "54000");
}

#[test]
fn temporary_portal_ids_grow_down_from_the_top_of_the_relation_space() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = crate::Database::open(dir.path()).unwrap();
    for generation in 1..=3 {
        db.execute("create temp table t(v int)").unwrap();
        let scan = db.execute("select v from t").unwrap();
        assert_eq!(scan.relations[0].1, usize::MAX - generation);
        db.execute("drop table t").unwrap();
    }
}
