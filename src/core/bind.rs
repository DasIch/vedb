use super::*;
pub(super) enum Bound {
    Local(Box<temp::Change>),
    Copy(Box<Bound>, usize, Option<Arc<CopySource>>),
    Keys(Vec<(usize, i64)>),
    Probe(sql::Mode, Vec<update::Home>),
    Reserve(Relation, i64, i64),
    Lock,
    SearchPath(sql::SearchPath),
    SetParameter(sql::settings::Change),
    Timeout(u32, bool),
    Zone(Option<chrono_tz::Tz>, bool),
    ResetTimeout,
    ShowTimeout,
    HeapStats,
    AppliedIndex,
    LastCommit,
    Begin(sql::Isolation),
    Savepoint(sql::Savepoint),
    Commit(unlogged::Pending),
    Rollback,
    Database(namespace::Change),
    Catalog(Change),
    Rewrite(Change, Vec<update::Home>),
    Empty,
    Scalar(sql::Value, String),
    Setting(&'static str, &'static str),
    Update(update::Write),
    Insert(usize, buffer::Pin, tuple::Encoded, overflow::Staged),
    Join(Box<join::Logical>),
    Point(
        Relation,
        Option<update::Home>,
        Vec<sql::Field>,
        Option<Vec<i64>>,
        RewriteVisibility,
        sql::typed::Plan,
    ),
    Scan(
        Relation,
        usize,
        buffer::Pin,
        Vec<sql::Field>,
        Option<Vec<i64>>,
        RewriteVisibility,
        sql::typed::Plan,
    ),
    Metadata(
        Vec<sql::Field>,
        Vec<sql::Row>,
        bool,
        Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    ),
    View(sql::View, sql::typed::Plan),
    Single(sql::typed::Plan),
}

impl Heap {
    pub(super) fn schema_lookup<'a>(&'a self, session: &'a Session) -> impl Fn(&str) -> bool + 'a {
        move |name| {
            matches!(name, "public" | "information_schema")
                || self
                    .lookup(
                        session.database,
                        &format!(".{name}"),
                        session.transaction.state.writer(),
                    )
                    .is_some()
        }
    }

    pub(super) fn bind(
        &mut self,
        session: &Session,
        request: &sql::Query,
        syntax: sql::Syntax,
        values_state: &mut sequence::Values,
        index: u64,
    ) -> Result<Bound, Diagnostic> {
        let query = &request.sql;
        let database = session.database;
        let error = |code, message| sql::diagnostic(query, &syntax.span, code, message);
        let owner = session.transaction.state.writer();
        let lookup = |heap: &Self, table: sql::Span, usage: Usage| {
            let binding = heap
                .resolve_relation(session, &query[table.clone()])
                .map(|(_, b)| b)
                .ok_or_else(|| sql::diagnostic(query, &table, "42P01", "unknown table"))?
                .clone();
            if binding.descriptor.starts_with("!@0/") {
                return Err(error("42809", "not a table"));
            }
            if binding.descriptor.starts_with("!L") && session.replica {
                return Err(error("0A000", "cannot access unlogged table on replica"));
            }
            if !heap.permits(session, &binding, usage) {
                return Err(access::denied("permission denied for table"));
            }
            Ok(binding)
        };
        let private = session
            .temp
            .handles(self, session, query, &syntax.statement);
        let mut resolve = |table, usage: Usage| {
            let binding = lookup(self, table, usage)?;
            let ids = &self.tables[&binding.relation];
            let id = *ids.last().unwrap();
            let last = self
                .pages
                .pin(database, id, matches!(usage, Usage::Read) && ids.len() > 1)
                .map_err(storage_error)?;
            Ok((
                id,
                ids.len(),
                last,
                self.rewrite_visibility(&binding, session),
                binding,
            ))
        };
        Ok(match syntax.statement {
            Statement::Commit => Bound::Commit(
                if session.status() == b'T' && !matches!(request.phase, sql::Phase::Describe) {
                    session.temp.shared.prepare(self, &session.temp)?
                } else {
                    Default::default()
                },
            ),
            Statement::Rollback => Bound::Rollback,
            Statement::Savepoint(action) => {
                if !matches!(request.phase, sql::Phase::Describe) {
                    if session.status() == b'I' {
                        return Err(error("25P01", "savepoint requires a transaction block"));
                    }
                    if session.status() == b'E' && !matches!(action, sql::Savepoint::Rollback(_)) {
                        return Err(error("25P02", "current transaction is aborted"));
                    }
                    match &action {
                        sql::Savepoint::Create(_) if session.savepoint_depth() >= 16 => {
                            return Err(error("54000", "too many savepoints"));
                        }
                        sql::Savepoint::Rollback(name) | sql::Savepoint::Release(name)
                            if !session
                                .transaction
                                .savepoints
                                .iter()
                                .any(|s| s.name == *name) =>
                        {
                            return Err(error("3B001", "savepoint does not exist"));
                        }
                        _ => (),
                    }
                }
                Bound::Savepoint(action)
            }
            Statement::Empty => Bound::Empty,
            _ if matches!(session.transaction.state, State::Failed(_)) => {
                return Err(error("25P02", "current transaction is aborted"));
            }
            Statement::SetParameter(change) => Bound::SetParameter(change),
            Statement::ShowParameter(key) => {
                let (name, value) = key.show(
                    session
                        .transaction
                        .settings
                        .parameters
                        .unwrap_or(session.parameters),
                );
                Bound::Setting(name, value)
            }
            Statement::SearchPath(path) => Bound::SearchPath(path),
            Statement::Schema(_)
            | Statement::Database(..)
            | Statement::Access(..)
            | Statement::Drop(..)
            | Statement::Collation(..)
            | Statement::Alter(..)
            | Statement::Rename(..)
            | Statement::Unlogged(..)
            | Statement::Temporary(..)
            | Statement::CopyFromTemp(..)
            | Statement::Create(..)
            | Statement::Range(..)
            | Statement::Partition(..)
            | Statement::Sequence(_, true)
            | Statement::Update(..)
            | Statement::Insert(..)
                if session.replica =>
            {
                return Err(error("25006", "cannot write in a read-only transaction"));
            }
            Statement::CopyFromTemp(target, cols, source) => {
                let shared = if request.context.private_source
                    || session.temp.resolves(self, session, &query[source.clone()])
                {
                    None
                } else {
                    let binding = lookup(self, source.clone(), Usage::Read)?;
                    if !binding.descriptor.starts_with("!L") {
                        return Err(error("0A000", "copy requires temporary or unlogged source"));
                    }
                    let id = binding.relation;
                    if let Some(pin) = request
                        .context
                        .candidates
                        .as_ref()
                        .and_then(|c| c.copy_source())
                    {
                        if pin.id != id
                            || pin.epoch != session.admission
                            || !std::ptr::eq(session.temp.copying.as_ptr(), Arc::as_ptr(pin))
                        {
                            return Err(error("40001", "unlogged source changed"));
                        }
                        Some(pin.clone())
                    } else if request.context.update_count.is_some_and(|n| n > 0) {
                        return Err(error("40001", "unlogged source changed"));
                    } else {
                        Some(Arc::new(CopySource {
                            id,
                            epoch: session.admission,
                            table: self.shared_source(session, &binding)?,
                        }))
                    }
                };
                let table = match &shared {
                    Some(pin) => pin.table.as_ref(),
                    None => session.temp.source(&query[source])?,
                };
                if session.temp.resolves(self, session, &query[target.clone()])
                    || self
                        .resolve_relation(session, &query[target.clone()])
                        .is_some_and(|(_, b)| b.descriptor.starts_with("!L"))
                {
                    return Err(error("0A000", "expected permanent copy destination"));
                }
                let len = table.rows.len();
                let offset = request.context.update_count.unwrap_or(0);
                let exprs = table
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let value = table
                            .rows
                            .get(offset)
                            .map_or(sql::Scalar::Null, |row| row[i].clone());
                        sql::typed::Expr::Literal(value, Some(f.ty))
                    })
                    .collect();
                let stmt = sql::Syntax {
                    span: syntax.span,
                    statement: Statement::Insert(target, cols, exprs),
                };
                if request.context.probe
                    || len == 0
                    || matches!(request.phase, sql::Phase::Describe)
                {
                    let mut check = request.clone();
                    check.phase = sql::Phase::Describe;
                    self.bind(session, &check, stmt, values_state, index)?;
                    if request.context.probe {
                        let probe = Bound::Probe(sql::Mode::RowExclusive, vec![]);
                        return Ok(Bound::Copy(Box::new(probe), len, shared));
                    }
                    if matches!(request.phase, sql::Phase::Describe) {
                        return Ok(Bound::Empty);
                    }
                    return Ok(Bound::Copy(Box::new(Bound::Empty), 0, None));
                }
                let inner = self.bind(session, request, stmt, values_state, index)?;
                if matches!(inner, Bound::Insert(..)) {
                    Bound::Copy(Box::new(inner), len, shared)
                } else {
                    inner
                }
            }
            stmt @ Statement::Temporary(..) => return self.local(session, request, stmt),
            Statement::Unlogged(..) if private => {
                return Err(error(
                    "42P16",
                    "cannot create unlogged table in temporary schema",
                ));
            }
            Statement::Create(t, fields, seq, constraint) if private => {
                if seq.is_some() || constraint == Some(sql::Constraint::Ascii) {
                    return Err(error(
                        "0A000",
                        "temporary identity and collated keys unsupported",
                    ));
                }
                return self.local(
                    session,
                    request,
                    Statement::Temporary(t, fields, constraint, sql::OnCommit::Preserve),
                );
            }
            stmt if private => {
                return self.local(session, request, stmt);
            }
            Statement::Alter(t, op) => return self.alter(session, request, &query[t], op, index),
            Statement::Collation(t, edit) => {
                return self.edit_collation(session, request, &query[t], edit);
            }
            Statement::Lock(table, mode, _) => {
                if !matches!(request.phase, sql::Phase::Describe) {
                    if session.status() == b'T' && !session.permits_table_lock(mode) {
                        return Err(error(
                            "25006",
                            "cannot acquire this lock in a read-only transaction",
                        ));
                    }
                    if session.status() != b'T' || !request.context.granted {
                        return Err(error(
                            "25P01",
                            "LOCK TABLE can only be used in transaction blocks",
                        ));
                    }
                }
                let (_, _, _, _, binding) = resolve(table, Usage::Lock(mode))?;
                // Listener keys identify one spelling. An explicit lock must
                // cover both parent-routed writes and direct child reads.
                if partition::descriptor(&binding.descriptor) {
                    return Err(error(
                        "0A000",
                        "explicit locks on partitioned tables and their children are unsupported",
                    ));
                }
                Bound::Lock
            }
            Statement::Blockers(_) => {
                Bound::Scalar(sql::Value::Text(String::new()), "vedb_blocking_pids".into())
            }
            Statement::Zone(zone, local) => Bound::Zone(zone, local),
            Statement::ShowIsolation => Bound::Setting(
                "transaction_isolation",
                match session.transaction.isolation {
                    sql::Isolation::ReadCommitted => "read committed",
                    sql::Isolation::ReadUncommitted => "read uncommitted",
                    sql::Isolation::RepeatableRead => "repeatable read",
                },
            ),
            Statement::ShowZone => Bound::Setting("TimeZone", request.zone.name()),
            Statement::ResetTimeout => Bound::ResetTimeout,
            Statement::Timeout(ms, local) => Bound::Timeout(ms, local),
            Statement::ShowTimeout => Bound::ShowTimeout,
            Statement::Begin(level) => Bound::Begin(level),
            Statement::AppliedIndex => Bound::AppliedIndex,
            Statement::HeapStats => Bound::HeapStats,
            Statement::LastCommit => Bound::LastCommit,
            Statement::Parameter(span, cast) => Bound::Single(sql::typed::Plan::parameter(
                request.inputs().parameter(span)?,
                cast,
            )),
            Statement::Sequence(name, next) => {
                let id = self.sequence(session, &name)?;
                let seq = &self.sequences[&id];
                let value = if matches!(request.phase, sql::Phase::Describe) {
                    0
                } else if next {
                    let Some(value) = values_state.next(id, seq)? else {
                        let (first, last) = seq.reservation().unwrap();
                        return Ok(Bound::Reserve(id, first, last));
                    };
                    value
                } else {
                    values_state.current(id)?
                };
                Bound::Scalar(
                    sql::Value::Bigint(value),
                    if next { "nextval" } else { "currval" }.into(),
                )
            }
            Statement::Scalar(expression) => {
                let (value, alias) =
                    expression.evaluate(query, matches!(request.phase, sql::Phase::Describe))?;
                Bound::Scalar(value, alias)
            }
            Statement::Setting(name, value) => Bound::Setting(name, value),
            Statement::Metadata(plan) => {
                let allocate = std::cell::Cell::new(false);
                let credit = if !matches!(request.phase, sql::Phase::Describe)
                    && plan
                        .select
                        .as_ref()
                        .is_some_and(|s| s.windowed_attributes())
                {
                    session.temp.catalog_credit()?
                } else {
                    None
                };
                let budget = credit.as_ref().map_or(96 * 1024, |c| c.num_permits());
                let rows = self.metadata(session, request, &plan, index, &allocate, budget)?;
                Bound::Metadata(plan.fields, rows, allocate.get(), credit)
            }
            Statement::View(view, select) => Bound::View(
                view,
                select.bind(
                    sql::typed::BindContext::new(request.inputs(), &self.schema_lookup(session)),
                    &view.fields(),
                )?,
            ),
            Statement::Join(join) => {
                let source = |span: sql::Span| -> Result<_, Diagnostic> {
                    let (_, pages, last, visibility, binding) = resolve(span.clone(), Usage::Read)?;
                    if binding.descriptor.starts_with("!L") {
                        return Err(error("0A000", "unlogged joins unsupported"));
                    }
                    if binding.descriptor.starts_with("!B") {
                        return Err(error(
                            "0A000",
                            "joins on individual partitions are unsupported",
                        ));
                    }
                    if binding.descriptor.starts_with("!C") {
                        return Err(error("0A000", "joins on collated keys are unsupported"));
                    }
                    Ok(join::Source {
                        defaults: binding.defaults(),
                        visibility,
                        relation: binding.relation,
                        fields: tuple::fields(&binding.descriptor).map_err(storage_error)?,
                        pages,
                        last_count: count(&last),
                        name: sql::relation_parts(&query[span]).1.to_ascii_lowercase(),
                    })
                };
                let sources = join
                    .tables
                    .iter()
                    .cloned()
                    .map(source)
                    .collect::<Result<Vec<_>, _>>()?;
                let analyze = join.analyze;
                let (keys, plan) = join.bind(
                    sql::typed::BindContext::new(request.inputs(), &self.schema_lookup(session)),
                    &sources
                        .iter()
                        .map(|s| s.fields.as_slice())
                        .collect::<Vec<_>>(),
                )?;
                Bound::Join(Box::new(join::Logical {
                    sources,
                    keys,
                    plan,
                    analyze,
                }))
            }
            Statement::Scan(None, select) => Bound::Single(select.bind(
                sql::typed::BindContext::new(request.inputs(), &self.schema_lookup(session)),
                &[],
            )?),
            Statement::Scan(Some(t), select) => {
                let name = sql::relation_parts(&query[t.clone()]).1;
                let locking = select.key_share;
                if locking && session.replica {
                    return Err(error(
                        "25006",
                        "cannot execute SELECT FOR KEY SHARE in a read-only transaction",
                    ));
                }
                let usage = if locking { Usage::Update } else { Usage::Read };
                let binding = lookup(self, t.clone(), usage)?;
                if binding.descriptor.starts_with("!L") {
                    if locking {
                        return Err(error("0A000", "unlogged key share unsupported"));
                    }
                    return self.shared_image(
                        session,
                        request,
                        &binding,
                        Statement::Scan(Some(t), select),
                    );
                }
                let (binding, bound) = self.partition_binding(session, &binding)?;
                let mut fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
                // Use the same qualified input layout as join binding.
                for field in &mut fields {
                    field.name = format!("{name}.{}", field.name);
                }
                let mut plan = select.bind(
                    sql::typed::BindContext::new(request.inputs(), &self.schema_lookup(session)),
                    &fields,
                )?;
                self.prune(session, &binding, bound, &fields, &mut plan);
                self.text_scan(&binding, session, &mut plan)?;
                if locking && !matches!(request.phase, sql::Phase::Describe) {
                    if request.context.probe {
                        // A selection probe evaluates only the filter. Decode
                        // the complete input tuple even for narrow projections.
                        let mut probe = plan;
                        probe.output = fields;
                        let write = self.update(&binding, session, request, probe, false, index)?;
                        return Ok(Bound::Probe(sql::Mode::RowShare, write.homes));
                    }
                    let Some(locked) = &request.context.candidates else {
                        return Err(error("0A000", "KEY SHARE requires a row lock manager"));
                    };
                    if let Some(snapshot) = self
                        .rewrite_visibility(&binding, session)
                        .pin(session.transaction.snapshot.as_deref())
                        && locked.as_slice().iter().any(|&home| {
                            self.version(home, owner, snapshot.frontier, u64::MAX)
                                != self.version(home, owner, u64::MAX, u64::MAX)
                        })
                    {
                        return Err(error(
                            "40001",
                            "could not serialize access due to concurrent update",
                        ));
                    }
                }
                let ids = &self.tables[&binding.relation];
                if !locking
                    && plan.partitions.is_none()
                    && unique::constraint(&binding.descriptor) == Some(sql::Constraint::Primary)
                    && let Some(column) = secondary::column(&fields)
                    && let Some(key) = plan.point_key(column)
                    && let Some(home) = self.secondary.point(ids, key)
                {
                    Bound::Point(
                        binding.relation,
                        home,
                        fields,
                        binding.defaults(),
                        self.rewrite_visibility(&binding, session),
                        plan,
                    )
                } else {
                    let last = self
                        .pages
                        .pin(database, *ids.last().unwrap(), ids.len() > 1)
                        .map_err(storage_error)?;
                    Bound::Scan(
                        binding.relation,
                        ids.len(),
                        last,
                        fields,
                        binding.defaults(),
                        self.rewrite_visibility(&binding, session),
                        plan,
                    )
                }
            }
            Statement::Update(t, update) => {
                let (_, _, last, _, binding) = resolve(t.clone(), Usage::Update)?;
                if binding.descriptor.starts_with("!L") {
                    return self.shared_image(
                        session,
                        request,
                        &binding,
                        Statement::Update(t, update),
                    );
                }
                if binding.descriptor.starts_with("!B") {
                    return Err(error("0A000", "update through the partitioned parent"));
                }
                drop(last);
                let fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
                let identity = self
                    .sequences
                    .get(&binding.relation)
                    .and_then(|s| s.definition.identity);
                let delete = update.delete;
                let constraint = unique::constraint(&binding.descriptor);
                let key_column = if binding.descriptor.starts_with("!C") {
                    Some(0)
                } else {
                    constraint.and_then(|_| secondary::column(&fields))
                };
                let (mut plan, assigns_key) = update.bind(
                    sql::typed::BindContext::new(request.inputs(), &self.schema_lookup(session)),
                    &fields,
                    identity,
                    key_column,
                )?;
                self.prune(session, &binding, None, &fields, &mut plan);
                if matches!(request.phase, sql::Phase::Describe) {
                    Bound::Empty
                } else {
                    if let Some((state, _)) = collation::State::split(&binding.descriptor) {
                        state.compare(&mut plan)?;
                    }
                    let write = self.update(&binding, session, request, plan, delete, index)?;
                    if !request.context.probe && binding.descriptor.starts_with("!C") {
                        let changes = write
                            .homes
                            .iter()
                            .enumerate()
                            .map(|(i, &home)| {
                                let value = if delete {
                                    sql::Scalar::Null
                                } else {
                                    tuple::decode(&write.page, i, &fields, |_, ty, r| {
                                        write.staged.resolve(&self.overflow, ty, r)
                                    })
                                    .map_err(storage_error)?
                                    .remove(0)
                                };
                                Ok((Some(home), value))
                            })
                            .collect::<Vec<_>>();
                        if let Some(wait) = self.text_write(&binding, session, request, changes)? {
                            return Ok(wait);
                        }
                    }
                    if request.context.probe {
                        let mode = if delete || assigns_key {
                            sql::Mode::Exclusive
                        } else {
                            sql::Mode::ShareUpdateExclusive
                        };
                        return Ok(Bound::Probe(mode, write.homes));
                    }
                    if let Some(kind) = constraint
                        && let Some(wait) =
                            self.enforce(&binding, session, request, kind, &fields, &write.keys)?
                    {
                        return Ok(wait);
                    }
                    Bound::Update(write)
                }
            }
            Statement::Insert(t, cols, values) => {
                let (id, _, last, _, binding) = resolve(t.clone(), Usage::Insert)?;
                if binding.descriptor.starts_with("!L") {
                    return self.shared_image(
                        session,
                        request,
                        &binding,
                        Statement::Insert(t, cols, values),
                    );
                }
                if binding.descriptor.starts_with("!B") {
                    return Err(error("0A000", "insert through the partitioned parent"));
                }
                let fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
                let seq = self.sequences.get(&binding.relation);
                let identity = seq.and_then(|s| s.definition.identity);
                let (mut row, generate) = sql::typed::insert(
                    sql::typed::BindContext::new(request.inputs(), &self.schema_lookup(session)),
                    &fields,
                    cols,
                    values,
                    binding.defaults().as_deref().unwrap_or_default(),
                    identity,
                )?;
                if generate && !matches!(request.phase, sql::Phase::Describe) {
                    let seq = seq.unwrap();
                    // A key grant resumes this same INSERT. The session
                    // cannot evaluate another statement during its wait.
                    let issued = if request
                        .context
                        .unique_keys
                        .first()
                        .is_some_and(|(id, _)| *id == binding.relation.1)
                    {
                        Some(values_state.current(binding.relation)?)
                    } else {
                        values_state.next(binding.relation, seq)?
                    };
                    let Some(value) = issued else {
                        let (first, last) = seq.reservation().unwrap();
                        return Ok(Bound::Reserve(binding.relation, first, last));
                    };
                    row[identity.unwrap().0] = sql::Scalar::Integer(value);
                }
                if !matches!(request.phase, sql::Phase::Describe) {
                    self.route(session, &binding, &fields, &row)?;
                }
                if !matches!(request.phase, sql::Phase::Describe)
                    && let Some(kind) = unique::constraint(&binding.descriptor)
                {
                    let col = secondary::column(&fields).unwrap();
                    let key = secondary::key(&row[col]);
                    if let Some(wait) = self.enforce(
                        &binding,
                        session,
                        request,
                        kind,
                        &fields,
                        &[(None, None, Some(key))],
                    )? {
                        return Ok(wait);
                    }
                }
                if !matches!(request.phase, sql::Phase::Describe)
                    && binding.descriptor.starts_with("!C")
                    && let Some(wait) =
                        self.text_write(&binding, session, request, [Ok((None, row[0].clone()))])?
                {
                    return Ok(wait);
                }
                let mut staged = overflow::Staged::new(index);
                // Never append a wider tuple to an old (or rolled-back) layout.
                let (id, last) = if name(&last, 74).map_err(storage_error)? != binding.descriptor
                    && !binding.descriptor.starts_with("!C")
                {
                    (
                        self.pages.len(),
                        Arc::new(catalog::empty_page(
                            index,
                            name(&last, 10).map_err(storage_error)?,
                            &binding.descriptor,
                        )),
                    )
                } else {
                    (id, last)
                };
                let bytes = tuple::Encoded::encode(&last, &fields, row, &mut staged, &[])?;
                self.overflow.admit(&staged)?;
                if binding.descriptor.starts_with("!C") && !bytes.fits(&last) {
                    self.check_text_capacity(binding.relation)?;
                }
                Bound::Insert(id, last, bytes, staged)
            }
            Statement::Database(t, create) => Bound::Database(self.namespaces.bind(
                session,
                query[t].to_ascii_lowercase(),
                create,
            )?),
            Statement::Schema(t) => {
                let schema = query[t].to_ascii_lowercase();
                let after = format!(".{schema}");
                if schema == "public" || self.lookup(database, &after, owner).is_some() {
                    return Err(error("42P06", "schema already exists"));
                }
                if schema.starts_with("pg_") {
                    return Err(error("42939", "reserved schema name"));
                }
                if after.len() > 63 {
                    return Err(error("54000", "schema key too long"));
                }
                Bound::Catalog(Change {
                    relation: Relation(database, self.pages.len()),
                    edit: session.role.map(Edit::Owner),
                    expected_version: 0,
                    before: String::new(),
                    after,
                    descriptor: "schema".into(),
                })
            }
            Statement::Unlogged(ref t, ..)
            | Statement::Partition(ref t, ..)
            | Statement::Range(ref t, ..)
            | Statement::Create(ref t, ..) => {
                let after = self.creation_key(session, &query[t.clone()])?;
                if self.lookup(database, &after, owner).is_some() {
                    return Err(sql::diagnostic(query, t, "42P07", "table already exists"));
                }
                let descriptor = match syntax.statement {
                    Statement::Create(_, c, seq, constraint) => {
                        unique::descriptor(&c, seq, constraint)?
                    }
                    Statement::Unlogged(_, c, constraint) => {
                        format!("!L{}", unique::descriptor(&c, None, constraint)?)
                    }
                    Statement::Range(_, c, constraint) => {
                        format!("!R{}", unique::descriptor(&c, None, constraint)?)
                    }
                    Statement::Partition(_, parent, low, high) => {
                        self.partition_layout(session, &query[parent], low, high)?
                    }
                    _ => unreachable!(),
                };
                if descriptor.len() > 63 {
                    return Err(error("54000", "table descriptor exceeds 63 bytes"));
                }
                Bound::Catalog(Change {
                    relation: Relation(database, self.pages.len()),
                    edit: session.role.map(Edit::Owner),
                    expected_version: 0,
                    before: String::new(),
                    after,
                    descriptor,
                })
            }
            Statement::Access(access) => {
                let (table, binding) = self
                    .resolve_relation(session, &query[access.table.clone()])
                    .ok_or_else(|| {
                        sql::diagnostic(query, &access.table, "42P01", "unknown table")
                    })?;
                if binding.descriptor.starts_with("!@0/") {
                    return Err(error("42809", "not a table"));
                }
                Bound::Catalog(Change {
                    relation: binding.relation,
                    expected_version: binding.version,
                    before: table.clone(),
                    after: table,
                    descriptor: binding.descriptor.clone(),
                    edit: Some(binding.edit(session, request, access)?),
                })
            }
            Statement::Rename(ref t, _) | Statement::Drop(ref t) => {
                let (before, binding) = self
                    .resolve_relation(session, &query[t.clone()])
                    .ok_or_else(|| sql::diagnostic(query, t, "42P01", "unknown table"))?;
                if binding.descriptor.starts_with("!@0/") {
                    return Err(error("42809", "not a table"));
                }
                binding.check_owner(session)?;
                if partition::descriptor(&binding.descriptor) {
                    return Err(error("0A000", "cannot drop or rename partitioned layouts"));
                }
                let mut after = String::new();
                if let Statement::Rename(_, new) = syntax.statement {
                    after = query[new.clone()].to_ascii_lowercase();
                    if let Some((schema, _)) = before.split_once('.') {
                        after = format!("{schema}.{after}");
                        if after.len() > 63 {
                            return Err(error("54000", "relation key too long"));
                        }
                    }
                    if self.lookup(database, &after, owner).is_some() {
                        return Err(sql::diagnostic(
                            query,
                            &new,
                            "42P07",
                            "table already exists",
                        ));
                    }
                }
                Bound::Catalog(Change {
                    relation: binding.relation,
                    expected_version: binding.version,
                    edit: None,
                    before,
                    after,
                    descriptor: binding.descriptor.clone(),
                })
            }
        })
    }
}
