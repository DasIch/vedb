use super::*;
pub(super) enum Bound {
    Lock,
    Timeout(u32, bool),
    Zone(Option<chrono_tz::Tz>, bool),
    ResetTimeout,
    ShowTimeout,
    HeapStats,
    AppliedIndex,
    LastCommit,
    Begin,
    Commit,
    Rollback,
    Database(namespace::Change),
    Catalog(Change),
    Empty,
    Scalar(sql::Value, String),
    Setting(&'static str, &'static str),
    Update(update::Write),
    Insert(usize, buffer::Pin, tuple::Encoded),
    Join(Box<join::Logical>),
    Scan(
        Relation,
        usize,
        buffer::Pin,
        Vec<sql::Field>,
        sql::typed::Plan,
    ),
    Single(sql::typed::Plan),
}

impl Heap {
    pub(super) fn bind(
        &mut self,
        session: &Session,
        request: &sql::Query,
        syntax: sql::Syntax,
    ) -> Result<Bound, Diagnostic> {
        let query = &request.sql;
        let database = session.database;
        let error = |code, message| sql::diagnostic(query, &syntax.span, code, message);
        let owner = session.state.writer();
        let mut resolve = |table: sql::Span, usage: Usage| {
            let binding = self
                .lookup(database, &query[table.clone()].to_ascii_lowercase(), owner)
                .ok_or_else(|| sql::diagnostic(query, &table, "42P01", "unknown table"))?
                .clone();
            if !self.permits(session, &binding, usage) {
                return Err(access::denied("permission denied for table"));
            }
            let ids = &self.tables[&binding.relation];
            let id = *ids.last().unwrap();
            let last = self
                .pages
                .pin(database, id, matches!(usage, Usage::Read) && ids.len() > 1)
                .map_err(storage_error)?;
            Ok((id, ids.len(), last, binding))
        };
        Ok(match syntax.statement {
            Statement::Commit => Bound::Commit,
            Statement::Rollback => Bound::Rollback,
            Statement::Empty => Bound::Empty,
            _ if matches!(session.state, State::Failed(_)) => {
                return Err(error("25P02", "current transaction is aborted"));
            }
            Statement::Database(..)
            | Statement::Access(..)
            | Statement::Drop(..)
            | Statement::Rename(..)
            | Statement::Create(..)
            | Statement::Update(..)
            | Statement::Insert(..)
                if session.replica =>
            {
                return Err(error("25006", "cannot write in a read-only transaction"));
            }
            Statement::Lock(table, mode, _) => {
                if !matches!(request.phase, sql::Phase::Describe) {
                    if session.status() == b'T' && !session.permits_table_lock(mode) {
                        return Err(error(
                            "25006",
                            "cannot acquire this lock in a read-only transaction",
                        ));
                    }
                    if session.status() != b'T' || !request.granted {
                        return Err(error(
                            "25P01",
                            "LOCK TABLE can only be used in transaction blocks",
                        ));
                    }
                }
                resolve(table, Usage::Lock(mode))?;
                Bound::Lock
            }
            Statement::Blockers(_) => {
                Bound::Scalar(sql::Value::Text(String::new()), "vedb_blocking_pids".into())
            }
            Statement::Zone(zone, local) => Bound::Zone(zone, local),
            Statement::ShowZone => Bound::Setting("TimeZone", request.zone.name()),
            Statement::ResetTimeout => Bound::ResetTimeout,
            Statement::Timeout(ms, local) => Bound::Timeout(ms, local),
            Statement::ShowTimeout => Bound::ShowTimeout,
            Statement::Begin => Bound::Begin,
            Statement::AppliedIndex => Bound::AppliedIndex,
            Statement::HeapStats => Bound::HeapStats,
            Statement::LastCommit => Bound::LastCommit,
            Statement::Parameter(span, cast) => {
                Bound::Single(sql::typed::Plan::parameter(request.parameter(span)?, cast))
            }
            Statement::Scalar(expression) => {
                let (value, alias) =
                    expression.evaluate(query, matches!(request.phase, sql::Phase::Describe))?;
                Bound::Scalar(value, alias)
            }
            Statement::Setting(name, value) => Bound::Setting(name, value),
            Statement::Join(join) => {
                let mut source = |span: sql::Span| -> Result<_, Diagnostic> {
                    let (_, pages, last, binding) = resolve(span.clone(), Usage::Read)?;
                    Ok(join::Source {
                        relation: binding.relation,
                        fields: tuple::fields(&binding.descriptor).map_err(storage_error)?,
                        pages,
                        last_count: count(&last),
                        name: query[span].to_ascii_lowercase(),
                    })
                };
                let [a, b] = join.tables.clone();
                let sources = [source(a)?, source(b)?];
                let analyze = join.analyze;
                let (keys, plan) =
                    join.bind(request, sources.each_ref().map(|s| s.fields.as_slice()))?;
                Bound::Join(Box::new(join::Logical {
                    sources,
                    keys,
                    plan,
                    analyze,
                }))
            }
            Statement::Scan(None, select) => Bound::Single(select.bind(request, &[])?),
            Statement::Scan(Some(t), select) => {
                let (_, pages, last, binding) = resolve(t, Usage::Read)?;
                let fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
                let plan = select.bind(request, &fields)?;
                Bound::Scan(binding.relation, pages, last, fields, plan)
            }
            Statement::Update(t, update) => {
                let (_, _, last, binding) = resolve(t, Usage::Update)?;
                drop(last);
                let fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
                let plan = update.bind(request, &fields)?;
                if matches!(request.phase, sql::Phase::Describe) {
                    Bound::Empty
                } else {
                    Bound::Update(self.update(binding.relation, owner, request, plan)?)
                }
            }
            Statement::Insert(t, cols, values) => {
                let (id, _, last, binding) = resolve(t, Usage::Insert)?;
                let fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
                let row = sql::typed::insert(request, &fields, cols, values)?;
                let bytes = tuple::Encoded::new(&last, &fields, row)?;
                Bound::Insert(id, last, bytes)
            }
            Statement::Database(t, create) => Bound::Database(self.namespaces.bind(
                session,
                query[t].to_ascii_lowercase(),
                create,
            )?),
            Statement::Create(t, c) => {
                let after = query[t.clone()].to_ascii_lowercase();
                if self.lookup(database, &after, owner).is_some() {
                    return Err(sql::diagnostic(query, &t, "42P07", "table already exists"));
                }
                Bound::Catalog(Change {
                    relation: Relation(database, self.pages.len()),
                    edit: session.role.map(Edit::Owner),
                    expected_version: 0,
                    before: String::new(),
                    after,
                    descriptor: tuple::descriptor(&c)?,
                })
            }
            Statement::Access(access) => {
                let table = query[access.table.clone()].to_ascii_lowercase();
                let binding = self.lookup(database, &table, owner).ok_or_else(|| {
                    sql::diagnostic(query, &access.table, "42P01", "unknown table")
                })?;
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
                let before = query[t.clone()].to_ascii_lowercase();
                let binding = self
                    .lookup(database, &before, owner)
                    .ok_or_else(|| sql::diagnostic(query, t, "42P01", "unknown table"))?;
                binding.check_owner(session)?;
                let mut after = String::new();
                if let Statement::Rename(_, new) = syntax.statement {
                    after = query[new.clone()].to_ascii_lowercase();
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
