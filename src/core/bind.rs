use super::*;
pub(super) enum Bound {
    Lock,
    Timeout(u32, bool),
    ResetTimeout,
    ShowTimeout,
    HeapStats,
    AppliedIndex,
    LastCommit,
    Begin,
    Commit,
    Rollback,
    Catalog(Change),
    Empty,
    Scalar(sql::Value, String),
    Setting(&'static str, &'static str),
    Insert(usize, buffer::Pin, i32),
    Scan(Binding, usize, buffer::Pin),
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
        let mut resolve = |table: sql::Span, column: Option<sql::Span>, usage: Usage| {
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
            let actual = &binding.column;
            if let Some(c) = column
                && &query[c.clone()] != "*"
                && !query[c.clone()].eq_ignore_ascii_case(actual)
            {
                return Err(sql::diagnostic(query, &c, "42703", "unknown column"));
            }
            Ok((id, ids.len(), last, binding))
        };
        Ok(match syntax.statement {
            Statement::Commit => Bound::Commit,
            Statement::Rollback => Bound::Rollback,
            Statement::Empty => Bound::Empty,
            _ if matches!(session.state, State::Failed(_)) => {
                return Err(error("25P02", "current transaction is aborted"));
            }
            Statement::Access(..)
            | Statement::Drop(..)
            | Statement::Rename(..)
            | Statement::Create(..)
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
                resolve(table, None, Usage::Lock(mode))?;
                Bound::Lock
            }
            Statement::Blockers(_) => {
                Bound::Scalar(sql::Value::Text(String::new()), "vedb_blocking_pids".into())
            }
            Statement::ResetTimeout => Bound::ResetTimeout,
            Statement::Timeout(ms, local) => Bound::Timeout(ms, local),
            Statement::ShowTimeout => Bound::ShowTimeout,
            Statement::Begin => Bound::Begin,
            Statement::AppliedIndex => Bound::AppliedIndex,
            Statement::HeapStats => Bound::HeapStats,
            Statement::LastCommit => Bound::LastCommit,
            Statement::Parameter(span, cast) => Bound::Scalar(
                sql::Value::Int(request.value(span)?),
                if cast { "int4" } else { "?column?" }.into(),
            ),
            Statement::Scalar(expression) => {
                let (value, alias) =
                    expression.evaluate(query, matches!(request.phase, sql::Phase::Describe))?;
                Bound::Scalar(value, alias)
            }
            Statement::Setting(name, value) => Bound::Setting(name, value),
            Statement::Scan(t, c) => {
                let (_, pages, last, binding) = resolve(t, Some(c), Usage::Read)?;
                Bound::Scan(binding, pages, last)
            }
            Statement::Insert(t, c, value) => {
                let (id, _, last, _) = resolve(t, c, Usage::Insert)?;
                Bound::Insert(id, last, request.value(value)?)
            }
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
                    column: query[c].to_ascii_lowercase(),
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
                    column: binding.column.clone(),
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
                    column: binding.column.clone(),
                })
            }
        })
    }
}
