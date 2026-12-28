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
    Create(String, String),
    Empty,
    Scalar(sql::Value, String),
    Setting(&'static str, &'static str),
    Insert(usize, buffer::Pin, i32),
    Scan(usize, buffer::Pin),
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
        let mut resolve = |table: sql::Span, column: Option<sql::Span>, scan: bool| {
            let ids = self
                .tables
                .get(&(database, query[table.clone()].to_ascii_lowercase()))
                .ok_or_else(|| sql::diagnostic(query, &table, "42P01", "unknown table"))?;
            // All pages of this append-only relation carry the same schema.
            let id = *ids.last().unwrap();
            let last = self
                .pages
                .pin(database, id, scan && ids.len() > 1)
                .map_err(storage_error)?;
            let actual = name(&last, 74).unwrap();
            if let Some(c) = column
                && &query[c.clone()] != "*"
                && !query[c.clone()].eq_ignore_ascii_case(actual)
            {
                return Err(sql::diagnostic(query, &c, "42703", "unknown column"));
            }
            Ok((id, ids.len(), last))
        };
        Ok(match syntax.statement {
            Statement::Commit => Bound::Commit,
            Statement::Rollback => Bound::Rollback,
            Statement::Empty => Bound::Empty,
            _ if matches!(session.state, State::Failed(_)) => {
                return Err(error("25P02", "current transaction is aborted"));
            }
            Statement::Create(..) | Statement::Insert(..) if session.replica => {
                return Err(error("25006", "cannot write in a read-only transaction"));
            }
            Statement::Lock(table, mode, _) => {
                if !matches!(request.phase, sql::Phase::Describe) {
                    if session.status() != b'T' || !request.granted {
                        return Err(error(
                            "25P01",
                            "LOCK TABLE can only be used in transaction blocks",
                        ));
                    }
                    if session.replica
                        && !matches!(mode, sql::Mode::AccessShare | sql::Mode::RowShare)
                    {
                        return Err(error(
                            "25006",
                            "cannot acquire this lock in a read-only transaction",
                        ));
                    }
                }
                resolve(table, None, false)?;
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
                let (_, pages, last) = resolve(t, Some(c), true)?;
                Bound::Scan(pages, last)
            }
            Statement::Insert(t, c, value) => {
                let (id, _, last) = resolve(t, c, false)?;
                Bound::Insert(id, last, request.value(value)?)
            }
            Statement::Create(t, c) => {
                if !matches!(session.state, State::Idle) {
                    return Err(error("0A000", "transactional DDL unsupported"));
                }
                let table = query[t.clone()].to_ascii_lowercase();
                if self.tables.contains_key(&(database, table.clone())) {
                    return Err(sql::diagnostic(query, &t, "42P07", "table already exists"));
                }
                Bound::Create(table, query[c].to_ascii_lowercase())
            }
        })
    }
}
