use super::*;
impl Heap {
    pub(super) fn plan(
        &mut self,
        core: &Core,
        current: &Session,
        statement: Bound,
        request: &sql::Query,
        index: u64,
    ) -> Decision {
        if let Bound::Copy(inner, len, shared) = statement {
            let mut next = self.plan(core, current, *inner, request, index);
            if let Ok(rows) = &mut next.reply {
                if !request.probe {
                    let done = request.update_count.unwrap_or(0) + usize::from(len != 0);
                    rows.update_count = done;
                    rows.copy_more = done < len;
                    rows.tag = format!("INSERT 0 {done}");
                }
                next.session.temp.copying = Default::default();
                if (request.probe || rows.copy_more)
                    && let Some(source) = shared
                {
                    next.session.temp.copying = Arc::downgrade(&source);
                    rows.candidates = sql::Candidates::copy(source);
                }
            }
            return next;
        }
        let database = current.database;
        let mut session = current.state;
        let last_commit = match statement {
            _ if matches!(request.phase, sql::Phase::Describe) => current.last_commit,
            Bound::Begin(_) | Bound::Commit(_) | Bound::Rollback => None,
            _ => current.last_commit,
        };
        let mut snapshot = current.snapshot.clone();
        if current.repeatable
            && snapshot.is_none()
            && !matches!(request.phase, sql::Phase::Describe)
            && matches!(
                statement,
                Bound::Local(_)
                    | Bound::Scalar(..)
                    | Bound::Single(..)
                    | Bound::Point(..)
                    | Bound::Scan(..)
                    | Bound::Join(..)
                    | Bound::View(..)
                    | Bound::Insert(..)
                    | Bound::Update(..)
                    | Bound::Probe(..)
                    | Bound::Keys(_)
                    | Bound::Reserve(..)
                    | Bound::Rewrite(..)
                    | Bound::Catalog(..)
            )
        {
            snapshot = self.pin_snapshot(core);
            if snapshot.is_none() {
                return Decision {
                    session: Session {
                        state: State::Failed(session.writer()),
                        snapshot: None,
                        savepoints: current.savepoints.clone(),
                        lease: current.lease.clone(),
                        values: current.values.clone(),
                        search_path: current.search_path.clone(),
                        pending_path: current.pending_path.clone(),
                        temp: current.temp.clone(),
                        ..*current
                    },
                    reply: Err(Diagnostic {
                        code: "53300",
                        message: "snapshot budget exhausted",
                        position: 0,
                    }),
                    proposal: None,
                };
            }
        }
        let success = |state, result, proposal| Decision {
            session: Session {
                snapshot: snapshot.clone(),
                last_commit,
                state,
                term: 0,
                savepoints: current.savepoints.clone(),
                lease: current.lease.clone(),
                search_path: current.search_path.clone(),
                pending_path: current.pending_path.clone(),

                values: current.values.clone(),
                temp: current.temp.clone(),
                ..*current
            },
            reply: Ok(result),
            proposal,
        };
        if let Bound::Local(change) = statement {
            let mut next = success(session, ResultSet::empty(), None);
            next.reply = Ok(change.apply(core, &mut next.session, request));
            return next;
        }
        let mut result = ResultSet::empty();
        let mut column = None;
        match &statement {
            Bound::Metadata(fields, _) => result.fields = fields.clone(),
            Bound::Join(join) => {
                result
                    .relations
                    .extend(join.sources.iter().map(|s| s.relation));
                result.ordering = join.plan.ordering();
                result.fields = if join.analyze {
                    vec![sql::Field {
                        name: "QUERY PLAN".into(),
                        ty: sql::Type::Text,
                    }]
                } else {
                    join.plan.output.clone()
                };
            }
            Bound::Point(_, _, _, _, _, plan)
            | Bound::Scan(_, _, _, _, _, _, plan)
            | Bound::View(_, plan)
            | Bound::Single(plan) => {
                result.set_order(plan, &[]);
                result.fields = plan.output.clone();
                if let Bound::Scan(table, ..) | Bound::Point(table, ..) = &statement {
                    result.relations.push(*table);
                }
            }
            Bound::Scalar(sql::Value::Bigint(_), alias) => {
                result.fields.push(sql::Field {
                    name: alias.clone(),
                    ty: sql::Type::Int8,
                });
            }
            Bound::Scalar(value, alias) => {
                column = Some(alias.clone());
                if matches!(value, sql::Value::Text(_)) {
                    result.text = Some(String::new());
                }
            }
            Bound::ShowTimeout => {
                column = Some("lock_timeout".into());
                result.text = Some(sql::locking::display(current.lock_timeout()));
            }
            Bound::HeapStats => {
                column = Some("vedb_heap".into());
                result.text = Some(self.retention_stats(core.applied));
            }
            Bound::LastCommit => {
                column = Some("vedb_last_commit".into());
                result.text = Some(match current.last_commit {
                    Some((source, index)) => format!(
                        "cluster={} history={} position={index}",
                        source.cluster, source.history
                    ),
                    None => "none".into(),
                });
            }
            Bound::Setting(name, value) => {
                column = Some((*name).into());
                result.text = Some((*value).into());
            }
            Bound::AppliedIndex => {
                column = Some("vedb_applied_index".into());
                result.text = Some(core.applied.to_string());
            }
            _ => (),
        }
        if let Some(name) = column {
            result.fields.push(sql::Field {
                name,
                ty: if result.text.is_some() {
                    sql::Type::Text
                } else {
                    sql::Type::Int4
                },
            });
        }
        if matches!(request.phase, sql::Phase::Describe) {
            return success(session, result, None);
        }
        let failed = matches!(session, State::Failed(_));
        let (id, mut page, key, staged) = match statement {
            Bound::Local(_) | Bound::Copy(..) => unreachable!(),
            Bound::Savepoint(action) => {
                result.tag = match &action {
                    sql::Savepoint::Create(_) => "SAVEPOINT",
                    sql::Savepoint::Release(_) => "RELEASE",
                    sql::Savepoint::Rollback(_) => "ROLLBACK",
                }
                .into();
                let mut decision = success(session, result, None);
                let cleaned = failed
                    && current.rewound
                    && matches!(&action,sql::Savepoint::Rollback(name) if current.savepoints.last().is_some_and(|s|s.name==*name));
                if cleaned {
                    decision.session.state = State::Active(session.writer());
                } else {
                    decision.proposal = decision.session.change_savepoint(action, index);
                }
                decision.session.rewound = matches!(request.phase, sql::Phase::AbortFailed);
                if decision.session.rewound {
                    decision.session.state = State::Failed(session.writer());
                }
                return decision;
            }
            Bound::Commit(_) | Bound::Rollback => {
                let commit = !failed && matches!(statement, Bound::Commit(_));
                let proposal = session.writer().map(|id| outcome(id, commit));
                result.tag = if commit { "COMMIT" } else { "ROLLBACK" }.into();
                let state = if failed && matches!(request.phase, sql::Phase::AbortFailed) {
                    State::Failed(None)
                } else {
                    State::Idle
                };
                let mut end = success(state, result, proposal);
                if commit && let Some(ms) = current.pending_timeout {
                    end.session.timeout = ms;
                }
                if commit && let Some(zone) = current.pending_zone {
                    end.session.zone = zone;
                }
                if let Some(path) = end.session.pending_path.take()
                    && commit
                {
                    end.session.search_path = Some(path);
                }
                if let Bound::Commit(images) = statement {
                    end.session.temp.shared = images;
                }
                end.session.temp.finish(commit);
                end.session.rewound = false;
                end.session.savepoints = Default::default();
                end.session.snapshot = None;
                end.session.repeatable = false;
                end.session.pending_zone = None;
                end.session.local_zone = None;
                end.session.local_timeout = None;
                end.session.pending_timeout = None;
                return end;
            }
            Bound::Probe(mode, homes) => {
                result.row_mode = Some(mode);
                result.candidates = sql::Candidates::new(homes);
                // A lock waiter owns a set of home addresses. It rechecks
                // values at wakeup, so only identity must remain pinned.
                result.candidates.pin = Some(self.purge.selections.clone());
                return success(session, result, None);
            }
            Bound::Keys(keys) => {
                result.unique_keys = keys;
                return success(session, result, None);
            }
            Bound::Reserve(id, first, last) => {
                return success(
                    session,
                    result,
                    Some(Command::Reserve(id, first, last).encode()),
                );
            }
            Bound::Empty => return success(session, result, None),
            Bound::Lock => {
                result.tag = "LOCK TABLE".into();
                return success(session, result, None);
            }
            Bound::SearchPath(path) => {
                result.tag = if path.is_some() { "SET" } else { "RESET" }.into();
                let path = path.unwrap_or_else(|| "public".into());
                let mut change = success(session, result, None);
                change.session.temp.heap = Arc::downgrade(&core.heap);
                if matches!(session, State::Idle) {
                    change.session.search_path = Some(path.into());
                } else {
                    change.session.pending_path = Some(path.into());
                }
                return change;
            }
            Bound::Zone(zone, local) => {
                result.tag = if zone.is_some() { "SET" } else { "RESET" }.into();
                let mut change = success(session, result, None);
                let zone = zone.unwrap_or_default();
                if matches!(session, State::Idle) {
                    if !local {
                        change.session.zone = zone;
                    }
                } else if local {
                    change.session.local_zone = Some(zone);
                } else {
                    change.session.pending_zone = Some(zone);
                    change.session.local_zone = None;
                }
                return change;
            }
            Bound::Timeout(..) | Bound::ResetTimeout => {
                let (ms, local) = if let Bound::Timeout(ms, local) = statement {
                    result.tag = "SET".into();
                    (ms, local)
                } else {
                    result.tag = "RESET".into();
                    (0, false)
                };
                let mut change = success(session, result, None);
                if matches!(session, State::Idle) {
                    if !local {
                        change.session.timeout = ms;
                    }
                } else if local {
                    change.session.local_timeout = Some(ms);
                } else {
                    change.session.pending_timeout = Some(ms);
                    change.session.local_timeout = None;
                }
                return change;
            }
            Bound::ShowTimeout
            | Bound::Setting(..)
            | Bound::HeapStats
            | Bound::LastCommit
            | Bound::AppliedIndex => {
                result.tag = "SHOW".into();
                return success(session, result, None);
            }
            Bound::Begin(rr) => {
                if matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                result.tag = "BEGIN".into();
                let mut begin = success(session, result, None);
                if matches!(current.state, State::Idle) {
                    begin.session.repeatable = rr;
                }
                return begin;
            }
            Bound::Scalar(value, _) => {
                match value {
                    sql::Value::Int(v) => {
                        result.rows = Rows::Single(vec![sql::Scalar::Integer(v.into())])
                    }
                    sql::Value::Bigint(v) => {
                        result.rows = Rows::Single(vec![sql::Scalar::Integer(v)])
                    }
                    sql::Value::Text(text) => result.text = Some(text),
                }
                result.tag = "SELECT 1".into();
                return success(session, result, None);
            }
            Bound::Metadata(_, rows) => {
                result.tag = "SELECT".into();
                result.rows = Rows::Metadata(rows.into_iter());
                return success(session, result, None);
            }
            Bound::View(view, plan) => {
                result.tag = "SELECT".into();
                result.rows = Rows::View(Some(view), Box::new(plan), Vec::new().into_iter());
                return success(session, result, None);
            }
            Bound::Single(plan) => {
                result.tag = "SELECT".into();
                result.rows = Rows::Constant(Box::new(plan));
                return success(session, result, None);
            }
            Bound::Join(join) => {
                result.tag = if join.analyze { "EXPLAIN" } else { "SELECT" }.into();
                let join = join.open(
                    core,
                    session.writer(),
                    snapshot.clone(),
                    self.statement_pin(snapshot.as_ref().map_or(core.applied, |s| s.frontier)),
                );
                let provided = if join.outer_sort.is_some() {
                    join.plan.order.as_slice()
                } else {
                    &[]
                };
                result.set_order(&join.plan, provided);
                result.rows = Rows::Join(Box::new(join));
                return success(session, result, None);
            }
            Bound::Point(_, home, fields, defaults, visibility, plan) => {
                // Freeze the visible physical version under the same guard as
                // the index probe. Later inserts cannot change this result.
                let pin = visibility.pin(snapshot.as_deref());
                let frontier = pin.map_or(core.applied, |s| s.frontier);
                let writer = session.writer();
                let target = home
                    .filter(|&h| {
                        self.visible_insert(
                            database,
                            h,
                            writer,
                            frontier,
                            pin,
                            visibility == RewriteVisibility::OtherRewrite,
                        )
                    })
                    .and_then(|h| self.version(h, writer, frontier, core.applied));
                result.rows = Rows::Point(Box::new(scan::Point {
                    heap: core.heap.clone(),
                    database,
                    target,
                    pin: self.statement_pin(frontier),
                    fields,
                    defaults,
                    plan,
                }));
                result.tag = "SELECT".into();
                return success(session, result, None);
            }
            Bound::Scan(table, pages, last, fields, defaults, visibility, plan) => {
                // Inserts only append to the last page or add a new page.
                // Freeze both bounds since autocommit slots have no writer.
                result.rows = Rows::Scan(Box::new(Scan {
                    heap: core.heap.clone(),
                    table,
                    fields,
                    defaults,
                    visibility,
                    plan: Some(plan),
                    pages,
                    last_count: count(&last),
                    pin: self.statement_pin(snapshot.as_ref().map_or(core.applied, |s| s.frontier)),
                    snapshot: snapshot.clone(),
                    frontier: core.applied,
                    writer: session.writer(),
                    page: 0,
                    slot: 0,
                    locked: request.candidates.clone(),
                    candidates: None,
                }));
                result.tag = "SELECT".into();
                return success(session, result, None);
            }
            Bound::Database(change) => {
                result.tag = if change.create() {
                    "CREATE DATABASE"
                } else {
                    "DROP DATABASE"
                }
                .into();
                return success(session, result, Some(Command::Database(change).encode()));
            }
            Bound::Rewrite(change, homes) => {
                if matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                let writer = session.begin_write(index);
                result.candidates = sql::Candidates::new(homes);
                result.candidates.pin = Some(self.purge.selections.clone());
                return success(
                    session,
                    result,
                    Some(Command::Catalog(change, writer).encode()),
                );
            }
            Bound::Catalog(change) => {
                result.tag = if change.after.starts_with('.') {
                    "CREATE SCHEMA"
                } else if change.descriptor.starts_with("!@0/") {
                    "CREATE SEQUENCE"
                } else if change.before.is_empty() {
                    "CREATE TABLE"
                } else if matches!(change.edit, Some(Edit::Grant(..))) {
                    "GRANT"
                } else if matches!(change.edit, Some(Edit::Revoke(..))) {
                    "REVOKE"
                } else if change.after.is_empty() {
                    "DROP TABLE"
                } else {
                    "ALTER TABLE"
                }
                .into();
                let writer = session.begin_write(index);
                if writer.is_some()
                    && change.after != change.before
                    && !change.after.is_empty()
                    && !change.after.starts_with('.')
                {
                    result.private_destination = Some(if change.after.contains('.') {
                        change.after.clone()
                    } else {
                        format!("public.{}", change.after)
                    });
                }
                // Old voters understand the original autocommit CREATE image
                // until the first catalog operation switches the history.
                let redo = if writer.is_none()
                    && !change.has_access()
                    && !change.qualified()
                    && change.before.is_empty()
                    && !change.descriptor.starts_with('!')
                    && self.catalog.records.is_empty()
                {
                    let page = catalog::empty_page(index, &change.after, &change.descriptor);
                    Command::Image(database, change.relation.1 as u64, &page, None).encode()
                } else {
                    Command::Catalog(change, writer).encode()
                };
                return success(session, result, Some(redo));
            }
            Bound::Update(update::Write {
                keys: _,
                staged,
                delete,
                homes,
                mut page,
                leaf,
                remaining,
            }) => {
                let affected = request.update_count.unwrap_or(0) + homes.len();
                let verb = if delete { "DELETE" } else { "UPDATE" };
                result.tag = format!("{verb} {affected}");
                result.update_count = affected;
                if homes.is_empty() {
                    result.candidates = sql::Candidates::new(homes);
                    return success(session, result, None);
                }
                // Keep the one-record fast path for small autocommit writes.
                // Every non-final page needs an outcome, even in simple SQL.
                if !remaining.as_slice().is_empty() && matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                result.candidates = remaining;
                page[..8].copy_from_slice(&index.to_le_bytes());
                let writer = session.begin_write(index);
                let id = if !core.purge_paused
                    && !result.has_update_candidates()
                    && request.update_count.unwrap_or(0) == 0
                {
                    self.replacement(database, *homes.last().unwrap(), core.applied)
                } else {
                    redo::Destination::append(self.pages.len())
                };
                let mut redo = Command::Update(database, id, &page, writer, homes).encode();
                if core.index_active && !delete {
                    redo = redo::indexed(redo, leaf);
                }
                return success(
                    session,
                    result,
                    Some(self.with_overflow(redo, staged, core.applied)),
                );
            }
            Bound::Insert(mut id, last, value, staged) => {
                if request.update_count.is_some() && matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                let mut page = *last;
                let key = value.key;
                if !core.purge_paused
                    && matches!(session, State::Idle)
                    && let Some(slot) = self.vacant_slot(database, id, &last)
                {
                    page[HEADER..].fill(0);
                    page[8..10].copy_from_slice(&0x8000u16.to_le_bytes());
                    page[..8].copy_from_slice(&index.to_le_bytes());
                    value.relocated().append(&mut page);
                    let mut destination = self.replacement(database, (id, slot), core.applied);
                    destination.reinsert = true;
                    let mut data =
                        Command::Update(database, destination, &page, None, vec![(id, slot)])
                            .encode();
                    if core.index_active {
                        let mut leaf = secondary::Leaf::default();
                        if let Some(k) = key {
                            leaf.push(0, k);
                        }
                        data = redo::indexed(data, leaf);
                    }
                    result.tag = "INSERT 0 1".into();
                    return success(
                        session,
                        result,
                        Some(self.with_overflow(data, staged, core.applied)),
                    );
                }
                if value.append(&mut page) {
                    id = self.pages.len();
                }
                result.tag = "INSERT 0 1".into();
                (id, page, key, staged)
            }
        };
        page[..8].copy_from_slice(&index.to_le_bytes());
        let writer = session.begin_write(index);
        let mut redo = Command::Image(database, id as u64, &page, writer).encode();
        if core.index_active {
            let mut leaf = secondary::Leaf::default();
            if let Some(key) = key {
                leaf.push(0, key);
            }
            redo = redo::indexed(redo, leaf);
        }
        success(
            session,
            result,
            Some(self.with_overflow(redo, staged, core.applied)),
        )
    }
}
