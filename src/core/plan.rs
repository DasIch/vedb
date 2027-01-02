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
                if !request.context.probe {
                    let done = request.context.update_count.unwrap_or(0) + usize::from(len != 0);
                    rows.continuation.count = done;
                    rows.continuation.copy_more = done < len;
                    rows.tag = format!("INSERT 0 {done}");
                }
                next.session.temp.copying = Default::default();
                if (request.context.probe || rows.continuation.copy_more)
                    && let Some(source) = shared
                {
                    next.session.temp.copying = Arc::downgrade(&source);
                    rows.continuation.candidates = crate::execution::Candidates::copy(source);
                }
            }
            return next;
        }
        let database = current.database;
        let mut session = current.transaction.state;
        let last_commit = match statement {
            _ if matches!(request.phase, sql::Phase::Describe) => current.last_commit,
            Bound::Begin(_) | Bound::Commit(_) | Bound::Rollback => None,
            _ => current.last_commit,
        };
        let mut snapshot = current.transaction.snapshot.clone();
        if current.transaction.isolation == sql::Isolation::RepeatableRead
            && snapshot.is_none()
            && !matches!(request.phase, sql::Phase::Describe)
            && matches!(
                statement,
                Bound::Local(_)
                    | Bound::Metadata(..)
                    | Bound::SearchPath(sql::SearchPath::SetConfig(_))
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
                    session: current.with_transaction(Transaction {
                        state: State::Failed(session.writer()),
                        ..current.transaction.clone()
                    }),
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
                last_commit,
                term: 0,
                ..current.with_transaction(Transaction {
                    state,
                    snapshot: snapshot.clone(),
                    ..current.transaction.clone()
                })
            },
            reply: Ok(result),
            proposal,
        };
        if let Bound::Local(change) = statement {
            let mut next = success(session, Output::empty(), None);
            next.reply = Ok(change.apply(core, &mut next.session, request));
            return next;
        }
        let mut result = Output::empty();
        let mut column = None;
        match &statement {
            Bound::Metadata(fields, ..) => result.fields = fields.clone(),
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
            Bound::SearchPath(sql::SearchPath::SetConfig(path)) => {
                column = Some("set_config".into());
                result.text = Some(path.clone());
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
                result.text = Some(
                    if *name == "wal_level" && core.logical_active {
                        "logical"
                    } else {
                        value
                    }
                    .to_string(),
                );
            }
            Bound::AppliedIndex => {
                column = Some("vedb_applied_index".into());
                result.text = Some(core.applied.to_string());
            }
            _ => (),
        }
        if let Some(name) = column {
            result.result.fields.push(sql::Field {
                name,
                ty: if result.result.text.is_some() {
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
                    && current.transaction.rewound
                    && matches!(&action,sql::Savepoint::Rollback(name) if current.transaction.savepoints.last().is_some_and(|s|s.name==*name));
                if cleaned {
                    decision.session.transaction.state = State::Active(session.writer());
                } else {
                    decision.proposal = decision.session.change_savepoint(action, index);
                }
                decision.session.transaction.rewound =
                    matches!(request.phase, sql::Phase::AbortFailed);
                if decision.session.transaction.rewound {
                    decision.session.transaction.state = State::Failed(session.writer());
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
                if let Bound::Commit(images) = statement {
                    end.session.temp.shared = images;
                }
                end.session.finish_transaction(commit);
                return end;
            }
            Bound::Probe(mode, homes) => {
                result.row_mode = Some(mode);
                result.continuation.candidates = crate::execution::Candidates::new(homes);
                // A lock waiter owns a set of home addresses. It rechecks
                // values at wakeup, so only identity must remain pinned.
                result.continuation.candidates.pin = Some(self.purge.selections.clone());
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
            Bound::SetParameter(setting) => {
                result.tag = if setting.reset { "RESET" } else { "SET" }.into();
                let mut change = success(session, result, None);
                let next = &mut change.session;
                setting.apply(if matches!(session, State::Idle) {
                    &mut next.parameters
                } else {
                    next.transaction
                        .settings
                        .parameters
                        .get_or_insert(current.parameters)
                });
                return change;
            }
            Bound::SearchPath(path) => {
                let (tag, path) = match path {
                    sql::SearchPath::Set(path) => ("SET", path),
                    sql::SearchPath::Reset => ("RESET", sql::DEFAULT_SEARCH_PATH.into()),
                    sql::SearchPath::SetConfig(path) => ("SELECT 1", path),
                };
                result.tag = tag.into();
                let mut change = success(session, result, None);
                change.session.temp.heap = Arc::downgrade(&core.heap);
                if matches!(session, State::Idle) {
                    change.session.search_path = Some(path.into());
                } else {
                    change.session.transaction.settings.pending_path = Some(path.into());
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
                    change.session.transaction.settings.local_zone = Some(zone);
                } else {
                    change.session.transaction.settings.pending_zone = Some(zone);
                    change.session.transaction.settings.local_zone = None;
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
                    change.session.transaction.settings.local_timeout = Some(ms);
                } else {
                    change.session.transaction.settings.pending_timeout = Some(ms);
                    change.session.transaction.settings.local_timeout = None;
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
            Bound::Begin(level) => {
                if matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                result.tag = "BEGIN".into();
                let mut begin = success(session, result, None);
                if matches!(current.transaction.state, State::Idle) {
                    begin.session.transaction.isolation = level;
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
            Bound::Metadata(_, rows, allocate, credit) => {
                result.temp_credit = credit;
                result.tag = "SELECT".into();
                result.rows = Rows::Metadata(rows.into_iter());
                // Allocate an ordinary durable writer without a user-visible savepoint.
                let proposal = allocate
                    .then(|| Command::Mark(session.begin_write(index).unwrap(), 0).encode());
                return success(session, result, proposal);
            }
            Bound::View(view, plan) => {
                result.tag = "SELECT".into();
                result.rows = Rows::View(Some(view), Box::new(plan), Vec::new().into_iter());
                let mut next = success(session, result, None);
                if matches!(view, sql::View::Locks) {
                    next.session.temp.heap = Arc::downgrade(&core.heap);
                }
                return next;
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
                    self.purge
                        .statement_pin(snapshot.as_ref().map_or(core.applied, |s| s.frontier)),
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
                    pin: self.purge.statement_pin(frontier),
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
                    pin: self
                        .purge
                        .statement_pin(snapshot.as_ref().map_or(core.applied, |s| s.frontier)),
                    snapshot: snapshot.clone(),
                    frontier: core.applied,
                    writer: session.writer(),
                    page: 0,
                    slot: 0,
                    locked: request.context.candidates.clone(),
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
                result.continuation.candidates = crate::execution::Candidates::new(homes);
                result.continuation.candidates.pin = Some(self.purge.selections.clone());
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
                let mut next = success(session, result, Some(redo));
                next.session.temp.heap = Arc::downgrade(&core.heap);
                return next;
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
                let affected = request.context.update_count.unwrap_or(0) + homes.len();
                let verb = if delete { "DELETE" } else { "UPDATE" };
                result.tag = format!("{verb} {affected}");
                result.continuation.count = affected;
                if homes.is_empty() {
                    result.continuation.candidates = crate::execution::Candidates::new(homes);
                    return success(session, result, None);
                }
                // Keep the one-record fast path for small autocommit writes.
                // Every non-final page needs an outcome, even in simple SQL.
                if !remaining.as_slice().is_empty() && matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                result.continuation.candidates = remaining;
                page[..8].copy_from_slice(&index.to_le_bytes());
                let writer = session.begin_write(index);
                let id = if !result.has_update_candidates()
                    && request.context.update_count.unwrap_or(0) == 0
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
                if request.context.update_count.is_some() && matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                let mut page = *last;
                let key = value.key;
                if matches!(session, State::Idle)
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
