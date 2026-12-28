use super::*;
impl Heap {
    pub(super) fn plan(
        &self,
        core: &Core,
        current: &Session,
        statement: Bound,
        request: &sql::Query,
        index: u64,
    ) -> Decision {
        let database = current.database;
        let mut session = current.state;
        let last_commit = match statement {
            _ if matches!(request.phase, sql::Phase::Describe) => current.last_commit,
            Bound::Begin | Bound::Commit | Bound::Rollback => None,
            _ => current.last_commit,
        };
        let success = |state, result, proposal| Decision {
            session: Session {
                last_commit,
                state,
                term: 0,
                ..*current
            },
            reply: Ok(result),
            proposal,
        };
        let mut result = ResultSet::empty();
        match &statement {
            Bound::Scan(binding, ..) => {
                result.column = Some(binding.column.clone());
                result.relation = Some(binding.relation);
            }
            Bound::Scalar(value, alias) => {
                result.column = Some(alias.clone());
                if matches!(value, sql::Value::Text(_)) {
                    result.text = Some(String::new());
                }
            }
            Bound::ShowTimeout => {
                result.column = Some("lock_timeout".into());
                result.text = Some(sql::locking::display(current.lock_timeout()));
            }
            Bound::HeapStats => {
                result.column = Some("vedb_heap".into());
                result.text = Some(self.pages.stats());
            }
            Bound::LastCommit => {
                result.column = Some("vedb_last_commit".into());
                result.text = Some(match current.last_commit {
                    Some((source, index)) => format!(
                        "cluster={} history={} position={index}",
                        source.cluster, source.history
                    ),
                    None => "none".into(),
                });
            }
            Bound::Setting(name, value) => {
                result.column = Some((*name).into());
                result.text = Some((*value).into());
            }
            Bound::AppliedIndex => {
                result.column = Some("vedb_applied_index".into());
                result.text = Some(core.applied.to_string());
            }
            _ => (),
        }
        if matches!(request.phase, sql::Phase::Describe) {
            return success(session, result, None);
        }
        let failed = matches!(session, State::Failed(_));
        let (id, mut page) = match statement {
            Bound::Commit | Bound::Rollback => {
                let commit = !failed && matches!(statement, Bound::Commit);
                let proposal = session.writer().map(|id| outcome(id, commit));
                result.tag = if commit { "COMMIT" } else { "ROLLBACK" }.into();
                let mut end = success(State::Idle, result, proposal);
                if commit && let Some(ms) = current.pending_timeout {
                    end.session.timeout = ms;
                }
                end.session.local_timeout = None;
                end.session.pending_timeout = None;
                return end;
            }
            Bound::Empty => return success(session, result, None),
            Bound::Lock => {
                result.tag = "LOCK TABLE".into();
                return success(session, result, None);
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
            Bound::Begin => {
                if matches!(session, State::Idle) {
                    session = State::Active(None);
                }
                result.tag = "BEGIN".into();
                return success(session, result, None);
            }
            Bound::Scalar(value, _) => {
                match value {
                    sql::Value::Int(v) => result.rows = Rows::Scalar(v),
                    sql::Value::Text(text) => result.text = Some(text),
                }
                result.tag = "SELECT 1".into();
                return success(session, result, None);
            }
            Bound::Scan(binding, pages, last) => {
                // Inserts only append to the last page or add a new page.
                // Freeze both bounds since autocommit slots have no writer.
                result.rows = Rows::Scan(Scan {
                    heap: core.heap.clone(),
                    table: binding.relation,
                    pages,
                    last_count: count(&last),
                    frontier: core.applied,
                    writer: session.writer(),
                    page: 0,
                    slot: 0,
                });
                result.tag = "SELECT".into();
                return success(session, result, None);
            }
            Bound::Catalog(change) => {
                result.tag = if change.before.is_empty() {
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
                // Old voters understand the original autocommit CREATE image
                // until the first catalog operation switches the history.
                let redo = if writer.is_none()
                    && !change.has_access()
                    && change.before.is_empty()
                    && self.catalog.records.is_empty()
                {
                    let page = catalog::empty_page(index, &change.after, &change.column);
                    Command::Image(database, change.relation.1 as u64, &page, None).encode()
                } else {
                    Command::Catalog(change, writer).encode()
                };
                return success(session, result, Some(redo));
            }
            Bound::Insert(mut id, last, value) => {
                let mut page = *last;
                let mut i = count(&page);
                if slot(i + 1) > tuple(i) {
                    id = self.pages.len();
                    page[HEADER..].fill(0);
                    i = 0;
                }
                page[8..10].copy_from_slice(&((i + 1) as u16).to_le_bytes());
                page[slot(i)..slot(i + 1)].copy_from_slice(&(tuple(i) as u16).to_le_bytes());
                page[tuple(i)..tuple(i) + 4].copy_from_slice(&value.to_le_bytes());
                result.tag = "INSERT 0 1".into();
                (id, page)
            }
        };
        page[..8].copy_from_slice(&index.to_le_bytes());
        let writer = session.begin_write(index);
        let redo = Command::Image(database, id as u64, &page, writer).encode();
        success(session, result, Some(redo))
    }
}
