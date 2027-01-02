//! Wait before entering either the local database mutex or the Raft gate.
mod graph;
#[cfg(test)]
mod tests;
use graph::{Graph, Key, Outcome, Owner, Scope};
use std::{
    io::Cursor,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    sync::watch,
};
use vedb::execution::{Output, ResultSet, StatementRun};
use vedb::{
    Session,
    sql::{Action, Diagnostic, Mode, Query},
};

#[derive(Clone)]
pub struct Manager {
    graph: Arc<Mutex<Graph>>,
    changes: watch::Sender<()>,
}

fn now() -> graph::Instant {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    chrono::DateTime::from_timestamp_micros(elapsed.as_micros() as i64)
        .unwrap()
        .with_timezone(&chrono_tz::UTC)
}

impl Default for Manager {
    fn default() -> Self {
        Self {
            graph: Arc::new(Mutex::new(Graph::new(now))),
            changes: watch::channel(()).0,
        }
    }
}

pub struct Client {
    pub user: String,
    pub application: String,
    pub peer: std::net::SocketAddr,
}

pub struct Locks {
    savepoints: Vec<graph::Grants>,
    pub rewound_portals: bool,
    manager: Manager,
    owner: Owner,
    auth: Option<Arc<crate::auth::Auth>>,
    pub pending: Cursor<Vec<u8>>,
    #[cfg(test)]
    after_update_page: Option<Box<dyn FnMut(bool) + Send + Sync>>,
}

impl Locks {
    pub fn new(manager: Manager, pid: u32) -> Self {
        Self {
            savepoints: Vec::new(),
            rewound_portals: false,
            manager,
            auth: None,
            owner: Owner(pid),
            pending: Cursor::default(),
            #[cfg(test)]
            after_update_page: None,
        }
    }

    pub fn with_auth(mut self, auth: Option<Arc<crate::auth::Auth>>) -> Self {
        self.auth = auth;
        self
    }

    pub async fn resolve(&self, query: Query) -> Query {
        if let Some(auth) = &self.auth
            && let Some(name) = query.target_role()
            && let Some(id) = auth.resolve(&name).await
        {
            return query.with_grantee(id);
        }
        query
    }

    pub fn register(&self, state: &Session, client: Client) {
        self.manager
            .graph
            .lock()
            .unwrap()
            .register(self.owner, state, client);
    }

    pub fn active(&self, state: &Session, query: &Query) -> Option<graph::Instant> {
        let (database, epoch) = state.lock_scope();
        self.manager
            .graph
            .lock()
            .unwrap()
            .active(self.owner, Scope(database, epoch), query.text())
    }

    pub fn idle(&self, state: &Session) {
        self.manager.graph.lock().unwrap().idle(self.owner, state);
    }

    fn savepoint(&mut self, depth: usize, rollback: bool) {
        self.savepoints.resize_with(depth, || {
            self.manager.graph.lock().unwrap().grants(self.owner)
        });
        if rollback && let Some(grants) = self.savepoints.last() {
            self.rewound_portals = true;
            self.manager
                .graph
                .lock()
                .unwrap()
                .rewind(self.owner, grants.clone());
            self.manager.changes.send_replace(());
        }
    }

    pub fn release(&mut self) {
        self.savepoints.clear();
        if self.manager.graph.lock().unwrap().release(self.owner) {
            self.manager.changes.send_replace(());
        }
    }

    async fn acquire(
        &mut self,
        conn: &mut (impl AsyncRead + Unpin),
        key: Key,
        mode: Mode,
        nowait: bool,
        timeout: u32,
        mut cancel: watch::Receiver<bool>,
    ) -> Result<(), Diagnostic> {
        let mut changed = self.manager.changes.subscribe();
        let deadline = tokio::time::sleep(Duration::from_millis(timeout.into()));
        tokio::pin!(deadline);
        let error = |code, message| Diagnostic {
            code,
            message,
            position: 0,
        };
        loop {
            let outcome = self
                .manager
                .graph
                .lock()
                .unwrap()
                .acquire(self.owner, &key, mode);
            match outcome {
                Outcome::Granted => return Ok(()),
                Outcome::Full => return Err(error("53200", "too many locks")),
                Outcome::Waiting | Outcome::Deadlock if nowait => {
                    return Err(error("55P03", "could not obtain lock on relation"));
                }
                Outcome::Deadlock => return Err(error("40P01", "deadlock detected")),
                Outcome::Waiting => {}
            }
            // Probe the same stream (including TLS) for EOF. Preserve pipelined
            // bytes, e.g. Sync following Execute, for the regular frame decoder.
            let mut buf = [0; 512];
            tokio::select! {
                biased;
                _ = cancel.wait_for(|v| *v) => return Err(error("57014", "canceling statement due to user request")),
                _ = &mut deadline, if timeout != 0 => return Err(error("55P03", "canceling statement due to lock timeout")),
                _ = changed.changed() => (),
                read = conn.read(&mut buf) => {
                    match read {
                        Ok(0) | Err(_) => return Err(error("08006", "disconnected while waiting for lock")),
                        Ok(n) => {
                            self.pending.get_mut().extend(&buf[..n]);
                            if self.pending.get_ref().len() > 4096 {
                                return Err(error("53300", "lock wait pipeline exhausted"));
                            }
                        }
                    }
                }
            }
        }
    }

    // The core derives exact keys from bound values after row locks.
    // Wait outside the proposal gate and rebind against the latest heap.
    async fn execute_with_keys(
        &mut self,
        conn: &mut (impl AsyncRead + Unpin),
        db: &crate::Server,
        state: &mut Session,
        mut query: Query,
        cancel: watch::Receiver<bool>,
    ) -> Result<Output, Diagnostic> {
        loop {
            let set = db
                .execute_cancellable(state, query.clone(), cancel.clone())
                .await?;
            if set.unique_keys().is_empty() {
                return Ok(set);
            }
            let (database, epoch) = state.lock_scope();
            for &(id, value) in set.unique_keys() {
                if let Err(e) = self
                    .acquire(
                        conn,
                        Key::unique(Scope(database, epoch), id, value),
                        Mode::Exclusive,
                        false,
                        state.lock_timeout(),
                        cancel.clone(),
                    )
                    .await
                {
                    state.fail();
                    return Err(e);
                }
            }
            query = query.with_unique_grants(set);
        }
    }

    pub async fn release_failed(
        &mut self,
        db: &crate::Server,
        state: &mut Session,
    ) -> Result<(), Diagnostic> {
        if let Some(abort) = state.failed_rollback() {
            // Cancellation of the statement cannot cancel its cleanup.
            if let Err(error) = db.execute_in(state, abort).await {
                // A rewind needs fresh WAL for its marker and quorum
                // barrier. Only the full outcome has reserved headroom.
                let full = state.cleanup_fallback(error)?;
                db.execute_in(state, full).await?;
            }
        }
        if state.savepoint_depth() == 0 {
            self.release();
        } else {
            self.savepoint(state.savepoint_depth(), true);
        }
        Ok(())
    }

    pub async fn execute(
        &mut self,
        conn: &mut (impl AsyncRead + Unpin),
        db: &crate::Server,
        state: &mut Session,
        mut query: Query,
        cancel: watch::Receiver<bool>,
        implicit: bool,
    ) -> Result<ResultSet, Diagnostic> {
        let (database, epoch) = state.lock_scope();
        let scope = Scope(database, epoch);
        query.set_transaction_start(self.active(state, &query));
        let mut inspect = None;
        let mut update = None;
        let mut rewrite = false;
        if state.status() != b'E' && !state.private_statement(&query) {
            let relation = |name| Key::relation(scope, state.lock_relation(name));
            let requests = match query.lock_action(state.status() == b'T' && !implicit) {
                Some(Action::Join(tables)) => tables
                    .into_iter()
                    .map(|name| Some((relation(name), Mode::AccessShare, false)))
                    .collect::<Vec<_>>(),
                Some(Action::KeyShare(table, probe)) => {
                    update = Some((probe, true));
                    vec![Some((relation(table), Mode::RowShare, false))]
                }
                Some(Action::Rewrite(table, probe)) => {
                    rewrite = true;
                    update = Some((probe, false));
                    vec![Some((relation(table), Mode::AccessExclusive, false))]
                }
                Some(Action::Copy {
                    target,
                    source,
                    mut probe,
                }) => {
                    let source_lock = if state.private_relation(&source) {
                        query = query.with_private_source();
                        probe = probe.with_private_source();
                        None
                    } else {
                        Some((relation(source), Mode::AccessShare, false))
                    };
                    update = Some((probe, false));
                    vec![
                        Some((relation(target), Mode::RowExclusive, false)),
                        source_lock,
                    ]
                }
                Some(Action::Update(table, probe)) => {
                    update = Some((probe, false));
                    vec![Some((relation(table), Mode::RowExclusive, false))]
                }
                Some(Action::Acquire(table, mode, nowait)) => {
                    vec![Some((relation(table), mode, nowait))]
                }
                Some(Action::Reserve(source, target)) => {
                    [source.map(relation), Some(Key::reservation(scope, &target))]
                        .map(|key| key.map(|k| (k, Mode::AccessExclusive, false)))
                        .into()
                }
                Some(Action::Blockers(pid)) => {
                    inspect = Some(Owner(pid));
                    vec![]
                }
                None => vec![],
            };
            // An unauthorized exclusive waiter would block subsequent
            // readers even if the table holder never released its lock.
            if state.role().is_some()
                && requests.first().is_some_and(Option::is_some)
                && let Some(check) = query.before_wait()
                && let Err(error) = db
                    .execute_cancellable(state, self.resolve(check).await, cancel.clone())
                    .await
            {
                self.release_failed(db, state).await?;
                return Err(error);
            }
            for (key, mode, nowait) in requests.into_iter().flatten() {
                if !state.permits_table_lock(mode) {
                    continue;
                }
                if let Err(error) = self
                    .acquire(
                        conn,
                        key,
                        mode,
                        nowait,
                        state.lock_timeout(),
                        cancel.clone(),
                    )
                    .await
                {
                    state.fail();
                    self.release_failed(db, state).await?;
                    return Err(error);
                }
                query = query.with_lock_grant();
            }
        }
        // Freeze the statement's matching homes before waiting. A second
        // barrier rechecks just these rows, excluding concurrent inserts.
        if let Some((probe, key_share)) = update {
            let autocommit = state.status() == b'I';
            let set = match db.execute_cancellable(state, probe, cancel.clone()).await {
                Ok(set) => set,
                Err(error) => {
                    self.release_failed(db, state).await?;
                    return Err(error);
                }
            };
            // The rewrite already holds AccessExclusive on every home.
            let homes = if rewrite { &[][..] } else { set.update_homes() };
            for (i, &(page, slot)) in homes.iter().enumerate() {
                // Uncontested grants never suspend. Yield between chunks
                // without dropping earlier locks or refreshing the probe.
                if i != 0 && i % 128 == 0 {
                    tokio::task::yield_now().await;
                    if *cancel.borrow() {
                        let error = state.cancel_statement();
                        self.release_failed(db, state).await?;
                        return Err(error);
                    }
                }
                if let Err(error) = self
                    .acquire(
                        conn,
                        Key::row(scope, page, slot),
                        set.row_mode(),
                        false,
                        state.lock_timeout(),
                        cancel.clone(),
                    )
                    .await
                {
                    state.fail();
                    self.release_failed(db, state).await?;
                    return Err(error);
                }
            }
            if key_share {
                let result = db
                    .execute_cancellable(state, query.recheck(set), cancel)
                    .await;
                if result.is_err() {
                    self.release_failed(db, state).await?;
                }
                return result.map(|output| output.result);
            }
            // Re-enter the proposal gate between bounded batches so unrelated writers
            // can progress. Never carry a private page across the gate.
            let mut run = StatementRun::after_probe(query, set, autocommit);
            let result = loop {
                let batch = run.request();
                let result = self
                    .execute_with_keys(conn, db, state, batch, cancel.clone())
                    .await;
                #[cfg(test)]
                if let Ok(page) = &result
                    && let Some(hook) = &mut self.after_update_page
                {
                    hook(page.has_update_candidates());
                }
                // A provisional page is durable but the outcome is still
                // undecided. Honor cancellation until we submit COMMIT.
                if result.is_ok() && state.status() == b'T' && *cancel.borrow() {
                    break Err(state.cancel_statement());
                }
                if let std::ops::ControlFlow::Break(done) = run.advance(result) {
                    break done;
                }
            };
            if result.is_err() {
                state.fail();
            }
            if let Some(end) = run.finish(state, result.is_ok()) {
                // Cleanup must survive cancellation of the originating query.
                if let Err(error) = db.execute_in(state, end).await {
                    self.release_failed(db, state).await?;
                    return Err(error);
                }
            }
            if result.is_err() {
                self.release_failed(db, state).await?;
            }
            return result.map(|mut rows| {
                if rewrite {
                    rows.tag = "ALTER TABLE".into();
                }
                rows.result
            });
        }
        let result = self
            .execute_with_keys(conn, db, state, self.resolve(query).await, cancel)
            .await;
        if result.is_err() {
            self.release_failed(db, state).await?;
        }
        let mut set = result?;
        if let Some(destination) = set.private_destination() {
            self.manager
                .graph
                .lock()
                .unwrap()
                .record_private(self.owner, scope, destination);
        }
        self.savepoint(state.savepoint_depth(), set.tag == "ROLLBACK");
        if let Some(pid) = inspect {
            let blockers = self.manager.graph.lock().unwrap().blockers(scope, pid);
            set.text = Some(
                blockers
                    .iter()
                    .map(|id| id.0.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            );
        }
        if let Err(error) = set.observe(state, |view| {
            let mut rows = self
                .manager
                .graph
                .lock()
                .unwrap()
                .snapshot(view, state, scope)?;
            if matches!(view, vedb::sql::View::Locks) {
                use vedb::sql::Scalar::{Integer, Text};
                let roots =
                    state.lock_relation_oids(rows.iter().filter_map(|row| match row.last() {
                        Some(Text(name)) => Some(name.as_str()),
                        _ => None,
                    }))?;
                for row in &mut rows {
                    if let Some(Text(name)) = row.last()
                        && let Some(Some(id)) = roots.get(name)
                    {
                        row[2] = Integer((*id).into());
                    }
                }
            }
            Ok(rows)
        }) {
            state.fail();
            self.release_failed(db, state).await?;
            return Err(error);
        }
        Ok(set.result)
    }
}

impl Drop for Locks {
    fn drop(&mut self) {
        if self.manager.graph.lock().unwrap().disconnect(self.owner) {
            self.manager.changes.send_replace(());
        }
    }
}
