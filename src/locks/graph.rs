//! One deterministic wait-for graph per listener. A backend can have only
//! one active transaction and one outstanding request at any instant.
use std::collections::{BTreeMap, BTreeSet};
use vedb::{
    DatabaseId, RoleId, Session,
    sql::{Diagnostic, Mode, Row, Scalar, View},
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Scope(pub DatabaseId, pub Option<(u64, u64)>);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key(Scope, Resource);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Resource {
    Unique(usize, i64),
    Relation(String),
    Reservation(String),
    Row(usize, usize),
}

impl Key {
    pub fn unique(scope: Scope, id: usize, value: i64) -> Self {
        Self(scope, Resource::Unique(id, value))
    }

    pub fn relation(scope: Scope, name: String) -> Self {
        Self(scope, Resource::Relation(name))
    }

    pub fn reservation(scope: Scope, name: &str) -> Self {
        Self(scope, Resource::Reservation(name.into()))
    }

    pub fn row(scope: Scope, page: usize, slot: usize) -> Self {
        Self(scope, Resource::Row(page, slot))
    }
}

// One lock entry per touched home page. Every slot needs at least a
// two-byte offset on a 4 KiB page. Keep exact row keys in the wait queue
// so unrelated rows on the same page never conflict.
#[derive(Clone, Default)]
pub(super) struct Grants {
    private: BTreeSet<Key>,
    tables: BTreeMap<Key, Vec<Mode>>,
    rows: BTreeMap<(Scope, usize), RowGrants>,
}

// Two bits per slot encode increasing lock strength. The existing
// conflict matrix on these three modes is the row lock matrix:
// KEY SHARE coexists with NO KEY UPDATE, writers conflict with one
// another, and a key change or DELETE conflicts with both.
#[derive(Clone, Default)]
struct RowGrants {
    key_share: [u64; 32],
    writer: [u64; 32],
}

impl RowGrants {
    fn mode(&self, slot: usize) -> Option<Mode> {
        let has = |bits: &[u64; 32]| bits[slot / 64] & (1 << (slot % 64)) != 0;
        match (has(&self.key_share), has(&self.writer)) {
            (false, false) => None,
            (true, false) => Some(Mode::RowShare),
            (false, true) => Some(Mode::ShareUpdateExclusive),
            (true, true) => Some(Mode::Exclusive),
        }
    }

    fn set(&mut self, slot: usize, mode: Mode) {
        let bit = 1 << (slot % 64);
        let i = slot / 64;
        match mode {
            Mode::RowShare => self.key_share[i] |= bit,
            Mode::ShareUpdateExclusive => {
                self.key_share[i] &= !bit;
                self.writer[i] |= bit;
            }
            Mode::Exclusive => {
                self.key_share[i] |= bit;
                self.writer[i] |= bit;
            }
            _ => unreachable!("invalid row lock mode"),
        }
    }
}

impl Grants {
    fn row_mode(&self, scope: Scope, page: usize, slot: usize) -> Option<Mode> {
        self.rows.get(&(scope, page))?.mode(slot)
    }

    fn full(&self) -> bool {
        self.tables.len() + self.rows.len() >= 128
    }

    fn grant(&mut self, key: &Key, mode: Mode) {
        if let Resource::Row(page, slot) = key.1 {
            self.rows.entry((key.0, page)).or_default().set(slot, mode);
        } else {
            self.tables.entry(key.clone()).or_default().push(mode);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Owner(pub u32);

pub struct Graph {
    clock: Box<dyn FnMut() -> Instant + Send>,
    sessions: BTreeMap<Owner, Activity>,
    held: BTreeMap<Owner, Grants>,
    queue: Vec<(Owner, Key, Mode, Option<Instant>)>,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Granted,
    Waiting,
    Deadlock,
    Full,
}

#[cfg(test)]
impl Default for Graph {
    fn default() -> Self {
        Self::new(|| chrono::DateTime::UNIX_EPOCH.with_timezone(&chrono_tz::UTC))
    }
}

impl Graph {
    pub(super) fn new(clock: impl FnMut() -> Instant + Send + 'static) -> Self {
        Self {
            clock: Box::new(clock),
            sessions: BTreeMap::new(),
            held: BTreeMap::new(),
            queue: Vec::new(),
        }
    }

    fn conflicts(&self, owner: Owner, key: &Key, mode: Mode) -> bool {
        self.held.get(&owner).is_some_and(|held| match key.1 {
            Resource::Row(page, slot) => held
                .row_mode(key.0, page, slot)
                .is_some_and(|m| m.conflicts(mode)),
            _ => held
                .tables
                .get(key)
                .is_some_and(|modes| modes.iter().any(|m| m.conflicts(mode))),
        })
    }

    pub fn blockers(&self, scope: Scope, owner: Owner) -> BTreeSet<Owner> {
        let Some((_, key, mode, _)) = self
            .queue
            .iter()
            .find(|(id, key, _, _)| *id == owner && key.0 == scope)
        else {
            return BTreeSet::new();
        };
        let granted = self
            .held
            .keys()
            .copied()
            .filter(|id| *id != owner && self.conflicts(*id, key, *mode));
        let ahead = self
            .queue
            .iter()
            .take_while(|(id, ..)| *id != owner)
            .filter(|(_, table, m, _)| table == key && m.conflicts(*mode))
            .map(|(id, ..)| *id);
        granted.chain(ahead).collect()
    }

    fn in_scope(&self, owner: Owner, scope: Scope) -> bool {
        self.queue
            .iter()
            .any(|(id, key, _, _)| *id == owner && key.0 == scope)
    }

    pub(super) fn record_private(&mut self, owner: Owner, scope: Scope, name: &str) {
        if let Some(held) = self.held.get_mut(&owner)
            && held.private.len() < 128
        {
            held.private.insert(Key::relation(scope, name.into()));
        }
    }

    pub fn acquire(&mut self, owner: Owner, key: &Key, mode: Mode) -> Outcome {
        // Only a successful CREATE or RENAME identifies a private destination.
        // A basename reservation may refer to a different schema. Keep the
        // conservative shared key for all other holders and waiters.
        let shared;
        let key = if let Resource::Relation(name) = &key.1
            && let Some((_, base)) = name.split_once('.')
        {
            if self
                .held
                .get(&owner)
                .is_some_and(|held| held.private.contains(key))
            {
                return Outcome::Granted;
            }
            shared = Key::relation(key.0, base.into());
            &shared
        } else {
            key
        };
        if let Some(held) = self.held.get(&owner) {
            if let Resource::Row(page, slot) = key.1 {
                if held
                    .row_mode(key.0, page, slot)
                    .is_some_and(|m| m == mode || m == Mode::Exclusive || mode == Mode::RowShare)
                {
                    return Outcome::Granted;
                }
                if held.full() && !held.rows.contains_key(&(key.0, page)) {
                    return Outcome::Full;
                }
            } else if let Some(modes) = held.tables.get(key) {
                if modes.contains(&mode) {
                    return Outcome::Granted;
                }
            } else if held.full() {
                return Outcome::Full;
            }
        }
        let new = !self.in_scope(owner, key.0);
        if new {
            // Queue upgrades ahead of waiters already blocked by us.
            let index = self
                .queue
                .iter()
                .position(|(_, table, m, _)| table == key && self.conflicts(owner, key, *m))
                .unwrap_or(self.queue.len());
            let waitstart = matches!(key.1, Resource::Relation(_)).then(&mut self.clock);
            self.queue
                .insert(index, (owner, key.clone(), mode, waitstart));
        }
        let blockers = self.blockers(key.0, owner);
        if blockers.is_empty() {
            self.queue.retain(|(id, ..)| *id != owner);
            self.held.entry(owner).or_default().grant(key, mode);
            return Outcome::Granted;
        }
        // Only a new edge can close a cycle. Choose its requester as victim.
        if new {
            let mut seen = BTreeSet::new();
            let mut stack: Vec<_> = blockers.into_iter().collect();
            while let Some(next) = stack.pop() {
                if next == owner {
                    return Outcome::Deadlock;
                }
                if seen.insert(next) {
                    stack.extend(self.blockers(key.0, next));
                }
            }
        }
        Outcome::Waiting
    }

    pub(super) fn grants(&self, owner: Owner) -> Grants {
        self.held.get(&owner).cloned().unwrap_or_default()
    }

    pub(super) fn rewind(&mut self, owner: Owner, grants: Grants) {
        self.queue.retain(|(id, ..)| *id != owner);
        self.held.insert(owner, grants);
    }

    pub fn release(&mut self, owner: Owner) -> bool {
        let before = self.queue.len();
        self.queue.retain(|(id, ..)| *id != owner);
        self.held.remove(&owner).is_some() || self.queue.len() != before
    }
}

pub(super) type Instant = chrono::DateTime<chrono_tz::Tz>;

struct Activity {
    scope: Scope,
    role: Option<RoleId>,
    client: super::Client,
    user_oid: Option<u32>,
    backend_start: Instant,
    xact_start: Option<Instant>,
    query_start: Option<Instant>,
    state_change: Instant,
    state: &'static str,
    query: String,
}

impl Graph {
    pub fn register(&mut self, owner: Owner, state: &Session, client: super::Client) {
        let (database, epoch) = state.lock_scope();
        let start = (self.clock)();
        self.sessions.insert(
            owner,
            Activity {
                scope: Scope(database, epoch),
                role: state.role(),
                client,
                user_oid: state.role_oid(),
                backend_start: start,
                xact_start: None,
                query_start: None,
                state_change: start,
                state: "idle",
                query: String::new(),
            },
        );
    }

    pub fn active(&mut self, owner: Owner, scope: Scope, sql: &str) -> Option<Instant> {
        if let Some(session) = self.sessions.get_mut(&owner) {
            session.scope = scope;
            let start = (self.clock)();
            session.xact_start.get_or_insert(start);
            session.query_start = Some(start);
            session.state_change = start;
            session.state = "active";
            session.query.clear();
            session.query.push_str(&sql[..sql.floor_char_boundary(256)]);
            return session.xact_start;
        }
        None
    }

    pub fn idle(&mut self, owner: Owner, state: &Session) {
        if let Some(session) = self.sessions.get_mut(&owner) {
            if state.status() != b'T' {
                session.xact_start = None;
            }
            if session.state == "active" {
                session.state_change = (self.clock)();
            }
            session.state = match state.status() {
                b'T' => "idle in transaction",
                b'E' => "idle in transaction (aborted)",
                _ => "idle",
            };
        }
    }

    pub fn disconnect(&mut self, owner: Owner) -> bool {
        self.sessions.remove(&owner);
        self.release(owner)
    }

    // Freeze a single graph observation. Mask before evaluating any user
    // expression, including predicates on columns omitted from the output.
    pub fn snapshot(
        &self,
        view: View,
        observer: &Session,
        scope: Scope,
    ) -> Result<Vec<Row>, Diagnostic> {
        use Scalar::*;
        let pid = |id: Owner| Integer(id.0.into());
        let oid = |value: Option<u32>| value.map_or(Null, |v| Integer(v.into()));
        let database = oid(observer.database_oid());
        let mut rows = Vec::new();
        match view {
            View::Activity => {
                for (&owner, session) in &self.sessions {
                    if session.scope != scope {
                        continue;
                    }
                    let visible = observer.can_inspect(session.role);
                    let (kind, event) = if !visible {
                        (Null, Null)
                    } else if self.queue.iter().any(|(id, key, _, _)| {
                        *id == owner && key.0 == scope && matches!(key.1, Resource::Relation(_))
                    }) {
                        (Text("Lock".into()), Text("relation".into()))
                    } else if session.state != "active" {
                        (Text("Client".into()), Text("ClientRead".into()))
                    } else {
                        (Null, Null)
                    };
                    let client = &session.client;
                    let public = |value| if visible { value } else { Null };
                    rows.push(vec![
                        database.clone(),
                        observer
                            .database_name()
                            .map_or(Null, |name| Text(name.into())),
                        pid(owner),
                        Null, // leader_pid
                        oid(session.user_oid),
                        Text(client.user.clone()),
                        Text(client.application.clone()),
                        public(Text(client.peer.ip().to_string())),
                        Null, // client_hostname
                        public(Integer(client.peer.port().into())),
                        public(Timestamptz(session.backend_start)),
                        public(session.xact_start.map_or(Null, Timestamptz)),
                        public(session.query_start.map_or(Null, Timestamptz)),
                        public(Timestamptz(session.state_change)),
                        kind,
                        event,
                        public(Text(session.state.into())),
                        Null,
                        Null,
                        Null, // backend_xid, backend_xmin, query_id
                        Text(if visible {
                            session.query.clone()
                        } else {
                            "<insufficient privilege>".into()
                        }),
                        public(Text("client backend".into())),
                    ]);
                }
            }
            View::Locks => {
                let mut record = |owner: Owner, key: &Key, mode: Mode, wait: Option<Instant>| {
                    let Resource::Relation(name) = &key.1 else {
                        return Ok(());
                    };
                    if key.0 != scope {
                        return Ok(());
                    }
                    if rows.len() == 256 {
                        return Err(Diagnostic {
                            code: "54000",
                            message: "lock snapshot exceeds 256 rows",
                            position: 0,
                        });
                    }
                    rows.push(vec![
                        Text("relation".into()),
                        database.clone(),
                        Null, // relation resolved after dropping the graph guard
                        Null,
                        Null,
                        Null,
                        Null,
                        Null,
                        Null,
                        Null,
                        Null,
                        pid(owner),
                        Text(format!("{mode:?}Lock")),
                        Bool(wait.is_none()),
                        Bool(false),
                        wait.map_or(Null, Timestamptz),
                        Text(name.clone()),
                    ]);
                    Ok(())
                };
                for (&owner, grants) in &self.held {
                    for (key, modes) in &grants.tables {
                        for &mode in modes {
                            record(owner, key, mode, None)?;
                        }
                    }
                }
                for (owner, key, mode, start) in &self.queue {
                    record(*owner, key, *mode, *start)?;
                }
            }
        }
        Ok(rows)
    }
}
