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
pub struct Key(pub Scope, pub String);

impl Key {
    fn is_relation(&self) -> bool {
        // Exclude the private name reservations and UPDATE row keys.
        !self.1.starts_with(['#', '@'])
    }

    // '#' cannot start a supported SQL identifier.
    pub fn reservation(scope: Scope, name: &str) -> Self {
        Self(scope, format!("#{name}"))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Owner(pub u32);

#[derive(Default)]
pub struct Graph {
    sessions: BTreeMap<Owner, Activity>,
    held: BTreeMap<Owner, BTreeMap<Key, Vec<Mode>>>,
    queue: Vec<(Owner, Key, Mode)>,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Granted,
    Waiting,
    Deadlock,
    Full,
}

impl Graph {
    fn conflicts(&self, owner: Owner, key: &Key, mode: Mode) -> bool {
        self.held
            .get(&owner)
            .and_then(|held| held.get(key))
            .is_some_and(|modes| modes.iter().any(|m| m.conflicts(mode)))
    }

    pub fn blockers(&self, scope: Scope, owner: Owner) -> BTreeSet<Owner> {
        let Some((_, key, mode)) = self
            .queue
            .iter()
            .find(|(id, key, _)| *id == owner && key.0 == scope)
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
            .filter(|(_, table, m)| table == key && m.conflicts(*mode))
            .map(|(id, ..)| *id);
        granted.chain(ahead).collect()
    }

    fn in_scope(&self, owner: Owner, scope: Scope) -> bool {
        self.queue
            .iter()
            .any(|(id, key, _)| *id == owner && key.0 == scope)
    }

    pub fn acquire(&mut self, owner: Owner, key: &Key, mode: Mode) -> Outcome {
        if let Some(held) = self.held.get(&owner) {
            // The destination is private to this owner. An ordinary
            // relation lock here would make lookups of a never-visible
            // table wait. Any earlier DROP keeps its original grant.
            if !key.1.starts_with('#') && held.contains_key(&Key::reservation(key.0, &key.1)) {
                return Outcome::Granted;
            }
            if let Some(modes) = held.get(key) {
                if modes.contains(&mode) {
                    return Outcome::Granted;
                }
            } else if held.len() == 128 {
                return Outcome::Full;
            }
        }
        let new = !self.in_scope(owner, key.0);
        if new {
            // Queue upgrades ahead of waiters already blocked by us.
            let index = self
                .queue
                .iter()
                .position(|(_, table, m)| table == key && self.conflicts(owner, key, *m))
                .unwrap_or(self.queue.len());
            self.queue.insert(index, (owner, key.clone(), mode));
        }
        let blockers = self.blockers(key.0, owner);
        if blockers.is_empty() {
            self.queue.retain(|(id, ..)| *id != owner);
            self.held
                .entry(owner)
                .or_default()
                .entry(key.clone())
                .or_default()
                .push(mode);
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

    pub fn release(&mut self, owner: Owner) -> bool {
        let before = self.queue.len();
        self.queue.retain(|(id, ..)| *id != owner);
        self.held.remove(&owner).is_some() || self.queue.len() != before
    }
}

struct Activity {
    scope: Scope,
    role: Option<RoleId>,
    user: String,
    state: &'static str,
    query: String,
}

impl Graph {
    pub fn register(&mut self, owner: Owner, state: &Session, user: String) {
        let (database, epoch) = state.lock_scope();
        self.sessions.insert(
            owner,
            Activity {
                scope: Scope(database, epoch),
                role: state.role(),
                user,
                state: "idle",
                query: String::new(),
            },
        );
    }

    pub fn active(&mut self, owner: Owner, scope: Scope, sql: &str) {
        if let Some(session) = self.sessions.get_mut(&owner) {
            session.scope = scope;
            session.state = "active";
            session.query.clear();
            session.query.push_str(&sql[..sql.floor_char_boundary(256)]);
        }
    }

    pub fn idle(&mut self, owner: Owner, state: &Session) {
        if let Some(session) = self.sessions.get_mut(&owner) {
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
                    } else if self
                        .queue
                        .iter()
                        .any(|(id, key, _)| *id == owner && key.0 == scope && key.is_relation())
                    {
                        (Text("Lock".into()), Text("relation".into()))
                    } else if session.state != "active" {
                        (Text("Client".into()), Text("ClientRead".into()))
                    } else {
                        (Null, Null)
                    };
                    rows.push(vec![
                        pid(owner),
                        Text(session.user.clone()),
                        if visible {
                            Text(session.state.into())
                        } else {
                            Null
                        },
                        kind,
                        event,
                        Text(if visible {
                            session.query.clone()
                        } else {
                            "<insufficient privilege>".into()
                        }),
                    ]);
                }
            }
            View::Locks => {
                let mut record = |owner: Owner, key: &Key, mode: Mode, granted: bool| {
                    if key.0 != scope || !key.is_relation() {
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
                        Text(key.1.clone()),
                        pid(owner),
                        Text(format!("{mode:?}Lock")),
                        Bool(granted),
                    ]);
                    Ok(())
                };
                for (&owner, tables) in &self.held {
                    for (key, modes) in tables {
                        for &mode in modes {
                            record(owner, key, mode, true)?;
                        }
                    }
                }
                for (owner, key, mode) in &self.queue {
                    record(*owner, key, *mode, false)?;
                }
            }
        }
        Ok(rows)
    }
}
