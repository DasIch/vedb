//! One deterministic wait-for graph per listener. A backend can have only
//! one active transaction and one outstanding request at any instant.
use std::collections::{BTreeMap, BTreeSet};
use vedb::{DatabaseId, sql::Mode};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Scope(pub DatabaseId, pub Option<(u64, u64)>);

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key(pub Scope, pub String);

impl Key {
    // '#' cannot start a supported SQL identifier.
    pub fn reservation(scope: Scope, name: &str) -> Self {
        Self(scope, format!("#{name}"))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Owner(pub u32);

#[derive(Default)]
pub struct Graph {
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
