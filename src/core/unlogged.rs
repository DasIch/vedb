//! Only the definition enters the shared log. Each local version is a
//! bounded immutable table image. Readers pin it by Arc, and a writer
//! keeps a private replacement until the SQL outcome is known.
use super::*;
use temp::Table;

pub(super) type Images = Arc<BTreeMap<Relation, Arc<Table>>>;

// IDs survive updates and compaction. A clean restart can assign fresh
// IDs because no session or statement selection survives a restart.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Stamp {
    pub id: usize,
    pub revision: usize,
}
#[derive(Clone, Default)]
pub(super) struct Versions {
    pub rows: Vec<Stamp>,
    next: usize,
}
impl Versions {
    fn locate(&self, id: usize) -> Option<usize> {
        self.rows.binary_search_by_key(&id, |stamp| stamp.id).ok()
    }

    fn unchanged(&self, stamp: Stamp) -> Result<usize, Diagnostic> {
        self.locate(stamp.id)
            .filter(|&i| self.rows[i] == stamp)
            .ok_or_else(stale)
    }

    pub(super) fn insert(&mut self, revision: usize) {
        self.rows.push(Stamp {
            id: self.next,
            revision,
        });
        self.next += 1;
    }
}

#[derive(Clone, Default)]
pub(super) struct Pending {
    base: Images,
    edited: Images,
}

fn stale() -> Diagnostic {
    Diagnostic {
        code: "40001",
        message: "concurrent unlogged row change",
        position: 1,
    }
}

impl Pending {
    pub(super) fn stage(&mut self, id: Relation, base: Arc<Table>, table: Table) {
        Arc::make_mut(&mut self.base).entry(id).or_insert(base);
        Arc::make_mut(&mut self.edited).insert(id, Arc::new(table));
    }
    pub(super) fn empty(&self) -> bool {
        self.edited.is_empty()
    }

    // PostgreSQL detects a stale target before checking replacement keys.
    // Own updates retain their original identity. Own inserts have no base row.
    pub(super) fn check_target(
        &self,
        heap: &Heap,
        id: Relation,
        source: &Table,
        stamp: Stamp,
    ) -> Result<(), Diagnostic> {
        let base = self.base.get(&id).map_or(source, AsRef::as_ref);
        if let Some(current) = heap
            .local_rows
            .get(&id)
            .filter(|t| t.generation != base.generation)
            && let Some(i) = base.versions.locate(stamp.id)
        {
            current.versions.unchanged(base.versions.rows[i])?;
        }
        Ok(())
    }

    // Key checks see concurrent commits, even when the writer's
    // Repeatable Read snapshot still contains a key that has been freed.
    pub(super) fn key_source(
        &self,
        heap: &Heap,
        storage: &temp::Storage,
        id: Relation,
        source: &Arc<Table>,
    ) -> Result<Arc<Table>, Diagnostic> {
        let Some(current) = heap
            .local_rows
            .get(&id)
            .filter(|t| t.generation != source.generation)
        else {
            return Ok(source.clone());
        };
        if let Some(base) = self.base.get(&id) {
            return merge(storage, base, source, current).map(Arc::new);
        }
        Ok(current.clone())
    }
    // Repeatable Read keeps the original snapshot plus own writes. Validate
    // the publication image separately, including keys outside that snapshot.
    pub(super) fn check(
        &self,
        heap: &Heap,
        storage: &temp::Storage,
        id: Relation,
        source: &Table,
        edited: &Table,
    ) -> Result<(), Diagnostic> {
        let base = self.base.get(&id).map_or(source, AsRef::as_ref);
        if let Some(current) = heap
            .local_rows
            .get(&id)
            .filter(|t| t.generation != base.generation)
        {
            edited.validate_image(false)?;
            merge(storage, base, edited, current)?;
            Ok(())
        } else {
            edited.validate()
        }
    }

    // Build the complete image before proposing the permanent outcome.
    // The listener's writer lock prevents later changes. Embedded sessions
    // can interleave until COMMIT and therefore recheck against current here.
    pub(super) fn prepare(&self, heap: &Heap, storage: &temp::Storage) -> Result<Self, Diagnostic> {
        let mut prepared = self.clone();
        for (id, edited) in self.edited.iter() {
            let base = &self.base[id];
            if let Some(current) = heap
                .local_rows
                .get(id)
                .filter(|t| t.generation != base.generation)
            {
                let merged = merge(storage, base, edited, current)?;
                Arc::make_mut(&mut prepared.edited).insert(*id, Arc::new(merged));
            }
        }
        Ok(prepared)
    }
}

// Compare stable identities, not values. Even an update which restores
// the previous value creates a new revision and conflicts with a stale edit.
fn merge(
    storage: &temp::Storage,
    base: &Table,
    edited: &Table,
    current: &Table,
) -> Result<Table, Diagnostic> {
    let credit = storage.reserve()?;
    let mut result = current.clone();
    result._credit = credit;
    let revision = current.generation + 1;
    let mut deleted = vec![false; current.rows.len()];
    for stamp in &base.versions.rows {
        let change = edited.versions.locate(stamp.id);
        if change.is_some_and(|i| edited.versions.rows[i] == *stamp) {
            continue;
        }
        let index = current.versions.unchanged(*stamp)?;
        if let Some(i) = change {
            result.rows[index] = edited.rows[i].clone();
            result.versions.rows[index].revision = revision;
        } else {
            deleted[index] = true;
        }
    }
    if deleted.contains(&true) {
        let keep = || {
            let mut positions = deleted.iter();
            move || !*positions.next().expect("one marker per row")
        };
        let mut keep_row = keep();
        let mut keep_stamp = keep();
        result.rows.retain(|_| keep_row());
        result.versions.rows.retain(|_| keep_stamp());
    }
    for (stamp, row) in edited.versions.rows.iter().zip(&edited.rows) {
        if stamp.id >= base.versions.next {
            result.versions.insert(revision);
            result.rows.push(row.clone());
        }
    }
    result.validate()?;
    Ok(result)
}

impl Heap {
    pub(super) fn shared_source(
        &self,
        session: &Session,
        binding: &Binding,
    ) -> Result<Arc<Table>, Diagnostic> {
        let id = binding.relation;
        let images = session
            .transaction
            .snapshot
            .as_ref()
            .map_or(&self.local_rows, |snap| &snap.local_rows);
        if let Some(table) = session
            .temp
            .shared
            .edited
            .get(&id)
            .or_else(|| images.get(&id))
        {
            return Ok(table.clone());
        }
        Ok(Arc::new(Table {
            _credit: session.temp.reserve()?,
            fields: tuple::fields(&binding.descriptor).map_err(storage_error)?,
            constraint: unique::constraint(&binding.descriptor),
            action: sql::OnCommit::Preserve,
            rows: vec![],
            generation: 0,
            versions: Default::default(),
        }))
    }
    pub(super) fn shared_image(
        &self,
        session: &Session,
        request: &sql::Query,
        binding: &Binding,
        stmt: Statement,
    ) -> Result<Bound, Diagnostic> {
        let id = binding.relation;
        let write =
            !matches!(stmt, Statement::Scan(..)) && !matches!(request.phase, sql::Phase::Describe);
        // The listener's key lock space is relation-scoped. No physical
        // index uses this root, so one key serializes all local writers.
        if write && request.context.granted && request.context.unique_keys.as_ref() != [(id.1, 0)] {
            return Ok(Bound::Keys(vec![(id.1, 0)]));
        }
        let source = self.shared_source(session, binding)?;
        self.local_image(session, request, stmt, Some((id, source)))
    }
}

impl Core {
    // Both callers still own the SQL admission gate. A proposal that
    // failed admission, was fenced, or failed to persist cannot get here.
    pub(crate) fn publish_local(&self, session: &mut Session) {
        if session.status() != b'I' || !self.unlogged_active {
            return;
        }
        let mut heap = self.heap.lock().unwrap();
        let pending = std::mem::take(&mut session.temp.shared);
        let pending_was_empty = pending.empty();
        if !pending_was_empty {
            let images = Arc::make_mut(&mut heap.local_rows);
            for (id, mut table) in Arc::unwrap_or_clone(pending.edited) {
                Arc::make_mut(&mut table).generation += 1;
                images.insert(id, table);
            }
        }
        if !std::mem::take(&mut heap.sweep_local) && pending_was_empty {
            return;
        }
        let dropped = heap
            .local_rows
            .keys()
            .filter(|id| {
                heap.namespaces.expired(id.0)
                    || !heap
                        .visible_bindings(id.0, None)
                        .any(|b| b.relation == **id)
            })
            .copied()
            .collect::<Vec<_>>();
        for id in dropped {
            Arc::make_mut(&mut heap.local_rows).remove(&id);
        }
    }
}
mod restart;

#[test]
fn unlogged_requires_outermost_descriptor_and_fixed_storage_domain() {
    for descriptor in [
        "!L!Lk",
        "!L!Rk",
        "!R!Lk",
        "!L!A;!ik",
        "!A;!Lk",
        "!P!Lk",
        "!L!C11!tk",
        "!L!@0/k",
    ] {
        assert!(tuple::fields(descriptor).is_err(), "{descriptor}");
    }
    assert!(alter::transition("k", "!A;!lk", Some(1)));
    assert!(alter::transition("k", "!A1;!ik,iv", None));
    for old in ["!Lk", "!Rk"] {
        assert!(!alter::transition(old, "!A;!lk", Some(1)));
        assert!(!alter::transition(old, "!A1;!ik,iv", None));
    }
}
