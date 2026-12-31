//! Only the definition enters the shared log. Each local version is a
//! bounded immutable table image. Readers pin it by Arc, and a writer
//! keeps a private replacement until the SQL outcome is known.
use super::*;
use temp::Table;

pub(super) type Images = Arc<BTreeMap<Relation, Arc<Table>>>;

#[derive(Clone, Default)]
pub(super) struct Pending(Images);

fn stale() -> Diagnostic {
    Diagnostic {
        code: "40001",
        message: "concurrent unlogged table change",
        position: 1,
    }
}
impl Pending {
    pub(super) fn stage(&mut self, id: Relation, table: Table) {
        Arc::make_mut(&mut self.0).insert(id, Arc::new(table));
    }
    pub(super) fn empty(&self) -> bool {
        self.0.is_empty()
    }
    pub(super) fn validate(&self, heap: &Heap) -> Result<(), Diagnostic> {
        for (id, table) in self.0.iter() {
            if table.generation != heap.local_rows.get(id).map_or(0, |t| t.generation) {
                return Err(stale());
            }
        }
        Ok(())
    }
}

impl Heap {
    pub(super) fn shared_source(
        &self,
        session: &Session,
        binding: &Binding,
    ) -> Result<Arc<Table>, Diagnostic> {
        let id = binding.relation;
        let images = session
            .snapshot
            .as_ref()
            .map_or(&self.local_rows, |snap| &snap.local_rows);
        if let Some(table) = session.temp.shared.0.get(&id).or_else(|| images.get(&id)) {
            return Ok(table.clone());
        }
        Ok(Arc::new(Table {
            _credit: session.temp.reserve()?,
            fields: tuple::fields(&binding.descriptor).map_err(storage_error)?,
            constraint: unique::constraint(&binding.descriptor),
            action: sql::OnCommit::Preserve,
            rows: vec![],
            generation: 0,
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
        if request.probe {
            return Ok(Bound::Probe(sql::Mode::RowExclusive, vec![]));
        }
        let write =
            !matches!(stmt, Statement::Scan(..)) && !matches!(request.phase, sql::Phase::Describe);
        // The listener's key lock space is relation-scoped. No physical
        // index uses this root, so one key serializes all local writers.
        if write && request.granted && request.unique_keys.as_ref() != [(id.1, 0)] {
            return Ok(Bound::Keys(vec![(id.1, 0)]));
        }
        let source = self.shared_source(session, binding)?;
        if write && source.generation != self.local_rows.get(&id).map_or(0, |t| t.generation) {
            return Err(stale());
        }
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
            for (id, mut table) in Arc::unwrap_or_clone(pending.0) {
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
