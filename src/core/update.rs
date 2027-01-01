//! A home is a slot on an append-only insert page. Home page numbers
//! never recycle. Update pages have the page LSN as their generation.
//! Keep the direct target and its undo history together, newest last.
//! One immutable page plus its home list is one atomic Raft record.
use super::*;

pub(super) type Home = (usize, usize);
pub(super) const MAX_ROWS: usize = 64;
pub(super) struct Batch {
    pub writer: Option<u64>,
    pub homes: Vec<Home>,
}
#[derive(Default)]
pub(super) struct Versions {
    pub batches: BTreeMap<usize, Batch>,
    pub(super) deletions: BTreeSet<usize>,
    pub(super) targets: BTreeMap<Home, BTreeMap<u64, Home>>,
    pub slots: usize,
}

pub(super) struct Write {
    pub staged: overflow::Staged,
    pub keys: Vec<unique::Change>,
    pub delete: bool,
    pub homes: Vec<Home>,
    pub page: Box<Page>,
    pub leaf: secondary::Leaf,
    pub remaining: crate::execution::Candidates,
}

impl Decision {
    // The first page must apply before the session can use its writer.
    // Later pages consume disjoint suffixes of the same locked selection.
    // The proposal gate excludes any intervening page allocation.
    pub(super) fn update_continuation(&self, query: sql::Query, index: u64) -> Option<sql::Query> {
        let rows = self.reply.as_ref().ok()?;
        if rows.continuation.copy_more
            || !rows.has_update_candidates()
            || self.session.transaction.state.writer()? == index
        {
            return None;
        }
        Some(query.resume(rows.continuation.clone()))
    }
}

impl Core {
    pub(crate) fn following_update(
        &self,
        first: &Decision,
        query: sql::Query,
        index: u64,
    ) -> Option<(Decision, Vec<u8>)> {
        let query = first.update_continuation(query, index)?;
        let mut next = self.decide(&first.session, query, index + 1);
        // Both decisions see the same applied heap. Reserve the next page
        // after the preceding proposal without installing either image.
        let data = next.proposal.take()?;
        let (leaf, inner) = redo::unwrap_index(&data).ok()?;
        let Command::Update(db, id, page, Some(writer), homes) = redo::decode_inner(inner).ok()?
        else {
            return None;
        };
        let mut redo = Command::Update(
            db,
            redo::Destination::append(id.id + 1),
            page,
            Some(writer),
            homes,
        )
        .encode();
        if let Some(leaf) = leaf {
            redo = redo::indexed(redo, leaf);
        }
        Some((next, redo))
    }
}

impl Heap {
    // Resolve at the statement frontier, including for own writes made
    // after a suspended portal began. A rollback hides the whole batch.
    pub(super) fn version(
        &self,
        home: Home,
        owner: Option<u64>,
        frontier: u64,
        command: u64,
    ) -> Option<Home> {
        if let Some(chain) = self.updates.targets.get(&home) {
            for (&lsn, &(id, slot)) in chain.range(..=command).rev() {
                let batch = &self.updates.batches[&id];
                if match batch.writer {
                    None => lsn <= frontier,
                    Some(writer) => {
                        let Some(writer) = self.transactions.markers.owner(writer) else {
                            continue;
                        };
                        owner == Some(writer)
                            || matches!(self.transactions.outcomes[&writer], Outcome::Committed(at) if at <= frontier)
                    }
                } {
                    // A visible tombstone ends lookup. Falling through to an
                    // older version would resurrect the deleted row.
                    return (!self.updates.deletions.contains(&id)).then_some((id, slot));
                }
            }
        }
        Some(home)
    }

    pub(super) fn update(
        &mut self,
        binding: &Binding,
        session: &Session,
        request: &sql::Query,
        mut plan: sql::typed::Plan,
        delete: bool,
        index: u64,
    ) -> Result<Write, Diagnostic> {
        let limit = || Diagnostic {
            code: "54000",
            message: if delete {
                "DELETE exceeds single batch limit"
            } else {
                "UPDATE exceeds single batch limit"
            },
            position: 0,
        };
        let table = binding.relation;
        let defaults = binding.defaults();
        let visibility = self.rewrite_visibility(binding, session);
        let db = table.0;
        let owner = session.transaction.state.writer();
        let pin = visibility.pin(session.transaction.snapshot.as_deref());
        let frontier = pin.map_or(u64::MAX, |s| s.frontier);
        let mut page = Box::new([0; SIZE]);
        page[10..HEADER].copy_from_slice(
            &self.pages.pin(db, table.1, true).map_err(storage_error)?[10..HEADER],
        );
        if defaults.is_some() {
            let layout = catalog::empty_page(
                index,
                name(&page, 10).map_err(storage_error)?,
                &binding.descriptor,
            );
            *page = layout;
        }
        page[9] = 0x80;
        let mut changes = Vec::new();
        let mut staged = overflow::Staged::new(index);
        let constrained = unique::constraint(name(&page, 74).map_err(storage_error)?).is_some();
        let mut homes = Vec::new();
        let mut leaf = secondary::Leaf::default();
        let column = secondary::column(&plan.output);
        let mut remaining = crate::execution::Candidates::default();
        // The probe keeps only stable handles, bounded by the scan budget.
        // The listener packs row locks by home page.
        const MAX_VISITS: usize = 4096;
        let partitions = plan.partitions.clone();
        let mut visit = |heap: &mut Self, home: Home| -> Result<bool, Diagnostic> {
            if !heap.visible_insert(
                db,
                home,
                owner,
                frontier,
                pin,
                visibility == RewriteVisibility::OtherRewrite,
            ) {
                return Ok(true);
            }
            let Some((target, i)) = heap.version(home, owner, frontier, u64::MAX) else {
                return Ok(true);
            };
            let pin = heap.pages.pin(db, target, true).map_err(storage_error)?;
            let mut carry = Vec::new();
            let row = alter::decode(&pin, i, &plan.output, defaults.as_deref(), |col, ty, r| {
                if plan.carries(col) {
                    carry.push((col, r));
                }
                if plan.reads_for_update(col, request.context.probe) {
                    heap.overflow.resolve(ty, r)
                } else {
                    Ok(sql::Scalar::Null)
                }
            })
            .map_err(storage_error)?;
            if request.context.probe {
                if !plan.matches(&row)? {
                    return Ok(true);
                }
            } else {
                let previous = column.and_then(|i| secondary::key(&row[i]));
                let Some(row) = plan.project(&row)? else {
                    return Ok(true);
                };
                if session.transaction.snapshot.is_some()
                    && Some((target, i)) != heap.version(home, owner, u64::MAX, u64::MAX)
                {
                    return Err(Diagnostic {
                        code: "40001",
                        message: "could not serialize access due to concurrent update",
                        position: 0,
                    });
                }
                // Synchronous embedded calls have no asynchronous lock
                // manager. Fail closed if a different writer owns this row.
                if request.context.candidates.is_none()
                    && !heap.transactions.open.is_empty()
                    && heap.updates.targets.get(&home).is_some_and(|chain| {
                        chain.values().any(|(id, _)| {
                            heap.updates.batches[id]
                                .writer
                                .and_then(|id| heap.transactions.markers.owner(id))
                                .is_some_and(|id| {
                                    Some(id) != owner && heap.transactions.open.contains(&id)
                                })
                        })
                    })
                {
                    return Err(Diagnostic {
                        code: "55P03",
                        message: "row locked by another transaction",
                        position: 0,
                    });
                }
                if delete {
                    if homes.len() == MAX_ROWS {
                        return Ok(false);
                    }
                    if constrained {
                        changes.push((Some(home), previous, None));
                    }
                    homes.push(home);
                    return Ok(true);
                }
                if let Some((col, _)) = heap
                    .sequences
                    .get(&table)
                    .and_then(|s| s.definition.identity)
                    && row[col] == sql::Scalar::Null
                {
                    return Err(Diagnostic {
                        code: "23502",
                        message: "null value in identity column",
                        position: 0,
                    });
                }
                if defaults.is_some() {
                    alter::check_widths(&plan.output, &row)?;
                }
                heap.route(session, binding, &plan.output, &row)?;
                let mark = staged.mark();
                let encoded =
                    match tuple::Encoded::encode(&page, &plan.output, row, &mut staged, &carry) {
                        Ok(e) => e,
                        Err(_) if !homes.is_empty() => {
                            staged.rollback(mark);
                            return Ok(false);
                        }
                        Err(e) => return Err(e),
                    };
                if homes.len() == MAX_ROWS || !encoded.fits(&page) {
                    staged.rollback(mark);
                    return Ok(false);
                }
                if constrained {
                    changes.push((Some(home), previous, Some(encoded.key)));
                }
                if let Some(key) = encoded.key
                    && (encoded.key != previous
                        || defaults.as_ref().is_some_and(|d| {
                            column.is_some_and(|i| i >= plan.output.len() - d.len())
                        }))
                {
                    leaf.push(homes.len(), key);
                }
                encoded.append(&mut page);
            }
            homes.push(home);
            Ok(true)
        };
        if let Some(keys) = &request.context.candidates {
            // Validate membership before dereferencing a returned handle.
            // Appends during a wait cannot change this statement's budget.
            for (i, &(id, slot)) in keys.as_slice().iter().enumerate() {
                if self.tables[&table].binary_search(&id).is_err()
                    || slot >= count(&*self.pages.pin(db, id, true).map_err(storage_error)?)
                {
                    return Err(storage_error("stale update handle"));
                }
                if !visit(self, (id, slot))? {
                    if request.context.update_count.is_none() || i == 0 {
                        return Err(limit());
                    }
                    remaining = keys.skip(i);
                    break;
                }
            }
        } else {
            // Bound synchronous work inside the proposal gate.
            let pages = self.tables[&table].len();
            if pages > 64 {
                return Err(limit());
            }
            let mut visits_left = MAX_VISITS;
            for index in 0..pages {
                let id = self.tables[&table][index];
                let slots = partitions
                    .as_ref()
                    .and_then(|(_, ranges)| self.secondary.interval_candidates(id, None, ranges));
                let n = match &slots {
                    Some(bits) => bits.len(),
                    None => count(&*self.pages.pin(db, id, true).map_err(storage_error)?),
                };
                for slot in 0..n {
                    if slots.as_ref().is_some_and(|bits| !bits[slot]) {
                        continue;
                    }
                    visits_left = visits_left.checked_sub(1).ok_or_else(limit)?;
                    if !visit(self, (id, slot))? {
                        return Err(limit());
                    }
                }
            }
        }
        self.overflow.admit(&staged)?;
        Ok(Write {
            staged,
            keys: changes,
            delete,
            homes,
            page,
            leaf,
            remaining,
        })
    }

    pub(super) fn apply_update(
        &mut self,
        lsn: u64,
        db: DatabaseId,
        (destination, page): (redo::Destination, &Page),
        batch: Batch,
        source: secondary::Source,
        mode: catalog::Apply,
    ) -> Result<(), InvalidRedo> {
        let invalid = "invalid update image";
        let redo::Destination {
            id,
            reuse,
            reinsert,
        } = destination;
        let mut budget = Self::VACANCY_BUDGET;
        if reinsert
            && (matches!(mode, catalog::Apply::Restore)
                || batch.homes.len() != 1
                || !self.vacant(db, batch.homes[0], &mut budget))
        {
            return Err(invalid);
        }
        if (if reuse {
            matches!(mode, catalog::Apply::Restore)
                || batch.homes.last().is_none_or(|h| h.0 >= id)
                || self.reclaim_at(db, id, lsn.saturating_sub(1)).is_none()
        } else {
            id != self.pages.len()
        }) || page[..8] != lsn.to_le_bytes()
            || !tuple::typed(page)
            || batch.homes.is_empty()
            || batch.homes.len() > MAX_ROWS
            || if count(page) == 0 {
                page[HEADER..].iter().any(|&b| b != 0)
            } else {
                batch.homes.len() != count(page)
            }
            || !batch.homes.windows(2).all(|pair| pair[0] < pair[1])
        {
            return Err(invalid);
        }
        let actual = tuple::validate(page, 0)?;
        let keys = self
            .secondary
            .validated(source, actual.clone(), Some(&batch.homes), id)?;
        for &(home, slot) in &batch.homes {
            let anchor = self.pages.pin(db, home, true)?;
            if self.updates.batches.contains_key(&home)
                || slot >= count(&anchor)
                || anchor[10..74] != page[10..74]
                || reinsert && self.needs_append_writer(db, (home, slot), &anchor)
            {
                return Err(invalid);
            }
            if anchor[74..HEADER] != page[74..HEADER] {
                let physical = name(&anchor, 10)?;
                let root = if let Some(id) = physical.strip_prefix('#') {
                    id.parse::<usize>().map_err(|_| invalid)?
                } else {
                    self.catalog.legacy_root(db, physical).ok_or(invalid)?
                };
                drop(anchor);
                let original = self.pages.pin(db, root, true)?;
                if !alter::compatible(&original, page)? {
                    return Err(invalid);
                }
            }
        }
        if matches!(mode, catalog::Apply::Validate) {
            return Ok(());
        }
        if let Some(writer) = batch.writer
            && (writer == 0
                || writer > lsn
                || matches!(mode, catalog::Apply::Redo)
                    && writer != lsn
                    && !self.transactions.open.contains(&writer))
        {
            return Err("unknown update writer");
        }
        let retired = if reuse {
            Some(self.retire_keys(db, id, lsn - 1)?)
        } else {
            None
        };
        self.pages.install(db, id, *page)?;
        for (&home, key) in batch.homes.iter().zip(actual) {
            if let Some(key) = key {
                *self.purge.postings.entry((home, key)).or_default() += 1;
            }
        }
        if let Some(retired) = retired {
            self.retire(id, retired);
        }
        if reinsert {
            self.reinsert(db, batch.homes[0], lsn);
        }

        for (&home, key) in batch.homes.iter().zip(keys) {
            self.secondary.record(home, key);
        }
        if batch.writer == Some(lsn) && matches!(mode, catalog::Apply::Redo) {
            self.transactions.begin(lsn);
        }
        if count(page) == 0 {
            self.updates.deletions.insert(id);
        }
        for (slot, &home) in batch.homes.iter().enumerate() {
            let chain = self.updates.targets.entry(home).or_default();
            if chain.insert(lsn, (id, slot)).is_some() {
                return Err("duplicate update generation");
            }
        }
        let mut batch = batch;
        if matches!(mode, catalog::Apply::Redo) {
            batch.writer = batch.writer.map(|w| self.transactions.markers.segment(w));
        }
        if let Some(w) = batch.writer {
            *self.purge.refs.entry(w).or_default() += 1;
        }
        self.updates.slots += batch.homes.len();
        if matches!(mode, catalog::Apply::Redo) {
            self.advance_sweep(db, id, reuse);
        }
        self.updates.batches.insert(id, batch);
        Ok(())
    }
}

impl Heap {
    pub(super) fn pending_key(
        &mut self,
        db: DatabaseId,
        home: Home,
        owner: Option<u64>,
        col: usize,
        key: i64,
    ) -> Result<bool, Diagnostic> {
        if self.transactions.open.is_empty() {
            return Ok(false);
        }
        let writer = self
            .transactions
            .writers
            .get(&(db, home.0, home.1))
            .copied()
            .and_then(|w| self.transactions.markers.owner(w))
            .filter(|w| self.transactions.open.contains(w))
            .or_else(|| {
                self.updates
                    .targets
                    .get(&home)?
                    .values()
                    .rev()
                    .filter_map(|(id, _)| self.updates.batches[id].writer)
                    .filter_map(|w| self.transactions.markers.owner(w))
                    .find(|w| self.transactions.open.contains(w))
            });
        if writer.is_some() && writer != owner {
            return self.matches_key(db, home, writer, col, key);
        }
        Ok(false)
    }
}

impl Versions {
    pub(super) fn has_pending(&self, home: Home, pending: impl Fn(&u64) -> bool) -> bool {
        self.targets.get(&home).is_some_and(|chain| {
            chain
                .values()
                .any(|(id, _)| self.batches[id].writer.as_ref().is_some_and(&pending))
        })
    }
}
