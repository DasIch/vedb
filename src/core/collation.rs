//! The catalog records active comparison rules followed by the validated
//! index version. The text tree is derived from one visible heap revision.
//! One cache entry bounds memory independently of the number of relations.
use super::*;
use sql::{CollationEdit, Scalar};
use update::Home;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum State {
    Original,
    Pending,
    Validated,
}

impl State {
    pub(super) fn split(s: &str) -> Option<(Self, &str)> {
        let (prefix, rest) = s.split_at_checked(4)?;
        Some((
            match prefix {
                "!C11" => Self::Original,
                "!C21" => Self::Pending,
                "!C22" => Self::Validated,
                _ => return None,
            },
            rest,
        ))
    }

    fn next(self, edit: CollationEdit) -> Option<&'static str> {
        match (self, edit) {
            (Self::Original, CollationEdit::Upgrade) => Some("!C21"),
            (Self::Pending, CollationEdit::Validate) => Some("!C22"),
            (Self::Pending, CollationEdit::Revert) => Some("!C11"),
            _ => None,
        }
    }

    fn key(self, value: &Scalar) -> Option<String> {
        let Scalar::Text(s) = value else { return None };
        Some(if self == Self::Original {
            s.clone()
        } else {
            s.to_ascii_lowercase()
        })
    }

    pub(super) fn compare(self, plan: &mut sql::typed::Plan) -> Result<(), Diagnostic> {
        if self != Self::Original {
            plan.fold_ascii()?;
        }
        Ok(())
    }
}

pub(super) fn transition(before: &str, after: &str) -> bool {
    let Some((state, fields)) = State::split(before) else {
        return false;
    };
    [
        CollationEdit::Upgrade,
        CollationEdit::Validate,
        CollationEdit::Revert,
    ]
    .into_iter()
    .filter_map(|edit| state.next(edit))
    .any(|prefix| after.strip_prefix(prefix) == Some(fields))
}

const MAX_PAGES: usize = 64;
const MAX_HOMES: usize = 4096;

pub(super) struct Index {
    homes: usize,
    table: Relation,
    state: State,
    owner: Option<u64>,
    entries: BTreeMap<String, Home>,
}

fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}
fn duplicate() -> Diagnostic {
    error("23505", "duplicate collated key")
}
fn busy() -> Diagnostic {
    error("55P03", "collated index has pending writers")
}
fn limit() -> Diagnostic {
    error("54000", "collated index exceeds scan budget")
}

impl Heap {
    fn text_index(
        &mut self,
        binding: &Binding,
        state: State,
        owner: Option<u64>,
    ) -> Result<&Index, Diagnostic> {
        let table = binding.relation;
        if self
            .text_index
            .as_ref()
            .is_none_or(|i| (i.table, i.state, i.owner) != (table, state, owner))
        {
            let fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
            let mut entries = BTreeMap::new();
            let mut remaining = MAX_HOMES;
            if self.tables[&table].len() > MAX_PAGES {
                return Err(limit());
            }
            let pending = |segment: &u64| {
                self.transactions
                    .markers
                    .owner(*segment)
                    .is_some_and(|writer| {
                        Some(writer) != owner && self.transactions.open.contains(&writer)
                    })
            };
            for &id in &self.tables[&table] {
                let n = count(&*self.pages.pin(table.0, id, true).map_err(storage_error)?);
                remaining = remaining.checked_sub(n).ok_or_else(limit)?;
                for slot in 0..n {
                    let home = (id, slot);
                    if self
                        .transactions
                        .writers
                        .get(&(table.0, id, slot))
                        .is_some_and(pending)
                        || self.updates.has_pending(home, pending)
                    {
                        return Err(busy());
                    }
                    if !self.visible_insert(table.0, home, owner, u64::MAX, None, false) {
                        continue;
                    }
                    let Some((target, at)) = self.version(home, owner, u64::MAX, u64::MAX) else {
                        continue;
                    };
                    let page = self
                        .pages
                        .pin(table.0, target, true)
                        .map_err(storage_error)?;
                    let row = self
                        .overflow
                        .row(&page, at, &fields)
                        .map_err(storage_error)?;
                    if let Some(key) = state.key(&row[0])
                        && entries.insert(key, home).is_some()
                    {
                        return Err(duplicate());
                    }
                }
            }
            self.text_index = Some(Index {
                homes: MAX_HOMES - remaining,
                table,
                state,
                owner,
                entries,
            });
        }
        Ok(self.text_index.as_ref().unwrap())
    }

    pub(super) fn check_text_capacity(&self, table: Relation) -> Result<(), Diagnostic> {
        if self.tables[&table].len() >= MAX_PAGES {
            return Err(limit());
        }
        Ok(())
    }

    pub(super) fn text_scan(
        &mut self,
        binding: &Binding,
        session: &Session,
        plan: &mut sql::typed::Plan,
    ) -> Result<(), Diagnostic> {
        let Some((state, _)) = State::split(&binding.descriptor) else {
            return Ok(());
        };
        state.compare(plan)?;
        if state != State::Pending
            && session.transaction.snapshot.is_none()
            && let Some(range) = plan.text_range()
        {
            match self.text_index(binding, state, session.transaction.state.writer()) {
                Ok(index) => {
                    let mut hits = index
                        .entries
                        .range(range)
                        .map(|(_, home)| *home)
                        .collect::<Vec<_>>();
                    hits.sort_unstable();
                    plan.text_hits = Some(hits);
                }
                Err(e) if matches!(e.code, "55P03" | "54000") => (),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub(super) fn text_write(
        &mut self,
        binding: &Binding,
        session: &Session,
        request: &sql::Query,
        changes: impl IntoIterator<Item = Result<(Option<Home>, Scalar), Diagnostic>>,
    ) -> Result<Option<Bound>, Diagnostic> {
        let Some((state, _)) = State::split(&binding.descriptor) else {
            return Ok(None);
        };
        if state == State::Pending {
            return Err(error("55000", "collation requires validation"));
        }
        // Serialize text writes at the relation. Embedded requests also
        // check provisional versions when rebuilding the index.
        let grant = (binding.relation.1, 0);
        if request.context.granted && request.context.unique_keys.as_ref() != [grant] {
            return Ok(Some(Bound::Keys(vec![grant])));
        }
        let index = self.text_index(binding, state, session.transaction.state.writer())?;
        let mut keys = BTreeSet::new();
        let mut replaced = BTreeSet::new();
        for change in changes {
            let (home, value) = change?;
            if home.is_none() && index.homes == MAX_HOMES {
                return Err(limit());
            }
            replaced.extend(home);
            if let Some(key) = state.key(&value)
                && (index
                    .entries
                    .get(&key)
                    .is_some_and(|h| !replaced.contains(h))
                    || !keys.insert(key))
            {
                return Err(duplicate());
            }
        }
        Ok(None)
    }

    pub(super) fn edit_collation(
        &mut self,
        session: &Session,
        request: &sql::Query,
        name: &str,
        edit: CollationEdit,
    ) -> Result<Bound, Diagnostic> {
        let (before, binding) = self
            .resolve_relation(session, name)
            .ok_or_else(|| error("42P01", "unknown table"))?;
        binding.check_owner(session)?;
        let binding = binding.clone();
        let (state, fields) =
            State::split(&binding.descriptor).ok_or_else(|| error("42809", "no collated index"))?;
        let prefix = state
            .next(edit)
            .ok_or_else(|| error("55000", "invalid collation transition"))?;
        if !matches!(request.phase, sql::Phase::Describe) {
            if session.status() != b'I' {
                return Err(error("25001", "collation changes require autocommit"));
            }
            if self.pending_catalog(binding.relation.0, &before) {
                return Err(busy());
            }
            // An embedded caller may bypass listener locks. An outstanding
            // write must finish before the catalog enters the fenced state.
            match edit {
                CollationEdit::Upgrade => {
                    self.text_index(&binding, State::Original, None)?;
                }
                CollationEdit::Validate => {
                    self.text_index(&binding, State::Validated, None)?;
                }
                CollationEdit::Revert => {}
            }
        }
        Ok(Bound::Catalog(Change {
            relation: binding.relation,
            expected_version: binding.version,
            before: before.clone(),
            after: before,
            edit: None,
            descriptor: format!("{prefix}{fields}"),
        }))
    }
}

#[test]
fn collation_counts_physical_homes_and_reports_unexpected_collisions() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table t(k text collate vedb_ascii unique)",
        "insert into t values('a')",
        "insert into t values('A')",
        "insert into t values(null)",
        "insert into t values('b')",
        "delete from t where k='b'",
    ] {
        let next = core.applied + 1;
        let decision = core.decide(&session, sql, next);
        decision.reply.unwrap();
        core.apply_committed(next, &decision.proposal.unwrap())
            .unwrap();
        session = decision.session;
    }
    let result = core
        .decide(&session, "select * from t where k='a'", core.applied + 1)
        .reply
        .unwrap();
    let Rows::Scan(mut scan) = result.result.rows else {
        panic!()
    };
    let mut heap = core.heap.lock().unwrap();
    let index = heap.text_index.as_ref().unwrap();
    assert_eq!(index.entries.len(), 2);
    assert_eq!(index.homes, 4);
    // Simulate incorrect validated metadata. A collision is corruption of
    // the uniqueness invariant and must never trigger the heap fallback.
    let mut binding = heap.lookup(session.database, "t", None).unwrap().clone();
    binding.descriptor = binding.descriptor.replace("!C11", "!C22");
    let plan = scan.plan.as_mut().unwrap();
    plan.text_hits = None;
    assert_eq!(
        heap.text_scan(&binding, &session, plan).unwrap_err().code,
        "23505"
    );
}
