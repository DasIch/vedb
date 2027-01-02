//! Deterministic SQL decisions and committed redo application.
//! A decision can be discarded without changing either the session or the heap.
use crate::execution::Output;
use crate::sql::{self, Diagnostic, Statement};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

mod access;
mod alter;
pub(crate) mod buffer;
mod catalog;
mod collation;
mod namespace;
mod partition;
use access::{Edit, Usage};
mod checkpoint;
mod overflow;
mod temp;
pub(crate) use temp::CopySource;
mod tuple;
mod unique;
mod unlogged;
mod update;
pub(crate) use catalog::Relation;
use catalog::{Binding, Catalog, Change};
pub(crate) mod redo;
use redo::Command;
mod bind;
mod join;
mod logical;
mod pgoutput;
pub use pgoutput::Publication;
mod slots;
pub(crate) use slots::SlotInfo;
pub use slots::{SlotReply, SlotRequest};
mod plan;
mod purge;
mod savepoint;
mod scan;
mod secondary;
mod sequence;
mod session;
mod transactions;
use transactions::Transactions;
mod snapshot;
use bind::Bound;
pub(crate) use scan::Rows;
use scan::Scan;
pub use session::{LoginRole, Session};
use session::{State, Transaction};
use snapshot::{RewriteVisibility, Snapshot};

type InvalidRedo = &'static str;

pub(crate) struct Decision {
    pub session: Session,
    pub reply: Result<Output, Diagnostic>,
    pub proposal: Option<Vec<u8>>,
}

pub(crate) fn outcome(writer: u64, commit: bool) -> Vec<u8> {
    Command::Outcome(writer, commit).encode()
}

// A page holds its LSN, version and count, physical name and descriptor.
// Two-byte slots grow toward tuples packed from the end.
pub(crate) const SIZE: usize = 4096;
const HEADER: usize = 138;
pub(crate) type Page = [u8; SIZE];
fn count(page: &Page) -> usize {
    (u16::from_le_bytes(page[8..10].try_into().unwrap()) & 0x7fff) as usize
}
fn name(page: &Page, at: usize) -> Result<&str, InvalidRedo> {
    let n = page[at] as usize;
    if !(1..=63).contains(&n) {
        return Err("invalid identifier length");
    }
    std::str::from_utf8(&page[at + 1..at + 1 + n]).map_err(|_| "invalid identifier encoding")
}
fn slot(i: usize) -> usize {
    HEADER + 2 * i
}

/// ID zero owns the original, unscoped journal records.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct DatabaseId(u64);

impl DatabaseId {
    pub fn resolve(name: &[u8]) -> Option<Self> {
        (name == b"postgres").then_some(Self::default())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ArchiveSource {
    pub(crate) cluster: u64,
    pub(crate) history: u64,
}

/// Cluster-wide role identities do not share the database identifier space.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RoleId(std::num::NonZeroU64);
impl RoleId {
    pub fn new(id: u64) -> Option<Self> {
        std::num::NonZeroU64::new(id).map(Self)
    }
}

#[derive(PartialEq)]
enum Outcome {
    Open,
    Committed(u64),
    Aborted,
}

#[derive(Default)]
pub(crate) struct Core {
    pub(crate) applied: u64,
    // Latest UTC label, inclusive for a fence and exclusive for SQL coverage.
    pub(crate) last_time: u64,
    pub(crate) activated: bool,
    pub(crate) logical_active: bool,
    pub(crate) index_active: bool,
    pub(crate) unlogged_active: bool,
    pub(crate) overflow_active: bool,
    slots: slots::Slots,
    fenced: bool,
    heap: Arc<Mutex<Heap>>,
}

#[derive(Default)]
struct Heap {
    local_rows: unlogged::Images,
    clean_term: Option<u64>,
    sweep_local: bool,
    overflow: overflow::Store,
    // Append-only slots never change identity, even when a later image
    // of the same page includes inserts by several different writers.
    purge: purge::Retention,
    updates: update::Versions,
    text_index: Option<collation::Index>,
    secondary: secondary::Secondary,
    transactions: Transactions,
    pages: buffer::Pages,
    tables: BTreeMap<Relation, Vec<usize>>,
    namespaces: namespace::Namespaces,
    catalog: Catalog,
    sequences: BTreeMap<Relation, sequence::Allocator>,
}
fn storage_error(message: &'static str) -> Diagnostic {
    Diagnostic {
        code: "58030",
        message,
        position: 1,
    }
}

impl Core {
    pub(crate) fn with_pages(pages: buffer::Pages) -> Self {
        Self {
            heap: Arc::new(Mutex::new(Heap {
                pages,
                ..Heap::default()
            })),
            ..Self::default()
        }
    }

    pub(crate) fn sync_heap(&self, point: buffer::SyncPoint) -> std::io::Result<()> {
        let mut heap = self.heap.lock().unwrap();
        let Heap {
            pages, secondary, ..
        } = &mut *heap;
        pages
            .sync(self.applied, point, secondary)
            .map_err(std::io::Error::other)
    }

    pub(crate) fn commit_floor(&self) -> u64 {
        self.last_time + u64::from(self.fenced)
    }

    pub(crate) fn coverage(&self) -> Option<u64> {
        self.commit_floor().checked_sub(1)
    }

    #[cfg(test)]
    pub fn unfinished(&self) -> Vec<u64> {
        self.heap
            .lock()
            .unwrap()
            .transactions
            .open
            .iter()
            .copied()
            .collect()
    }

    pub fn open_count(&self) -> u64 {
        self.heap.lock().unwrap().transactions.open.len() as u64
    }

    pub(crate) fn abort_open(&mut self) {
        self.slots.invalidate();
        self.heap.lock().unwrap().transactions.abort_open();
    }

    pub fn first_open(&self) -> Option<u64> {
        self.heap.lock().unwrap().transactions.open.first().copied()
    }

    pub fn apply_committed(&mut self, lsn: u64, data: &[u8]) -> Result<(), InvalidRedo> {
        self.apply_through(lsn, data, None).map(|_| ())
    }

    // Validate the first commit beyond the inclusive limit too, but leave
    // the heap and applied frontier at its predecessor.
    pub(crate) fn apply_through(
        &mut self,
        lsn: u64,
        data: &[u8],
        limit: Option<u64>,
    ) -> Result<bool, InvalidRedo> {
        if lsn != self.applied + 1 {
            return Err("noncontiguous apply");
        }
        let redo::Envelope {
            time,
            inner,
            logical,
            leaf,
            overflow,
        } = redo::split(data)?;
        if time.is_some_and(|t| t < self.commit_floor()) {
            return Err("decreasing commit time");
        }
        let command = redo::decode_inner(inner)?;
        let needs_leaf = match &command {
            Command::Update(_, _, page, ..) => count(page) != 0,
            Command::Image(_, _, page, _) => count((*page).try_into().unwrap()) != 0,
            _ => false,
        };
        if (data == redo::ACTIVATE_INDEX && self.index_active)
            || leaf.is_some() != (needs_leaf && self.index_active)
        {
            return Err("secondary index format disagrees with capability epoch");
        }
        if data == redo::ACTIVATE && self.activated {
            return Err("duplicate activation");
        }
        if command.is_commit() && self.activated != data.starts_with(&[redo::CHECKED]) {
            return Err("commit format disagrees with capability epoch");
        }
        if time.is_none() && self.last_time != 0 && command.is_commit() {
            return Err("untimed SQL commit after timed commit");
        }
        let beyond = time.zip(limit).is_some_and(|(t, end)| t > end);
        let unlogged = command.unlogged();
        let sweep_local =
            unlogged || matches!(command, Command::Outcome(_, true) | Command::Database(_));
        let source = leaf.map_or(secondary::Source::Derived, secondary::Source::Redo);
        let active = overflow.is_some();
        let mut heap = self.heap.lock().unwrap();
        if data == redo::ACTIVATE_LOGICAL
            && (self.logical_active || !heap.transactions.open.is_empty())
        {
            return Err("invalid logical activation");
        }
        if self.logical_active {
            if heap
                .logical_input(lsn, &command, overflow.as_ref())?
                .as_deref()
                != logical
            {
                return Err("logical input mismatch");
            }
        } else if logical.is_some() {
            return Err("logical input before activation");
        }
        let change = heap.check_overflow(lsn, &command, overflow)?;
        // Live commands carry the root writer. Checkpoints already store
        // the append's segment, which may have since been rolled back.
        let segment = |writer: Option<u64>| writer.map(|w| heap.transactions.markers.segment(w));
        match &command {
            Command::Update(db, _, page, writer, ..) => {
                heap.check_layout(*db, page, segment(*writer))?
            }
            Command::Image(db, _, page, writer) => {
                heap.check_layout(*db, (*page).try_into().unwrap(), segment(*writer))?
            }
            _ => (),
        }
        let owner = match &command {
            Command::Update(_, _, _, writer, _) | Command::Image(_, _, _, writer) => {
                writer.unwrap_or(0)
            }
            _ => 0,
        };
        let finish = match command {
            Command::Mark(writer, cut) if cut != 0 => Some((writer, cut, None)),
            Command::Outcome(writer, commit) => Some((writer, 0, commit.then_some(lsn))),
            Command::Slot(id, ack) => {
                if !self.logical_active || data != inner {
                    return Err("invalid slot control");
                }
                self.slots
                    .control(id, ack, lsn, !heap.transactions.open.is_empty())?;
                None
            }
            _ => None,
        };
        heap.apply(lsn, command, beyond, source)?;
        if beyond {
            return Ok(false);
        }
        if let Some(input) = logical {
            self.slots.record(lsn, owner, input);
        }
        if let Some((writer, cut, commit)) = finish {
            self.slots.finish(writer, cut, commit);
        }
        heap.sweep_local |= sweep_local && !heap.local_rows.is_empty();
        heap.install_overflow(change, lsn);
        self.overflow_active |= active;
        if let Some(time) = time {
            self.last_time = time;
            self.fenced = redo::is_fence(data);
        }
        self.unlogged_active |= unlogged;
        self.activated |= data == redo::ACTIVATE;
        self.logical_active |= data == redo::ACTIVATE_LOGICAL;
        self.index_active |= data == redo::ACTIVATE_INDEX;
        self.applied = lsn;
        Ok(true)
    }

    pub fn decide(&self, current: &Session, query: impl Into<sql::Query>, index: u64) -> Decision {
        let mut query = query.into();
        if let Some(request) = query.slot {
            return self.slot_decision(current, request, index);
        }
        query.context.applied = self.applied;
        if let Some(p) = &current.publication {
            query.context.slot_info = self.slots.discovery(p.slot, self.applied);
        }
        self.heap
            .lock()
            .unwrap()
            .decide(self, current, query, index)
    }
}

impl Heap {
    fn apply(
        &mut self,
        lsn: u64,
        command: Command<'_>,
        validate_only: bool,
        source: secondary::Source,
    ) -> Result<(), InvalidRedo> {
        // Catalog changes select by relation and version, so validation
        // can publish its completed tree. Read barriers keep the cache warm.
        if !matches!(command, Command::Noop | Command::Catalog(..)) {
            self.text_index = None;
        }
        let (database, id, page, writer) = match command {
            Command::Reserve(id, first, last) => {
                let seq = self.sequences.get_mut(&id).ok_or("unknown sequence")?;
                if seq.reservation() != Some((first, last)) {
                    return Err("invalid sequence reservation");
                }
                if !validate_only {
                    seq.last = Some(last);
                }
                return Ok(());
            }
            Command::Catalog(change, writer) => {
                let mode = if validate_only {
                    catalog::Apply::Validate
                } else {
                    catalog::Apply::Redo
                };
                return self.apply_catalog(lsn, change, writer, mode);
            }
            Command::Database(change) => return self.apply_namespace(lsn, change, validate_only),

            Command::Update(db, id, page, writer, homes) => {
                return self.apply_update(
                    lsn,
                    db,
                    (id, page),
                    update::Batch { writer, homes },
                    source,
                    if validate_only {
                        catalog::Apply::Validate
                    } else {
                        catalog::Apply::Redo
                    },
                );
            }
            Command::Mark(writer, cut) => return self.mark(lsn, writer, cut, false),
            Command::Noop | Command::Slot(..) => return Ok(()),
            Command::Outcome(writer, commit) => {
                return self.transactions.finish(writer, commit, lsn, validate_only);
            }
            Command::Image(db, id, page, writer) => (
                db,
                usize::try_from(id).map_err(|_| "invalid page number")?,
                page,
                writer,
            ),
        };
        let page: Page = page.try_into().unwrap();
        if page[..8] != lsn.to_le_bytes()
            || id > self.pages.len()
            || count(&page) > (SIZE - HEADER) / if tuple::typed(&page) { 3 } else { 6 }
        {
            return Err("invalid page image");
        }
        name(&page, 10)?;
        let new = id == self.pages.len();
        let prior_count = if new {
            self.validate_new_page(database, id, &page)?;
            0
        } else {
            if self.updates.batches.contains_key(&id) {
                return Err("immutable update page");
            }
            let previous = self.pages.pin(database, id, false)?;
            if previous[10..HEADER] != page[10..HEADER]
                || tuple::typed(&*previous) != tuple::typed(&page)
            {
                return Err("changed relation for page");
            }
            if !tuple::extends(&previous, &page) {
                return Err("changed existing heap slot");
            }
            count(&previous)
        };
        if matches!(source, secondary::Source::Redo(_)) && count(&page) != prior_count + 1 {
            return Err("expected one indexed insert");
        }
        let keys =
            self.secondary
                .validated(source, tuple::validate(&page, prior_count)?, None, id)?;
        if validate_only {
            debug_assert!(writer.is_none());
            return Ok(());
        }
        if let Some(writer) = writer {
            if count(&page) != prior_count + 1 {
                return Err("invalid provisional insert");
            }
            if writer != lsn && self.transactions.outcomes.get(&writer) != Some(&Outcome::Open) {
                return Err("unknown writer");
            }
        }
        self.pages.install(database, id, page)?;
        self.secondary.append(id, prior_count, keys);
        if let Some(writer) = writer {
            if writer == lsn {
                self.transactions.begin(writer);
            }
            *self
                .purge
                .refs
                .entry(self.transactions.markers.segment(writer))
                .or_default() += 1;
            self.transactions.writers.insert(
                (database, id, count(&page) - 1),
                self.transactions.markers.segment(writer),
            );
        }
        if writer.is_none() && !new && count(&page) > prior_count {
            self.purge.record_append(id, prior_count);
        }
        if new {
            self.register_page(database, id, &page)?;
        }
        Ok(())
    }

    fn decide(
        &mut self,
        core: &Core,
        current: &Session,
        request: sql::Query,
        index: u64,
    ) -> Decision {
        // A caller of the embedded API may retain a session across a restart.
        // Never allow such a handle to resurrect or finish a resolved writer.
        if let Some(snapshot) = &current.transaction.snapshot
            && !snapshot.expired(core)
            && let Err(error) = self.purge.check_pin(snapshot.frontier)
        {
            return Decision {
                session: Session {
                    last_commit: None,
                    ..current.with_transaction(Transaction {
                        state: State::Failed(current.transaction.state.writer()),
                        ..Default::default()
                    })
                },
                reply: Err(error),
                proposal: None,
            };
        }
        if current.temp.expired(core, current.admission)
            || current
                .transaction
                .snapshot
                .as_ref()
                .is_some_and(|s| s.expired(core))
            || self.namespaces.expired(current.database)
            || current.transaction.state.writer().is_some_and(|writer| {
                self.transactions.outcomes.get(&writer) != Some(&Outcome::Open)
            })
        {
            return Decision {
                session: current.expired(),
                reply: Err(Diagnostic {
                    code: "08003",
                    message: "transaction session expired",
                    position: 1,
                }),
                proposal: None,
            };
        }
        let mut values = current.values.for_heap(core);
        let mut request = request;
        request.zone = current
            .transaction
            .settings
            .local_zone
            .or(current.transaction.settings.pending_zone)
            .unwrap_or(current.zone);
        let result = sql::parse_with_types(&request.sql, &request.catalog_params)
            .and_then(|syntax| self.bind(current, &request, syntax, &mut values, index))
            .and_then(|statement| {
                let mut next = self.plan(core, current, statement, &request, index);
                if core.logical_active
                    && let Some(data) = next.proposal.take()
                {
                    next.proposal = Some(self.capture(data, index)?);
                }
                Ok(next)
            });
        let mut decision = result.unwrap_or_else(|error| {
            let mut session = current.with_transaction(current.transaction.clone());
            session.term = 0;
            session.fail();
            Decision {
                session,
                reply: Err(error),
                proposal: None,
            }
        });
        // nextval is nontransactional even when checking the generated
        // value against an existing key rejects the statement.
        decision.session.values = values;
        decision
    }
}
#[cfg(test)]
pub(crate) mod logical_fixture;
#[cfg(test)]
pub(crate) mod secondary_fixture;
#[cfg(test)]
mod tests;
