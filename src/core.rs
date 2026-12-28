//! Deterministic SQL decisions and committed redo application.
//! A decision can be discarded without changing either the session or the heap.
use crate::sql::{self, Diagnostic, ResultSet, Statement};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

pub(crate) mod buffer;
mod checkpoint;
pub(crate) mod redo;
use redo::Command;

type InvalidRedo = &'static str;

pub(crate) struct Decision {
    pub session: Session,
    pub reply: Result<ResultSet, Diagnostic>,
    pub proposal: Option<Vec<u8>>,
}

pub(crate) fn outcome(writer: u64, commit: bool) -> Vec<u8> {
    Command::Outcome(writer, commit).encode()
}

// A full image contains LSN, count, two length-prefixed identifiers,
// then u16 slots growing toward int4 tuples packed from the end.
pub(crate) const SIZE: usize = 4096;
const HEADER: usize = 138;
pub(crate) type Page = [u8; SIZE];
fn count(page: &Page) -> usize {
    u16::from_le_bytes(page[8..10].try_into().unwrap()) as usize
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
fn tuple(i: usize) -> usize {
    SIZE - 4 * (i + 1)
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

#[derive(Default)]
pub struct Session {
    role: Option<RoleId>,
    pub(crate) last_commit: Option<(ArchiveSource, u64)>,
    database: DatabaseId,
    state: State,
    pub(crate) replica: bool,
    pub(crate) term: u64,
    pub(crate) admission: Option<(u64, u64)>,
}

#[derive(Clone, Copy, Default)]
enum State {
    #[default]
    Idle,
    Active(Option<u64>),
    Failed(Option<u64>),
}

impl Session {
    pub fn authenticated(mut self, role: RoleId) -> Self {
        self.role = Some(role);
        self
    }
    pub fn role(&self) -> Option<RoleId> {
        self.role
    }

    pub fn new(database: DatabaseId) -> Self {
        Self {
            database,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn replica() -> Self {
        Self {
            replica: true,
            ..Self::default()
        }
    }

    pub fn cancel_statement(&mut self) -> Diagnostic {
        self.fail();
        Diagnostic {
            code: "57014",
            message: "canceling statement due to user request",
            position: 1,
        }
    }

    pub fn fail(&mut self) {
        self.last_commit = None;
        if let State::Active(writer) = self.state {
            self.state = State::Failed(writer);
        }
    }

    pub(crate) fn finishing(&self, sql: &str) -> bool {
        self.status() != b'I'
            && sql::parse(sql)
                .is_ok_and(|s| matches!(s.statement, Statement::Commit | Statement::Rollback))
    }

    pub fn status(&self) -> u8 {
        match self.state {
            State::Idle => b'I',
            State::Active(_) => b'T',
            State::Failed(_) => b'E',
        }
    }
}

impl State {
    fn writer(&self) -> Option<u64> {
        match self {
            Self::Idle => None,
            Self::Active(id) | Self::Failed(id) => *id,
        }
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
    fenced: bool,
    heap: Arc<Mutex<Heap>>,
}

#[derive(Default)]
struct Heap {
    // Append-only slots never change identity, even when a later image
    // of the same page includes inserts by several different writers.
    writers: BTreeMap<(DatabaseId, usize, usize), u64>,
    open: BTreeSet<u64>,
    outcomes: BTreeMap<u64, Outcome>,
    pages: buffer::Pages,
    tables: BTreeMap<(DatabaseId, String), Vec<usize>>,
}
enum Bound {
    HeapStats,
    AppliedIndex,
    LastCommit,
    Begin,
    Commit,
    Rollback,
    Create(String, String),
    Empty,
    Scalar(sql::Value, String),
    Setting(&'static str, &'static str),
    Insert(usize, buffer::Pin, i32),
    Scan(usize, buffer::Pin),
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

    pub(crate) fn commit_floor(&self) -> u64 {
        self.last_time + u64::from(self.fenced)
    }

    pub(crate) fn coverage(&self) -> Option<u64> {
        self.commit_floor().checked_sub(1)
    }

    #[cfg(test)]
    pub fn unfinished(&self) -> Vec<u64> {
        self.heap.lock().unwrap().open.iter().copied().collect()
    }

    pub fn open_count(&self) -> u64 {
        self.heap.lock().unwrap().open.len() as u64
    }

    pub(crate) fn abort_open(&mut self) {
        let mut heap = self.heap.lock().unwrap();
        for writer in std::mem::take(&mut heap.open) {
            heap.outcomes.insert(writer, Outcome::Aborted);
        }
    }

    pub fn first_open(&self) -> Option<u64> {
        self.heap.lock().unwrap().open.first().copied()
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
        let (time, inner) = redo::split(data)?;
        if time.is_some_and(|t| t < self.commit_floor()) {
            return Err("decreasing commit time");
        }
        let command = redo::decode_inner(inner)?;
        if time.is_none() && self.last_time != 0 && command.is_commit() {
            return Err("untimed SQL commit after timed commit");
        }
        let beyond = time.zip(limit).is_some_and(|(t, end)| t > end);
        self.heap.lock().unwrap().apply(lsn, command, beyond)?;
        if beyond {
            return Ok(false);
        }
        if let Some(time) = time {
            self.last_time = time;
            self.fenced = redo::is_fence(data);
        }
        self.applied = lsn;
        Ok(true)
    }

    pub fn decide(&self, current: &Session, query: impl Into<sql::Query>, index: u64) -> Decision {
        self.heap
            .lock()
            .unwrap()
            .decide(self, current, query.into(), index)
    }
}

impl Heap {
    fn apply(
        &mut self,
        lsn: u64,
        command: Command<'_>,
        validate_only: bool,
    ) -> Result<(), InvalidRedo> {
        let (database, id, page, writer) = match command {
            Command::Noop => return Ok(()),
            Command::Outcome(writer, commit) => {
                let Some(status @ Outcome::Open) = self.outcomes.get_mut(&writer) else {
                    return Err("invalid transaction outcome");
                };
                if validate_only {
                    return Ok(());
                }
                self.open.remove(&writer);
                *status = if commit {
                    Outcome::Committed(lsn)
                } else {
                    Outcome::Aborted
                };
                return Ok(());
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
            || count(&page) > (SIZE - HEADER) / 6
        {
            return Err("invalid page image");
        }
        let table = name(&page, 10)?;
        let new = id == self.pages.len();
        let prior_count = if new {
            0
        } else {
            let previous = self.pages.pin(database, id, false)?;
            if previous[10..HEADER] != page[10..HEADER] {
                return Err("changed relation for page");
            }
            count(&previous)
        };
        name(&page, 74)?;
        for i in 0..count(&page) {
            if page[slot(i)..slot(i + 1)] != (tuple(i) as u16).to_le_bytes() {
                return Err("invalid heap slot");
            }
        }
        if validate_only {
            debug_assert!(writer.is_none());
            return Ok(());
        }
        if let Some(writer) = writer {
            if count(&page) != prior_count + 1 {
                return Err("invalid provisional insert");
            }
            if writer != lsn && self.outcomes.get(&writer) != Some(&Outcome::Open) {
                return Err("unknown writer");
            }
        }
        self.pages.install(database, id, page)?;
        if let Some(writer) = writer {
            if writer == lsn {
                self.open.insert(writer);
                self.outcomes.insert(writer, Outcome::Open);
            }
            self.writers
                .insert((database, id, count(&page) - 1), writer);
        }
        if new {
            self.tables
                .entry((database, table.into()))
                .or_default()
                .push(id);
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
        if let Some(writer) = current.state.writer()
            && self.outcomes.get(&writer) != Some(&Outcome::Open)
        {
            return Decision {
                session: Session {
                    last_commit: None,
                    state: State::Idle,
                    ..*current
                },
                reply: Err(Diagnostic {
                    code: "08003",
                    message: "transaction session expired",
                    position: 1,
                }),
                proposal: None,
            };
        }
        let result = sql::parse(&request.sql)
            .and_then(|syntax| self.bind(current, &request, syntax))
            .map(|statement| self.plan(core, current, statement, &request, index));
        result.unwrap_or_else(|error| {
            let state = match current.state {
                State::Active(writer) => State::Failed(writer),
                state => state,
            };
            Decision {
                session: Session {
                    last_commit: None,
                    state,
                    term: 0,
                    ..*current
                },
                reply: Err(error),
                proposal: None,
            }
        })
    }

    fn bind(
        &mut self,
        session: &Session,
        request: &sql::Query,
        syntax: sql::Syntax,
    ) -> Result<Bound, Diagnostic> {
        let query = &request.sql;
        let database = session.database;
        let error = |code, message| sql::diagnostic(query, &syntax.span, code, message);
        let mut resolve = |table: sql::Span, column: Option<sql::Span>, scan: bool| {
            let ids = self
                .tables
                .get(&(database, query[table.clone()].to_ascii_lowercase()))
                .ok_or_else(|| sql::diagnostic(query, &table, "42P01", "unknown table"))?;
            // All pages of this append-only relation carry the same schema.
            let id = *ids.last().unwrap();
            let last = self
                .pages
                .pin(database, id, scan && ids.len() > 1)
                .map_err(storage_error)?;
            let actual = name(&last, 74).unwrap();
            if let Some(c) = column
                && &query[c.clone()] != "*"
                && !query[c.clone()].eq_ignore_ascii_case(actual)
            {
                return Err(sql::diagnostic(query, &c, "42703", "unknown column"));
            }
            Ok((id, ids.len(), last))
        };
        Ok(match syntax.statement {
            Statement::Commit => Bound::Commit,
            Statement::Rollback => Bound::Rollback,
            Statement::Empty => Bound::Empty,
            _ if matches!(session.state, State::Failed(_)) => {
                return Err(error("25P02", "current transaction is aborted"));
            }
            Statement::Create(..) | Statement::Insert(..) if session.replica => {
                return Err(error("25006", "cannot write in a read-only transaction"));
            }
            Statement::Begin => Bound::Begin,
            Statement::AppliedIndex => Bound::AppliedIndex,
            Statement::HeapStats => Bound::HeapStats,
            Statement::LastCommit => Bound::LastCommit,
            Statement::Parameter(span, cast) => Bound::Scalar(
                sql::Value::Int(request.value(span)?),
                if cast { "int4" } else { "?column?" }.into(),
            ),
            Statement::Scalar(expression) => {
                let (value, alias) =
                    expression.evaluate(query, matches!(request.phase, sql::Phase::Describe))?;
                Bound::Scalar(value, alias)
            }
            Statement::Setting(name, value) => Bound::Setting(name, value),
            Statement::Scan(t, c) => {
                let (_, pages, last) = resolve(t, Some(c), true)?;
                Bound::Scan(pages, last)
            }
            Statement::Insert(t, c, value) => {
                let (id, _, last) = resolve(t, c, false)?;
                Bound::Insert(id, last, request.value(value)?)
            }
            Statement::Create(t, c) => {
                if !matches!(session.state, State::Idle) {
                    return Err(error("0A000", "transactional DDL unsupported"));
                }
                let table = query[t.clone()].to_ascii_lowercase();
                if self.tables.contains_key(&(database, table.clone())) {
                    return Err(sql::diagnostic(query, &t, "42P07", "table already exists"));
                }
                Bound::Create(table, query[c].to_ascii_lowercase())
            }
        })
    }

    fn plan(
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
            Bound::Scan(_, last) => result.column = Some(name(last, 74).unwrap().into()),
            Bound::Scalar(value, alias) => {
                result.column = Some(alias.clone());
                if matches!(value, sql::Value::Text(_)) {
                    result.text = Some(String::new());
                }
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
                return success(State::Idle, result, proposal);
            }
            Bound::Empty => return success(session, result, None),
            Bound::Setting(..) | Bound::HeapStats | Bound::LastCommit | Bound::AppliedIndex => {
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
            Bound::Scan(pages, last) => {
                // Inserts only append to the last page or add a new page.
                // Freeze both bounds since autocommit slots have no writer.
                result.rows = Rows::Scan(Scan {
                    heap: core.heap.clone(),
                    table: (database, name(&last, 10).unwrap().into()),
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
            Bound::Create(t, c) => {
                let mut page = [0; SIZE];
                for (offset, s) in [(10, t), (74, c)] {
                    page[offset] = s.len() as u8;
                    page[offset + 1..offset + 1 + s.len()].copy_from_slice(s.as_bytes());
                }
                result.tag = "CREATE TABLE".into();
                (self.pages.len(), page)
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
        let writer = if let State::Active(writer) = &mut session {
            // The first insert's log position identifies this transaction across restarts.
            Some(*writer.get_or_insert(index))
        } else {
            None
        };
        let redo = Command::Image(database, id as u64, &page, writer).encode();
        success(session, result, Some(redo))
    }
}

pub(crate) enum Rows {
    Empty,
    Scalar(i32),
    Scan(Scan),
}

pub(crate) struct Scan {
    heap: Arc<Mutex<Heap>>,
    table: (DatabaseId, String),
    pages: usize,
    last_count: usize,
    frontier: u64,
    writer: Option<u64>,
    page: usize,
    slot: usize,
}

impl Scan {
    pub(crate) fn pull_page(&mut self, buffer: &mut [i32]) -> Result<Option<usize>, InvalidRedo> {
        let database = self.table.0;
        let mut written = 0;
        if self.page < self.pages {
            // Even a long run of invisible rows releases the lock between pages.
            let mut heap = self.heap.lock().unwrap();
            let id = heap.tables[&self.table][self.page];
            let p = heap.pages.pin(database, id, self.pages > 1)?;
            let end = if self.page + 1 == self.pages {
                self.last_count
            } else {
                count(&p)
            };
            while self.slot < end {
                let i = self.slot;
                self.slot += 1;
                if let Some(&writer) = heap.writers.get(&(database, id, i))
                    && self.writer != Some(writer)
                    && !matches!(heap.outcomes[&writer], Outcome::Committed(at) if at <= self.frontier)
                {
                    continue;
                }
                let at = tuple(i);
                buffer[written] = i32::from_le_bytes(p[at..at + 4].try_into().unwrap());
                written += 1;
                if written == buffer.len() {
                    return Ok(Some(written));
                }
            }
            self.page += 1;
            self.slot = 0;
        }
        Ok((written != 0 || self.page == self.pages).then_some(written))
    }
}

#[cfg(test)]
mod tests;
