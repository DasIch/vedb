use crate::{
    journal::Journal,
    sql::{self, Diagnostic, ResultSet, Statement},
    voter::Voter,
};
use raft::storage::MemStorage;
use std::{collections::HashMap, io, path::Path};

// A full image contains LSN, count, two length-prefixed identifiers,
// then u16 slots growing toward int4 tuples packed from the end.
const SIZE: usize = 4096;
const HEADER: usize = 138;
type Page = [u8; SIZE];
fn count(page: &Page) -> usize {
    u16::from_le_bytes(page[8..10].try_into().unwrap()) as usize
}
fn name(page: &Page, at: usize) -> io::Result<&str> {
    let n = page[at] as usize;
    if !(1..=63).contains(&n) {
        return Err(io::Error::other("invalid identifier length"));
    }
    std::str::from_utf8(&page[at + 1..at + 1 + n]).map_err(io::Error::other)
}
fn slot(i: usize) -> usize {
    HEADER + 2 * i
}
fn tuple(i: usize) -> usize {
    SIZE - 4 * (i + 1)
}

#[derive(Default)]
pub struct Session(State);

#[derive(Default)]
enum State {
    #[default]
    Idle,
    Active(Option<u64>),
    Failed(Option<u64>),
}

impl Session {
    pub fn status(&self) -> u8 {
        match self.0 {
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
struct Heap {
    // Append-only slots never change identity, even when a later image
    // of the same page includes inserts by several different writers.
    writers: HashMap<(usize, usize), u64>,
    outcomes: HashMap<u64, Outcome>,
    pages: Vec<Page>,
    tables: HashMap<String, Vec<usize>>,
}
impl Heap {
    fn apply(&mut self, lsn: u64, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        } // election no-op
        if data.len() == 14 {
            let writer = u64::from_le_bytes(data[..8].try_into().unwrap());
            let Some(status @ Outcome::Open) = self.outcomes.get_mut(&writer) else {
                return Err(io::Error::other("invalid transaction outcome"));
            };
            *status = match &data[8..] {
                b"COMMIT" => Outcome::Committed(lsn),
                b"ABORT!" => Outcome::Aborted,
                _ => return Err(io::Error::other("invalid outcome")),
            };
            return Ok(());
        }
        let writer = match data.get(8 + SIZE..) {
            Some(b"COMMIT") => None, // original autocommit format
            Some(tag) if tag.len() == 8 => Some(u64::from_le_bytes(tag.try_into().unwrap())),
            _ => return Err(io::Error::other("invalid redo")),
        };
        let id = u64::from_le_bytes(data[..8].try_into().unwrap()) as usize;
        let page: Page = data[8..8 + SIZE].try_into().unwrap();
        if page[..8] != lsn.to_le_bytes()
            || id > self.pages.len()
            || count(&page) > (SIZE - HEADER) / 6
        {
            return Err(io::Error::other("invalid page image"));
        }
        let table = name(&page, 10)?;
        name(&page, 74)?;
        for i in 0..count(&page) {
            if page[slot(i)..slot(i + 1)] != (tuple(i) as u16).to_le_bytes() {
                return Err(io::Error::other("invalid heap slot"));
            }
        }
        if let Some(writer) = writer {
            if count(&page) != self.pages.get(id).map_or(0, count) + 1 {
                return Err(io::Error::other("invalid provisional insert"));
            }
            if writer == lsn {
                self.outcomes.insert(writer, Outcome::Open);
            } else if self.outcomes.get(&writer) != Some(&Outcome::Open) {
                return Err(io::Error::other("unknown writer"));
            }
            self.writers.insert((id, count(&page) - 1), writer);
        }
        if id == self.pages.len() {
            self.tables.entry(table.into()).or_default().push(id);
            self.pages.push(page);
        } else if u64::from_le_bytes(self.pages[id][..8].try_into().unwrap()) < lsn {
            self.pages[id] = page;
        }
        Ok(())
    }
}

pub struct Database {
    default_session: Session,
    voter: Voter,
    journal: Journal,
    heap: Heap,
    applied: u64,
    failed: bool,
}

impl Database {
    pub fn open(path: &Path) -> io::Result<Self> {
        let store = MemStorage::new_with_conf_state((vec![1], vec![]));
        let journal = Journal::open(path, &store)?;
        let mut voter = Voter::recover(1, store)?;
        voter.campaign()?;
        let barrier = voter.next_index() - 1;
        let mut db = Self {
            default_session: Session::default(),
            voter,
            journal,
            heap: Heap::default(),
            applied: 0,
            failed: false,
        };
        db.drive(barrier)?;
        // The campaign barrier has applied the previous owner's prefix.
        let mut unfinished: Vec<_> = db
            .heap
            .outcomes
            .iter()
            .filter_map(|(&id, state)| (*state == Outcome::Open).then_some(id))
            .collect();
        unfinished.sort_unstable();
        for id in unfinished {
            db.finish(id, false)?;
        }
        Ok(db)
    }
    fn drive(&mut self, target: u64) -> io::Result<()> {
        while let Some((ticket, bytes)) = self.voter.pending()? {
            self.journal.persist(bytes)?;
            let output = self.voter.flushed(ticket)?.unwrap();
            for entry in output.committed {
                if entry.index != self.applied + 1 {
                    return Err(io::Error::other("noncontiguous apply"));
                }
                self.heap.apply(entry.index, &entry.data)?;
                self.applied = entry.index;
            }
            self.voter.applied();
        }
        if self.applied < target {
            return Err(io::Error::other("proposal did not commit"));
        }
        Ok(())
    }
    fn persist(&mut self, redo: Vec<u8>) -> io::Result<()> {
        let index = self.voter.next_index();
        let result = self.voter.propose(redo).and_then(|_| self.drive(index));
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn finish(&mut self, writer: u64, commit: bool) -> io::Result<()> {
        let mut redo = writer.to_le_bytes().to_vec();
        redo.extend(if commit { b"COMMIT" } else { b"ABORT!" });
        self.persist(redo)
    }

    pub fn execute(&mut self, query: &str) -> Result<ResultSet, Diagnostic> {
        let mut session = std::mem::take(&mut self.default_session);
        let result = self.execute_in(&mut session, query);
        self.default_session = session;
        result
    }

    pub fn execute_in(
        &mut self,
        session: &mut Session,
        query: &str,
    ) -> Result<ResultSet, Diagnostic> {
        let session = &mut session.0;
        let result = self.statement(session, query);
        if result.is_err()
            && let State::Active(writer) = session
        {
            *session = State::Failed(*writer);
        }
        result
    }

    fn statement(&mut self, session: &mut State, query: &str) -> Result<ResultSet, Diagnostic> {
        let error = |code, message| Diagnostic {
            code,
            message,
            position: 1,
        };
        if self.failed {
            return Err(error("58030", "storage unavailable"));
        }
        let mut result = ResultSet {
            column: None,
            rows: vec![],
            tag: String::new(),
        };
        let missing = error("0A000", "unknown table");
        let bad_column = error("42703", "unknown column");
        let storage = |e| {
            eprintln!("Storage failure {e}");
            error("58030", "commit outcome unknown")
        };
        let statement = sql::statement(query)?;
        let failed = matches!(session, State::Failed(_));
        let (id, mut page) = match statement {
            Statement::Commit | Statement::Rollback => {
                let commit = !failed && matches!(statement, Statement::Commit);
                if let Some(id) = session.writer() {
                    self.finish(id, commit).map_err(storage)?;
                }
                *session = State::Idle;
                result.tag = if commit { "COMMIT" } else { "ROLLBACK" }.into();
                return Ok(result);
            }
            Statement::Constant(None) => return Ok(result),
            _ if failed => return Err(error("25P02", "current transaction is aborted")),
            Statement::Begin => {
                if matches!(session, State::Idle) {
                    *session = State::Active(None);
                }
                result.tag = "BEGIN".into();
                return Ok(result);
            }
            Statement::Constant(Some(v)) => {
                result.column = Some("?column?".into());
                result.rows.push(v);
                result.tag = "SELECT 1".into();
                return Ok(result);
            }
            Statement::Scan(t, c) => {
                let ids = self.heap.tables.get(&t).ok_or(missing)?;
                let column = name(&self.heap.pages[ids[0]], 74).unwrap();
                if c != "*" && c != column {
                    return Err(bad_column);
                }
                result.column = Some(column.into());
                for &id in ids {
                    let p = &self.heap.pages[id];
                    for i in 0..count(p) {
                        // The database lock pins the applied frontier for this statement.
                        if let Some(&writer) = self.heap.writers.get(&(id, i))
                            && session.writer() != Some(writer)
                            && !matches!(self.heap.outcomes[&writer], Outcome::Committed(at) if at <= self.applied)
                        {
                            continue;
                        }
                        let at = u16::from_le_bytes(p[slot(i)..slot(i + 1)].try_into().unwrap())
                            as usize;
                        result
                            .rows
                            .push(i32::from_le_bytes(p[at..at + 4].try_into().unwrap()));
                    }
                }
                result.tag = format!("SELECT {}", result.rows.len());
                return Ok(result);
            }
            Statement::Create(t, c) => {
                if !matches!(session, State::Idle) {
                    return Err(error("0A000", "transactional DDL unsupported"));
                }
                if self.heap.tables.contains_key(&t) {
                    return Err(error("42P07", "table already exists"));
                }
                let mut page = [0; SIZE];
                for (offset, s) in [(10, t), (74, c)] {
                    page[offset] = s.len() as u8;
                    page[offset + 1..offset + 1 + s.len()].copy_from_slice(s.as_bytes());
                }
                result.tag = "CREATE TABLE".into();
                (self.heap.pages.len(), page)
            }
            Statement::Insert(t, c, value) => {
                let mut id = *self.heap.tables.get(&t).ok_or(missing)?.last().unwrap();
                let mut page = self.heap.pages[id];
                if let Some(c) = c
                    && c != name(&page, 74).unwrap()
                {
                    return Err(bad_column);
                }
                let mut i = count(&page);
                if slot(i + 1) > tuple(i) {
                    id = self.heap.pages.len();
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
        let index = self.voter.next_index();
        page[..8].copy_from_slice(&index.to_le_bytes());
        let mut redo = (id as u64).to_le_bytes().to_vec();
        redo.extend(page);
        if let State::Active(writer) = session {
            // The first insert's log position identifies this transaction across restarts.
            redo.extend(writer.get_or_insert(index).to_le_bytes());
        } else {
            redo.extend(b"COMMIT");
        }
        self.persist(redo).map_err(storage)?;
        Ok(result)
    }
}
