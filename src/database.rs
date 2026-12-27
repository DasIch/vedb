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
struct Heap {
    pages: Vec<Page>,
    tables: HashMap<String, Vec<usize>>,
}
impl Heap {
    fn apply(&mut self, lsn: u64, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        } // election no-op
        if data.len() != 8 + SIZE + 6 || &data[8 + SIZE..] != b"COMMIT" {
            return Err(io::Error::other("invalid redo"));
        }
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
            voter,
            journal,
            heap: Heap::default(),
            applied: 0,
            failed: false,
        };
        db.drive(barrier)?;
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
    fn commit(&mut self, id: usize, mut page: Page) -> io::Result<()> {
        let index = self.voter.next_index();
        page[..8].copy_from_slice(&index.to_le_bytes());
        let mut redo = (id as u64).to_le_bytes().to_vec();
        redo.extend(page);
        redo.extend(b"COMMIT");
        self.voter.propose(redo)?;
        self.drive(index)
    }

    pub fn execute(&mut self, query: &str) -> Result<ResultSet, Diagnostic> {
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
        let (id, page) = match sql::statement(query)? {
            Statement::Constant(value) => {
                if let Some(v) = value {
                    result.column = Some("?column?".into());
                    result.rows.push(v);
                    result.tag = "SELECT 1".into();
                }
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
        if let Err(e) = self.commit(id, page) {
            self.failed = true;
            eprintln!("Storage failure {e}");
            return Err(error("58030", "commit outcome unknown"));
        }
        Ok(result)
    }
}
