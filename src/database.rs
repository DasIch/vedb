//! SQL and persistence shared by standalone and clustered servers. Only publish a decision after its
//! proposal has been flushed, committed and applied.
use crate::{
    core::{Core, Session, outcome},
    journal::{Journal, Wal, encode},
    sql::{Diagnostic, ResultSet},
    voter::{Output, Voter},
};
mod cluster;
pub use cluster::Cluster;
use raft::storage::MemStorage;
use std::{io, path::Path};

pub struct Database {
    _archive: Option<std::sync::mpsc::Sender<()>>,
    default_session: Session,
    node: Node<Journal>,
}

impl Database {
    pub fn open(path: &Path) -> io::Result<Self> {
        let store = MemStorage::new_with_conf_state((vec![1], vec![]));
        let journal = Journal::open(path, &store)?;
        let archive = crate::archive::start(&store, None, None)?;
        Ok(Self {
            _archive: archive,
            default_session: Session::default(),
            node: Node::recover(store, journal)?,
        })
    }

    pub fn execute(&mut self, query: &str) -> Result<ResultSet, Diagnostic> {
        self.node.execute(&mut self.default_session, query)
    }

    pub fn execute_in(
        &mut self,
        session: &mut Session,
        query: &str,
    ) -> Result<ResultSet, Diagnostic> {
        self.node.execute(session, query)
    }
}

const OVERHEAD: u64 = 8192;

fn stopped() -> Diagnostic {
    Diagnostic {
        code: "53100",
        message: "write stopped: WAL, disk or engine headroom exhausted",
        position: 1,
    }
}

#[cfg(test)]
fn utc_micros() -> u64 {
    1
}

#[cfg(not(test))]
fn utc_micros() -> u64 {
    #[cfg(debug_assertions)]
    if let Some(path) = std::env::var_os("VEDB_TEST_CLOCK") {
        return std::fs::read_to_string(path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

struct Node<W> {
    clock: fn() -> u64,
    voter: Voter,
    journal: W,
    core: Core,
    failed: bool,
}

impl<W: Wal> Node<W> {
    fn recover(store: MemStorage, journal: W) -> io::Result<Self> {
        let mut node = Self::campaign(store, journal)?;
        node.abort_unfinished()?;
        Ok(node)
    }

    fn campaign(store: MemStorage, journal: W) -> io::Result<Self> {
        let mut voter = Voter::recover(1, store)?;
        voter.campaign()?;
        let barrier = voter.next_index() - 1;
        let mut db = Self {
            clock: utc_micros,
            voter,
            journal,
            core: Core::default(),
            failed: false,
        };
        db.drive(barrier)?;
        Ok(db)
    }

    fn abort_unfinished(&mut self) -> io::Result<()> {
        // The campaign barrier has applied the previous owner's prefix.
        while let Some(writer) = self.core.first_open() {
            self.persist(outcome(writer, false))?;
        }
        Ok(())
    }

    fn append_ready(&mut self) -> io::Result<Option<(u64, bool)>> {
        let Some((ticket, bytes)) = self.voter.pending()? else {
            return Ok(None);
        };
        let needs_sync = !bytes.is_empty();
        if needs_sync {
            self.journal.append(&encode(bytes)?)?;
        }
        Ok(Some((ticket, needs_sync)))
    }

    // A flush completion releases committed entries. Applying them is a
    // separate step so a crash can lose all volatile state between the two.
    fn flush_ready(&mut self) -> io::Result<Option<Output>> {
        let Some((ticket, needs_sync)) = self.append_ready()? else {
            return Ok(None);
        };
        if needs_sync {
            self.journal.sync()?;
        }
        self.voter.flushed(ticket)
    }

    fn apply(&mut self, output: Output) -> io::Result<()> {
        for mut entry in output.committed {
            self.voter.apply_entry(&mut entry)?;
            self.core
                .apply_committed(entry.index, &entry.data)
                .map_err(io::Error::other)?;
        }
        self.voter.applied();
        Ok(())
    }

    fn drive(&mut self, target: u64) -> io::Result<()> {
        while let Some(output) = self.flush_ready()? {
            self.apply(output)?;
        }
        if self.core.applied < target {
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

    // A provisional writer needs exactly one bounded outcome, independent
    // of insert count. Allow a block for each of append and commit Ready.
    fn admit(&self, redo: &[u8]) -> bool {
        use crate::core::redo::{Command, decode};
        let writer = match decode(redo) {
            Ok(Command::Image(_, _, _, writer)) => writer,
            Ok(Command::Outcome(..)) => return true, // spend the existing reservation
            _ => return false,
        };
        let index = self.voter.next_index();
        let writers = self.core.open_count() + u64::from(writer == Some(index));
        self.journal
            .permits(redo.len() as u64 + OVERHEAD, writers * OVERHEAD, index)
    }

    fn decide(&self, session: &Session, query: &str) -> crate::core::Decision {
        let mut decision = self.core.decide(session, query, self.voter.next_index());
        decision.proposal = decision
            .proposal
            .map(|redo| crate::core::redo::stamp(redo, self.core.last_commit, (self.clock)()));
        decision
    }

    fn execute(&mut self, session: &mut Session, query: &str) -> Result<ResultSet, Diagnostic> {
        let unavailable = |message| Diagnostic {
            code: "58030",
            message,
            position: 1,
        };
        if self.failed {
            return Err(unavailable("storage unavailable"));
        }
        let decision = self.decide(session, query);
        if let Some(redo) = decision.proposal {
            if !self.admit(&redo) {
                session.fail();
                return Err(stopped());
            }
            self.persist(redo).map_err(|e| {
                eprintln!("Storage failure {e}");
                unavailable("commit outcome unknown")
            })?;
        }
        *session = decision.session;
        decision.reply
    }
}

#[cfg(test)]
mod simulation;
