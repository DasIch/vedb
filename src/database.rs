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
    default_session: Session,
    node: Node<Journal>,
}

impl Database {
    pub fn open(path: &Path) -> io::Result<Self> {
        let store = MemStorage::new_with_conf_state((vec![1], vec![]));
        let journal = Journal::open(path, &store)?;
        Ok(Self {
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

struct Node<W> {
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
        for writer in self.core.unfinished() {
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

    fn execute(&mut self, session: &mut Session, query: &str) -> Result<ResultSet, Diagnostic> {
        let unavailable = |message| Diagnostic {
            code: "58030",
            message,
            position: 1,
        };
        if self.failed {
            return Err(unavailable("storage unavailable"));
        }
        let decision = self.core.decide(session, query, self.voter.next_index());
        if let Some(redo) = decision.proposal {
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
