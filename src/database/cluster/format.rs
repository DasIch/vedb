//! A request is local policy. Only application of the committed record
//! changes the write format. The same executable supplies the PITR tools.
use super::*;
use crate::core::redo::ACTIVATE;
use raft::eraftpb::MessageType;

const CAPABILITY: u32 = 1000; // optional VED4 protobuf extension
const CATALOG: u32 = 1001;
const ACCESS: u32 = 1002;
const READER: u64 = 1;
const REQUEST: u64 = 2;
const PROTECTED: u64 = 3;

#[derive(Default)]
pub(super) struct Rollout {
    pub(super) requested: bool,
    // One acknowledgment per physical slot, scoped to the complete member
    // identity, leader term and exact pre-activation prefix.
    catalog_readers: [Option<(u64, u64, bool)>; 3],
    acknowledgments: [Option<(u64, u64, u64)>; 3],
}

pub(super) fn check_reader(reader: &Path) -> io::Result<()> {
    use std::{fs::File, os::unix::fs::PermissionsExt};
    // Reject devices and FIFOs before attempting a blocking read.
    if !reader.is_file() {
        return Err(io::Error::other("expected recovery reader file"));
    }
    let mut candidate = File::open(reader)?;
    let mut running = File::open(std::env::current_exe()?)?;
    let meta = candidate.metadata()?;
    let mismatch = || io::Error::other("expected an executable copy of this vedb recovery reader");
    if !meta.is_file()
        || meta.permissions().mode() & 0o111 == 0
        || meta.len() != running.metadata()?.len()
    {
        return Err(mismatch());
    }
    let mut actual = [0; 8192];
    let mut expected = [0; 8192];
    loop {
        let n = running.read(&mut expected)?;
        if n == 0 {
            return Ok(());
        }
        candidate.read_exact(&mut actual[..n])?;
        if expected[..n] != actual[..n] {
            return Err(mismatch());
        }
    }
}

fn capability(msg: &Message) -> Option<u64> {
    match msg.get_unknown_fields().get(CAPABILITY)?.varint.as_slice() {
        [value @ (READER | REQUEST | PROTECTED)] => Some(*value),
        _ => None,
    }
}

pub(super) fn protected(msg: &Message) -> bool {
    capability(msg) == Some(PROTECTED)
}

fn catalog_support(msg: &Message, field: u32) -> Option<u64> {
    match msg.get_unknown_fields().get(field)?.varint.as_slice() {
        [value @ (READER | PROTECTED)] => Some(*value),
        _ => None,
    }
}

pub(super) fn magic(msg: &Message) -> &'static [u8; 4] {
    if catalog_support(msg, ACCESS) == Some(PROTECTED) {
        b"VED7"
    } else if catalog_support(msg, CATALOG) == Some(PROTECTED) {
        b"VED6"
    } else if protected(msg) {
        b"VED5"
    } else {
        b"VED4"
    }
}

fn catalog_change(bytes: &[u8]) -> Option<u32> {
    use crate::core::redo::{Command, decode};
    let Command::Catalog(change, _) = decode(bytes).ok()? else {
        return None;
    };
    Some(if change.has_access() { ACCESS } else { CATALOG })
}

impl<W: Wal> Replica<W> {
    // The first catalog entry is itself the durable format switch, even
    // when its SQL transaction subsequently aborts. Check every voter.
    pub(super) fn catalog_ready(&self, term: u64, redo: &[u8]) -> bool {
        let Some(field) = catalog_change(redo) else {
            return true;
        };
        if self.node.core.access_active || (field == CATALOG && self.node.core.catalog_active) {
            return true;
        }
        let v = &self.node.voter;
        let conf = v.membership();
        !v.changing_membership()
            && conf.learners.is_empty()
            && conf.voters_outgoing.is_empty()
            && conf.voters.len() == 3
            && conf.voters.iter().all(|&id| {
                id == v.id()
                    || self.rollout.catalog_readers[slot(id)].is_some_and(
                        |(reader, epoch, access)| {
                            reader == id && epoch == term && (field == CATALOG || access)
                        },
                    )
            })
    }

    pub(super) fn advertise(&self, mut msg: Message) -> Message {
        // A pre-upgrade voter must reject even the first activation append.
        let code = if self.node.core.activated
            || msg.entries.iter().any(|e| e.data.as_ref() == ACTIVATE)
        {
            PROTECTED
        } else if self.rollout.requested {
            REQUEST
        } else {
            READER
        };
        let mut catalog_active = self.node.core.catalog_active;
        let mut access_active = self.node.core.access_active;
        for change in msg.entries.iter().filter_map(|e| catalog_change(&e.data)) {
            catalog_active = true;
            access_active |= change == ACCESS;
        }
        msg.mut_unknown_fields().remove(ACCESS);
        msg.mut_unknown_fields()
            .add_varint(ACCESS, if access_active { PROTECTED } else { READER });
        let catalog = if catalog_active { PROTECTED } else { READER };
        msg.mut_unknown_fields().remove(CATALOG);
        msg.mut_unknown_fields().add_varint(CATALOG, catalog);
        msg.mut_unknown_fields().remove(CAPABILITY);
        msg.mut_unknown_fields().add_varint(CAPABILITY, code);
        msg
    }

    pub(super) fn compatible(&mut self, msg: &Message) -> bool {
        let catalog = catalog_support(msg, CATALOG);
        let access = catalog_support(msg, ACCESS).is_some();
        if self.node.core.catalog_active && catalog.is_none()
            || self.node.core.access_active && !access
        {
            return false;
        }
        if msg.to == self.node.voter.id() && self.node.voter.leader_term() == Some(msg.term) {
            let ack = &mut self.rollout.catalog_readers[slot(msg.from)];
            if catalog.is_none() || (!access && ack.is_some_and(|(_, _, supported)| supported)) {
                *ack = None;
            } else if msg.get_msg_type() == MessageType::MsgAppendResponse && !msg.reject {
                *ack = Some((msg.from, msg.term, access));
            }
        }
        let support = capability(msg);
        if self.node.core.activated {
            return support.is_some();
        }
        if self.rollout.requested
            && msg.to == self.node.voter.id()
            && self.node.voter.leader_term() == Some(msg.term)
        {
            let ack = &mut self.rollout.acknowledgments[slot(msg.from)];
            if support != Some(REQUEST) {
                *ack = None;
            } else if msg.get_msg_type() == MessageType::MsgAppendResponse && !msg.reject {
                *ack = Some((msg.from, msg.term, msg.index));
            }
        }
        true
    }

    pub(super) fn activate(&mut self) -> io::Result<bool> {
        let node = &mut self.node;
        if !self.rollout.requested
            || node.core.activated
            || node.core.applied + 1 != node.voter.next_index()
        {
            return Ok(false);
        }
        let Some(term) = node.voter.leader_term() else {
            return Ok(false);
        };
        let conf = node.voter.membership();
        if node.voter.changing_membership()
            || !conf.learners.is_empty()
            || !conf.voters_outgoing.is_empty()
            || conf.voters.len() != 3
            || !conf.voters.iter().all(|&id| {
                id == node.voter.id()
                    || self.rollout.acknowledgments[slot(id)] == Some((id, term, node.core.applied))
                        && node.voter.caught_up(id)
            })
            || !node.journal.permits(
                OVERHEAD + ACTIVATE.len() as u64,
                node.core.open_count() * OVERHEAD,
                node.voter.next_index(),
            )
        {
            return Ok(false);
        }
        node.voter.propose(ACTIVATE.to_vec())?;
        Ok(true)
    }
}
