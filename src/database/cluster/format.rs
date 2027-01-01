//! A request is local policy. Only application of the committed record
//! changes the write format. The same executable supplies the PITR tools.
use super::*;
use crate::core::redo::{ACTIVATE, ACTIVATE_INDEX, ACTIVATE_LOGICAL};
use raft::eraftpb::MessageType;

const CAPABILITY: u32 = 1000;
pub(super) const MAGIC: &[u8; 4] = b"VEDR";
const INDEX: u32 = 1013;
const LOGICAL: u32 = 1021;

const READER: u64 = 1;
const REQUEST: u64 = 2;
const PROTECTED: u64 = 3;

#[derive(Default)]
pub(super) struct Rollout {
    pub(super) requested: bool,
    pub(super) index_requested: bool,
    pub(super) logical_requested: bool,
    logical_acks: [Option<(u64, u64, u64)>; 3],
    index_acks: [Option<(u64, u64, u64)>; 3],
    // One acknowledgment per physical slot, scoped to the complete member
    // identity, leader term and exact pre-activation prefix.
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

pub(in crate::database) fn index_requested() -> io::Result<bool> {
    if let Some(reader) = std::env::var_os("VEDB_ACTIVATE_INDEX_READER") {
        check_reader(reader.as_ref())?;
        return Ok(true);
    }
    Ok(false)
}

pub(in crate::database) fn logical_requested() -> io::Result<bool> {
    if let Some(reader) = std::env::var_os("VEDB_ACTIVATE_LOGICAL_READER") {
        check_reader(reader.as_ref())?;
        return Ok(true);
    }
    Ok(false)
}

fn capability(msg: &Message, feature: u32) -> Option<u64> {
    match msg.get_unknown_fields().get(feature)?.varint.as_slice() {
        [value @ (READER | REQUEST | PROTECTED)] => Some(*value),
        _ => None,
    }
}

#[cfg(test)]
pub(super) fn protected(msg: &Message) -> bool {
    capability(msg, CAPABILITY) == Some(PROTECTED)
}

impl<W: Wal> Replica<W> {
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
        let logical = if self.node.core.logical_active
            || msg
                .entries
                .iter()
                .any(|e| e.data.as_ref() == ACTIVATE_LOGICAL || crate::core::redo::logical(&e.data))
        {
            PROTECTED
        } else if self.rollout.logical_requested {
            REQUEST
        } else {
            READER
        };
        msg.mut_unknown_fields().remove(LOGICAL);
        msg.mut_unknown_fields().add_varint(LOGICAL, logical);
        let index = if self.node.core.index_active
            || msg
                .entries
                .iter()
                .any(|e| e.data.as_ref() == ACTIVATE_INDEX)
        {
            PROTECTED
        } else if self.rollout.index_requested {
            REQUEST
        } else {
            READER
        };
        msg.mut_unknown_fields().remove(INDEX);
        msg.mut_unknown_fields().add_varint(INDEX, index);

        msg.mut_unknown_fields().remove(CAPABILITY);
        msg.mut_unknown_fields().add_varint(CAPABILITY, code);
        msg
    }

    pub(super) fn compatible(&mut self, msg: &Message) -> bool {
        for (field, active, requested, acks) in [
            (
                LOGICAL,
                self.node.core.logical_active,
                self.rollout.logical_requested,
                &mut self.rollout.logical_acks,
            ),
            (
                CAPABILITY,
                self.node.core.activated,
                self.rollout.requested,
                &mut self.rollout.acknowledgments,
            ),
            (
                INDEX,
                self.node.core.index_active,
                self.rollout.index_requested,
                &mut self.rollout.index_acks,
            ),
        ] {
            let support = capability(msg, field);
            if active && support.is_none() {
                return false;
            }
            if requested
                && !active
                && msg.to == self.node.voter.id()
                && self.node.voter.leader_term() == Some(msg.term)
            {
                let ack = &mut acks[slot(msg.from)];
                if support != Some(REQUEST) {
                    *ack = None;
                } else if msg.get_msg_type() == MessageType::MsgAppendResponse && !msg.reject {
                    *ack = Some((msg.from, msg.term, msg.index));
                }
            }
        }
        true
    }

    pub(super) fn activate(&mut self) -> io::Result<bool> {
        let node = &mut self.node;
        if node.core.applied + 1 != node.voter.next_index() {
            return Ok(false);
        }
        let (command, acknowledgments) = if self.rollout.requested && !node.core.activated {
            (ACTIVATE, &self.rollout.acknowledgments)
        } else if self.rollout.index_requested && !node.core.index_active {
            (ACTIVATE_INDEX, &self.rollout.index_acks)
        } else if self.rollout.logical_requested
            && !node.core.logical_active
            && node.core.open_count() == 0
        {
            (ACTIVATE_LOGICAL, &self.rollout.logical_acks)
        } else {
            return Ok(false);
        };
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
                    || acknowledgments[slot(id)] == Some((id, term, node.core.applied))
                        && node.voter.caught_up(id)
            })
            || !node.journal.permits(
                OVERHEAD + command.len() as u64,
                node.core.open_count(),
                node.voter.next_index(),
            )
        {
            return Ok(false);
        }
        node.voter.propose(command.to_vec())?;
        Ok(true)
    }
}
