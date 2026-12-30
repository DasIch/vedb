use super::*;
use raft::eraftpb::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType::*, ConfChangeV2, MessageType,
};

// The low residue routes packets. Only the complete ID identifies a voter.
pub(super) fn slot(id: u64) -> usize {
    ((id - 1) % 3) as usize
}

pub(super) fn identity(
    path: &Path,
    ordinal: u64,
    ports: [u16; 3],
    cluster: u64,
    bootstrap: bool,
) -> io::Result<(u64, String)> {
    let member = path.join("member");
    let id = if member.try_exists()? {
        std::fs::read_to_string(member)?
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&id| id != 0 && slot(id) == slot(ordinal))
            .ok_or_else(|| io::Error::other("invalid member identity"))?
    } else if bootstrap {
        ordinal
    } else {
        let mut bytes = [0; 8];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        (1 + (u64::from_le_bytes(bytes) >> 2)) * 3 + ordinal
    };
    Ok((id, format!("{id} {cluster} {ordinal} {ports:?}")))
}

impl<W: Wal> Replica<W> {
    pub(super) fn joining(&self) -> bool {
        let v = &self.node.voter;
        let conf = v.membership();
        v.id() > 3
            && !v.retired(v.id())
            && (!conf.voters.contains(&v.id())
                || (!conf.voters_outgoing.is_empty() && !conf.voters_outgoing.contains(&v.id())))
    }

    pub(super) fn tick(&mut self, mut send: impl FnMut(Message)) {
        let voter = &mut self.node.voter;
        voter.tick();
        if let Some(transfer) = &mut self.transfer {
            transfer.tick();
        }
        if let Some(schedule) = &mut self.fences {
            schedule.elapsed = schedule.elapsed.saturating_add(TICK);
        }
        if self.joining() {
            let from = self.node.voter.id();
            for to in VOTERS {
                if slot(to) != slot(from) {
                    // A termless join request is addressed to a discovery slot.
                    // Never pass a network proposal through to RawNode.
                    let mut msg = Message {
                        from,
                        to,
                        index: self.node.core.applied,
                        ..Default::default()
                    };
                    msg.set_msg_type(MessageType::MsgPropose);
                    send(self.advertise(msg));
                }
            }
        }
    }

    pub(super) fn receive(&mut self, msg: Message) -> io::Result<()> {
        let v = &mut self.node.voter;
        if msg.from == 0 || msg.to == 0 || v.retired(msg.from) || slot(msg.from) == slot(v.id()) {
            return Ok(());
        }
        if !self.compatible(&msg) {
            return Ok(());
        }
        let v = &mut self.node.voter;
        // Only a local operator can request the drain. Never let a peer
        // bypass the admission barrier via RawNode's transfer command.
        if matches!(
            msg.get_msg_type(),
            MessageType::MsgSnapshot | MessageType::MsgTransferLeader
        ) || msg.get_msg_type() == MessageType::MsgTimeoutNow
            && !v.current_leader(msg.from, msg.term)
        {
            return Ok(());
        }
        if msg.get_msg_type() == MessageType::MsgPropose {
            if self.transfer.is_none()
                && msg.from > 3
                && v.leader_term().is_some()
                && v.membership().voters.iter().all(|&id| id != msg.from)
            {
                // Empty learners cannot reconstruct the compacted prefix from WAL.
                if msg.index
                    < self
                        .origin
                        .max(raft::Storage::first_index(v.storage()).map_err(io::Error::other)? - 1)
                {
                    eprintln!(
                        "Missing prefix, install an archive snapshot for learner {}",
                        msg.from
                    );
                    return Ok(());
                }
                self.join = Some(msg.from);
            }
            return Ok(());
        }
        if msg.to != v.id() {
            return Ok(());
        }
        if matches!(
            msg.get_msg_type(),
            MessageType::MsgRequestVote
                | MessageType::MsgRequestPreVote
                | MessageType::MsgRequestVoteResponse
                | MessageType::MsgRequestPreVoteResponse
        ) {
            let conf = v.membership();
            let voting = |id| conf.voters.contains(&id) || conf.voters_outgoing.contains(&id);
            if !voting(v.id()) || !voting(msg.from) {
                return Ok(());
            }
        }
        if let Some(last) = msg.entries.last() {
            // Reserve before step can produce a successful append response.
            // Include the uncommitted suffix and paused apply backlog. A
            // replacement suffix may shorten the log, so use its new end.
            let pending = last.index.saturating_sub(self.node.core.applied);

            // Until the prefix applies, conservatively count each earlier
            // pending entry as a possible writer. In this batch only the
            // first provisional image of a transaction adds an obligation.
            let mut writers =
                self.node.core.open_count() + msg.index.saturating_sub(self.node.core.applied);
            let mut growth = false;
            for entry in &msg.entries {
                use crate::core::redo::{Command, decode};
                growth |= entry.data.as_ref() == crate::core::redo::ACTIVATE
                    || entry.data.as_ref() == crate::core::redo::ACTIVATE_INDEX
                    || entry.context.as_ref() == b"read"
                    || crate::core::redo::is_fence(&entry.data);
                match decode(&entry.data) {
                    Ok(Command::Database(_)) => growth = true,
                    Ok(
                        Command::Image(_, _, _, writer)
                        | Command::Catalog(_, writer)
                        | Command::Update(_, _, _, writer, _),
                    ) => {
                        growth = true;
                        writers += u64::from(writer == Some(entry.index));
                    }
                    _ => {}
                }
            }
            let stopped = pending > 1024
                || growth
                    && !self.node.journal.permits(
                        u64::from(msg.compute_size()) + OVERHEAD,
                        writers.saturating_mul(OVERHEAD),
                        last.index,
                    );
            if stopped && !self.replication_stopped {
                eprintln!(
                    "Member {} stopped accepting appends at index {} due to pending apply, WAL, disk or engine limits",
                    v.id(),
                    last.index
                );
                self.replication_stopped = true;
            } else if !stopped && growth && self.replication_stopped {
                eprintln!("Member {} resumed accepting appends", v.id());
                self.replication_stopped = false;
            }
            if stopped {
                return Ok(());
            }
        }
        v.step(msg)
    }

    // Reconstruct the next step from committed configuration on every leader.
    // Wait for the current term barrier and any outstanding proposal first.
    pub(super) fn reconcile(&mut self) -> io::Result<bool> {
        let v = &mut self.node.voter;
        if v.leader_term().is_none() {
            self.join = None;
            return Ok(false);
        }
        if self.node.core.applied + 1 != v.next_index() {
            return Ok(false);
        }
        let conf = v.membership();
        let mut change = ConfChangeV2::default();
        let mut add = |node_id, kind| {
            let mut item = ConfChangeSingle {
                node_id,
                ..Default::default()
            };
            item.set_change_type(kind);
            change.mut_changes().push(item);
        };
        if !conf.voters_outgoing.is_empty() {
            // Empty V2 leaves joint consensus.
        } else if let Some(&id) = conf.learners.first() {
            if v.caught_up(id) {
                let old = *conf
                    .voters
                    .iter()
                    .find(|&&old| slot(old) == slot(id))
                    .unwrap();
                add(old, RemoveNode);
                add(id, AddNode);
                change.set_transition(ConfChangeTransition::Explicit);
            } else if self
                .join
                .is_some_and(|new| slot(new) == slot(id) && new != id && !v.retired(new))
            {
                add(id, RemoveNode);
            } else {
                return Ok(false);
            }
        } else if let Some(id) = self
            .join
            .take()
            .filter(|id| !v.retired(*id) && !conf.voters.contains(id))
        {
            add(id, AddLearnerNode);
        } else {
            return Ok(false);
        }
        v.change(change)?;
        Ok(true)
    }
}
