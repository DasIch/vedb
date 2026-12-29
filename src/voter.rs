use protobuf::Message as _;
use raft::{
    Config, RawNode, Ready, Storage,
    eraftpb::{ConfChangeV2, ConfState, Entry, EntryType, HardState, Message},
    storage::MemStorage,
};
use std::io;

#[derive(Default)]
pub(crate) struct Resume {
    pub index: u64,
    pub retired: std::collections::BTreeSet<u64>,
}

pub struct Voter {
    node: RawNode<MemStorage>,
    retired: std::collections::BTreeSet<u64>,
    replicated: u64,
    pending: Option<(Ready, Vec<u8>)>,
}

pub struct Output {
    pub messages: Vec<Message>,
    pub committed: Vec<Entry>,
}

impl Voter {
    pub fn new(id: u64, voters: Vec<u64>) -> io::Result<Self> {
        Self::recover(
            id,
            MemStorage::new_with_conf_state((voters, vec![])),
            Resume::default(),
        )
    }
    pub(crate) fn recover(id: u64, store: MemStorage, resume: Resume) -> io::Result<Self> {
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let mut config = Config::new(id);
        config.applied = resume.index;
        config.check_quorum = true;
        config.pre_vote = true;
        // Bound catch-up bursts and the in-flight window per peer.
        config.max_size_per_msg = 4096;
        config.max_inflight_msgs = 8;
        config.max_committed_size_per_ready = 64 * 1024;
        let node = RawNode::new(&config, store, &logger).map_err(io::Error::other)?;
        Ok(Self {
            node,
            retired: resume.retired,
            replicated: 0,
            pending: None,
        })
    }
    #[cfg(test)]
    pub(crate) fn set_timeout(&mut self, ticks: usize) {
        self.node.raft.set_randomized_election_timeout(ticks);
    }

    #[cfg(test)]
    pub(crate) fn persisted_log(&self) -> (usize, Vec<Entry>) {
        let store = self.node.store();
        let committed = store.rl().hard_state().commit as usize;
        if store.last_index().unwrap() == 0 {
            return (committed, vec![]);
        }
        let entries = store
            .entries(
                1,
                store.last_index().unwrap() + 1,
                None,
                raft::GetEntriesContext::empty(false),
            )
            .unwrap();
        (committed, entries)
    }

    pub(crate) fn tick(&mut self) {
        self.node.tick();
    }

    pub(crate) fn has_leader(&self) -> bool {
        self.node.raft.leader_id != 0
    }
    pub(crate) fn is_follower(&self) -> bool {
        self.node.raft.state == raft::StateRole::Follower
    }

    pub(crate) fn leader_term(&self) -> Option<u64> {
        (self.node.raft.state == raft::StateRole::Leader).then_some(self.node.raft.term)
    }

    pub(crate) fn id(&self) -> u64 {
        self.node.raft.id
    }

    pub(crate) fn membership(&self) -> ConfState {
        self.node.raft.prs().conf().to_conf_state()
    }

    pub(crate) fn retired_ids(&self) -> impl ExactSizeIterator<Item = &u64> {
        self.retired.iter()
    }

    pub(crate) fn term_at(&self, index: u64) -> io::Result<u64> {
        self.node.store().term(index).map_err(io::Error::other)
    }

    pub(crate) fn retired(&self, id: u64) -> bool {
        self.retired.contains(&id)
    }

    pub(crate) fn caught_up(&self, id: u64) -> bool {
        self.node
            .raft
            .prs()
            .get(id)
            .is_some_and(|p| p.matched == self.next_index() - 1)
    }

    pub(crate) fn changing_membership(&self) -> bool {
        self.node.raft.has_pending_conf()
    }

    pub(crate) fn follows(&self, leader: u64, previous_term: u64) -> bool {
        self.is_follower()
            && self.node.raft.term > previous_term
            && self.node.raft.leader_id == leader
    }

    pub(crate) fn current_leader(&self, from: u64, term: u64) -> bool {
        self.is_follower() && self.node.raft.term == term && self.node.raft.leader_id == from
    }

    pub(crate) fn probe_after_snapshot(&mut self, target: u64) {
        self.node
            .report_snapshot(target, raft::SnapshotStatus::Finish);
    }

    pub(crate) fn transfer(&mut self, target: u64) {
        self.node.transfer_leader(target);
    }

    pub(crate) fn cancel_transfer(&mut self) {
        self.node.raft.abort_leader_transfer();
    }

    pub(crate) fn change(&mut self, change: ConfChangeV2) -> io::Result<()> {
        self.node
            .propose_conf_change(vec![], change)
            .map_err(io::Error::other)
    }

    pub(crate) fn apply_entry(&mut self, entry: &mut Entry) -> io::Result<()> {
        if entry.get_entry_type() == EntryType::EntryConfChangeV2 {
            let change = ConfChangeV2::parse_from_bytes(&entry.data)?;
            let before = self.membership();
            let after = self
                .node
                .apply_conf_change(&change)
                .map_err(io::Error::other)?;
            for id in before.voters_outgoing.iter().chain(&before.learners) {
                if !after.voters.contains(id) && !after.learners.contains(id) {
                    self.retired.insert(*id);
                }
            }
            // Membership occupies a log position but has no SQL redo.
            entry.clear_data();
        }
        Ok(())
    }

    pub fn step(&mut self, msg: Message) -> io::Result<()> {
        assert!(self.pending.is_none());
        for entry in msg.get_entries() {
            validate_command(entry)?;
        }
        if msg.get_msg_type() == raft::eraftpb::MessageType::MsgHeartbeat
            && self.current_leader(msg.from, msg.term)
            && let Some(field) = msg.get_unknown_fields().get(1004)
            && let [index] = field.varint.as_slice()
        {
            self.replicated = (*index).min(msg.commit);
        }
        self.node.step(msg).map_err(io::Error::other)
    }
    pub(crate) fn campaign(&mut self) -> io::Result<()> {
        self.node.campaign().map_err(io::Error::other)
    }
    pub(crate) fn next_index(&self) -> u64 {
        self.node.raft.raft_log.last_index() + 1
    }
    // Identify ordinary read barriers on followers. Election and cleanup
    // barriers must still make progress at the producer watermark.
    pub(crate) fn barrier(&mut self, protected: bool) -> io::Result<()> {
        let context = if protected { vec![] } else { b"read".to_vec() };
        self.node.propose(context, vec![]).map_err(io::Error::other)
    }

    pub(crate) fn propose(&mut self, data: Vec<u8>) -> io::Result<()> {
        self.node.propose(vec![], data).map_err(io::Error::other)
    }

    // Only one Ready in flight. Hold even the early messages until persistence.
    pub fn pending(&mut self) -> io::Result<Option<(u64, &[u8])>> {
        if self.pending.is_none() && self.node.has_ready() {
            let rd = self.node.ready();
            let mut bytes = Vec::new();
            if rd.hs().is_some() || !rd.entries().is_empty() {
                let hs = rd
                    .hs()
                    .cloned()
                    .unwrap_or_else(|| self.node.store().rl().hard_state().clone());
                hs.write_length_delimited_to_vec(&mut bytes)?;
                for e in rd.entries() {
                    e.write_length_delimited_to_vec(&mut bytes)?;
                }
            }
            self.pending = Some((rd, bytes));
        }
        Ok(self
            .pending
            .as_ref()
            .map(|(r, b)| (r.number(), b.as_slice())))
    }
    pub fn flushed(&mut self, ticket: u64) -> io::Result<Option<Output>> {
        if self
            .pending
            .as_ref()
            .is_none_or(|(r, _)| r.number() != ticket)
        {
            return Ok(None);
        }
        let (mut rd, _) = self.pending.take().unwrap();
        {
            let mut store = self.node.store().wl();
            store.append(rd.entries()).map_err(io::Error::other)?;
            if let Some(h) = rd.hs() {
                store.set_hardstate(h.clone());
            }
        }
        let mut messages = rd.take_messages();
        messages.extend(rd.take_persisted_messages());
        let mut committed = rd.take_committed_entries();
        let mut light = self.node.advance_append(rd);
        // Raft may advance commit when it learns our append is durable.
        // Cache that frontier for the next batch. After a crash the single
        // voter re-establishes it by committing the new term's no-op.
        if let Some(index) = light.commit_index() {
            self.node.store().wl().mut_hard_state().commit = index;
        }
        messages.extend(light.take_messages());
        committed.extend(light.take_committed_entries());
        Ok(Some(Output {
            messages,
            committed,
        }))
    }
    pub(crate) fn storage(&self) -> &MemStorage {
        self.node.store()
    }
    // Without an archive, every voter must already have the prefix.
    pub(crate) fn replicated(&self) -> u64 {
        if self.leader_term().is_none() {
            return self.replicated;
        }
        let conf = self.membership();
        if self.changing_membership()
            || !conf.learners.is_empty()
            || !conf.voters_outgoing.is_empty()
        {
            return 0;
        }
        conf.voters
            .iter()
            .map(|id| self.node.raft.prs().get(*id).map_or(0, |p| p.matched))
            .min()
            .unwrap_or(0)
            .min(self.committed())
    }
    pub(crate) fn committed(&self) -> u64 {
        self.node.store().rl().hard_state().commit
    }

    pub(crate) fn applied(&mut self) {
        self.node.advance_apply();
    }
}

// Validate the whole replacement before mutating the recovered log.
fn decode_batch(bytes: &[u8], old: &HardState, last: u64) -> io::Result<(HardState, Vec<Entry>)> {
    let mut input = protobuf::CodedInputStream::from_bytes(bytes);
    let hs: HardState = input.read_message()?;
    let mut entries = Vec::<Entry>::new();
    let mut next = last
        .checked_add(1)
        .ok_or_else(|| io::Error::other("log exhausted"))?;
    while !input.eof()? {
        let entry: Entry = input.read_message()?;
        if entry.index == u64::MAX
            || entry.index <= old.commit
            || entry.index > next
            || (!entries.is_empty() && entry.index != next)
        {
            return Err(io::Error::other("invalid Raft suffix"));
        }
        next = entry.index + 1;
        entries.push(entry);
    }
    if hs.term < old.term || hs.commit < old.commit || hs.commit >= next {
        return Err(io::Error::other("invalid hard state"));
    }
    Ok((hs, entries))
}

fn validate_command(entry: &Entry) -> io::Result<()> {
    if entry.get_entry_type() == EntryType::EntryNormal {
        crate::core::redo::decode(&entry.data).map_err(io::Error::other)?;
    }
    Ok(())
}

pub(crate) fn upgrade_batch(bytes: &[u8]) -> io::Result<Vec<u8>> {
    let mut input = protobuf::CodedInputStream::from_bytes(bytes);
    let hs: HardState = input.read_message()?;
    let mut output = Vec::new();
    hs.write_length_delimited_to_vec(&mut output)?;
    while !input.eof()? {
        let mut entry: Entry = input.read_message()?;
        if entry.get_entry_type() == EntryType::EntryNormal {
            entry.data = crate::core::redo::upgrade(&entry.data)
                .map_err(io::Error::other)?
                .into();
        }
        entry.write_length_delimited_to_vec(&mut output)?;
    }
    Ok(output)
}

pub(crate) fn replay(store: &MemStorage, bytes: &[u8]) -> io::Result<()> {
    let last = store.last_index().map_err(io::Error::other)?;
    let (hs, entries) = decode_batch(bytes, store.rl().hard_state(), last)?;
    for entry in &entries {
        validate_command(entry)?;
    }
    let mut storage = store.wl();
    storage.append(&entries).map_err(io::Error::other)?;
    storage.set_hardstate(hs);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[hegel::test]
    fn replay_protects_the_committed_prefix(tc: TestCase) {
        let last = tc.draw(gs::integers::<u64>().min_value(1).max_value(50));
        let committed = tc.draw(gs::integers::<u64>().max_value(last));
        let first = tc.draw(gs::integers::<u64>().max_value(last + 2));
        let old = HardState {
            term: 1,
            commit: committed,
            ..Default::default()
        };
        let new = HardState {
            term: 2,
            commit: committed,
            ..Default::default()
        };
        let mut bytes = vec![];
        new.write_length_delimited_to_vec(&mut bytes).unwrap();
        let entry = Entry {
            term: 2,
            index: first,
            ..Default::default()
        };
        entry.write_length_delimited_to_vec(&mut bytes).unwrap();
        let batch = decode_batch(&bytes, &old, last);
        if (committed + 1..=last + 1).contains(&first) {
            assert_eq!(batch.unwrap(), (new, vec![entry]));
        } else {
            assert!(batch.is_err());
        }
    }
}
