use protobuf::Message as _;
use raft::{
    Config, RawNode, Ready, Storage,
    eraftpb::{Entry, HardState, Message},
    storage::MemStorage,
};
use std::io;

pub struct Voter {
    node: RawNode<MemStorage>,
    pending: Option<(Ready, Vec<u8>)>,
}

pub struct Output {
    pub messages: Vec<Message>,
    pub committed: Vec<Entry>,
}

impl Voter {
    pub fn new(id: u64, voters: Vec<u64>) -> io::Result<Self> {
        Self::recover(id, MemStorage::new_with_conf_state((voters, vec![])))
    }
    pub(crate) fn recover(id: u64, store: MemStorage) -> io::Result<Self> {
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let node = RawNode::new(&Config::new(id), store, &logger).map_err(io::Error::other)?;
        Ok(Self {
            node,
            pending: None,
        })
    }
    pub fn step(&mut self, msg: Message) -> io::Result<()> {
        assert!(self.pending.is_none());
        self.node.step(msg).map_err(io::Error::other)
    }
    pub(crate) fn campaign(&mut self) -> io::Result<()> {
        self.node.campaign().map_err(io::Error::other)
    }
    pub(crate) fn next_index(&self) -> u64 {
        self.node.raft.raft_log.last_index() + 1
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
    pub(crate) fn applied(&mut self) {
        self.node.advance_apply();
    }
}

pub(crate) fn replay(store: &MemStorage, bytes: &[u8]) -> io::Result<()> {
    let mut input = protobuf::CodedInputStream::from_bytes(bytes);
    let hs: HardState = input.read_message()?;
    let mut entries = Vec::<Entry>::new();
    let mut next = store.last_index().map_err(io::Error::other)? + 1;
    let old = store.rl().hard_state().clone();
    while !input.eof()? {
        let entry: Entry = input.read_message()?;
        if entry.index <= old.commit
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
    let mut storage = store.wl();
    storage.append(&entries).map_err(io::Error::other)?;
    storage.set_hardstate(hs);
    Ok(())
}
