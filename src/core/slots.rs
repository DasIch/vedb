//! A bounded replay window inside the replicated state machine. A checkpoint
//! owns the surviving inputs before its source WAL can be retired.
use super::*;

const LIMIT: usize = 1024 * 1024;
const SLOTS: usize = 8;
const INVALID: &str = "invalid logical slot state";
pub(super) const EXPIRED: &str = "logical slot expired, take a new snapshot";
const HEADER: usize = 8 * 3 + 2;
pub(super) const GROWTH: u64 = (HEADER + logical::LIMIT) as u64;

/// Typed control requests. Wire clients may stream only their configured
/// publication. Unfiltered Poll remains exclusive to the embedded API.
#[derive(Clone, Debug)]
pub enum SlotRequest {
    Inspect(Arc<Publication>),
    Stream(Arc<Publication>, u64),
    Feedback(Arc<Publication>, u64),
    Create,
    Snapshot(u64),
    Poll(u64),
    Acknowledge(u64, u64),
    Drop(u64),
}

impl From<SlotRequest> for sql::Query {
    fn from(request: SlotRequest) -> Self {
        Self {
            slot: Some(request),
            ..Self::from("")
        }
    }
}

/// A poll returns at most one complete transaction, in original mutation order.
#[derive(Debug)]
pub struct SlotReply {
    pub id: u64,
    pub acknowledged: u64,
    pub restart: u64,
    pub pinned_bytes: usize,
    pub through: u64,
    pub batches: Vec<Arc<[u8]>>,
}

#[derive(Default)]
pub(super) struct Slots {
    // IDs are creation indexes. None is a durable invalidation tombstone.
    consumers: BTreeMap<u64, Option<u64>>,
    inputs: Vec<Input>,
    bytes: usize,
}

struct Input {
    index: u64,
    writer: u64,
    commit: u64,
    data: Arc<[u8]>,
}

impl Input {
    fn needed(&self, ack: u64) -> bool {
        self.commit == 0 || self.commit > ack
    }
    fn size(&self) -> usize {
        HEADER + self.data.len()
    }
}

#[derive(Clone, Copy)]
pub(crate) enum SlotInfo {
    Available { ack: u64, restart: u64 },
    Expired,
}

impl Slots {
    pub(super) fn discovery(&self, id: u64, applied: u64) -> Option<SlotInfo> {
        Some(match *self.consumers.get(&id)? {
            Some(ack) => SlotInfo::Available {
                ack,
                restart: self
                    .inputs
                    .iter()
                    .find(|i| i.needed(ack))
                    .map_or(applied + 1, |i| i.index),
            },
            None => SlotInfo::Expired,
        })
    }

    fn frontier(&self) -> Option<u64> {
        self.consumers.values().flatten().copied().min()
    }

    fn prune(&mut self, keep: impl Fn(&Input) -> bool) {
        let frontier = self.frontier();
        self.inputs.retain(|input| {
            if frontier.is_some_and(|ack| input.needed(ack)) && keep(input) {
                true
            } else {
                self.bytes -= input.size();
                false
            }
        });
    }

    pub(super) fn invalidate(&mut self) {
        self.consumers.values_mut().for_each(|ack| *ack = None);
        self.prune(|_| false);
    }

    fn ack(&self, id: u64) -> Result<u64, InvalidRedo> {
        self.consumers
            .get(&id)
            .ok_or("unknown logical slot")?
            .ok_or(EXPIRED)
    }

    fn check(&self, id: u64, ack: u64, index: u64, open: bool) -> Result<(), InvalidRedo> {
        if id == 0 {
            if ack != 0 || self.consumers.len() >= SLOTS {
                return Err("logical slot limit reached");
            }
            if self.frontier().is_none() && open {
                return Err("drain writers before creating the first logical slot");
            }
        } else if ack == 0 {
            if !self.consumers.contains_key(&id) {
                return Err("unknown logical slot");
            }
        } else if ack < self.ack(id)? || ack >= index {
            return Err("invalid logical feedback position");
        }
        Ok(())
    }

    pub(super) fn control(
        &mut self,
        id: u64,
        ack: u64,
        index: u64,
        open: bool,
    ) -> Result<(), InvalidRedo> {
        self.check(id, ack, index, open)?;
        if id == 0 {
            self.consumers.insert(index, Some(index));
        } else if ack == 0 {
            self.consumers.remove(&id);
        } else {
            self.consumers.insert(id, Some(ack));
        }
        self.prune(|_| true);
        Ok(())
    }

    pub(super) fn record(&mut self, index: u64, writer: u64, data: &[u8]) {
        while let Some(oldest) = self.frontier() {
            if self.bytes + HEADER + data.len() <= LIMIT {
                let input = Input {
                    index,
                    writer,
                    commit: if writer == 0 { index } else { 0 },
                    data: data.into(),
                };
                self.bytes += input.size();
                self.inputs.push(input);
                return;
            }
            // Invalidate only the oldest readers, then retry. If an open
            // writer alone exhausts the window all readers must resnapshot.
            for ack in self.consumers.values_mut() {
                if *ack == Some(oldest) {
                    *ack = None;
                }
            }
            assert_ne!(self.frontier(), Some(oldest), "slot expiry must advance");
            self.prune(|_| true);
        }
    }

    pub(super) fn finish(&mut self, writer: u64, cut: u64, commit: Option<u64>) {
        if let Some(at) = commit {
            for input in &mut self.inputs {
                if input.writer == writer && input.commit == 0 {
                    input.commit = at;
                }
            }
        } else {
            self.prune(|i| i.writer != writer || i.index < cut);
        }
    }

    fn reply(&self, id: u64, ack: u64, end: u64, poll: bool) -> SlotReply {
        let needed = || self.inputs.iter().filter(|i| i.needed(ack));
        let next = needed().filter(|i| i.commit != 0).map(|i| i.commit).min();
        let batches = needed()
            .filter(|i| poll && Some(i.commit) == next)
            .map(|i| i.data.clone())
            .collect();
        SlotReply {
            id,
            acknowledged: ack,
            restart: needed().next().map_or(end + 1, |i| i.index),
            pinned_bytes: needed().map(Input::size).sum(),
            through: if poll { next.unwrap_or(end) } else { end },
            batches,
        }
    }
}

impl Core {
    pub(crate) fn slot_info(&self, id: u64) -> Result<SlotReply, InvalidRedo> {
        let ack = self.slots.ack(id)?;
        Ok(self.slots.reply(id, ack, self.applied, false))
    }

    pub(super) fn slot_decision(
        &self,
        current: &Session,
        request: SlotRequest,
        index: u64,
    ) -> Decision {
        let mut session = current.with_transaction(current.transaction.clone());
        let mut proposal = None;
        let execute = || -> Result<Output, InvalidRedo> {
            use SlotRequest::*;
            let publisher = match &request {
                Snapshot(id) => current.publication.as_ref().is_some_and(|p| p.slot == *id),
                Inspect(_) | Stream(..) | Feedback(..) => true,
                _ => false,
            };
            if !self.logical_active
                || current.replica
                || current.role.is_some() && !current.admin && !publisher
            {
                return Err("logical slots require a capture-enabled primary and administrator");
            }
            if current.status() != b'I' {
                return Err("logical slots require an idle session");
            }
            let reply = match request {
                Inspect(publication) => {
                    publication.check(&self.heap.lock().unwrap(), current)?;
                    Some(self.slot_info(publication.slot)?)
                }
                Stream(publication, after) => {
                    publication.check(&self.heap.lock().unwrap(), current)?;
                    let id = publication.slot;
                    let acknowledged = self.slots.ack(id)?;
                    if after > self.applied {
                        return Err("logical start position ahead of primary");
                    }
                    let mut reply =
                        self.slots
                            .reply(id, after.max(acknowledged), self.applied, true);
                    reply.acknowledged = acknowledged;
                    reply.batches.retain(|b| publication.includes(b).is_some());
                    Some(reply)
                }
                Feedback(publication, ack) => {
                    publication.check(&self.heap.lock().unwrap(), current)?;
                    let id = publication.slot;
                    if id == 0 || ack == 0 {
                        return Err("invalid logical feedback position");
                    }
                    self.slots.check(id, ack, index, false)?;
                    proposal = Some(Command::Slot(id, ack).encode());
                    None
                }
                Snapshot(id) | Poll(id) => {
                    let ack = self.slots.ack(id)?;
                    if matches!(request, Snapshot(_)) {
                        if let Some(p) = &current.publication {
                            p.check(&self.heap.lock().unwrap(), current)?;
                        }
                        let pin = self
                            .heap
                            .lock()
                            .unwrap()
                            .pin_snapshot(self)
                            .ok_or("snapshot budget exhausted")?;
                        session.transaction = Transaction {
                            state: State::Active(None),
                            isolation: sql::Isolation::RepeatableRead,
                            snapshot: Some(pin),
                            ..Default::default()
                        };
                        session.last_commit = None;
                    }
                    Some(
                        self.slots
                            .reply(id, ack, self.applied, matches!(request, Poll(_))),
                    )
                }
                Create | Drop(_) | Acknowledge(..) => {
                    let (id, ack) = match request {
                        Create => (0, 0),
                        Drop(id) if id != 0 => (id, 0),
                        Acknowledge(id, ack) if id != 0 && ack != 0 => (id, ack),
                        _ => return Err("invalid logical slot position"),
                    };
                    self.slots
                        .check(id, ack, index, self.first_open().is_some())?;
                    proposal = Some(Command::Slot(id, ack).encode());
                    (id == 0).then(|| self.slots.reply(index, index, index, false))
                }
            };
            let mut output = Output::empty();
            output.slot = reply.map(Box::new);
            Ok(output)
        };
        let reply = execute().map_err(|message| Diagnostic {
            code: "55000",
            message,
            position: 0,
        });
        if reply.is_err() {
            session.fail();
        }
        Decision {
            session,
            reply,
            proposal,
        }
    }
}

impl Slots {
    pub(super) fn validate_writers(&self, transactions: &Transactions) -> Result<(), InvalidRedo> {
        // Purge may already have reclaimed a committed writer's heap
        // metadata. Its retained batches must still agree on one outcome.
        let mut commits = BTreeMap::new();
        for input in self.inputs.iter().filter(|i| i.writer != 0) {
            let valid = match transactions.outcomes.get(&input.writer) {
                Some(Outcome::Open) => input.commit == 0,
                Some(Outcome::Aborted) => false,
                Some(Outcome::Committed(at)) => input.commit == *at,
                None => input.commit != 0,
            };
            if !valid
                || commits
                    .insert(input.writer, input.commit)
                    .is_some_and(|at| at != input.commit)
            {
                return Err(INVALID);
            }
        }
        Ok(())
    }

    pub(super) fn size(&self) -> usize {
        if self.consumers.is_empty() {
            0
        } else {
            4 + 8 + 16 * self.consumers.len() + 8 + self.bytes
        }
    }
    pub(super) fn write(&self, out: &mut Vec<u8>) {
        if self.consumers.is_empty() {
            return;
        }
        out.extend(b"VSL1");
        out.extend((self.consumers.len() as u64).to_le_bytes());
        for (id, ack) in &self.consumers {
            out.extend(id.to_le_bytes());
            out.extend(ack.unwrap_or_default().to_le_bytes());
        }
        out.extend((self.inputs.len() as u64).to_le_bytes());
        for input in &self.inputs {
            out.extend(input.index.to_le_bytes());
            out.extend(input.writer.to_le_bytes());
            out.extend(input.commit.to_le_bytes());
            out.extend((input.data.len() as u16).to_le_bytes());
            out.extend(input.data.iter());
        }
    }

    pub(super) fn read(bytes: &mut &[u8], end: u64) -> Result<Self, InvalidRedo> {
        fn word(bytes: &mut &[u8]) -> Result<u64, InvalidRedo> {
            Ok(u64::from_le_bytes(
                bytes.split_off(..8).ok_or(INVALID)?.try_into().unwrap(),
            ))
        }
        let mut slots = Slots::default();
        let Some(rest) = bytes.strip_prefix(b"VSL1") else {
            return Ok(slots);
        };
        *bytes = rest;
        let n = word(bytes)?;
        if !(1..=SLOTS as u64).contains(&n) {
            return Err(INVALID);
        }
        for _ in 0..n {
            let id = word(bytes)?;
            let ack = word(bytes)?;
            if id == 0
                || id > end
                || ack != 0 && !(id..=end).contains(&ack)
                || slots
                    .consumers
                    .insert(id, (ack != 0).then_some(ack))
                    .is_some()
            {
                return Err(INVALID);
            }
        }
        let mut last = 0;
        for _ in 0..word(bytes)? {
            let index = word(bytes)?;
            let writer = word(bytes)?;
            let commit = word(bytes)?;
            let size = usize::from(u16::from_le_bytes(
                bytes.split_off(..2).ok_or(INVALID)?.try_into().unwrap(),
            ));
            if index <= last
                || index > end
                || writer > index
                || (writer == 0 && commit != index)
                || (writer != 0 && commit != 0 && (commit <= index || commit > end))
                || size > logical::LIMIT
                || slots.bytes + HEADER + size > LIMIT
            {
                return Err(INVALID);
            }
            let data = bytes.split_off(..size).ok_or(INVALID)?;
            logical::walk(data, |_, _, _, _| {})?;
            let input = Input {
                index,
                writer,
                commit,
                data: data.into(),
            };
            if !slots.frontier().is_some_and(|ack| input.needed(ack)) {
                return Err(INVALID);
            }
            last = index;
            slots.bytes += input.size();
            slots.inputs.push(input);
        }
        Ok(slots)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use SlotRequest::*;

    fn execute(
        core: &mut Core,
        query: impl Into<sql::Query>,
    ) -> Result<Option<SlotReply>, InvalidRedo> {
        let next = core.applied + 1;
        let decision = core.decide(&Session::default(), query, next);
        if let Some(data) = decision.proposal {
            core.apply_committed(next, &data)?;
        }
        Ok(decision
            .reply
            .map_err(|e| e.message)?
            .slot
            .take()
            .map(|r| *r))
    }

    #[test]
    fn logical_slot_expiry_survives_restart_and_spares_current_consumer() {
        let mut core = Core::default();
        assert!(execute(&mut core, Create).is_err());
        core.apply_committed(1, redo::ACTIVATE_LOGICAL).unwrap();
        execute(&mut core, "create table t(v text)").unwrap();
        let slow = execute(&mut core, Create).unwrap().unwrap().id;
        let fast = execute(&mut core, Create).unwrap().unwrap().id;
        assert!(execute(&mut core, Acknowledge(fast, slow)).is_err());
        assert!(execute(&mut core, Acknowledge(fast, fast + 1)).is_err());
        let sql = format!("insert into t values('{}')", "a".repeat(9000));
        let mut peak = 0;
        for _ in 0..120 {
            execute(&mut core, &sql).unwrap();
            let reply = execute(&mut core, Poll(fast)).unwrap().unwrap();
            assert_eq!(reply.batches.len(), 1);
            assert_eq!(reply.through, core.applied);
            execute(&mut core, Acknowledge(fast, reply.through)).unwrap();
            peak = peak.max(core.slots.bytes);
        }
        eprintln!("stalled slot peak {peak} bytes, spill 0");
        assert!((1_000_000..=LIMIT).contains(&peak));
        assert_eq!(execute(&mut core, Poll(slow)).unwrap_err(), EXPIRED);
        let image = core.checkpoint(core.checkpoint_size()).unwrap();
        let mut core = Core::restore(core.applied, &image).unwrap();
        assert_eq!(execute(&mut core, Snapshot(slow)).unwrap_err(), EXPIRED);
        assert_eq!(
            execute(&mut core, Acknowledge(slow, fast)).unwrap_err(),
            EXPIRED
        );
        assert_eq!(
            execute(&mut core, Poll(fast))
                .unwrap()
                .unwrap()
                .pinned_bytes,
            0
        );
        execute(&mut core, Drop(slow)).unwrap();
        assert!(execute(&mut core, Drop(slow)).is_err());
        let fresh = execute(&mut core, Create).unwrap().unwrap().id;
        assert!(fresh > fast);
        assert!(execute(&mut core, Acknowledge(slow, fresh)).is_err());
    }

    #[test]
    fn logical_slot_rejects_bad_controls_and_snapshot_misuse() {
        let mut core = Core::default();
        let data = Command::Slot(0, 0).encode();
        assert!(core.apply_committed(1, &data).is_err());
        assert!(redo::decode(&data[..17]).is_err());
        core.apply_committed(1, redo::ACTIVATE_LOGICAL).unwrap();
        let session = Session::default().authenticated(RoleId::new(1).unwrap());
        for denied in [session, Session::replica()] {
            let d = core.decide(&denied, Create, 2);
            assert!(d.proposal.is_none() && d.reply.is_err());
        }
        assert!(execute(&mut core, Drop(0)).is_err());
        let mut ids = Vec::new();
        for _ in 0..8 {
            ids.push(execute(&mut core, Create).unwrap().unwrap().id);
        }
        assert!(execute(&mut core, Create).is_err());
        assert!(execute(&mut core, Drop(0)).is_err());
        assert!(execute(&mut core, Acknowledge(ids[0], 0)).is_err());
        let snap = core.decide(&Session::default(), Snapshot(ids[0]), 10);
        assert!(snap.reply.is_ok());
        assert!(snap.session.transaction.isolation == sql::Isolation::RepeatableRead);
        assert!(core.decide(&snap.session, Poll(ids[0]), 10).reply.is_err());
        core.abort_open();
        assert_eq!(execute(&mut core, Poll(ids[0])).unwrap_err(), EXPIRED);
    }

    #[test]
    fn logical_slot_survives_exact_retention_limit_and_rejects_corruption() {
        let mut slots = Slots::default();
        slots.control(0, 0, 1, false).unwrap();
        assert!(slots.control(0, 0, 2, true).is_ok());
        let mut next = 3;
        let mut remaining = 1_048_576;
        while remaining > 0 {
            let size = remaining.min(48 * 1024 + 26);
            slots.record(next, 3, &bytea_insert(size - 26));
            remaining -= size;
            next += 1;
        }
        let mut bytes = vec![];
        slots.write(&mut bytes);
        assert_eq!(bytes.len(), slots.size());
        for n in [4, 12, 44, 52, 60, 68, 76, 78, bytes.len() - 1] {
            assert!(Slots::read(&mut &bytes[..n], next).is_err());
        }
        let mut recovered = Slots::read(&mut &bytes[..], next).unwrap();
        assert_eq!(recovered.ack(1), Ok(1));
        assert_eq!(recovered.ack(2), Ok(2));
        assert_eq!(recovered.bytes, 1_048_576);
        let last = slots.inputs.last_mut().unwrap();
        last.data = bytea_insert(last.data.len() + 1).into();
        let mut oversized = vec![];
        slots.write(&mut oversized);
        assert!(Slots::read(&mut &oversized[..], next).is_err());
        recovered.record(next, 3, &[1]);
        assert_eq!(recovered.ack(1), Err(EXPIRED));
        assert_eq!(recovered.ack(2), Err(EXPIRED));
        assert_eq!(recovered.bytes, 0);
        let mut truncated = bytes.clone();
        truncated[44..52].copy_from_slice(&1u64.to_le_bytes());
        truncated[76..78].copy_from_slice(&1u16.to_le_bytes());
        truncated.truncate(79);
        assert!(Slots::read(&mut &truncated[..], next).is_err());
        let mut trailing = bytes.clone();
        trailing[109..111].copy_from_slice(&1u16.to_le_bytes());
        assert!(Slots::read(&mut &trailing[..], next).is_err());
        // Damage descriptor length, UTF-8, operation, count and field length.
        for offset in [4, 12, 52, 60, 68, 76, 78, 103, 104, 107, 108, 109, 110] {
            let mut damaged = bytes.clone();
            damaged[offset] = 255;
            assert!(Slots::read(&mut &damaged[..], next).is_err(), "{offset}");
        }
    }

    #[test]
    fn logical_slot_feedback_preserves_other_writers_and_rollback_cut() {
        let mut slots = Slots::default();
        slots.control(0, 0, 1, false).unwrap();
        slots.record(2, 2, &[1, 2]);
        slots.record(3, 3, &[1, 3]);
        slots.record(4, 2, &[1, 4]);
        slots.finish(2, 4, None);
        slots.finish(3, 0, Some(5));
        assert_eq!(
            slots.reply(1, 1, 5, true).batches,
            [Arc::<[u8]>::from([1, 3])]
        );
        slots.control(1, 5, 6, false).unwrap();
        slots.finish(2, 0, Some(7));
        assert_eq!(
            slots.reply(1, 5, 7, true).batches,
            [Arc::<[u8]>::from([1, 2])]
        );
        slots.control(1, 7, 8, false).unwrap();
        assert_eq!(slots.reply(1, 7, 8, true).restart, 9);
    }

    #[test]
    fn logical_slot_restore_enforces_checkpoint_boundaries() {
        let restore = |slots: &Slots, end| {
            let mut bytes = vec![];
            slots.write(&mut bytes);
            Slots::read(&mut &bytes[..], end)
        };
        let mut slots = Slots::default();
        slots.control(0, 0, 2, false).unwrap();
        assert_eq!(restore(&slots, 2).unwrap().ack(2), Ok(2));
        for ack in [Some(1), Some(3)] {
            slots.consumers.insert(2, ack);
            assert!(restore(&slots, 2).is_err());
        }
        slots.consumers.insert(2, None);
        assert!(restore(&slots, 1).is_err());
        slots.consumers.insert(2, Some(2));
        slots.record(3, 0, &bytea_insert(40));
        assert!(restore(&slots, 3).is_ok());
        assert!(restore(&slots, 2).is_err());
        slots.inputs[0].commit = 4;
        assert!(restore(&slots, 4).is_err());
        slots.inputs[0].writer = 3;
        assert!(restore(&slots, 4).is_ok());
        assert!(restore(&slots, 3).is_err());
        slots.inputs[0].data = bytea_insert(logical::LIMIT + 1).into();
        assert!(restore(&slots, 4).is_err());
    }

    fn bytea_insert(size: usize) -> Vec<u8> {
        let mut input = vec![1];
        input.extend(0u64.to_le_bytes());
        input.extend(0u64.to_le_bytes());
        input.extend(1u64.to_le_bytes());
        input.extend(b"\x03!xvI\x01");
        let len = size - input.len() - 2;
        input.extend((len as u16).to_le_bytes());
        input.resize(size, 42);
        input
    }

    #[test]
    fn logical_slot_abort_does_not_consume_a_later_commit() {
        let mut slots = Slots::default();
        assert!(slots.control(0, 0, 1, true).is_err());
        slots.control(0, 0, 1, false).unwrap();
        slots.record(2, 2, &[1, 2]);
        slots.record(3, 3, &[1, 3]);
        slots.record(4, 2, &[1, 4]);
        slots.finish(3, 0, None);
        slots.record(6, 0, &[1, 6]);
        slots.finish(2, 0, Some(7));
        let next = slots.reply(1, 1, 7, true);
        assert_eq!(next.through, 6);
        assert_eq!(next.batches, [Arc::<[u8]>::from([1, 6])]);
        slots.control(1, 6, 8, false).unwrap();
        slots.control(1, 6, 9, false).unwrap();
        let next = slots.reply(1, 6, 9, true);
        assert_eq!(next.through, 7);
        assert_eq!(next.batches, [Arc::<[u8]>::from([1, 2]), Arc::from([1, 4])]);
    }

    #[test]
    fn logical_slot_restore_checks_writer_outcomes_after_purge() {
        let mut core = Core::default();
        core.apply_committed(1, redo::ACTIVATE_LOGICAL).unwrap();
        execute(&mut core, "create table t(v int)").unwrap();
        execute(&mut core, Create).unwrap();
        let mut session = Session::default();
        for sql in [
            "begin",
            "insert into t values(1)",
            "insert into t values(2)",
            "commit",
        ] {
            let next = core.applied + 1;
            let decision = core.decide(&session, sql, next);
            decision.reply.unwrap();
            if let Some(data) = decision.proposal {
                core.apply_committed(next, &data).unwrap();
            }
            session = decision.session;
        }
        core.apply_committed(core.applied + 1, &[]).unwrap();
        let restored =
            |core: &Core| Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).is_ok();
        assert!(restored(&core));
        let at = core.applied - 1;
        let writer = core.slots.inputs[0].writer;
        for input in &mut core.slots.inputs {
            input.commit = at + 1;
        }
        assert!(!restored(&core));
        let mut transactions = Transactions::default();
        assert!(core.slots.validate_writers(&transactions).is_ok());
        core.slots.inputs[0].commit = at;
        assert!(core.slots.validate_writers(&transactions).is_err());
        for input in &mut core.slots.inputs {
            input.commit = 0;
        }
        assert!(!restored(&core));
        assert!(core.slots.validate_writers(&transactions).is_err());
        transactions.begin(writer);
        assert!(core.slots.validate_writers(&transactions).is_ok());
        transactions.finish(writer, false, at, false).unwrap();
        assert!(core.slots.validate_writers(&transactions).is_err());
    }
}
