//! One thread owns the voter. SQL requests are serialized by the server,
//! but replication and elections continue while a statement waits for quorum.
use super::*;
use tokio::sync::{Mutex, OwnedMutexGuard, oneshot};
pub(super) mod format;
mod membership;
mod snapshot;
mod transfer;
mod transport;
use crate::core::Decision;
use membership::slot;
use protobuf::Message as _;
use raft::eraftpb::Message;
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::Arc,
    sync::mpsc::{self, SyncSender},
    thread,
    time::{Duration, Instant},
};
pub use transport::Peers;

const TICK: Duration = Duration::from_millis(50);
const TIMEOUT: Duration = Duration::from_millis(250);
const VOTERS: [u64; 3] = [1, 2, 3];

struct Replica<W> {
    node: Node<W>,
    rollout: format::Rollout,
    origin: u64,
    join: Option<u64>,
    pause_file: Option<std::path::PathBuf>,
    replication_stopped: bool,
    deferred: Vec<raft::eraftpb::Entry>,
    ready_term: Option<u64>,
    generation: u64,
    transfer: Option<transfer::Transfer>,
    pending: Option<Pending>,
    fences: Option<FenceSchedule>,
}

struct Pending {
    cancelled: bool,
    term: u64,
    target: u64,
    stage: Stage,
}

enum Stage {
    Barrier(Session, Query),
    Reservation(Session, Query),
    Apply(Decision),
}

type Reply = Result<Decision, Diagnostic>;

fn fenced() -> Diagnostic {
    Diagnostic {
        code: "08006",
        message: "primary unavailable, commit outcome unknown",
        position: 1,
    }
}

impl<W: Wal> Replica<W> {
    fn recover(id: u64, store: MemStorage, mut journal: W) -> io::Result<Self> {
        Ok(Self {
            node: Node {
                temp_pool: embedded_pool(),
                monitor: None,
                clock: super::utc_micros,
                voter: Voter::recover(id, store, journal.resume())?,
                journal,
                core: Core::default(),
                failed: false,
                archive_source: None,
            },
            rollout: format::Rollout::default(),
            origin: 0,
            join: None,
            pause_file: None,
            replication_stopped: false,
            deferred: Vec::new(),
            ready_term: None,
            generation: 0,
            transfer: None,
            pending: None,
            fences: None,
        })
    }

    // A leader can stop before its first SQL request. In that case the
    // applied Raft election barrier must establish the new term before we
    // can carry a clean image through another restart.
    fn clean_unlogged_term(&self) -> Option<u64> {
        if self.pending.is_some() || self.transfer.is_some() {
            return None;
        }
        let voter = &self.node.voter;
        let term = voter.leader_term()?;
        if self.ready_term != Some(term) {
            let applied = self.node.core.applied;
            if applied + 1 != voter.next_index() || voter.term_at(applied).ok() != Some(term) {
                return None;
            }
            self.node.core.resume_unlogged(term);
        }
        Some(term)
    }

    // Once proposed, a write must run through apply or fencing. Before
    // proposal, abandoning a read barrier leaves only a harmless no-op.
    fn cancel_barrier(&mut self) -> Option<Reply> {
        let request = self.pending.as_mut()?;
        let Stage::Barrier(session, _) = &mut request.stage else {
            return None;
        };
        // The first request owns recovery until the inherited prefix is
        // resolved. Cancel its SQL, but keep the gate through cleanup.
        if self.ready_term != Some(request.term) {
            request.cancelled = true;
            return None;
        }
        let mut session = std::mem::take(session);
        self.pending = None;
        Some(Ok(Decision {
            reply: Err(session.cancel_statement()),
            session,
            proposal: None,
        }))
    }

    fn start(&mut self, mut session: Session, sql: Query) -> io::Result<Option<Reply>> {
        session.attach_embedded_pool(&self.node.temp_pool);
        if self.node.voter.retired(self.node.voter.id()) {
            return Ok(Some(Err(fenced())));
        }
        if self.joining() {
            return Ok(Some(Err(Diagnostic {
                code: "08006",
                message: "replacement waiting for Raft quorum and catch-up",
                position: 1,
            })));
        }
        if session.replica {
            let decision = self
                .node
                .core
                .decide(&session, sql, self.node.voter.next_index());
            // Never submit redo from a replica connection, even after promotion.
            if decision.proposal.is_some() {
                return Ok(Some(Err(fenced())));
            }
            return Ok(Some(Ok(decision)));
        }
        let Some(term) = self.node.voter.leader_term() else {
            return Ok(Some(Err(fenced())));
        };
        if self.transfer.is_some()
            || session
                .admission
                .is_some_and(|epoch| epoch != (term, self.generation))
            || session.status() != b'I' && session.term != term
        {
            return Ok(Some(Err(fenced())));
        }
        session.fence_sequences((term, self.generation));
        // A fresh committed no-op provides a quorum read barrier and also
        // covers the new leader's entire inherited prefix on its first query.
        let target = self.node.voter.next_index();
        // Read barriers also grow the retained log. Leave room for an
        // inherited prefix to be resolved, and for existing writers to exit.
        let recovering = self.ready_term != Some(term);
        let finishing = session.finishing(&sql);
        let protected = finishing || recovering && self.node.core.first_open().is_some();
        if !protected
            && !self
                .node
                .journal
                .permits(OVERHEAD, self.node.core.open_count(), target)
        {
            session.fail();
            return Ok(Some(Ok(Decision {
                session,
                reply: Err(stopped()),
                proposal: None,
            })));
        }
        // A cancelled COMMIT can already have spent the writer's barrier.
        // Ending a failed writer can only propose an abort. Wait for any
        // outstanding prefix and use the abort itself for quorum agreement.
        let target = if !recovering && finishing && session.status() == b'E' {
            target - 1
        } else {
            self.node.voter.barrier(protected)?;
            target
        };
        self.pending = Some(Pending {
            cancelled: false,
            term,
            target,
            stage: Stage::Barrier(session, sql),
        });
        Ok(None)
    }

    fn drive(&mut self, mut send: impl FnMut(Message)) -> io::Result<Option<Reply>> {
        loop {
            let was_active = self.node.core.activated;
            let had_logical = self.node.core.logical_active;
            let had_index = self.node.core.index_active;
            let had_numeric = self.node.core.numeric_active;
            let had_namespace = self.node.core.namespace_active;

            let had_schema = self.node.core.schema_active;
            let had_sequence = self.node.core.sequence_active;
            let had_update = self.node.core.update_active;
            let had_delete = self.node.core.delete_active;
            let had_savepoint = self.node.core.savepoint_active;
            let had_unlogged = self.node.core.unlogged_active;
            let had_partition = self.node.core.partition_active;
            let had_alter = self.node.core.alter_active;
            let had_overflow = self.node.core.overflow_active;
            let had_purge = self.node.core.purge_active;
            let had_collation = self.node.core.collation_active;
            let had_unique = self.node.core.unique_active;
            let had_temporal = self.node.core.temporal_active;
            let had_typed = self.node.core.typed_active;
            let had_catalog = self.node.core.catalog_active;
            let had_access = self.node.core.access_active;
            // Fault injection delays only state-machine delivery. Keep flushing
            // and acknowledging Raft traffic, and resume even on an idle tick.
            let paused = self.node.voter.leader_term().is_none()
                && self.pause_file.as_ref().is_some_and(|path| path.exists());
            if !paused && !self.deferred.is_empty() {
                self.node.apply(Output {
                    messages: vec![],
                    committed: std::mem::take(&mut self.deferred),
                })?;
            }
            while let Some(mut output) = self.node.flush_ready()? {
                for msg in output.messages.drain(..) {
                    if msg.get_msg_type() == raft::eraftpb::MessageType::MsgSnapshot {
                        // MemStorage supplies metadata only. Never send that as
                        // state. Resume probing after the advertised position.
                        // Only a successful append can advance matched.
                        self.node.voter.probe_after_snapshot(msg.to);
                    } else {
                        let mut msg = self.advertise(msg);
                        if msg.get_msg_type() == raft::eraftpb::MessageType::MsgHeartbeat {
                            msg.mut_unknown_fields()
                                .add_varint(1004, self.node.voter.replicated());
                        }
                        send(msg);
                    }
                }
                if paused {
                    self.deferred.extend(output.committed);
                } else {
                    self.node.apply(output)?;
                }
            }
            if !paused {
                self.node
                    .journal
                    .checkpoint(&self.node.core, &self.node.voter)?;
            }
            if !was_active && self.node.core.activated
                || !had_logical && self.node.core.logical_active
                || !had_index && self.node.core.index_active
                || !had_catalog && self.node.core.catalog_active
                || !had_numeric && self.node.core.numeric_active
                || !had_namespace && self.node.core.namespace_active
                || !had_schema && self.node.core.schema_active
                || !had_sequence && self.node.core.sequence_active
                || !had_update && self.node.core.update_active
                || !had_delete && self.node.core.delete_active
                || !had_savepoint && self.node.core.savepoint_active
                || !had_unlogged && self.node.core.unlogged_active
                || !had_partition && self.node.core.partition_active
                || !had_alter && self.node.core.alter_active
                || !had_overflow && self.node.core.overflow_active
                || !had_purge && self.node.core.purge_active
                || !had_collation && self.node.core.collation_active
                || !had_unique && self.node.core.unique_active
                || !had_temporal && self.node.core.temporal_active
                || !had_typed && self.node.core.typed_active
                || !had_access && self.node.core.access_active
            {
                // A legacy join may have arrived during the proposal.
                // Capable learners retry discovery on every tick.
                self.join = None;
            }
            if self.transfer.is_some() {
                if self.advance_transfer() {
                    continue;
                }
                // Suppress both membership proposals and idle time fences.
                return Ok(None);
            }
            if self.reconcile()? {
                continue;
            }
            let Some(mut request) = self.pending.take() else {
                #[cfg(test)]
                let before = self.node.voter.next_index();
                if self.activate()? {
                    #[cfg(test)]
                    assert!(
                        self.node.voter.next_index() > before,
                        "activation made no progress"
                    );
                    continue;
                }
                // A new leader appends a term barrier. Require the entire
                // log (including that barrier) to apply before sampling.
                if let Some(schedule) = &mut self.fences
                    && let Some(record) = schedule.poll(&self.node)
                {
                    #[cfg(test)]
                    assert!(
                        crate::core::redo::is_fence(&record),
                        "expected an archive fence"
                    );
                    self.node.voter.propose(record)?;
                    continue;
                }
                return Ok(None);
            };
            if self.node.voter.leader_term() != Some(request.term) {
                return Ok(Some(Err(fenced())));
            }
            if self.node.core.applied < request.target {
                self.pending = Some(request);
                return Ok(None);
            }
            match request.stage {
                Stage::Apply(mut decision) => {
                    self.node.core.publish_local(&mut decision.session);
                    return Ok(Some(Ok(decision)));
                }
                Stage::Barrier(mut session, sql) | Stage::Reservation(mut session, sql) => {
                    if self.ready_term != Some(request.term) {
                        if let Some(writer) = self.node.core.first_open() {
                            self.node.voter.propose(outcome(writer, false))?;
                        } else {
                            self.node.core.resume_unlogged(request.term);
                            self.ready_term = Some(request.term);
                        }
                        request.target = self.node.voter.next_index() - 1;
                        request.stage = Stage::Barrier(session, sql);
                    } else {
                        if request.cancelled {
                            return Ok(Some(Ok(Decision {
                                reply: Err(session.cancel_statement()),
                                session,
                                proposal: None,
                            })));
                        }
                        // The barrier has applied the authoritative prefix. The
                        // request gate stays held through apply of this proposal.
                        // Reclamation is optional. During a rolling upgrade or
                        // election an ordinary append must still make progress.
                        self.node.core.purge_paused = !self.purge_ready(request.term);
                        let mut decision = self.node.decide(&session, sql.clone());
                        decision.session.term = request.term;
                        let Some(redo) = decision.proposal.take() else {
                            self.node.core.publish_local(&mut decision.session);
                            return Ok(Some(Ok(decision)));
                        };
                        request.target = self.node.voter.next_index();
                        if !self.catalog_ready(request.term, &redo) {
                            decision.reply = Err(Diagnostic {
                                code: "0A000",
                                message: "all voters must support the new storage format",
                                position: 1,
                            });
                            decision.session = session;
                            decision.session.fail();
                            return Ok(Some(Ok(decision)));
                        }
                        if !self.node.admit(&redo) {
                            decision.reply = Err(stopped());
                            decision.session = session;
                            decision.session.fail();
                            return Ok(Some(Ok(decision)));
                        }
                        // Retain the same gate and term. Only rebind the original SQL
                        // after the independent range has reached committed apply.
                        let reserved = crate::core::redo::reserved(&redo);
                        let first_len = redo.len();
                        self.node.voter.propose(redo)?;
                        if reserved {
                            request.stage = Stage::Reservation(decision.session, sql);
                        } else {
                            // Charge both unflushed records, preserving the existing
                            // writer's outcome reservation. Fall back to a single
                            // page when the journal cannot admit both.
                            let index = self.node.voter.next_index();
                            if let Some((mut next, bytes)) =
                                self.node
                                    .core
                                    .following_update(&decision, sql, request.target)
                                && self.catalog_ready(request.term, &bytes)
                                && self.node.journal.permits(
                                    (first_len + bytes.len()) as u64 + 2 * OVERHEAD,
                                    self.node.core.open_count(),
                                    index,
                                )
                            {
                                self.node.voter.propose(bytes)?;
                                request.target = index;
                                next.session.term = request.term;
                                decision = next;
                            }
                            request.stage = Stage::Apply(decision);
                        }
                    }
                }
            }
            self.pending = Some(request);
        }
    }
}

// Keep the gate until the driver finishes, even if the caller drops its
// receiver while a barrier or proposal is outstanding.
struct Client {
    cancel: Option<tokio::sync::watch::Receiver<bool>>,
    reply: oneshot::Sender<Reply>,
    _gate: OwnedMutexGuard<()>,
}

struct Admission {
    epoch: (u64, u64),
    database: Option<(crate::DatabaseId, Arc<()>)>,
}

enum Event {
    Admit {
        replica: bool,
        name: String,
        reply: oneshot::Sender<Option<Admission>>,
    },
    Transfer(u64, oneshot::Sender<transfer::ResultCode>),
    Handoff(oneshot::Sender<io::Result<Vec<u8>>>),
    Peer(Packet),
    Query(Session, Query, Client),
}

pub struct Cluster {
    _archive: Option<crate::archive::Uploader>,
    gate: Arc<Mutex<()>>,
    events: Option<Arc<SyncSender<Event>>>,
    address: SocketAddr,
    workers: Vec<thread::JoinHandle<()>>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.events.take();
        // Wake accept so it observes that the last SQL owner has gone.
        let _ = TcpStream::connect_timeout(&self.address, TIMEOUT);
        for worker in self.workers.drain(..) {
            let id = worker.thread().id();
            if worker.join().is_err() {
                eprintln!("Raft worker {id:?} panicked");
            }
        }
    }
}

impl Cluster {
    pub(crate) fn seed(
        path: &Path,
        ports: impl Into<Peers>,
        cluster: u64,
        history: u64,
        image: &[u8],
        index: u64,
    ) -> io::Result<()> {
        use std::fs::{self, File};
        let peers = ports.into();
        peers.validate()?;
        if !path.try_exists()? {
            fs::create_dir(path)?;
        }
        let root = crate::journal::DirectoryLock::acquire(path)?;
        if fs::read_dir(path)?.next().is_some() {
            return Err(io::Error::other("restore directory must be empty"));
        }
        for id in VOTERS {
            let dir = path.join(id.to_string());
            fs::create_dir(&dir)?;
            let (_, identity) = peers.identity(&dir, id, cluster, true)?;
            let member = format!(
                "{identity} seed {history} {} {}",
                index,
                crc32fast::hash(image)
            );
            for (name, data) in [("seed", image), ("member", member.as_bytes())] {
                let mut file = File::create_new(dir.join(name))?;
                file.write_all(data)?;
                file.sync_all()?;
            }
            File::open(dir)?.sync_all()?;
        }
        root.sync_all()?;
        File::open(path.canonicalize()?.parent().unwrap())?.sync_all()
    }

    fn load_seed(
        path: &Path,
        identity: &mut String,
        store: &MemStorage,
    ) -> io::Result<(u64, Option<Vec<u8>>)> {
        let seed = path.join("seed");
        if !seed.try_exists()? {
            return Ok((0, None));
        }
        let file = std::fs::File::open(seed)?;
        let len = file.metadata()?.len();
        if len > crate::config::restore_bytes()? || len > isize::MAX as u64 {
            return Err(io::Error::other("seed exceeds restore staging budget"));
        }
        let mut image = Vec::new();
        file.take(len).read_to_end(&mut image)?;
        let member = std::fs::read_to_string(path.join("member"))?;
        let invalid = || io::Error::other("invalid restore seed");
        let (_, fields) = member.split_once(" seed ").ok_or_else(invalid)?;
        let mut fields = fields.split_whitespace();
        let history: u64 = fields
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(invalid)?;
        let index: u64 = fields
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(invalid)?;
        identity.push_str(&format!(
            " seed {history} {index} {}",
            crc32fast::hash(&image)
        ));
        if *identity != member || index == 0 || history == 0 {
            return Err(invalid());
        }
        if std::env::var_os("VEDB_ARCHIVE_BUCKET").is_some()
            && std::env::var("VEDB_ARCHIVE_HISTORY").ok() != Some(history.to_string())
        {
            return Err(io::Error::other("restored archive history mismatch"));
        }
        // Preserve page LSNs and writer IDs, but discard all source Raft membership.
        let mut snapshot = raft::eraftpb::Snapshot::default();
        let meta = snapshot.mut_metadata();
        meta.index = index;
        meta.term = 1;
        meta.mut_conf_state().voters = VOTERS.to_vec();
        store
            .wl()
            .apply_snapshot(snapshot)
            .map_err(io::Error::other)?;
        Ok((index, Some(image)))
    }

    pub fn open(
        path: &Path,
        id: u64,
        ports: impl Into<Peers>,
        bind: Option<u16>,
        cluster: u64,
        bootstrap: bool,
    ) -> io::Result<Self> {
        if cluster == 0 || !VOTERS.contains(&id) {
            return Err(io::Error::other(
                "expected nonzero cluster ID and node 1..3",
            ));
        }
        let started = Instant::now();
        let peers = ports.into();
        peers.validate()?;
        let index_requested = format::index_requested()?;
        let reader = std::env::var_os("VEDB_ACTIVATE_FORMAT_2_READER");
        if let Some(path) = &reader {
            format::check_reader(path.as_ref())?;
        }
        let tls = peers.tls(id, cluster)?;
        let address = peers.listen_address(id, std::env::var_os("VEDB_RAFT_HOST"), bind)?;
        let listener = TcpListener::bind(address)?;
        let (id, identity) = peers.identity(path, id, cluster, bootstrap)?;
        let snapshot::Volume {
            store,
            mut journal,
            image,
            index,
            installed,
        } = snapshot::Volume::open(path, &identity, cluster)?;
        let (image, installed) = journal.archive_seed(image, installed)?;
        let index = journal.recycle.index.max(index);
        let pages = heap_file::open(journal.path())?;
        let core = journal.restore(pages, image.as_deref().map(|bytes| (index, bytes)))?;
        let archive = crate::archive::start(&store, Some(cluster), image, installed)?;
        journal.recycle.attach(archive.as_ref());
        let mut replica = Replica::recover(id, store, journal)?;
        if let Some(uploader) = &archive {
            replica.node.archive_source = Some(uploader.source);
            replica.fences = Some(FenceSchedule::configured()?);
        }
        replica.rollout.requested = reader.is_some();
        replica.rollout.index_requested = index_requested;
        replica.rollout.logical_requested = format::logical_requested()?;
        replica.origin = index;
        let origin = core.applied;
        replica.node.core = core;
        // Replay committed membership before accepting packets or ticking.
        replica.drive(|_| {})?;
        replica.node.core.sync_heap(SyncPoint::EndOfRecovery)?;
        replica
            .node
            .core
            .load_unlogged(&replica.node.journal, id, &replica.node.temp_pool)?;
        if replica.joining() {
            eprintln!(
                "Member {id} waiting for surviving Raft quorum to authorize replacement and catch-up"
            );
        }
        let applied = replica.node.core.applied;
        replica.node.monitor = Monitor::start(
            Some(cluster),
            id,
            archive.as_ref(),
            Recovery::new(index, origin, applied, started),
            applied,
        );
        replica.pause_file = std::env::var_os("VEDB_TEST_PAUSE_APPLY_FILE").map(Into::into);
        let (tx, rx) = mpsc::sync_channel(256);
        let address = listener.local_addr()?;
        let events = Arc::new(tx);
        let incoming = Arc::downgrade(&events);
        let inbox = Arc::new(tokio::sync::Semaphore::new(1024 * 1024));
        let incoming_tls = tls.clone();
        let reader = thread::spawn(move || {
            for socket in listener.incoming().flatten() {
                let Some(incoming) = incoming.upgrade() else {
                    break;
                };
                if let Ok(msg) = transport::receive(socket, cluster, incoming_tls.as_deref())
                    && let Some(packet) = packet(msg, &inbox)
                    && incoming.send(Event::Peer(packet)).is_err()
                {
                    break;
                }
            }
        });
        let mut workers = vec![reader];
        let peers = peers
            .addresses
            .map(|addr| sender(addr, cluster, tls.clone(), &mut workers));
        let driver = thread::spawn(move || {
            if let Err(error) = replica.run(rx, peers) {
                eprintln!("Raft stopped: {error}");
            }
        });
        workers.insert(1, driver);
        Ok(Self {
            _archive: archive,
            gate: Arc::default(),
            events: Some(events),
            address,
            workers,
        })
    }

    pub fn replica_session(&self) -> Option<Session> {
        self.admit(true)
    }

    pub fn admit(&self, replica: bool) -> Option<Session> {
        self.admit_in(replica, crate::DatabaseId::default())
    }

    pub fn admit_in(&self, replica: bool, database: crate::DatabaseId) -> Option<Session> {
        self.admission(replica, "postgres".into())?
            .blocking_recv()
            .ok()?
            .map(|admitted| Self::session(replica, database, admitted.epoch))
    }

    pub async fn admit_async(&self, replica: bool, database: crate::DatabaseId) -> Option<Session> {
        self.admission(replica, "postgres".into())?
            .await
            .ok()?
            .map(|admitted| Self::session(replica, database, admitted.epoch))
    }

    fn session(replica: bool, database: crate::DatabaseId, epoch: (u64, u64)) -> Session {
        let mut session = Session::new(database);
        session.replica = replica;
        session.admission = (!replica).then_some(epoch);
        session
    }

    pub async fn connect(&self, replica: bool, name: String) -> Option<Option<Session>> {
        // A successful DROP must apply before a new lease can be issued.
        let _gate = if name == "postgres" {
            None
        } else {
            Some(self.gate.lock().await)
        };
        let admitted = self.admission(replica, name)?.await.ok()??;
        Some(admitted.database.map(|(id, lease)| {
            let mut session = Self::session(replica, id, admitted.epoch);
            session.lease = Some(lease);
            session
        }))
    }

    fn admission(
        &self,
        replica: bool,
        name: String,
    ) -> Option<oneshot::Receiver<Option<Admission>>> {
        let (reply, rx) = oneshot::channel();
        self.events
            .as_ref()?
            .try_send(Event::Admit {
                replica,
                name,
                reply,
            })
            .ok()?;
        Some(rx)
    }

    fn submit(
        &self,
        gate: OwnedMutexGuard<()>,
        session: &mut Session,
        sql: impl Into<Query>,
        cancel: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<oneshot::Receiver<Reply>, Diagnostic> {
        let (reply, rx) = oneshot::channel();
        let client = Client {
            reply,
            _gate: gate,
            cancel,
        };
        self.events
            .as_ref()
            .unwrap()
            .try_send(Event::Query(std::mem::take(session), sql.into(), client))
            .map_err(|_| fenced())?;
        Ok(rx)
    }

    pub fn execute_in(
        &mut self,
        session: &mut Session,
        sql: impl Into<Query>,
    ) -> Result<ResultSet, Diagnostic> {
        execute_direct(session, sql.into(), |session, sql| {
            let gate = self.gate.clone().blocking_lock_owned();
            let decision = self
                .submit(gate, session, sql, None)?
                .blocking_recv()
                .map_err(|_| fenced())??;
            *session = decision.session;
            decision.reply
        })
    }

    pub async fn execute_async(
        &self,
        session: &mut Session,
        sql: impl Into<Query>,
    ) -> Result<ResultSet, Diagnostic> {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        self.execute_cancellable(session, sql, rx).await
    }

    pub async fn execute_cancellable(
        &self,
        session: &mut Session,
        sql: impl Into<Query>,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ResultSet, Diagnostic> {
        let mut query = sql.into();
        if !direct_copy(&query) {
            return self.step_query(session, query, cancel).await;
        }
        let idle = session.status() == b'I';
        query.update_count = Some(0);
        let result = loop {
            match self
                .step_query(session, query.clone(), cancel.clone())
                .await
            {
                Ok(rows) if rows.copy_more => query = query.update_batch(rows),
                result => break result,
            }
        };
        if idle && session.status() != b'I' {
            let (_tx, rx) = tokio::sync::watch::channel(false);
            self.step_query(
                session,
                Query::from(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }),
                rx,
            )
            .await?;
        }
        result
    }

    async fn step_query(
        &self,
        session: &mut Session,
        sql: Query,
        mut cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ResultSet, Diagnostic> {
        let gate = tokio::select! {
            biased;
            _ = cancel.wait_for(|v| *v) => return Err(session.cancel_statement()),
            gate = self.gate.clone().lock_owned() => gate,
        };
        let decision = self
            .submit(gate, session, sql, Some(cancel))?
            .await
            .map_err(|_| fenced())??;
        *session = decision.session;
        decision.reply
    }
}

impl Replica<Journal> {
    fn run(&mut self, rx: mpsc::Receiver<Event>, peers: [Peer; 3]) -> io::Result<()> {
        let mut next = Instant::now() + TICK;
        let mut client = None;
        loop {
            let reply = if Instant::now() >= next {
                next = Instant::now() + TICK;
                self.tick(|msg| {
                    peers[slot(msg.to)].send(msg);
                });
                None
            } else {
                match rx.recv_timeout(next.saturating_duration_since(Instant::now())) {
                    Ok(Event::Admit {
                        replica,
                        name,
                        reply,
                    }) => {
                        let voter = &self.node.voter;
                        let available = if replica {
                            voter.is_follower() && voter.has_leader()
                        } else {
                            self.transfer.is_none() && voter.leader_term().is_some()
                        };
                        let epoch = (voter.leader_term().unwrap_or_default(), self.generation);
                        let _ = reply.send(
                            (available && !self.joining() && !voter.retired(voter.id())).then(
                                || Admission {
                                    epoch,
                                    database: self.node.core.connect(&name),
                                },
                            ),
                        );
                        None
                    }
                    Ok(Event::Transfer(target, reply)) => {
                        if !reply.is_closed() {
                            self.begin_transfer(target, reply)?;
                        }
                        None
                    }
                    Ok(Event::Handoff(reply)) => {
                        if !reply.is_closed() {
                            let _ = reply.send(self.handoff());
                        }
                        None
                    }
                    Ok(Event::Peer(packet)) => {
                        self.receive(packet.msg)?;
                        None
                    }
                    Ok(Event::Query(session, sql, tx)) => {
                        client = Some(tx);
                        self.start(session, sql)?
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(_) => {
                        if let Some(term) = self.clean_unlogged_term() {
                            self.node.core.save_unlogged(
                                &self.node.journal,
                                self.node.voter.id(),
                                term,
                            )?;
                        }
                        return Ok(());
                    }
                }
            };
            if client
                .as_ref()
                .and_then(|c| c.cancel.as_ref())
                .is_some_and(|rx| *rx.borrow())
                && let Some(result) = self.cancel_barrier()
            {
                let _ = client.take().unwrap().reply.send(result);
            }
            let progress = self.drive(|msg| {
                // A full queue is packet loss. Raft retries on heartbeats.
                peers[slot(msg.to)].send(msg);
            })?;
            if let Some(result) = reply.or(progress) {
                let _ = client.take().unwrap().reply.send(result);
            }
        }
    }
}

fn read_frame(mut socket: impl Read, cluster: u64) -> io::Result<Message> {
    let mut length = [0; 4];
    socket.read_exact(&mut length)?;
    let magic = length;
    if !matches!(
        &magic,
        b"VED4"
            | b"VED5"
            | b"VED6"
            | b"VED7"
            | b"VED8"
            | b"VEDA"
            | b"VEDB"
            | b"VED9"
            | b"VEDC"
            | b"VEDD"
            | b"VEDF"
            | b"VEDG"
            | b"VEDH"
            | b"VEDI"
            | b"VEDJ"
            | b"VEDK"
            | b"VEDL"
            | b"VEDM"
            | b"VEDN"
            | b"VEDQ"
            | b"VEDO"
            | b"VEDP"
    ) {
        return Err(io::Error::other("incompatible peer format"));
    }
    socket.read_exact(&mut length)?;
    let len = u32::from_be_bytes(length) as usize;
    if len > 2 * 1024 * 1024 {
        return Err(io::Error::other("oversize peer message"));
    }
    let mut bytes = vec![0; len];
    socket.read_exact(&mut bytes)?;
    let mut tag = [0; 8];
    socket.read_exact(&mut tag)?;
    if tag != cluster.to_be_bytes() {
        return Err(io::Error::other("foreign cluster"));
    }
    let msg = Message::parse_from_bytes(&bytes)?;
    if &magic != format::magic(&msg) {
        return Err(io::Error::other("inconsistent peer capability"));
    }
    Ok(msg)
}

// Count decoded entry storage as well as payloads. Control packets have
// their own headroom so bulk transfers cannot exhaust all queue slots.
struct Packet {
    msg: Message,
    _credit: Option<tokio::sync::OwnedSemaphorePermit>,
}

fn packet(msg: Message, pool: &Arc<tokio::sync::Semaphore>) -> Option<Packet> {
    let bytes = msg.compute_size() as usize
        + std::mem::size_of::<Message>()
        + msg.entries.len() * std::mem::size_of::<raft::eraftpb::Entry>();
    // Small control frames are bounded by channel count. Charge data
    // at least 8 KiB, leaving half the slots free for protocol traffic.
    let credit = if msg.entries.is_empty() && bytes <= 1024 {
        None
    } else {
        Some(
            pool.clone()
                .try_acquire_many_owned(bytes.max(8192).try_into().ok()?)
                .ok()?,
        )
    };
    Some(Packet {
        msg,
        _credit: credit,
    })
}

struct Peer {
    tx: SyncSender<Packet>,
    pool: Arc<tokio::sync::Semaphore>,
}

impl Peer {
    fn send(&self, msg: Message) {
        if let Some(packet) = packet(msg, &self.pool) {
            let _ = self.tx.try_send(packet);
        }
    }
}

fn write_frame(mut socket: impl Write, msg: &Message, cluster: u64) -> io::Result<()> {
    let bytes = msg.write_to_bytes()?;
    socket.write_all(format::magic(msg))?;
    socket.write_all(&(bytes.len() as u32).to_be_bytes())?;
    socket.write_all(&bytes)?;
    socket.write_all(&cluster.to_be_bytes())?;
    socket.flush()
}

fn sender(
    addr: SocketAddr,
    cluster: u64,
    tls: Option<Arc<transport::Tls>>,
    workers: &mut Vec<thread::JoinHandle<()>>,
) -> Peer {
    let (tx, rx) = mpsc::sync_channel::<Packet>(32);
    workers.push(thread::spawn(move || {
        for packet in rx {
            if let Ok(socket) = TcpStream::connect_timeout(&addr, TIMEOUT) {
                let _ = transport::send(socket, &packet.msg, cluster, tls.as_deref());
            }
        }
    }));
    Peer {
        tx,
        pool: Arc::new(tokio::sync::Semaphore::new(128 * 1024)),
    }
}

#[cfg(test)]
mod tests;
