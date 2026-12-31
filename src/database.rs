//! SQL and persistence shared by standalone and clustered servers. Only publish a decision after its
//! proposal has been flushed, committed and applied.
use crate::{
    core::{Core, Session, buffer::SyncPoint, outcome},
    journal::{Journal, OVERHEAD, Wal, encode},
    sql::{Diagnostic, Query, ResultSet},
    telemetry::{Monitor, Recovery},
    voter::{Output, Voter},
};
mod cluster;
mod heap_file;
pub use cluster::{Cluster, Peers};
use raft::storage::MemStorage;
use std::{
    io,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

pub struct Database {
    _archive: Option<crate::archive::Uploader>,
    fences: Option<(std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>)>,
    default_session: Session,
    node: Arc<Mutex<Node<Journal>>>,
}

impl Drop for Database {
    fn drop(&mut self) {
        if let Some((stop, worker)) = self.fences.take() {
            drop(stop);
            if worker.join().is_err() {
                eprintln!("time fence worker panicked");
            }
        }
        if !std::thread::panicking()
            && let Ok(node) = self.node.lock()
            && !node.failed
            && let Some(term) = node.voter.leader_term()
            && let Err(error) = node.core.save_unlogged(&node.journal, 0, term)
        {
            eprintln!("discarding unlogged contents: {error}");
        }
    }
}

impl Database {
    pub fn open(path: &Path) -> io::Result<Self> {
        let index_requested = cluster::format::index_requested()?;
        let logical_requested = cluster::format::logical_requested()?;
        let started = std::time::Instant::now();
        let store = MemStorage::new_with_conf_state((vec![1], vec![]));
        let mut journal = Journal::open(path, &store)?;
        let replayed = raft::Storage::last_index(&store).map_err(io::Error::other)?;
        let (seed, base) = journal.archive_seed(None, None)?;
        let archive = crate::archive::start(&store, None, seed, base)?;
        journal.recycle.attach(archive.as_ref());
        let core = journal.restore(heap_file::open(path)?, None)?;
        let origin = core.applied;
        let mut recovered = Node::recover_prefix(store, journal, core)?;
        // Validate the clean position immediately after the campaign barrier.
        // Aborting inherited writers appends new records beyond that position.
        recovered
            .core
            .load_unlogged(&recovered.journal, 0, &recovered.temp_pool)?;
        recovered
            .core
            .resume_unlogged(recovered.voter.leader_term().unwrap_or_default());
        recovered.abort_unfinished()?;
        if index_requested && !recovered.core.index_active {
            let command = crate::core::redo::ACTIVATE_INDEX;
            if !recovered.journal.permits(
                OVERHEAD + command.len() as u64,
                0,
                recovered.voter.next_index(),
            ) {
                return Err(io::Error::other(
                    "insufficient space to activate secondary index",
                ));
            }
            recovered.persist(command.to_vec())?;
        }
        if logical_requested && !recovered.core.logical_active {
            let command = crate::core::redo::ACTIVATE_LOGICAL;
            if !recovered.journal.permits(
                OVERHEAD + command.len() as u64,
                0,
                recovered.voter.next_index(),
            ) {
                return Err(io::Error::other(
                    "insufficient space to activate logical capture",
                ));
            }
            recovered.persist(command.to_vec())?;
        }
        recovered.archive_source = archive.as_ref().map(|a| a.source);
        recovered.monitor = Monitor::start(
            None,
            1,
            archive.as_ref(),
            Recovery::new(0, origin, replayed, started),
            recovered.core.applied,
        );
        let node = Arc::new(Mutex::new(recovered));
        let fences = if archive.is_some() {
            let mut schedule = FenceSchedule::configured()?;
            let db = node.clone();
            let (stop, rx) = std::sync::mpsc::channel();
            let worker = std::thread::Builder::new()
                .name("time-fence".into())
                .spawn(move || {
                    while rx.recv_timeout(schedule.period)
                        == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                    {
                        schedule.elapsed = schedule.period;
                        let mut db = db.lock().unwrap();
                        if let Some(record) = schedule.poll(&db)
                            && let Err(error) = db.persist(record)
                        {
                            eprintln!("time fence failed: {error}");
                            break;
                        }
                    }
                })?;
            Some((stop, worker))
        } else {
            None
        };
        Ok(Self {
            fences,
            _archive: archive,
            default_session: Session::default(),
            node,
        })
    }

    pub fn connect(&self, name: &str) -> Option<Session> {
        self.node
            .lock()
            .unwrap()
            .core
            .connect(name)
            .map(|(id, lease)| {
                let mut session = Session::new(id);
                session.lease = Some(lease);
                session
            })
    }

    pub fn execute(&mut self, query: impl Into<Query>) -> Result<ResultSet, Diagnostic> {
        let mut node = self.node.lock().unwrap();
        execute_direct(&mut self.default_session, query.into(), |session, query| {
            node.execute(session, query)
        })
    }

    pub fn execute_in(
        &mut self,
        session: &mut Session,
        query: impl Into<Query>,
    ) -> Result<ResultSet, Diagnostic> {
        let mut node = self.node.lock().unwrap();
        execute_direct(session, query.into(), |session, query| {
            node.execute(session, query)
        })
    }
}

// Listener copies use the lock manager's batch loop. Embedded callers
// submit the same provisional inserts directly and own the final outcome.
fn direct_copy(query: &Query) -> bool {
    !query.probe
        && query.update_count.is_none()
        && !matches!(query.phase, crate::sql::Phase::Describe)
        && crate::sql::parse(&query.sql)
            .is_ok_and(|s| matches!(s.statement, crate::sql::Statement::CopyFromTemp(..)))
}

fn execute_direct(
    session: &mut Session,
    mut query: Query,
    mut step: impl FnMut(&mut Session, Query) -> Result<ResultSet, Diagnostic>,
) -> Result<ResultSet, Diagnostic> {
    if !direct_copy(&query) {
        return step(session, query);
    }
    let idle = session.status() == b'I';
    query.update_count = Some(0);
    let result = loop {
        match step(session, query.clone()) {
            Ok(rows) if rows.copy_more => query = query.update_batch(rows),
            result => break result,
        }
    };
    if idle && session.status() != b'I' {
        step(
            session,
            Query::from(if result.is_ok() { "COMMIT" } else { "ROLLBACK" }),
        )?;
    }
    result
}

fn stopped() -> Diagnostic {
    Diagnostic {
        code: "53100",
        message: "write stopped: WAL, disk or engine headroom exhausted",
        position: 1,
    }
}

#[cfg(test)]
pub(crate) fn utc_micros() -> u64 {
    1
}

#[cfg(not(test))]
pub(crate) fn utc_micros() -> u64 {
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

// Sample once per third of the budget. A commit during the next
// interval can close the sample for free, leaving one interval for upload.
struct FenceSchedule {
    period: Duration,
    elapsed: Duration,
    sample: Option<u64>,
}

impl FenceSchedule {
    fn configured() -> io::Result<Self> {
        let ms = match std::env::var_os("VEDB_ARCHIVE_FRESHNESS_MS") {
            None => 60_000,
            Some(value) => value
                .to_str()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|&n| n >= 1000)
                .ok_or_else(|| io::Error::other("expected VEDB_ARCHIVE_FRESHNESS_MS >= 1000"))?,
        };
        Ok(Self {
            period: Duration::from_millis(ms / 3),
            elapsed: Duration::ZERO,
            sample: None,
        })
    }

    fn poll<W: Wal>(&mut self, node: &Node<W>) -> Option<Vec<u8>> {
        if self.elapsed < self.period
            || node.failed
            || node.voter.leader_term().is_none()
            || node.core.applied + 1 != node.voter.next_index()
        {
            return None;
        }
        self.elapsed = Duration::ZERO;
        let now = (node.clock)();
        let target = self.sample.replace(now)?;
        if node.core.coverage().is_some_and(|end| end >= target) {
            return None;
        }
        let time = now.max(target).max(node.core.last_time);
        let record = crate::core::redo::fence(time);
        if matches!(time, 0 | u64::MAX)
            || !node.journal.permits(
                OVERHEAD + record.len() as u64,
                node.core.open_count(),
                node.voter.next_index(),
            )
        {
            return None;
        }
        Some(record)
    }
}

enum Charge {
    Outcome,
    Growth(u64),
}

// A split, relocation or overflow replacement is fully represented in the
// forward command. Undo changes visibility through the root outcome, never
// by logging inverse images. Only the first command opens a new obligation.
fn charge(redo: &[u8], index: u64) -> Option<Charge> {
    use crate::core::redo::{Command, decode};
    let writer = match decode(redo).ok()? {
        Command::Image(_, _, _, writer)
        | Command::Catalog(_, writer)
        | Command::Update(_, _, _, writer, _) => writer,
        Command::Mark(writer, _) => Some(writer),
        Command::Database(_) | Command::Reserve(..) | Command::Noop => None,
        Command::Outcome(..) => {
            return (redo.len() <= crate::journal::MAX_OUTCOME).then_some(Charge::Outcome);
        }
    };
    Some(Charge::Growth(u64::from(writer == Some(index))))
}

fn embedded_pool() -> Arc<tokio::sync::Semaphore> {
    crate::config::foreground_pool()
}

struct Node<W> {
    temp_pool: Arc<tokio::sync::Semaphore>,
    monitor: Option<Monitor>,
    archive_source: Option<crate::core::ArchiveSource>,
    clock: fn() -> u64,
    voter: Voter,
    journal: W,
    core: Core,
    failed: bool,
}

impl<W: Wal> Node<W> {
    #[cfg(test)]
    fn recover(store: MemStorage, journal: W, core: Core) -> io::Result<Self> {
        let mut node = Self::recover_prefix(store, journal, core)?;
        node.abort_unfinished()?;
        Ok(node)
    }

    fn recover_prefix(store: MemStorage, journal: W, core: Core) -> io::Result<Self> {
        let node = Self::campaign(store, journal, core)?;
        node.core.sync_heap(SyncPoint::EndOfRecovery)?;
        Ok(node)
    }

    fn campaign(store: MemStorage, mut journal: W, core: Core) -> io::Result<Self> {
        let mut voter = Voter::recover(1, store, journal.resume())?;
        voter.campaign()?;
        let barrier = voter.next_index() - 1;
        let mut db = Self {
            temp_pool: embedded_pool(),
            monitor: None,
            clock: utc_micros,
            voter,
            journal,
            core,
            failed: false,
            archive_source: None,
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
        let output = self.voter.flushed(ticket)?;
        if let (Some(monitor), Some(ready)) = (&self.monitor, &output) {
            monitor.committed(
                self.voter.committed(),
                self.voter.leader_term().is_some(),
                &ready.committed,
            );
        }
        Ok(output)
    }

    fn apply(&mut self, output: Output) -> io::Result<()> {
        for mut entry in output.committed {
            self.voter.apply_entry(&mut entry)?;
            self.core
                .apply_committed(entry.index, &entry.data)
                .map_err(io::Error::other)?;
            if entry.data.as_ref() == crate::core::redo::ACTIVATE {
                eprintln!(
                    "Member {} applied format epoch 2 at index {}",
                    self.voter.id(),
                    entry.index
                );
            }
            if entry.data.as_ref() == crate::core::redo::ACTIVATE_INDEX {
                eprintln!(
                    "Member {} applied secondary index format at index {}",
                    self.voter.id(),
                    entry.index
                );
            }
            if entry.data.as_ref() == crate::core::redo::ACTIVATE_LOGICAL {
                eprintln!(
                    "Member {} applied logical capture at index {}",
                    self.voter.id(),
                    entry.index
                );
            }
            if let Some(monitor) = &self.monitor {
                monitor.applied(entry.index);
            }
        }
        self.core.sync_heap(SyncPoint::AppliedBatch)?;
        self.voter.applied();
        self.journal.checkpoint(&self.core, &self.voter)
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

    fn admit(&self, redo: &[u8]) -> bool {
        let index = self.voter.next_index();
        match charge(redo, index) {
            Some(Charge::Outcome) => true,
            Some(Charge::Growth(new)) => self.journal.permits(
                redo.len() as u64 + OVERHEAD,
                self.core.open_count() + new,
                index,
            ),
            None => false,
        }
    }

    fn decide(&self, session: &Session, query: impl Into<Query>) -> crate::core::Decision {
        let index = self.voter.next_index();
        let mut decision = self.core.decide(session, query, index);
        // A proposal's session only reaches the client after application.
        if let Some(data) = &decision.proposal {
            decision.session.last_commit = self
                .archive_source
                .filter(|_| crate::core::redo::decode(data).is_ok_and(|cmd| cmd.is_commit()))
                .map(|source| (source, index));
        }
        decision.proposal = decision.proposal.map(|redo| {
            crate::core::redo::stamp(
                redo,
                self.core.commit_floor(),
                (self.clock)(),
                self.core.activated,
            )
        });
        decision
    }

    fn execute(
        &mut self,
        session: &mut Session,
        query: impl Into<Query>,
    ) -> Result<ResultSet, Diagnostic> {
        session.attach_embedded_pool(&self.temp_pool);
        let unavailable = |message| Diagnostic {
            code: "58030",
            message,
            position: 1,
        };
        if self.failed {
            return Err(unavailable("storage unavailable"));
        }
        if let Err(error) = self.journal.checkpoint(&self.core, &self.voter) {
            self.failed = true;
            eprintln!("Storage failure {error}");
            return Err(unavailable("storage unavailable"));
        }
        let query = query.into();
        loop {
            let decision = self.decide(session, query.clone());
            if let Some(redo) = decision.proposal {
                if !self.admit(&redo) {
                    session.fail();
                    return Err(stopped());
                }
                let reserved = crate::core::redo::reserved(&redo);
                self.persist(redo).map_err(|e| {
                    eprintln!("Storage failure {e}");
                    unavailable("commit outcome unknown")
                })?;
                if reserved {
                    *session = decision.session;
                    continue;
                }
            }
            *session = decision.session;
            self.core.publish_local(session);
            return decision.reply;
        }
    }
}

#[cfg(test)]
mod checkpoint_tests;
#[cfg(test)]
mod simulation;

#[test]
#[ignore = "requires tests/archive.sh"]
fn standalone_archive_fence_survives_close_and_reopen() {
    // Isolate archive configuration from other tests in this process.
    if std::env::var_os("VEDB_TEST_FENCE_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "database::standalone_archive_fence_survives_close_and_reopen",
            ])
            .env("VEDB_TEST_FENCE_CHILD", "1")
            .env(
                "VEDB_ARCHIVE_BUCKET",
                std::env::var_os("VEDB_TEST_ARCHIVE_BUCKET").unwrap(),
            )
            .env("VEDB_ARCHIVE_CLUSTER", "40")
            .env("VEDB_ARCHIVE_HISTORY", "1")
            .env("VEDB_ARCHIVE_FRESHNESS_MS", "1000")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table t(v int)").unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while db.node.lock().unwrap().core.coverage() != Some(1) {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(db);
    let mut reopened = Database::open(dir.path()).unwrap();
    assert_eq!(reopened.node.lock().unwrap().core.commit_floor(), 2);
    reopened.execute("insert into t values(1)").unwrap();
    assert_eq!(reopened.node.lock().unwrap().core.last_time, 2);
}

#[test]
fn sequence_ddl_cache_recovery_and_identity_defaults() {
    let tmp = tempfile::tempdir().unwrap();
    let mut db = Database::open(tmp.path()).unwrap();
    let mut session = Session::default();
    let sql = "select nextval('s')";
    for q in ["begin", "create sequence s cache 4", sql, "rollback"] {
        db.execute_in(&mut session, q).unwrap();
    }
    assert_eq!(
        db.execute_in(&mut session, sql).err().unwrap().code,
        "42P01"
    );
    db.execute("create sequence s increment by -2 cache 4")
        .unwrap();
    assert_eq!(
        db.execute_in(&mut session, sql).unwrap().collect_rows(),
        [-1]
    );
    db.execute("create table t(v int,id smallint generated by default as identity)")
        .unwrap();
    for q in [
        "insert into t values(0,40)",
        "begin",
        "insert into t(v) values(1)",
        "rollback",
        "insert into t values(2,default)",
    ] {
        db.execute(q).unwrap();
    }
    assert_eq!(
        db.execute("select id from t").unwrap().collect_rows(),
        [40, 2]
    );
    assert_eq!(
        db.execute("select currval('t_id_seq')")
            .unwrap()
            .collect_rows(),
        [2]
    );
    db.execute("create table u(id int generated always as identity)")
        .unwrap();
    for (q, state) in [
        ("insert into u values(3)", "428C9"),
        ("insert into t values(1,NULL)", "23502"),
        ("create sequence x increment 0", "22023"),
        ("create sequence x cache 0", "22023"),
        ("create sequence x cycle", "0A000"),
        ("create sequence x start 9223372036854775808", "22003"),
        (
            "create table x(id text generated always as identity)",
            "22023",
        ),
        (
            "create table x(a int generated always as identity,b int generated always as identity)",
            "0A000",
        ),
        ("select * from s", "42809"),
        ("insert into s values(1)", "42809"),
        ("drop table s", "42809"),
        ("grant select on s to public", "42809"),
        ("select nextval('t')", "42809"),
        ("select nextval('t_v_seq')", "42P01"),
        ("select currval('u_id_seq')", "55000"),
    ] {
        assert_eq!(db.execute(q).err().unwrap().code, state, "{q}");
    }
    drop(db);
    let mut db = Database::open(tmp.path()).unwrap();
    assert_eq!(
        db.execute_in(&mut session, sql).unwrap().collect_rows(),
        [-9]
    );
    db.execute("insert into t default values").unwrap();
    assert_eq!(
        db.execute("select id from t").unwrap().collect_rows(),
        [40, 2, 3]
    );
}

#[test]
fn temporary_embedded_copy_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    for sql in [
        "create table published(k int primary key)",
        "create temp table staging(k int)",
        "insert into staging values(1)",
        "insert into staging values(3)",
    ] {
        db.execute_in(&mut session, sql).unwrap();
    }
    let copy = "insert into published select * from staging";
    assert_eq!(db.execute_in(&mut session, copy).unwrap().tag, "INSERT 0 2");
    assert_eq!(session.status(), b'I');
    assert_eq!(
        db.execute_in(&mut session, copy).err().unwrap().code,
        "23505"
    );
    assert_eq!(session.status(), b'I');
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    let scan = "select k from staging";
    assert_eq!(
        db.execute_in(&mut session, scan).err().unwrap().code,
        "08003"
    );
    assert_eq!(
        db.execute_in(&mut session, scan).err().unwrap().code,
        "42P01"
    );
    assert_eq!(
        db.execute("select k from published order by k")
            .unwrap()
            .collect_rows(),
        [1, 3]
    );
}

#[test]
fn temporary_memory_tracks_savepoint_images_and_releases_after_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    let pool = Arc::new(tokio::sync::Semaphore::new(3 << 20));
    session.set_temp_pool(pool.clone());
    for sql in [
        "create temp table t(k int)",
        "create temp table u(k int)",
        "begin",
        "savepoint a",
        "insert into t values(3)",
        "savepoint b",
    ] {
        db.execute_in(&mut session, sql).unwrap();
    }
    assert_eq!(pool.available_permits(), 0);
    assert_eq!(
        db.execute_in(&mut session, "insert into u values(4)")
            .err()
            .unwrap()
            .code,
        "53300"
    );
    db.execute_in(&mut session, "rollback to a").unwrap();
    assert_eq!(pool.available_permits(), 1 << 20);
    db.execute_in(&mut session, "insert into u values(4)")
        .unwrap();
    db.execute_in(&mut session, "commit").unwrap();
    assert_eq!(
        db.execute_in(&mut session, "select k from u")
            .unwrap()
            .collect_rows(),
        [4]
    );
    drop(session);
    assert_eq!(pool.available_permits(), 3 << 20);
}

#[test]
fn temporary_expiry_keeps_configured_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let pool = Arc::new(tokio::sync::Semaphore::new(1 << 20));
    let mut session = Session::default();
    session.set_temp_pool(pool.clone());
    let create = "create temp table t(k int)";
    db.execute_in(&mut session, create).unwrap();
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    assert_eq!(
        db.execute_in(&mut session, create).err().unwrap().code,
        "08003"
    );
    let held = pool.try_acquire_many(1 << 20).unwrap();
    assert_eq!(
        db.execute_in(&mut session, create).err().unwrap().code,
        "53300"
    );
    drop(held);
    db.execute_in(&mut session, create).unwrap();
    assert_eq!(pool.available_permits(), 0);
}

#[test]
fn temporary_embedded_budgets_are_independent() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut first = Database::open(a.path()).unwrap();
    let mut second = Database::open(b.path()).unwrap();
    let pool = first.node.lock().unwrap().temp_pool.clone();
    let held = pool
        .try_acquire_many(pool.available_permits() as u32)
        .unwrap();
    let create = "create temp table t(k int)";
    assert_eq!(first.execute(create).err().unwrap().code, "53300");
    second.execute(create).unwrap();
    drop(held);
    first.execute(create).unwrap();
}

#[test]
fn temporary_constraints_paths_and_end_actions() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for sql in [
        "create table t(v int)",
        "insert into t values(99)",
        "begin",
        "create temporary table t(v int primary key) on commit preserve rows",
        "create temp table u(v int unique) on commit delete rows",
        "create temp table gone(v int) on commit drop",
        "insert into t values(1)",
        "insert into t values(2)",
        "insert into u values(null)",
        "insert into u values(null)",
        "insert into u values(8)",
        "update u set v=null where v=8",
        "set search_path=public,pg_temp",
    ] {
        db.execute(sql).unwrap();
    }
    assert_eq!(db.execute("select v from t").unwrap().collect_rows(), [99]);
    assert_eq!(
        db.execute("select v from pg_temp.t order by v")
            .unwrap()
            .collect_rows(),
        [1, 2]
    );
    assert_eq!(
        db.execute("select v from u where v=8")
            .unwrap()
            .collect_rows(),
        Vec::<i32>::new()
    );
    db.execute("set search_path=pg_temp,public").unwrap();
    assert_eq!(
        db.execute("select v from t order by v")
            .unwrap()
            .collect_rows(),
        [1, 2]
    );
    db.execute("commit").unwrap();
    assert!(
        db.execute("select v from u")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    assert_eq!(
        db.execute("select v from gone").err().unwrap().code,
        "42P01"
    );
    for (sql, code) in [
        ("insert into t values(null)", "23502"),
        ("update t set v=v+1", "23505"),
        ("insert into t select * from t", "0A000"),
        ("insert into public.t select * from public.t", "0A000"),
        (
            "create temp table seq(v int generated always as identity)",
            "0A000",
        ),
        (
            "create temp table c(v text collate vedb_ascii unique)",
            "0A000",
        ),
    ] {
        assert_eq!(db.execute(sql).err().unwrap().code, code, "{sql}");
    }
    assert_eq!(
        db.execute("update t set v=4 where v=2").unwrap().tag,
        "UPDATE 1"
    );
    assert_eq!(
        db.execute("select v from t order by v")
            .unwrap()
            .collect_rows(),
        [1, 4]
    );
    assert_eq!(
        db.execute("delete from t where v=1").unwrap().tag,
        "DELETE 1"
    );
    assert_eq!(db.execute("select v from t").unwrap().collect_rows(), [4]);
    db.execute("begin").unwrap();
    db.execute("savepoint s").unwrap();
    let scan = db.execute("select v from t").unwrap();
    db.execute("drop table t").unwrap();
    db.execute("create temp table t(v int)").unwrap();
    let replaced = db.execute("select v from t").unwrap();
    assert!(!scan.same_relation(&replaced));
    db.execute("rollback to s").unwrap();
    assert!(scan.same_relation(&db.execute("select v from t").unwrap()));
    db.execute("commit").unwrap();
}

#[test]
fn temporary_table_count_and_epoch_fence() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut session = Session::default();
    session.admission = Some((1, 1));
    for i in 0..16 {
        db.execute_in(&mut session, &format!("create temp table t{i}(v int)"))
            .unwrap();
    }
    assert_eq!(
        db.execute_in(&mut session, "create temp table extra(v int)")
            .err()
            .unwrap()
            .code,
        "54000"
    );
    db.execute_in(&mut session, "drop table t0").unwrap();
    db.execute_in(&mut session, "create temp table extra(v int)")
        .unwrap();
    session.admission = Some((1, 2));
    let sql = "select v from extra";
    assert_eq!(
        db.execute_in(&mut session, sql).err().unwrap().code,
        "08003"
    );
    assert_eq!(
        db.execute_in(&mut session, sql).err().unwrap().code,
        "42P01"
    );
}

#[test]
fn temporary_copy_probe_empty_source_and_explicit_abort() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table dest(v int primary key)").unwrap();
    db.execute("create temp table src(v int)").unwrap();
    let copy = "insert into dest select * from src";
    assert_eq!(db.execute(copy).unwrap().tag, "INSERT 0 0");
    db.execute("insert into src values(5)").unwrap();
    let (describe, _, _) = Query::prepare(copy, None).unwrap();
    assert!(db.execute(describe).unwrap().tag.is_empty());
    let Some(crate::sql::Action::Copy {
        target,
        source,
        probe,
    }) = Query::from(copy).lock_action(false)
    else {
        panic!("missing copy probe")
    };
    assert_eq!(target, "dest");
    assert_eq!(source, "src");
    assert!(db.default_session.private_relation(&source));
    assert!(!db.default_session.private_relation("public.src"));
    assert_eq!(
        db.execute(probe).unwrap().row_mode(),
        crate::sql::Mode::RowExclusive
    );
    assert!(
        db.execute("select v from dest")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    db.execute("begin").unwrap();
    assert_eq!(db.execute(copy).unwrap().tag, "INSERT 0 1");
    db.execute("rollback").unwrap();
    assert!(
        db.execute("select v from dest")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
}

#[test]
fn temporary_shadow_prevents_accidental_permanent_grants_and_joins() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for sql in [
        "create table t(v int)",
        "create table peer(v int)",
        "create temp table t(v int) on commit delete rows",
        "begin",
        "set search_path=missing,pg_temp,public",
        "insert into t values(3)",
    ] {
        db.execute(sql).unwrap();
    }
    assert_eq!(db.execute("select v from t").unwrap().collect_rows(), [3]);
    db.execute("commit").unwrap();
    assert!(
        db.execute("select v from t")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    assert!(
        db.execute("select v from public.t")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    for sql in [
        "grant select on t to public",
        "select t.v from peer join t on t.v=peer.v",
    ] {
        assert_eq!(db.execute(sql).err().unwrap().code, "0A000", "{sql}");
    }
}

#[test]
fn temporary_creation_follows_first_existing_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    let mut peer = Session::default();
    db.execute("create table dest(v int)").unwrap();
    db.execute("set search_path=pg_temp").unwrap();
    assert!(
        db.default_session
            .private_statement(&Query::from("create table t(v int)"))
    );
    assert!(
        !db.default_session
            .private_statement(&Query::from("create table public.t(v int)"))
    );
    db.execute("set search_path=missing,pg_temp,public")
        .unwrap();
    assert!(
        matches!(Query::from("create table public.t(v int)").lock_action(false),Some(crate::sql::Action::Reserve(None, name)) if name=="t")
    );
    assert!(
        db.default_session
            .private_statement(&Query::from("create table t(v int)"))
    );
    assert!(
        Query::from("create table pg_temp.u(v int)")
            .lock_action(false)
            .is_none()
    );
    for sql in [
        "create table seq(v int generated always as identity)",
        "create table collated(v text collate vedb_ascii unique)",
    ] {
        assert_eq!(db.execute(sql).err().unwrap().code, "0A000");
    }
    db.execute("create table t(v int)").unwrap();
    db.execute("insert into t values(7)").unwrap();
    assert_eq!(
        db.execute("select v from pg_temp.t")
            .unwrap()
            .collect_rows(),
        [7]
    );
    let copy = "insert into dest select * from t";
    assert_eq!(db.execute_in(&mut peer, copy).err().unwrap().code, "42P01");
    assert_eq!(
        db.execute_in(&mut peer, "select v from public.t")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    db.execute("create temp table gone(v int) on commit drop")
        .unwrap();
    assert_eq!(
        db.execute("insert into dest select * from gone")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    db.execute("create table public.t(v int)").unwrap();
    db.execute("set search_path=public,pg_temp").unwrap();
    assert_eq!(db.execute(copy).err().unwrap().code, "0A000");
    db.execute("create table pg_temp.u(v int)").unwrap();
    assert_eq!(
        db.execute_in(&mut peer, "select v from public.u")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    db.execute("create schema app").unwrap();
    db.execute("set search_path=app,pg_temp,public").unwrap();
    db.execute("create table visible(v int)").unwrap();
    assert!(
        db.execute_in(&mut peer, "select v from app.visible")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
}

mod unlogged;
