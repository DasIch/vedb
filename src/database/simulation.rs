//! Single-voter simulation. Only the disk and client delivery are simulated.
//! A step is one synchronous operation, with no background tasks or timers.
use super::*;
use crate::journal::replay_segment;
use hegel::{TestCase, generators as gs};

#[derive(Clone, Copy, Debug, Default)]
pub(super) enum Fault {
    #[default]
    None,
    TornAppend(usize),
    SyncFailed,
    LostSyncCompletion,
}

#[derive(Default)]
pub(super) struct Disk {
    pub(super) durable: Vec<u8>,
    pub(super) remaining: Option<u64>,
    pub(super) limit: Option<u64>,
    buffered: Vec<u8>,
    syncs: usize,
    pub(super) fault: Fault,
}

impl Wal for Disk {
    fn permits(&self, forward: u64, writers: u64, _: u64) -> bool {
        let needed = forward.saturating_add(crate::journal::cleanup_wal(writers));
        self.remaining.is_none_or(|n| needed <= n)
            && self
                .limit
                .is_none_or(|n| needed <= n.saturating_sub(self.durable.len() as u64))
    }
    fn append(&mut self, frame: &[u8]) -> io::Result<()> {
        assert!(self.buffered.is_empty());
        if let Fault::TornAppend(offset) = self.fault {
            self.durable.extend(&frame[..offset % frame.len()]);
            return Err(io::Error::other("short write"));
        }
        self.buffered.extend(frame);
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        assert!(!self.buffered.is_empty());
        if matches!(self.fault, Fault::SyncFailed) {
            return Err(io::Error::other("flush failed"));
        }
        self.durable.append(&mut self.buffered);
        self.syncs += 1;
        if matches!(self.fault, Fault::LostSyncCompletion) {
            return Err(io::Error::other("lost flush completion"));
        }
        Ok(())
    }
}

fn boot(mut durable: Vec<u8>) -> Node<Disk> {
    let store = MemStorage::new_with_conf_state((vec![1], vec![]));
    let valid = replay_segment(&durable, true, &store).unwrap();
    durable.truncate(valid);
    Node::recover(
        store,
        Disk {
            durable,
            ..Disk::default()
        },
        Core::default(),
    )
    .unwrap()
}

fn run(node: &mut Node<Disk>, session: &mut Session, sql: &str) -> Vec<i32> {
    node.execute(session, sql).unwrap().collect_rows()
}

#[derive(Debug, Clone, Copy)]
enum Cut {
    Storage(Fault),
    BeforeApply,
    LostReply,
    Acknowledged,
}

fn simulate(cut: Cut, fail_at: usize, values: &[i32]) {
    let mut node = boot(vec![]);
    let mut a = Session::default();
    let mut b = Session::default();
    run(&mut node, &mut a, "create table t (v int)");
    run(&mut node, &mut a, "begin");
    run(&mut node, &mut a, "insert into t values (0)");
    // An acknowledged transaction shares a page with the unfinished one.
    run(&mut node, &mut b, "begin");
    run(&mut node, &mut b, "insert into t values (42)");
    run(&mut node, &mut b, "commit");
    let mut commands: Vec<_> = values
        .iter()
        .map(|v| format!("insert into t values ({v})"))
        .collect();
    commands.push("commit".into());
    for sql in &commands[..fail_at] {
        run(&mut node, &mut a, sql);
    }
    let sql = &commands[fail_at];
    let frontier = node.core.applied;
    match cut {
        Cut::Storage(fault) => {
            node.journal.fault = fault;
            assert_eq!(node.execute(&mut a, sql).err().unwrap().code, "58030");
            assert_eq!(node.core.applied, frontier);
            assert_eq!(a.status(), b'T');
            // No reads or further proposals on a fenced voter.
            for query in ["select * from t", "insert into t values (777)"] {
                assert_eq!(node.execute(&mut b, query).err().unwrap().code, "58030");
            }
        }
        Cut::BeforeApply => {
            let plan = node.decide(&a, sql);
            node.voter.propose(plan.proposal.unwrap()).unwrap();
            let ready = node.flush_ready().unwrap().unwrap();
            assert_eq!(ready.committed.last().unwrap().index, frontier + 1);
            assert_eq!(node.core.applied, frontier);
        }
        Cut::LostReply => {
            let plan = node.decide(&a, sql);
            node.persist(plan.proposal.unwrap()).unwrap();
            assert_eq!(node.core.applied, frontier + 1);
        }
        Cut::Acknowledged => {
            run(&mut node, &mut a, sql);
            assert_eq!(node.core.applied, frontier + 1);
        }
    }

    // Only a complete, surviving COMMIT can make any of a's writes visible.
    let mut expected = vec![42];
    if sql == "commit" && !matches!(cut, Cut::Storage(Fault::TornAppend(_) | Fault::SyncFailed)) {
        expected.push(0);
        expected.extend(values);
    }
    for _ in 0..2 {
        node = boot(node.journal.durable);
        assert!(node.core.unfinished().is_empty());
        let mut reader = Session::default();
        let mut observed = run(&mut node, &mut reader, "select * from t");
        observed.sort_unstable();
        expected.sort_unstable();
        assert_eq!(observed, expected, "{cut:?} at {fail_at} for {values:?}");
        run(&mut node, &mut reader, "insert into t values (99)");
        expected.push(99);
    }
}

const CUTS: [Cut; 6] = [
    Cut::Storage(Fault::TornAppend(17)),
    Cut::Storage(Fault::SyncFailed),
    Cut::Storage(Fault::LostSyncCompletion),
    Cut::BeforeApply,
    Cut::LostReply,
    Cut::Acknowledged,
];

#[test]
fn crash_matrix() {
    for cut in CUTS {
        for step in 0..=2 {
            simulate(cut, step, &[1, 2]);
        }
    }
}

#[hegel::test]
fn generated_crashes(tc: TestCase) {
    let values = tc.draw(gs::vecs(gs::integers::<i32>()).max_size(8));
    let step = tc.draw(gs::integers::<usize>().max_value(values.len()));
    let mut cut = CUTS[tc.draw(gs::integers::<usize>().max_value(CUTS.len() - 1))];
    if let Cut::Storage(Fault::TornAppend(_)) = cut {
        cut = Cut::Storage(Fault::TornAppend(tc.draw(gs::integers::<usize>())));
    }
    simulate(cut, step, &values);
}

#[test]
fn crash_during_recovery_abort() {
    let mut node = boot(vec![]);
    let mut session = Session::default();
    run(&mut node, &mut session, "create table t (v int)");
    run(&mut node, &mut session, "begin");
    run(&mut node, &mut session, "insert into t values (1)");
    let mut durable = node.journal.durable;

    // First recovery fails while writing the abort. On the second attempt
    // the abort reaches disk, but the process never sees its completion.
    for fault in [Fault::TornAppend(9), Fault::LostSyncCompletion] {
        let store = MemStorage::new_with_conf_state((vec![1], vec![]));
        let valid = replay_segment(&durable, true, &store).unwrap();
        durable.truncate(valid);
        let disk = Disk {
            durable,
            ..Disk::default()
        };
        let mut recovering = Node::campaign(store, disk, Core::default()).unwrap();
        assert_eq!(recovering.core.unfinished().len(), 1);
        recovering.journal.fault = fault;
        assert!(recovering.abort_unfinished().is_err());
        durable = recovering.journal.durable;
    }
    let mut node = boot(durable);
    assert!(node.core.unfinished().is_empty());
    assert_eq!(
        node.execute(&mut session, "commit").err().unwrap().code,
        "08003"
    );
    assert!(run(&mut node, &mut Session::default(), "select * from t").is_empty());
}

mod commit;

#[test]
fn reserve_one_outcome_per_writer_before_proposing() {
    let mut node = boot(vec![]);
    let mut a = Session::default();
    let mut b = Session::default();
    run(&mut node, &mut a, "create table t(v int)");
    let insert = "insert into t values(7)";
    run(&mut node, &mut a, "begin");
    run(&mut node, &mut b, "begin");
    let bytes = node.decide(&a, insert).proposal.unwrap().len() as u64;
    node.journal.remaining = Some(bytes + OVERHEAD + crate::journal::cleanup_wal(1));
    run(&mut node, &mut a, insert);
    run(&mut node, &mut a, insert);
    let before = (node.voter.next_index(), node.journal.durable.len());
    assert_eq!(node.execute(&mut b, insert).err().unwrap().code, "53100");
    assert_eq!(
        before,
        (node.voter.next_index(), node.journal.durable.len())
    );
    assert_eq!(b.status(), b'E');
    assert_eq!(node.core.open_count(), 1);
    node.journal.remaining = Some(0);
    run(&mut node, &mut a, "rollback");
    assert_eq!(node.core.open_count(), 0);
    assert!(run(&mut node, &mut Session::default(), "select * from t").is_empty());
}

#[test]
fn short_wal_writes_never_release_heap_writeback() {
    use crate::core::{
        Page,
        buffer::{Backing, Pages},
    };
    struct UnexpectedWrite;
    impl Backing for UnexpectedWrite {
        fn sync(&self, _: &[u8]) -> Result<(), &'static str> {
            Ok(())
        }
        fn read(&self, _: usize, _: &mut Page) -> Result<(), &'static str> {
            panic!("only the committed table should be resident");
        }
        fn write(&self, _: usize, _: &Page) -> Result<(), &'static str> {
            panic!("an uncommitted proposal triggered eviction");
        }
    }

    for fault in [
        Fault::TornAppend(1),
        Fault::TornAppend(2048),
        Fault::SyncFailed,
    ] {
        let pages = Pages::buffered(1, 1, Box::new(UnexpectedWrite));
        let store = MemStorage::new_with_conf_state((vec![1], vec![]));
        let mut node = Node::recover(store, Disk::default(), Core::with_pages(pages)).unwrap();
        let mut session = Session::default();
        run(&mut node, &mut session, "create table t(v int)");
        run(&mut node, &mut session, "insert into t values(7)");
        let applied = node.core.applied;
        node.journal.fault = fault;
        assert!(node.execute(&mut session, "create table u(v int)").is_err());
        assert_eq!(node.core.applied, applied);
        let mut recovered = boot(node.journal.durable);
        assert_eq!(run(&mut recovered, &mut session, "select * from t"), [7]);
        assert_eq!(
            recovered
                .execute(&mut session, "select * from u")
                .err()
                .unwrap()
                .code,
            "42P01"
        );
    }
}

#[test]
fn commit_position_survives_fences_but_never_crosses_sessions() {
    let mut node = boot(vec![]);
    let mut writer = Session::default();
    let show = |node: &mut Node<Disk>, session: &mut Session| {
        node.execute(session, "show vedb_last_commit")
            .unwrap()
            .result
            .text
            .unwrap()
    };
    run(&mut node, &mut writer, "create table t(v int)");
    assert_eq!(show(&mut node, &mut writer), "none");
    node.archive_source = Some(crate::core::ArchiveSource {
        cluster: 7,
        history: 9,
    });
    let mut other = Session::default();
    run(&mut node, &mut writer, "insert into t values(1)");
    let position = format!("cluster=7 history=9 position={}", node.core.applied);
    run(&mut node, &mut other, "begin");
    run(&mut node, &mut other, "insert into t values(2)");
    assert_eq!(show(&mut node, &mut other), "none");
    run(&mut node, &mut other, "commit");
    let explicit = format!("cluster=7 history=9 position={}", node.core.applied);
    node.persist(crate::core::redo::fence(node.core.commit_floor() + 1))
        .unwrap();
    run(&mut node, &mut writer, "select * from t");
    assert_eq!(show(&mut node, &mut writer), position);
    assert_eq!(show(&mut node, &mut other), explicit);
    run(&mut node, &mut writer, "begin");
    run(&mut node, &mut writer, "insert into t values(3)");
    run(&mut node, &mut writer, "rollback");
    assert_eq!(show(&mut node, &mut writer), "none");
    // Apply the commit but lose the reply and its connection.
    run(&mut node, &mut other, "begin");
    run(&mut node, &mut other, "insert into t values(4)");
    let decision = node.decide(&other, "commit");
    node.persist(decision.proposal.unwrap()).unwrap();
    assert_eq!(show(&mut node, &mut Session::default()), "none");
    assert_eq!(show(&mut node, &mut writer), "none");
}

#[test]
fn one_sync_covers_all_images_in_a_ready() {
    // Construct a sequence of eight physical images without driving the
    // voter between proposals. Normal SQL admission still serializes writes.
    let mut node = boot(vec![]);
    let mut source = boot(vec![]);
    let mut session = Session::default();
    let before = node.journal.syncs;
    for i in 0..8 {
        let sql = format!("create table t{i}(v int)");
        let redo = source.decide(&session, sql.as_str()).proposal.unwrap();
        run(&mut source, &mut session, &sql);
        node.voter.propose(redo).unwrap();
    }
    let output = node.flush_ready().unwrap().unwrap();
    assert_eq!(output.committed.len(), 8);
    assert_eq!(node.journal.syncs - before, 1);
    node.apply(output).unwrap();
    let expected = source.core.checkpoint(65536).unwrap();
    assert_eq!(node.core.checkpoint(65536).unwrap(), expected);
    let repaired = boot(node.journal.durable);
    assert_eq!(repaired.core.applied, node.core.applied + 1);
}

#[test]
fn savepoint_cleanup_keeps_one_final_outcome_reserved() {
    // One marker (version, opcode and two u64s) plus protected cleanup.
    let exact = OVERHEAD + 18 + crate::journal::cleanup_wal(1);
    for remaining in [0, exact - 1, exact] {
        let mut node = boot(vec![]);
        let mut tx = Session::default();
        for sql in [
            "create table t(v int primary key)",
            "begin",
            "insert into t values(1)",
            "savepoint s",
            "insert into t values(2)",
        ] {
            run(&mut node, &mut tx, sql);
        }
        assert_eq!(
            node.execute(&mut tx, "insert into t values(2)")
                .err()
                .unwrap()
                .code,
            "23505"
        );
        node.journal.remaining = Some(remaining);
        let cleanup = tx.failed_rollback().unwrap();
        let result = node.execute(&mut tx, cleanup);
        if remaining == exact {
            result.unwrap();
            run(&mut node, &mut tx, "rollback to s");
        } else {
            let error = result.err().unwrap();
            assert_eq!(error.code, "53100");
            assert!(Session::default().cleanup_fallback(stopped()).is_err());
            let storage_error = Diagnostic {
                code: "58030",
                message: "storage failure",
                position: 0,
            };
            assert_eq!(
                tx.cleanup_fallback(storage_error).err().unwrap().code,
                "58030"
            );
            let abort = tx.cleanup_fallback(error).unwrap();
            node.execute(&mut tx, abort).unwrap();
            assert_eq!(tx.status(), b'E');
            assert_eq!(tx.savepoint_depth(), 0);
            assert_eq!(node.core.open_count(), 0);
        }
        node.journal.remaining = Some(0);
        run(&mut node, &mut tx, "commit");
        assert_eq!(
            run(&mut node, &mut tx, "select * from t"),
            if remaining == exact { vec![1] } else { vec![] }
        );
    }
}

#[test]
fn savepoint_failed_cleanup_can_still_target_an_older_boundary() {
    let mut node = boot(vec![]);
    let mut tx = Session::default();
    for sql in [
        "create table t(v int primary key)",
        "begin",
        "insert into t values(1)",
        "savepoint outer_s",
        "insert into t values(2)",
        "savepoint inner_s",
        "insert into t values(3)",
    ] {
        run(&mut node, &mut tx, sql);
    }
    assert!(tx.failed_rollback().is_none());
    assert_eq!(
        node.execute(&mut tx, "insert into t values(3)")
            .err()
            .unwrap()
            .code,
        "23505"
    );
    let cleanup = tx.failed_rollback().unwrap();
    node.execute(&mut tx, cleanup).unwrap();
    assert_eq!(tx.status(), b'E');
    assert!(tx.failed_rollback().is_none());
    run(&mut node, &mut tx, "rollback to outer_s");
    assert_eq!(tx.savepoint_depth(), 1);
    run(&mut node, &mut tx, "commit");
    assert_eq!(run(&mut node, &mut tx, "select * from t"), [1]);
}

#[test]
fn rollback_allocation_trace() {
    use crate::{core::redo, journal::cleanup_wal};
    let mut node = boot(vec![]);
    node.persist(redo::ACTIVATE_INDEX.to_vec()).unwrap();
    let mut tx = Session::default();
    let state = |node: &Node<Disk>| {
        (
            node.journal.durable.len() as u64,
            node.core.checkpoint_size(),
            node.core.index_size(),
        )
    };
    let inline = "x".repeat(3000);
    let large = "y".repeat(6000);
    for (name, sql) in [
        ("catalog", "create table t(k int primary key,v text)"),
        ("insert", &format!("insert into t values(1,'{inline}')")),
        ("split", &format!("insert into t values(2,'{inline}')")),
        ("begin", "begin"),
        ("relocate", "update t set k=3 where k=1"),
        ("marker", "savepoint s"),
        ("overflow", &format!("update t set v='{large}' where k=3")),
        ("undo", "rollback to s"),
        ("abort", "rollback"),
    ] {
        let (wal, image, index) = state(&node);
        let redo = node.decide(&tx, sql).proposal.unwrap_or_default();
        let size = redo.len() as u64;
        if name == "overflow" {
            assert!(redo::overflow(&redo));
        }
        if name == "abort" {
            node.journal.remaining = Some(0);
        }
        run(&mut node, &mut tx, sql);
        let (after, snapshot, tree) = state(&node);
        let appended = after - wal;
        eprintln!(
            "{name} redo={size} WAL={appended} checkpoint={} index={}",
            snapshot as i64 - image as i64,
            tree as i64 - index as i64
        );
        assert!(appended <= size + OVERHEAD);
        assert!(snapshot <= image + Core::MAX_CHECKPOINT_GROWTH + Core::MAX_INDEX_GROWTH);
        match name {
            "split" => assert!(snapshot >= image + crate::core::SIZE as u64),
            "relocate" => assert!(tree > index),
            "overflow" => assert!(snapshot >= image + large.len() as u64),
            "undo" => assert_eq!(tree, index),
            "abort" => {
                assert!(appended <= cleanup_wal(1));
                assert_eq!((snapshot, tree), (image, index));
            }
            _ => {}
        }
    }
    let mut recovered = boot(node.journal.durable);
    assert_eq!(recovered.core.open_count(), 0);
    assert_eq!(
        run(&mut recovered, &mut tx, "select k from t where k=1"),
        [1]
    );
    assert!(run(&mut recovered, &mut tx, "select k from t where k=3").is_empty());
}

#[test]
fn unbounded_outcome_cannot_spend_a_reservation() {
    // Overflow envelopes belong to writes. Even if their inner command
    // decodes as an outcome, they exceed the protected append size.
    let mut wrapped = vec![6, 0, 0, 0, 0, 0, 0, 0, 0, 1, 12, 0];
    wrapped.extend([1; 12]);
    wrapped.extend(outcome(1, false));
    assert!(matches!(
        crate::core::redo::decode(&wrapped),
        Ok(crate::core::redo::Command::Outcome(..))
    ));
    assert!(charge(&wrapped, 2).is_none());
}

#[test]
fn archive_fence_keeps_the_writer_reservation() {
    let mut node = boot(vec![]);
    let mut tx = Session::default();
    node.clock = || 42;
    for sql in ["create table t(v int)", "begin", "insert into t values(1)"] {
        run(&mut node, &mut tx, sql);
    }
    let mut schedule = FenceSchedule {
        period: Duration::from_secs(1),
        elapsed: Duration::ZERO,
        sample: Some(42),
    };
    assert!(schedule.poll(&node).is_none());
    let fence = crate::core::redo::fence(42);
    let exact = OVERHEAD + fence.len() as u64 + crate::journal::cleanup_wal(1);
    for available in [exact - 1, exact] {
        node.journal.remaining = Some(available);
        schedule.elapsed = schedule.period;
        assert_eq!(
            schedule.poll(&node).as_ref(),
            (available == exact).then_some(&fence)
        );
    }
}
