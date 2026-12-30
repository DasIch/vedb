//! Replay with cargo test --locked --lib durable_quorum -- --nocapture
//!
//! Capture synced WAL and directory entries before dropping the live replicas.
//! Heap pages are a rebuildable cache. Model complete loss of unsynced writes
//! and renames, not torn sectors, filesystem reordering or faulty fsync.
use super::*;
use crate::{database::checkpoint_tests::interrupt, journal::checkpoint::Step};
use std::{collections::BTreeMap, fs};

type Image = BTreeMap<String, Vec<u8>>;
const FIRST: &str = "0000000000000000.wal";
const NEXT: &str = "0000000000000001.wal";
const CHECKPOINT: &str = "checkpoint.v1";

pub(super) fn boot(root: &Path, images: &[Image; 3], offline: Option<usize>) -> Sim<Journal> {
    let members = std::array::from_fn(|i| {
        let id = VOTERS[i];
        let path = root.join(id.to_string());
        fs::create_dir_all(&path).unwrap();
        if Some(i) != offline {
            for (file, bytes) in &images[i] {
                fs::write(path.join(file), bytes).unwrap();
            }
        }
        let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
        let identity = format!("{id} 17");
        let mut journal = Journal::open_member(&path, &store, Some(&identity)).unwrap();
        let core = journal
            .restore(heap_file::open(&path).unwrap(), None)
            .unwrap();
        let mut member = Replica::recover(id, store, journal).unwrap();
        member.origin = member.node.journal.recycle.index;
        member.node.core = core;
        member.drive(|_| {}).unwrap();
        member
    });
    Sim {
        members,
        offline,
        cut: offline,
        messages: VecDeque::new(),
        traffic: None,
    }
}

#[derive(Clone, Copy, Debug)]
enum Cut {
    BeforeQuorum,
    Acknowledged,
    Unflushed,
    Renamed,
    Published,
    RotationRename,
    BeforeUnlink,
    Recycled,
}

impl Cut {
    fn rotating(self) -> bool {
        matches!(
            self,
            Self::RotationRename | Self::BeforeUnlink | Self::Recycled
        )
    }
}

fn capture(node: &Node<Disk>, cut: Cut) -> Image {
    // Materialize only synced frames for the production publication hooks.
    // In particular, never copy the buffered append on B before quorum.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
    let identity = format!("{} 17", node.voter.id());
    let mut journal = Journal::open_member(path, &store, Some(&identity)).unwrap();
    journal.append(&node.journal.durable).unwrap();
    journal.sync().unwrap();
    let mut image = Image::new();
    let mut retain = |name: &str| {
        image.insert(name.into(), fs::read(path.join(name)).unwrap());
    };
    retain("member");
    if !matches!(cut, Cut::Recycled) {
        retain(FIRST);
    }
    let stage = match cut {
        Cut::BeforeQuorum | Cut::Acknowledged => return image,
        Cut::Unflushed => Step::Digest,
        Cut::Renamed | Cut::RotationRename => Step::Rename,
        Cut::Published | Cut::BeforeUnlink | Cut::Recycled => Step::Directory,
    };
    if cut.rotating() {
        let index = node.core.applied;
        assert_eq!(node.voter.next_index(), index + 1);
        assert!(node.voter.replicated() >= index);
        if matches!(cut, Cut::Recycled) {
            journal.recycle.test_limits(1, None);
            journal.checkpoint(&node.core, &node.voter).unwrap();
            assert!(!path.join(FIRST).exists());
        } else {
            let error = journal
                .rotate(&node.core, &node.voter, interrupt(Some(stage)))
                .unwrap_err();
            assert_eq!(error.to_string(), "crash");
            assert!(path.join(FIRST).exists());
        }
        retain(NEXT);
        retain("0000000000000001.anchor");
    } else {
        let error = journal
            .publish(&node.core, &node.voter, interrupt(Some(stage)))
            .unwrap_err();
        assert_eq!(error.to_string(), "crash");
    }
    if stage == Step::Directory {
        retain(CHECKPOINT);
    } else if stage == Step::Rename {
        let bytes = fs::read(path.join(CHECKPOINT)).unwrap();
        // Rotation syncs the directory for the anchor before renaming.
        // On loss of the rename the synced temporary name survives too.
        if cut.rotating() {
            image.insert("checkpoint.tmp".into(), bytes);
        }
    } else {
        assert!(path.join("checkpoint.tmp").metadata().unwrap().len() > 0);
    }
    image
}

// Consume the whole cluster and its queue at once. No ticks, messages,
// client delivery or shutdown callbacks between the two durability cuts.
fn power_loss(sim: Sim, cut: Cut) -> [Image; 3] {
    std::array::from_fn(|i| {
        let node = &sim.members[i].node;
        eprintln!(
            "cut {cut:?} voter {} applied {} next {}",
            i + 1,
            node.core.applied,
            node.voter.next_index()
        );
        capture(node, if i == 2 { Cut::Acknowledged } else { cut })
    })
}

fn workload(cut: Cut) -> [Image; 3] {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut session = Session::default();
    sim.sql(0, &mut session, "create table t(v int)");
    sim.tick();
    let prefix = sim.members[0].node.core.applied;
    assert_eq!(sim.members[2].node.core.applied, prefix);
    sim.cut = Some(2);
    for sql in [
        "begin",
        "insert into t values(101)",
        "insert into t values(102)",
    ] {
        sim.sql(0, &mut session, sql);
    }
    sim.begin_query(0, &mut session, "commit");
    // Get past the read barrier to the actual outcome proposal.
    for _ in 0..200 {
        if matches!(
            sim.members[0].pending.as_ref().unwrap().stage,
            Stage::Apply(_)
        ) {
            break;
        }
        assert!(sim.deliver().is_none());
    }
    let pending = sim.members[0].pending.as_ref().unwrap();
    assert!(matches!(pending.stage, Stage::Apply(_)));
    let index = pending.target;
    assert_eq!(sim.members[0].node.voter.next_index(), index + 1);
    assert_eq!(sim.members[1].node.voter.next_index(), index);
    if matches!(cut, Cut::BeforeQuorum) {
        let offset = sim
            .messages
            .iter()
            .position(|m| m.to == VOTERS[1] && m.entries.iter().any(|entry| entry.index == index))
            .unwrap();
        let b = &mut sim.members[1];
        b.receive(sim.messages.remove(offset).unwrap()).unwrap();
        let before = b.node.journal.durable.len();
        let (_, needs_sync) = b.node.append_ready().unwrap().unwrap();
        assert!(needs_sync);
        assert_eq!(b.node.journal.durable.len(), before);
    } else {
        let decision = (0..200).find_map(|_| sim.deliver()).unwrap().unwrap();
        assert_eq!(decision.reply.unwrap().tag, "COMMIT");
        assert_eq!(sim.members[0].node.core.applied, index);
        assert_eq!(sim.members[1].node.voter.next_index(), index + 1);
    }
    assert_eq!(sim.members[2].node.voter.next_index(), prefix + 1);
    if cut.rotating() {
        // Without an archive C must catch up before recycling is eligible.
        sim.cut = None;
        for _ in 0..20 {
            sim.tick();
        }
        assert_eq!(sim.members[2].node.core.applied, index);
    }
    power_loss(sim, cut)
}

fn allowed(rows: &[i32], acknowledged: bool) -> bool {
    rows == [101, 102] || (!acknowledged && rows.is_empty())
}

fn read(sim: &mut Sim<Journal>, leader: usize) -> Vec<i32> {
    let mut rows = sim.sql(leader, &mut Session::default(), "select v from t");
    rows.sort_unstable();
    eprintln!("primary {} rows {rows:?}", leader + 1);
    rows
}

#[test]
fn recover_each_surviving_pair() {
    use Cut::*;
    assert!(!allowed(&[101], true));
    assert!(!allowed(&[], true));
    for cut in [
        BeforeQuorum,
        Acknowledged,
        Unflushed,
        Renamed,
        Published,
        RotationRename,
        BeforeUnlink,
        Recycled,
    ] {
        let images = workload(cut);
        for offline in [Some(1), Some(0)] {
            eprintln!("{cut:?} offline {offline:?}");
            let dir = tempfile::tempdir().unwrap();
            let mut sim = boot(dir.path(), &images, offline);
            // Sim::elect allows 60 virtual ticks for each election.
            let leader = sim.elect();
            let mut rows = read(&mut sim, leader);
            assert!(allowed(&rows, !matches!(cut, BeforeQuorum)));
            sim.sql(leader, &mut Session::default(), "insert into t values(201)");
            rows.push(201);
            assert_eq!(read(&mut sim, leader), rows);
            drop(sim);
            // Reopen the same directories, including all post-recovery WAL.
            let mut sim = boot(dir.path(), &Default::default(), offline);
            let leader = sim.elect();
            assert_eq!(read(&mut sim, leader), rows);
        }
    }
}
