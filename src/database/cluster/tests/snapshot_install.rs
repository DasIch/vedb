use super::*;
use crate::core::ArchiveSource;
use raft::Storage;
use snapshot::{Install, Step, Volume};
use std::fs;

const PORTS: [u16; 3] = [6201, 6202, 6203];

fn boot(id: u64, volume: Volume) -> Replica<Disk> {
    let mut member = Replica::recover(id, volume.store, Disk::default()).unwrap();
    member.origin = volume.index;
    member.node.core = Core::restore(volume.index, volume.image.as_ref().unwrap()).unwrap();
    member
}

#[test]
fn snapshot_activation_and_suffix() {
    for replacing in [true, false] {
        for cut in [
            Step::State,
            Step::Handoff,
            Step::Directory,
            Step::Marker,
            Step::Rename,
            Step::Sync,
        ] {
            recover_gap(replacing, cut);
        }
    }
}

fn recover_gap(replacing: bool, cut: Step) {
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    let mut s = Session::default();
    sim.sql(0, &mut s, "create table t(v int)");
    sim.tick();
    sim.cut = Some(1);
    sim.sql(0, &mut s, "insert into t values(10)");
    let core = &sim.members[0].node.core;
    let base = core.applied;
    let image = core.checkpoint(8192).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    // The pair only has entries after B. The disconnected voter has
    // persisted entries from the same history but stopped before B.
    Cluster::seed(root, PORTS, 17, 9, &image, base).unwrap();
    for i in [0, 2] {
        let path = root.join(VOTERS[i].to_string());
        let (id, identity) = membership::identity(&path, VOTERS[i], PORTS, 17, false).unwrap();
        sim.members[i] = boot(id, Volume::open(&path, &identity, 17).unwrap());
    }
    sim.messages.clear();
    let path = root.join("receiver");
    let id = if replacing { 5 } else { 2 };
    let peers = format!("1@127.0.0.1:6201,{id}@127.0.0.1:6202,3@127.0.0.1:6203");
    let plan = Install {
        path: &path,
        ordinal: 2,
        peers: peers.parse().unwrap(),
        cluster: 17,
        base,
    };
    if replacing {
        sim.members[1] = reopen(5, Disk::default());
    } else {
        fs::create_dir(&path).unwrap();
        let (_, identity) = plan.peers.identity(&path, 2, 17, true).unwrap();
        let mut vol = Volume::open(&path, &identity, 17).unwrap();
        vol.journal
            .append(&sim.members[1].node.journal.durable)
            .unwrap();
        vol.journal.sync().unwrap();
    }
    assert_eq!(sim.elect(), 0);
    sim.cut = None;
    for _ in 0..6 {
        sim.tick();
    }
    assert!(sim.members[1].node.core.applied < base);
    assert!(sim.members[0].node.voter.membership().learners.is_empty());
    sim.cut = Some(1);
    sim.sql(0, &mut s, "begin");
    sim.sql(0, &mut s, "insert into t values(20)");
    sim.members[0].node.archive_source = Some(ArchiveSource {
        cluster: 17,
        history: 9,
    });
    let handoff = sim.members[0].handoff().unwrap();
    let index = sim.members[0].node.core.applied;
    let state = sim.members[0].node.core.checkpoint(8192).unwrap();
    let load = |source: ArchiveSource, b, i| {
        assert_eq!((source.cluster, source.history, b, i), (17, 9, base, index));
        Core::restore(i, &state)
    };
    let err = plan
        .run(&handoff, load, |step| {
            if step == cut {
                return Err(io::Error::other("power loss"));
            }
            Ok(())
        })
        .unwrap_err();
    assert_eq!(err.to_string(), "power loss");
    let (_, identity) = plan.peers.identity(&path, 2, 17, false).unwrap();
    let open = || Volume::open(&path, &identity, 17).unwrap();
    if matches!(cut, Step::Rename | Step::Sync) {
        assert_eq!(open().index, index);
    } else {
        assert_eq!(open().index, 0);
        plan.run(&handoff, load, |_| Ok(())).unwrap();
    }
    assert!(plan.run(&handoff, load, |_| Ok(())).is_err());
    sim.sql(0, &mut s, "commit");
    let vol = open();
    assert_eq!(vol.store.first_index().unwrap(), index + 1);
    sim.members[1] = boot(id, vol);
    assert_eq!(sim.members[1].node.core.open_count(), 1);
    sim.cut = None;
    let mut joint = false;
    for _ in 0..30 {
        sim.members[1].tick(|m| sim.messages.push_back(m));
        while !sim.messages.is_empty() {
            sim.deliver();
            let conf = sim.members[0].node.voter.membership();
            if !conf.voters_outgoing.is_empty() {
                joint = true;
                assert!(sim.members[1].node.core.applied > index);
            }
        }
        sim.tick();
    }
    assert_eq!(joint, replacing);
    sim.sql(0, &mut s, "insert into t values(30)");
    sim.tick();
    let mut vol = open();
    vol.journal
        .append(&sim.members[1].node.journal.durable)
        .unwrap();
    vol.journal.sync().unwrap();
    drop(vol);
    let mut vol = open();
    let pages = heap_file::open(vol.journal.path()).unwrap();
    let core = vol
        .journal
        .restore(pages, Some((vol.index, vol.image.as_ref().unwrap())))
        .unwrap();
    let mut restarted = Replica::recover(id, vol.store, vol.journal).unwrap();
    restarted.node.core = core;
    restarted.drive(|_| {}).unwrap();
    assert_eq!(restarted.node.voter.retired(2), replacing);
    assert!(!restarted.joining());
    assert_eq!(restarted.node.core.open_count(), 0);
    let read = restarted.node.core.decide(
        &Session::default(),
        "select v from t",
        restarted.node.voter.next_index(),
    );
    assert_eq!(read.reply.unwrap().collect_rows(), [10, 20, 30]);
}

#[test]
fn snapshot_retry_preserves_vote_and_refuses_symlink() {
    use raft::eraftpb::HardState;
    let mut sim = Sim::new();
    assert_eq!(sim.elect(), 0);
    sim.sql(0, &mut Session::default(), "create table t(v int)");
    let leader = &mut sim.members[0];
    leader.node.archive_source = Some(ArchiveSource {
        cluster: 17,
        history: 9,
    });
    let data = leader.handoff().unwrap();
    let index = leader.node.core.applied;
    let image = leader.node.core.checkpoint(8192).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path();
    let plan = Install {
        path,
        ordinal: 2,
        peers: PORTS.into(),
        cluster: 17,
        base: index,
    };
    let (id, identity) = plan.peers.identity(path, 2, 17, true).unwrap();
    let open = || Volume::open(path, &identity, 17).unwrap();
    let mut original = open();
    let mut frame = vec![];
    HardState {
        term: 28,
        vote: 3,
        commit: 1,
        ..Default::default()
    }
    .write_length_delimited_to_vec(&mut frame)
    .unwrap();
    raft::eraftpb::Entry {
        index: 1,
        term: 1,
        ..Default::default()
    }
    .write_length_delimited_to_vec(&mut frame)
    .unwrap();
    original.journal.append(&encode(&frame).unwrap()).unwrap();
    original.journal.sync().unwrap();
    let install = || plan.run(&data, |_, _, i| Core::restore(i, &image), |_| Ok(()));
    assert!(install().is_err());
    drop(original);
    let link = path.join(format!("snapshot.{index}"));
    std::os::unix::fs::symlink(path, &link).unwrap();
    assert!(install().is_err());
    assert_eq!(fs::read_to_string(path.join("member")).unwrap(), identity);
    fs::remove_file(link).unwrap();
    assert_eq!(install().unwrap(), (id, index));
    let hs = open().store.rl().hard_state().clone();
    assert_eq!((hs.term, hs.vote, hs.commit), (28, 3, index));
    let state = path.join(format!("snapshot.{index}/state"));
    fs::write(state, b"torn").unwrap();
    assert!(Volume::open(path, &identity, 17).is_err());
}
