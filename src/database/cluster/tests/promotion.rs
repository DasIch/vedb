use super::*;

#[test]
fn cancel_quorum_wait_keeps_writer_for_rollback() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table t(v int)");
    sim.sql(leader, &mut session, "begin");
    sim.sql(leader, &mut session, "insert into t values(42)");
    sim.begin_query(leader, &mut session, "select * from t");
    let cancelled = sim.members[leader].cancel_barrier().unwrap().unwrap();
    assert_eq!(cancelled.reply.err().unwrap().code, "57014");
    session = cancelled.session;
    assert_eq!(session.status(), b'E');
    sim.sql(leader, &mut session, "rollback");
    assert!(sim.sql(leader, &mut session, "select * from t").is_empty());
}

#[test]
fn restarted_follower_keeps_the_writer_until_commit_or_promotion() {
    for promote in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut writer = Session::default();
        sim.sql(leader, &mut writer, "create table t(v int)");
        sim.sql(leader, &mut writer, "begin");
        sim.sql(leader, &mut writer, "insert into t values(19)");
        sim.tick();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        std::fs::write(path.join("heap.v1"), [0xff; 2048]).unwrap();
        let disk = std::mem::take(&mut sim.members[1].node.journal);
        let store = MemStorage::new_with_conf_state((VOTERS.to_vec(), vec![]));
        replay_segment(&disk.durable, true, &store).unwrap();
        let mut follower = Replica::recover(2, store, disk).unwrap();
        follower.node.core = Core::with_pages(heap_file::open(path).unwrap());
        follower.drive(|_| {}).unwrap();
        follower
            .node
            .core
            .sync_heap(SyncPoint::EndOfRecovery)
            .unwrap();
        assert_eq!(follower.node.core.open_count(), 1);
        assert_eq!(std::fs::metadata(path.join("heap.v1")).unwrap().len(), 4096);
        sim.members[1] = follower;
        if promote {
            sim.crash(leader);
            assert_eq!(sim.elect(), 1);
            assert!(
                sim.sql(1, &mut Session::default(), "select * from t")
                    .is_empty()
            );
        } else {
            sim.sql(leader, &mut writer, "commit");
            sim.tick();
            assert_eq!(sim.sql(1, &mut Session::replica(), "select * from t"), [19]);
        }
        assert_eq!(sim.members[1].node.core.open_count(), 0);
    }
}

#[test]
fn promotion_replays_catalog_and_rows_with_one_outcome() {
    for commit in [false, true] {
        let mut sim = Sim::new();
        let leader = sim.elect();
        let mut s = Session::default();
        sim.sql(leader, &mut s, "create table t(v int)");
        let identity = sim.sql(leader, &mut s, "select to_regclass('t')::oid");
        assert_eq!(identity.len(), 1);
        sim.sql(leader, &mut s, "insert into t values(1)");
        sim.tick();
        for sql in [
            "begin",
            "alter table t rename to u",
            "insert into u values(2)",
            "create table t(v int)",
            "insert into t values(3)",
        ] {
            sim.sql(leader, &mut s, sql);
        }
        if commit {
            sim.sql(leader, &mut s, "commit");
        }
        sim.crash(leader);
        let successor = sim.elect();
        let mut client = Session::default();
        if commit {
            assert_eq!(sim.sql(successor, &mut client, "select * from u"), [1, 2]);
            assert_eq!(sim.sql(successor, &mut client, "select * from t"), [3]);
        } else {
            assert_eq!(
                sim.try_sql(successor, &mut client, "select * from u")
                    .unwrap_err()
                    .code,
                "42P01"
            );
            assert_eq!(sim.sql(successor, &mut client, "select * from t"), [1]);
        }
        let original = if commit { "u" } else { "t" };
        let lookup = format!("select to_regclass('{original}')::oid");
        assert_eq!(sim.sql(successor, &mut client, &lookup), identity);
        if commit {
            assert_ne!(
                sim.sql(successor, &mut client, "select to_regclass('t')::oid"),
                identity
            );
        }
        let cached = Query::prepare("select oid from pg_class where relname=$1", None)
            .unwrap()
            .0;
        let lifecycle = |sim: &mut Sim, client: &mut Session| {
            let fetch = |sim: &mut Sim, client: &mut Session, name| {
                sim.execute(successor, client, cached.bind_texts(&[Some(name)]))
                    .unwrap()
                    .collect_rows()
            };
            assert_eq!(fetch(sim, client, original), identity);
            let mut writer = Session::default();
            sim.sql(successor, &mut writer, "create table fresh(v int)");
            let first = fetch(sim, client, "fresh");
            assert_eq!(first.len(), 1);
            for end in ["rollback", "commit"] {
                sim.sql(successor, &mut writer, "begin");
                sim.sql(
                    successor,
                    &mut writer,
                    "alter table fresh rename to renamed",
                );
                assert_eq!(fetch(sim, client, "fresh"), first);
                sim.sql(successor, &mut writer, end);
                assert_eq!(
                    fetch(
                        sim,
                        client,
                        if end == "commit" { "renamed" } else { "fresh" }
                    ),
                    first
                );
            }
            sim.sql(successor, &mut writer, "drop table renamed");
            assert!(fetch(sim, client, "renamed").is_empty());
            sim.sql(successor, &mut writer, "create table renamed(v int)");
            let second = fetch(sim, client, "renamed");
            assert_eq!(second.len(), 1);
            assert_ne!(second, first);
            sim.sql(successor, &mut writer, "drop table renamed");
        };
        lifecycle(&mut sim, &mut client);
        let core = &sim.members[successor].node.core;
        assert!(core.unfinished().is_empty());
        let image = core.checkpoint(u64::MAX).unwrap();
        let restored = Core::restore(core.applied, &image).unwrap();
        assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
        sim.members[successor].node.core = restored;
        lifecycle(&mut sim, &mut client);
        assert_eq!(sim.sql(successor, &mut client, &lookup), identity);
    }
}

#[test]
fn temporal_survives_promotion() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table old(v text)");
    sim.tick();
    let create = "create table n(x timestamptz)";
    sim.sql(leader, &mut session, "insert into old values('ok')");
    sim.tick();
    sim.sql(leader, &mut session, create);
    sim.sql(leader, &mut session, "set time zone 'Europe/Berlin'");
    sim.sql(
        leader,
        &mut session,
        "insert into n values('2024-03-31 02:30')",
    );
    sim.tick();
    sim.crash(leader);
    let promoted = sim.elect();
    assert_eq!(
        sim.sql(
            promoted,
            &mut Session::default(),
            "select 1 from n where x='2024-03-31 01:30+00'"
        ),
        [1]
    );
}

#[test]
fn typed_tables_survive_promotion() {
    let mut sim = Sim::new();
    let leader = sim.elect();
    let mut session = Session::default();
    sim.sql(leader, &mut session, "create table old(v int)");
    sim.sql(leader, &mut session, "insert into old values(1)");
    sim.tick();
    sim.sql(leader, &mut session, "insert into old values(NULL)");
    sim.sql(
        leader,
        &mut session,
        "create table t(a int,b text,c bytea,d boolean)",
    );
    sim.sql(
        leader,
        &mut session,
        r"insert into t values(19,'π','\x00ff',null)",
    );
    sim.tick();
    let query = r"select a from t where b='π' and c='\x00ff' and d is null";
    assert_eq!(sim.sql(1, &mut Session::replica(), query), [19]);
    sim.crash(leader);
    let promoted = sim.elect();
    assert_eq!(sim.sql(promoted, &mut Session::default(), query), [19]);
}
