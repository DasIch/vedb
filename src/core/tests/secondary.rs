use super::secondary_fixture::{self, indexed};
use super::*;

#[test]
fn secondary_rechecks_old_and_new_versions_after_splits() {
    check_key_change(false);
}

#[test]
fn secondary_global_pressure_during_key_change() {
    check_key_change(true);
}

fn check_key_change(full: bool) {
    for outcome in ["commit", "rollback"] {
        let mut core = Core::default();
        if !full {
            core.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
        }
        let mut a = Session::default();
        let mut b = Session::default();
        secondary_fixture::setup(|sql| {
            step(&mut core, &mut a, sql).unwrap();
        });
        if full {
            core.heap.lock().unwrap().secondary.fill_budget(100);
        }
        let query = if full {
            "select id from t where 46<=k"
        } else {
            secondary_fixture::RANGE
        };
        let heap = "select id from t where k+0>=46";
        let old = indexed(step(&mut core, &mut a, query).unwrap(), 92);
        let old_heap = step(&mut core, &mut a, heap).unwrap();
        let base = core.checkpoint(core.checkpoint_size()).unwrap();
        let mut replayed = Core::restore(core.applied, &base).unwrap();
        step(&mut core, &mut b, "begin").unwrap();
        let change = secondary_fixture::relocate();
        let lsn = core.applied + 1;
        let update = core.decide(&b, &change, lsn);
        assert_eq!(update.reply.unwrap().tag, "UPDATE 1");
        b = update.session;
        let image = update.proposal.unwrap();
        core.apply_committed(lsn, &image).unwrap();
        replayed.apply_committed(lsn, &image).unwrap();
        let exact = "select id from t where k=9";
        assert_eq!(
            indexed(step(&mut core, &mut b, exact).unwrap(), 18).collect_rows(),
            [19, 94]
        );
        assert_eq!(
            step(&mut core, &mut a, exact).unwrap().collect_rows(),
            [18, 19]
        );
        let open = core.checkpoint(u64::MAX).unwrap();
        let mut promoted = Core::restore(core.applied, &open).unwrap();
        promoted.abort_open();
        assert_eq!(
            indexed(step(&mut promoted, &mut a, query).unwrap(), 92).collect_rows(),
            [93, 94, 95]
        );
        let index = core.applied + 1;
        let end = core.decide(&b, outcome, index);
        let record = redo::stamp(end.proposal.unwrap(), 0, 100, false);
        if outcome == "commit" {
            assert!(!core.apply_through(index, &record, Some(99)).unwrap());
            assert_eq!(
                indexed(step(&mut core, &mut a, query).unwrap(), 92).collect_rows(),
                [93, 94, 95]
            );
        }
        assert!(core.apply_through(index, &record, Some(100)).unwrap());
        assert!(replayed.apply_through(index, &record, Some(100)).unwrap());
        assert_eq!(old.collect_rows(), [93, 94, 95]);
        assert_eq!(old_heap.collect_rows(), [92, 93, 94, 95]);
        let mut restored =
            Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
        for core in [&mut core, &mut replayed, &mut restored] {
            let expected = if outcome == "commit" {
                vec![92, 93, 95]
            } else {
                vec![92, 93, 94, 95]
            };
            assert_eq!(step(core, &mut a, heap).unwrap().collect_rows(), expected);
            assert_eq!(
                indexed(step(core, &mut a, query).unwrap(), 92).collect_rows(),
                expected[1..]
            );
            assert_eq!(
                indexed(step(core, &mut a, exact).unwrap(), 18).collect_rows(),
                step(core, &mut a, "select id from t where k+0=9")
                    .unwrap()
                    .collect_rows()[1..]
            );
        }
    }
}

#[test]
fn secondary_counts_each_home_once_across_key_changes_and_nulls() {
    let mut core = Core::default();
    let mut s = Session::default();
    for q in [
        "create table t(k int)",
        "insert into t values(3)",
        "insert into t values(4)",
        "update t set k=null where k=3",
        "update t set k=1 where k is null",
        "update t set k=2 where k=1",
        "update t set k=3 where k=2",
    ] {
        step(&mut core, &mut s, q).unwrap();
    }
    for op in ["=", ">", ">=", "<", "<="] {
        let run = |k: &str| {
            core.decide(
                &s,
                &format!("select k from t where {k}{op}3"),
                core.applied + 1,
            )
            .reply
            .unwrap()
            .collect_rows()
        };
        assert_eq!(run("k"), run("k+0"));
    }
}

#[test]
fn secondary_rejects_rewritten_homes() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(&mut core, &mut s, "create table t(v int)").unwrap();
    step(&mut core, &mut s, "insert into t values(3)").unwrap();
    let n = core.applied + 1;
    let mut page = *core
        .heap
        .lock()
        .unwrap()
        .pages
        .pin(s.database, 0, true)
        .unwrap();
    page[..8].copy_from_slice(&n.to_le_bytes());
    page[SIZE - 4..].copy_from_slice(&5i32.to_le_bytes());
    let image = Command::Image(s.database, 0, &page, None).encode();
    assert_eq!(
        core.apply_committed(n, &image),
        Err("changed existing heap slot")
    );
    assert_eq!(
        step(&mut core, &mut s, "select v from t where v=3")
            .unwrap()
            .collect_rows(),
        [3]
    );
}

#[test]
fn secondary_saturated_range_tracks_unread_deletion_through_recovery() {
    let mut core = Core::default();
    core.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut writer = Session::default();
    let mut reader = Session::default();
    step(&mut core, &mut writer, "create table t(k int,id int)").unwrap();
    // Fill one partition with 32 different keys for each of 64 homes.
    for id in 0..64 {
        step(
            &mut core,
            &mut writer,
            &format!("insert into t values(0,{id})"),
        )
        .unwrap();
    }
    for k in 1..32 {
        step(&mut core, &mut writer, &format!("update t set k={k}")).unwrap();
    }
    step(&mut core, &mut writer, "update t set k=32 where id>=62").unwrap();
    // Roll back a second overflow key. The index must keep the original
    // unread duplicate even after a later version moves the upper bound.
    step(&mut core, &mut writer, "begin").unwrap();
    step(&mut core, &mut writer, "update t set k=40 where id=63").unwrap();
    let moved = "select id from t where k=40";
    let own = indexed(step(&mut core, &mut writer, moved).unwrap(), 63);
    assert!(own.collect_rows().is_empty());
    step(&mut core, &mut writer, "rollback").unwrap();
    let query = "select id from t where k>=32";
    let heap = "select id from t where k+0>=32";
    let old = indexed(step(&mut core, &mut reader, query).unwrap(), 62);
    let old_heap = step(&mut core, &mut reader, heap).unwrap();
    step(&mut core, &mut writer, "begin").unwrap();
    step(&mut core, &mut writer, "delete from t where id=63").unwrap();
    let checkpoint = core.checkpoint(core.checkpoint_size()).unwrap();
    let mut recovered = Core::restore(core.applied, &checkpoint).unwrap();
    let mut promoted = Core::restore(core.applied, &checkpoint).unwrap();
    promoted.abort_open();
    let lsn = core.applied + 1;
    let commit = core.decide(&writer, "commit", lsn).proposal.unwrap();
    let record = redo::stamp(commit, 0, 100, false);
    assert!(!recovered.apply_through(lsn, &record, Some(99)).unwrap());
    for c in [&mut promoted, &mut recovered] {
        assert_eq!(
            indexed(step(c, &mut reader, query).unwrap(), 62).collect_rows(),
            [63]
        );
        assert_eq!(step(c, &mut reader, heap).unwrap().collect_rows(), [62, 63]);
        for key in [-1, 41] {
            let candidates = c
                .heap
                .lock()
                .unwrap()
                .secondary
                .candidates(0, None, key..=key);
            assert!(
                candidates.unwrap().is_empty(),
                "rechecked disjoint key {key}"
            );
        }
        assert!(
            step(c, &mut reader, moved)
                .unwrap()
                .collect_rows()
                .is_empty()
        );
    }
    assert!(recovered.apply_through(lsn, &record, Some(100)).unwrap());
    core.apply_committed(lsn, &record).unwrap();
    assert_eq!(old.collect_rows(), [63]);
    assert_eq!(old_heap.collect_rows(), [62, 63]);
    for c in [&mut core, &mut recovered] {
        assert!(
            indexed(step(c, &mut reader, query).unwrap(), 62)
                .collect_rows()
                .is_empty()
        );
        assert_eq!(step(c, &mut reader, heap).unwrap().collect_rows(), [62]);
        assert!(
            step(c, &mut reader, "select id from t where k=33")
                .unwrap()
                .collect_rows()
                .is_empty()
        );
    }
}

#[hegel::test]
fn secondary_literal_first_comparisons(tc: TestCase) {
    let n = tc.draw(gs::integers::<i32>().min_value(1).max_value(i32::MAX - 1));
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(k int,id int)").unwrap();
    // A leading NULL makes even a lower-tail range skip at least one slot.
    step(&mut core, &mut session, "insert into t values(null,0)").unwrap();
    for (i, k) in [n - 1, n, n, n + 1].into_iter().enumerate() {
        step(
            &mut core,
            &mut session,
            &format!("insert into t values({k},{})", i + 1),
        )
        .unwrap();
    }
    for (op, expected) in [
        ("=", &[2, 3][..]),
        ("<", &[4]),
        ("<=", &[2, 3, 4]),
        (">", &[1]),
        (">=", &[1, 2, 3]),
    ] {
        let sql = format!("select id from t where {n}{op}k");
        let set = indexed(step(&mut core, &mut session, &sql).unwrap(), expected[0]);
        let Rows::Scan(scan) = &set.rows else {
            unreachable!()
        };
        let candidates = scan.candidates.as_ref().unwrap();
        assert_eq!(
            candidates.iter().filter(|&&slot| slot).count(),
            expected.len()
        );
        assert_eq!(set.collect_rows(), expected[1..]);
    }
}

#[test]
fn secondary_rejects_bad_leaves_before_installing_heap_or_index() {
    let mut core = Core::default();
    let mut writer = Session::default();
    step(&mut core, &mut writer, "create table t(k int,v int)").unwrap();
    step(&mut core, &mut writer, "insert into t values(3,0)").unwrap();
    let index = core.applied + 1;
    let legacy = core
        .decide(&writer, "insert into t values(4,1)", index)
        .proposal
        .unwrap();
    let staged = core.checkpoint_size() + core.index_size();
    core.apply_committed(index, redo::ACTIVATE_INDEX).unwrap();
    assert_eq!(core.checkpoint(u64::MAX).unwrap().len() as u64, staged);
    let lsn = core.applied + 1;
    assert!(core.apply_committed(lsn, redo::ACTIVATE_INDEX).is_err());
    let insert = core
        .decide(&writer, "insert into t values(4,1)", lsn)
        .proposal
        .unwrap();
    assert_eq!(insert.len(), legacy.len() + 12);
    let image = core.checkpoint(core.checkpoint_size()).unwrap();
    assert!(image.starts_with(b"VSI1"));
    assert!(core.checkpoint(image.len() as u64 - 1).is_err());
    // Change the persisted key without changing the heap slot. The
    // restore must fail rather than silently rebuilding a missing key.
    let mut damaged = image.clone();
    damaged[17] ^= 1;
    assert!(Core::restore(core.applied, &damaged).is_err());
    for end in 0..29 {
        assert!(Core::restore(core.applied, &image[..end]).is_err());
    }
    for i in [1, 2, 10] {
        let mut bad = insert.clone();
        bad[i] ^= 1;
        assert!(core.apply_committed(lsn, &bad).is_err());
        assert_eq!(core.checkpoint(u64::MAX).unwrap(), image);
    }
    assert!(core.apply_committed(lsn, &insert[12..]).is_err());
    core.apply_committed(lsn, &insert).unwrap();
    let unchanged = core
        .decide(&writer, "update t set v=42", lsn + 1)
        .proposal
        .unwrap();
    assert_eq!(unchanged[1], 0);
    core.apply_committed(lsn + 1, &unchanged).unwrap();
    let changed = core
        .decide(&writer, "update t set k=7", lsn + 2)
        .proposal
        .unwrap();
    assert_eq!(changed[1], 2);
    let mut omitted = changed.clone();
    omitted[1] = 1;
    omitted.drain(2..12);
    assert!(core.apply_committed(lsn + 2, &omitted).is_err());
    core.apply_committed(lsn + 2, &changed).unwrap();
    let image = core.checkpoint(core.checkpoint_size()).unwrap();
    let mut restored = Core::restore(core.applied, &image).unwrap();
    assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
    assert_eq!(
        step(&mut restored, &mut writer, "select v from t where k=7")
            .unwrap()
            .collect_rows(),
        [42, 42]
    );
}

#[test]
fn purge_replay_rejects_live_targets_and_recycling_in_a_checkpoint() {
    for reinsert in [false, true] {
        let mut core = Core::default();
        let mut s = Session::default();
        for sql in [
            "create table t(k int)",
            "insert into t values(0)",
            "insert into t values(1)",
        ] {
            step(&mut core, &mut s, sql).unwrap();
        }
        let sql = if reinsert {
            step(&mut core, &mut s, "delete from t where k=0").unwrap();
            "insert into t values(4)"
        } else {
            step(&mut core, &mut s, "update t set k=2 where k=0").unwrap();
            step(&mut core, &mut s, "update t set k=3 where k=2").unwrap();
            "update t set k=4 where k=3"
        };
        let lsn = core.applied + 1;
        let bytes = core.decide(&s, sql, lsn).proposal.unwrap();
        let Command::Update(db, mut dest, page, writer, mut homes) = redo::decode(&bytes).unwrap()
        else {
            panic!()
        };
        assert_eq!((dest.reuse, dest.reinsert), (!reinsert, reinsert));
        let check = |dest, homes, mode| {
            core.heap.lock().unwrap().apply_update(
                lsn,
                db,
                (dest, page),
                update::Batch { writer, homes },
                crate::core::secondary::Source::Derived,
                mode,
            )
        };
        // A valid recycling record depends on the preceding log history.
        // A checkpoint reconstructs the stored pages without replacing any.
        check(
            redo::Destination { ..dest },
            homes.clone(),
            catalog::Apply::Validate,
        )
        .unwrap();
        assert_eq!(
            check(
                redo::Destination { ..dest },
                homes.clone(),
                catalog::Apply::Restore
            ),
            Err("invalid update image")
        );
        if reinsert {
            homes[0].1 = 1; // The second row is still visible.
        } else {
            dest.id += 1; // The next page is the latest version.
        }
        assert_eq!(
            check(dest, homes, catalog::Apply::Validate),
            Err("invalid update image")
        );
    }
}

#[test]
fn secondary_pipeline_preserves_leaf_when_renumbering_a_relocation() {
    let mut core = Core::default();
    let mut writer = Session::default();
    step(&mut core, &mut writer, "create table t(k int,v text)").unwrap();
    for k in 0..3 {
        step(
            &mut core,
            &mut writer,
            &format!("insert into t values({k},'old')"),
        )
        .unwrap();
    }
    core.apply_committed(core.applied + 1, redo::ACTIVATE_INDEX)
        .unwrap();
    // Leave an eligible obsolete page in front of the pipeline. Every
    // batch must still append, including the first and the final one.
    for value in ["mid", "old"] {
        step(
            &mut core,
            &mut writer,
            &format!("update t set v='{value}' where k=0"),
        )
        .unwrap();
    }
    let before = core.heap.lock().unwrap().pages.len();
    let query = sql::Query::from(&format!("update t set k=k+10,v='{}'", "x".repeat(3000)));
    let Some(sql::Action::Update(_, probe)) = query.lock_action(false) else {
        panic!()
    };
    let first = core.applied + 1;
    let batch = core.decide(&writer, probe, first).reply.unwrap();
    let d = core.decide(&writer, query.clone().update_batch(batch), first);
    core.apply_committed(first, &d.proposal.unwrap()).unwrap();
    let d = core.decide(
        &d.session,
        query.clone().update_batch(d.reply.unwrap()),
        first + 1,
    );
    let (mut last, bytes) = core.following_update(&d, query, first + 1).unwrap();
    core.apply_committed(first + 1, &d.proposal.unwrap())
        .unwrap();
    core.apply_committed(first + 2, &bytes).unwrap();
    assert_eq!(core.heap.lock().unwrap().pages.len(), before + 3);
    assert!(!core.has_reclaimed());
    step(&mut core, &mut last.session, "commit").unwrap();
    assert_eq!(
        step(&mut core, &mut writer, "select k from t where k>=10")
            .unwrap()
            .collect_rows(),
        [10, 11, 12]
    );
}

#[test]
fn unique_descriptor_limits_survive_restart() {
    let mut core = Core::default();
    let mut s = Session::default();
    let name = "a".repeat(61);
    let ddl = |name: &str| format!("create table t({name} int primary key)");
    for (q, state) in [
        (ddl(&format!("{name}a")), "54000"),
        ("create table t(k text unique)".into(), "0A000"),
        ("create table t(v int,k int unique)".into(), "0A000"),
        (
            "create table t(v int primary key,k int unique)".into(),
            "0A000",
        ),
    ] {
        assert_eq!(step(&mut core, &mut s, &q).err().unwrap().code, state);
    }
    step(&mut core, &mut s, &ddl(&name)).unwrap();
    step(&mut core, &mut s, "insert into t values(1)").unwrap();
    let mut fresh = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    for (q, state) in [
        ("insert into t values(null)", "23502"),
        ("insert into t values(1)", "23505"),
    ] {
        assert_eq!(step(&mut fresh, &mut s, q).err().unwrap().code, state);
    }
}

#[test]
fn unique_rechecks_updates_deletions_and_overflow() {
    for full in [false, true] {
        let mut core = Core::default();
        let mut a = Session::default();
        let mut b = Session::default();
        step(&mut core, &mut a, "create table t(k int unique)").unwrap();
        if full {
            core.heap.lock().unwrap().secondary.fill_budget(100);
        }
        for q in [
            "insert into t values(1)",
            "insert into t values(2)",
            "insert into t values(null)",
            "insert into t values(null)",
            "begin",
            "update t set k=3 where k=1",
        ] {
            step(&mut core, &mut a, q).unwrap();
        }
        assert_eq!(
            step(&mut core, &mut b, "insert into t values(3)")
                .err()
                .unwrap()
                .code,
            "55P03"
        );
        for q in [
            "rollback",
            "insert into t values(3)",
            "delete from t where k=2",
            "insert into t values(2)",
            "update t set k=k where k=1",
        ] {
            step(&mut core, &mut a, q).unwrap();
        }
        for q in [
            "update t set k=3 where k=1",
            "update t set k=4",
            "insert into t values(2)",
        ] {
            assert_eq!(step(&mut core, &mut b, q).err().unwrap().code, "23505");
        }
    }
}

#[test]
fn unique_immediate_checks_follow_home_order() {
    let mut core = Core::default();
    let mut s = Session::default();
    for q in [
        "create table t(k int primary key)",
        "insert into t values(1)",
        "insert into t values(2)",
        "update t set k=k-1",
    ] {
        step(&mut core, &mut s, q).unwrap();
    }
    assert_eq!(rows(&core, &s), [0, 1]);
    assert_eq!(
        step(&mut core, &mut s, "update t set k=k+1")
            .err()
            .unwrap()
            .code,
        "23505"
    );
    assert_eq!(rows(&core, &s), [0, 1]);
}

#[test]
fn unique_constraint_decodes_only_at_field_boundaries() {
    for invalid in [
        "€;!Pk",
        "€;!Uk",
        "pk;!Pk",
        "!P!Uk",
        "!U!@1/1/1/1;k",
        "!@1/1/1/1;€;!Uk",
    ] {
        assert!(tuple::fields(invalid).is_err(), "{invalid}");
    }
    for (kind, prefix) in [
        (sql::Constraint::Primary, "!P"),
        (sql::Constraint::Unique, "!U"),
    ] {
        let fields = [sql::Field {
            name: "k".into(),
            ty: sql::Type::Int4,
        }];
        let seq = sql::Sequence {
            identity: Some((0, false)),
            start: 1,
            step: 1,
            cache: 1,
        };
        let text = unique::descriptor(&fields, Some(seq), Some(kind)).unwrap();
        assert_eq!(text, format!("!@1/1/1/1;{prefix}k"));
        assert!(unique::constraint(&text) == Some(kind));
        assert_eq!(tuple::fields(&text).unwrap(), fields);
        let (decoded, restored) = sequence::decode(&text).unwrap();
        assert_eq!(decoded, fields);
        assert_eq!(restored.identity, seq.identity);
    }
}

#[test]
fn secondary_duplicate_clears_previous_statement_context() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table t(k int primary key)",
        "insert into t values(1)",
        "begin isolation level repeatable read",
        "select k from t",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    assert!(
        session.transaction.isolation == sql::Isolation::RepeatableRead
            && session.transaction.snapshot.is_some()
    );
    session.term = 7;
    session.last_commit = Some((
        ArchiveSource {
            cluster: 2,
            history: 3,
        },
        2,
    ));
    let err = step(&mut core, &mut session, "insert into t values(1)")
        .err()
        .unwrap();
    assert_eq!(err.code, "23505");
    assert_eq!(session.status(), b'E');
    assert!(session.transaction.isolation == sql::Isolation::ReadCommitted);
    assert!(session.transaction.snapshot.is_none());
    assert!(session.last_commit.is_none());
    assert_eq!(session.term, 0);
}

#[test]
fn unique_grant_round_trip_requests_only_the_bound_key() {
    let mut core = Core::default();
    let mut session = Session::default();
    let ddl = step(&mut core, &mut session, "create table t(k int unique)").unwrap();
    assert!(ddl.unique_keys().is_empty());
    let insert = sql::Query::from("insert into t values (41)").with_lock_grant();
    let pending = core.decide(&session, insert.clone(), core.applied + 1);
    assert!(pending.proposal.is_none());
    let request = pending.reply.unwrap();
    assert_eq!(request.unique_keys(), &[(0, 41)]);
    let granted = core.decide(
        &session,
        insert.with_unique_grants(request),
        core.applied + 1,
    );
    assert!(granted.proposal.is_some());
    assert!(granted.reply.unwrap().unique_keys().is_empty());
}

#[test]
fn primary_point_counts_heap_visits_including_bind() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(
        &mut core,
        &mut session,
        "create table t(k int primary key, v text)",
    )
    .unwrap();
    for k in 0..80 {
        step(
            &mut core,
            &mut session,
            &format!("insert into t values({k},'{}')", "a".repeat(300)),
        )
        .unwrap();
    }
    let accesses = || core.heap.lock().unwrap().pages.accesses();
    for (key, expected) in [(0, Some(0)), (79, Some(79)), (80, None)] {
        let before = accesses();
        let mut set = core
            .decide(
                &session,
                format!("select k from t where {key}=k").as_str(),
                core.applied + 1,
            )
            .reply
            .unwrap();
        assert!(set.is_point() && set.is_scan());
        let mut rows = [vec![]];
        let n = usize::from(expected.is_some());
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(n));
        if let Some(k) = expected {
            assert_eq!(rows[0], [sql::Scalar::Integer(k)]);
        }
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(0));
        assert_eq!(set.tag, format!("SELECT {n}"));
        assert_eq!(accesses() - before, n as u64);
        let before = accesses();
        let scan = core
            .decide(
                &session,
                format!("select k from t where k+0={key}").as_str(),
                core.applied + 1,
            )
            .reply
            .unwrap();
        assert!(!scan.is_point());
        assert_eq!(scan.collect_rows(), expected.map(|k| k as i32).as_slice());
        assert!(accesses() - before > 5);
    }
}

#[test]
fn primary_point_freezes_visible_versions_and_rechecks_keys() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    let query = "select v from t where k=1";
    for sql in [
        "create table t(k int primary key,v int)",
        "insert into t values(1,2)",
        "begin isolation level repeatable read",
    ] {
        step(&mut core, &mut a, sql).unwrap();
    }
    let old = step(&mut core, &mut a, query).unwrap();
    assert!(old.is_point());
    step(&mut core, &mut b, "update t set k=3,v=4").unwrap();
    assert_eq!(old.collect_rows(), [2]);
    assert_eq!(step(&mut core, &mut a, query).unwrap().collect_rows(), [2]);
    let changed = step(&mut core, &mut b, query).unwrap();
    assert!(changed.is_point() && changed.collect_rows().is_empty());
    step(&mut core, &mut b, "insert into t values(1,5)").unwrap();
    let reused = step(&mut core, &mut b, query).unwrap();
    assert!(!reused.is_point());
    assert_eq!(reused.collect_rows(), [5]);
    assert_eq!(step(&mut core, &mut a, query).unwrap().collect_rows(), [2]);
    step(&mut core, &mut a, "commit").unwrap();
    for sql in [
        "select v from t where k>1",
        "select v from t where k=3 limit 0",
        "select v from t where k=3 order by v",
        "select k,count(*) from t where k=3 group by k",
    ] {
        assert!(!step(&mut core, &mut a, sql).unwrap().is_point(), "{sql}");
    }
}

#[test]
fn primary_point_overflow_falls_back_to_recheck() {
    let mut index = super::super::secondary::Secondary::default();
    index.append(1, 0, vec![Some(1)]);
    index.fill_budget(10);
    index.record((1, 0), Some(2));
    index.record((1, 0), Some(4));
    assert_eq!(index.point(&[1], 1), Some(Some((1, 0))));
    for key in [2, 3, 4] {
        assert_eq!(index.point(&[1], key), None);
    }
    assert_eq!(index.point(&[1], 5), Some(None));
    assert_eq!(index.point(&[1, 2], 1), None);
}

#[test]
fn primary_point_distinguishes_uncommitted_inserts_and_deletes() {
    let mut core = Core::default();
    let mut writer = Session::default();
    let mut reader = Session::default();
    let query = "select k from t where k=1";
    for sql in [
        "create table t(k int primary key)",
        "begin",
        "insert into t values(1)",
    ] {
        step(&mut core, &mut writer, sql).unwrap();
    }
    let hidden = step(&mut core, &mut reader, query).unwrap();
    assert!(hidden.is_point());
    assert_eq!(
        step(&mut core, &mut writer, query).unwrap().collect_rows(),
        [1]
    );
    step(&mut core, &mut writer, "commit").unwrap();
    assert!(hidden.collect_rows().is_empty());
    step(&mut core, &mut writer, "begin").unwrap();
    step(&mut core, &mut writer, "delete from t").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, query).unwrap().collect_rows(),
        [1]
    );
    assert!(
        step(&mut core, &mut writer, query)
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    step(&mut core, &mut writer, "rollback").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, query).unwrap().collect_rows(),
        [1]
    );
}
