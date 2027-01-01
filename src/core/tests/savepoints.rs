use super::*;

#[test]
fn savepoint_checkpoint_preserves_catalog_and_visibility() {
    let mut core = Core::default();
    let mut tx = Session::default();
    for sql in [
        "begin",
        "savepoint start_here",
        "create table t(v int primary key)",
        "insert into t values(1)",
        "savepoint inner_s",
        "alter table t rename to u",
        "insert into u values(2)",
        "update u set v=3 where v=1",
    ] {
        step(&mut core, &mut tx, sql).unwrap();
    }
    let image = core.checkpoint(u64::MAX).unwrap();
    core = Core::restore(core.applied, &image).unwrap();
    step(&mut core, &mut tx, "rollback to inner_s").unwrap();
    assert_eq!(rows(&core, &tx), [1]);
    step(&mut core, &mut tx, "insert into t values(3)").unwrap();
    assert_eq!(rows(&core, &tx), [1, 3]);
    step(&mut core, &mut tx, "rollback to start_here").unwrap();
    assert_eq!(
        step(&mut core, &mut tx, "select * from t")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    for sql in [
        "rollback to start_here",
        "create table t(v int primary key)",
        "insert into t values(4)",
        "commit",
    ] {
        step(&mut core, &mut tx, sql).unwrap();
    }
    let image = core.checkpoint(u64::MAX).unwrap();
    core = Core::restore(core.applied, &image).unwrap();
    assert_eq!(rows(&core, &tx), [4]);
}

#[test]
fn savepoint_validates_boundary_and_settings() {
    let unsupported = sql::parse("prepare transaction 'hold'").err().unwrap();
    assert_eq!(unsupported.code, "0A000");
    assert_eq!(
        unsupported.message,
        "prepared transactions are not supported"
    );
    let mut core = Core::default();
    let mut tx = Session::default();
    let mut other = Session::default();
    for s in [&mut tx, &mut other] {
        step(&mut core, s, "begin").unwrap();
        step(&mut core, s, "savepoint s").unwrap();
    }
    for (writer, cut) in [(0, 0), (4, 0), (1, 2), (2, 1), (1, 3)] {
        assert!(
            core.apply_committed(3, &Command::Mark(writer, cut).encode())
                .is_err()
        );
    }
    assert!(redo::decode(&[1, 6]).is_err());
    for sql in [
        "set local lock_timeout='10ms'",
        "savepoint t",
        "set local lock_timeout='20ms'",
    ] {
        step(&mut core, &mut tx, sql).unwrap();
    }
    assert_eq!(tx.lock_timeout(), 20);
    assert_eq!(
        step(&mut core, &mut tx, "release missing")
            .err()
            .unwrap()
            .code,
        "3B001"
    );
    assert_eq!(
        step(&mut core, &mut tx, "savepoint z").err().unwrap().code,
        "25P02"
    );
    step(&mut core, &mut tx, "rollback work to savepoint t").unwrap();
    assert_eq!(tx.lock_timeout(), 10);
    for _ in 2..16 {
        step(&mut core, &mut tx, "savepoint x").unwrap();
    }
    assert_eq!(
        step(&mut core, &mut tx, "savepoint x").err().unwrap().code,
        "54000"
    );
    step(&mut core, &mut tx, "rollback transaction to s").unwrap();
    assert_eq!(tx.lock_timeout(), 0);
    assert_eq!(tx.savepoint_depth(), 1);
    step(&mut core, &mut tx, "commit").unwrap();
    assert_eq!(tx.savepoint_depth(), 0);
}

#[hegel::test]
fn savepoint_history(tc: TestCase) {
    // Independent model copies visible values at each savepoint.
    let mut core = Core::default();
    let mut tx = Session::default();
    let mut expected = Vec::new();
    let mut saved = Vec::new();
    step(&mut core, &mut tx, "create table t(v int primary key)").unwrap();
    step(&mut core, &mut tx, "begin").unwrap();
    let actions = tc.draw(gs::vecs(gs::integers::<u8>().max_value(5)).max_size(32));
    for (i, action) in actions.into_iter().enumerate() {
        let sql = match action {
            0 if saved.len() < 16 => {
                saved.push(expected.clone());
                "savepoint s".to_owned()
            }
            1 if !saved.is_empty() => {
                expected = saved.last().unwrap().clone();
                "rollback to s".to_owned()
            }
            2 if !saved.is_empty() => {
                saved.pop();
                "release s".to_owned()
            }
            3 if !expected.is_empty() => {
                let key = expected.pop().unwrap();
                format!("delete from t where v={key}")
            }
            4 => {
                let image = core.checkpoint(u64::MAX).unwrap();
                core = Core::restore(core.applied, &image).unwrap();
                "select 1".to_owned()
            }
            _ => {
                expected.push(i as i32);
                format!("insert into t values({i})")
            }
        };
        step(&mut core, &mut tx, &sql).unwrap();
        assert_eq!(rows(&core, &tx), expected);
        assert!(rows(&core, &Session::default()).is_empty());
    }
    step(&mut core, &mut tx, "commit").unwrap();
    assert_eq!(rows(&core, &Session::default()), expected);
}

#[test]
fn key_share_rechecks_only_locked_homes_and_rejects_stale_snapshots() {
    for repeatable in [false, true] {
        let mut core = Core::default();
        let mut reader = Session::default();
        let mut writer = Session::default();
        step(
            &mut core,
            &mut writer,
            "create table t(k int primary key,v int)",
        )
        .unwrap();
        step(&mut core, &mut writer, "insert into t values(1,7)").unwrap();
        step(&mut core, &mut writer, "insert into t values(2,8)").unwrap();
        let begin = if repeatable {
            "begin isolation level repeatable read"
        } else {
            "begin"
        };
        step(&mut core, &mut reader, begin).unwrap();
        let query = sql::Query::from("select v from t where k=1 for key share");
        assert!(query.snapshot_bytes() > 0);
        let Some(sql::Action::KeyShare(name, probe)) = query.lock_action(true) else {
            panic!()
        };
        assert_eq!(name, "t");
        let d = core.decide(&reader, probe, core.applied + 1);
        assert!(d.proposal.is_none());
        let homes = d.reply.unwrap();
        assert_eq!(homes.row_mode(), sql::Mode::RowShare);
        assert_eq!(homes.update_homes().len(), 1);
        step(&mut core, &mut writer, "delete from t where k=1").unwrap();
        step(&mut core, &mut writer, "insert into t values(1,9)").unwrap();
        let current = core.decide(&d.session, query.recheck(homes), core.applied + 1);
        assert!(current.proposal.is_none());
        if repeatable {
            assert_eq!(current.reply.err().unwrap().code, "40001");
        } else {
            assert!(current.reply.unwrap().collect_rows().is_empty());
        }
    }
}

#[test]
fn key_share_admission_and_writer_modes() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create table t(label text,k int unique,v int)",
    )
    .unwrap();
    step(&mut core, &mut s, "insert into t values('a',1,7)").unwrap();
    for (q, mode) in [
        ("update t set k=2", sql::Mode::Exclusive),
        ("delete from t", sql::Mode::Exclusive),
        ("update t set label='b'", sql::Mode::ShareUpdateExclusive),
        ("update t set v=2", sql::Mode::ShareUpdateExclusive),
    ] {
        let Some(sql::Action::Update(_, probe)) = sql::Query::from(q).lock_action(true) else {
            panic!()
        };
        let selection = core.decide(&s, probe, core.applied + 1).reply.unwrap();
        assert_eq!(selection.row_mode(), mode);
        assert_eq!(selection.update_homes().len(), 1);
    }
    let q = "select * from t for key share";
    for (session, code) in [(Session::default(), "0A000"), (Session::replica(), "25006")] {
        assert_eq!(
            core.decide(&session, q, core.applied + 1)
                .reply
                .err()
                .unwrap()
                .code,
            code
        );
    }
    for sql in [
        "select * from t limit 1 for key share",
        "select 1 for key share",
        "select k from t group by k for key share",
    ] {
        assert_eq!(sql::parse(sql).err().unwrap().code, "0A000");
    }
}

#[test]
fn savepoint_checkpoint_rejects_spurious_update_header() {
    let mut core = Core::default();
    let mut tx = Session::default();
    step(&mut core, &mut tx, "begin").unwrap();
    step(&mut core, &mut tx, "savepoint s").unwrap();
    let image = core.checkpoint(u64::MAX).unwrap();
    assert!(Core::restore(core.applied, &image).is_ok());
    let mut invalid = b"VECU".to_vec();
    invalid.extend(image);
    assert!(Core::restore(core.applied, &invalid).is_err());
}

#[test]
fn savepoint_survives_snapshot_pressure_but_expires_with_writer() {
    let mut core = Core::default();
    let mut tx = Session::default();
    step(&mut core, &mut tx, "create table t(v int)").unwrap();
    step(&mut core, &mut tx, "begin isolation level repeatable read").unwrap();
    step(&mut core, &mut tx, "savepoint s").unwrap();
    let pins: Vec<_> = (0..128)
        .map(|_| core.heap.lock().unwrap().pin_snapshot(&core).unwrap())
        .collect();
    assert_eq!(
        step(&mut core, &mut tx, "select * from t")
            .err()
            .unwrap()
            .code,
        "53300"
    );
    assert_eq!(tx.status(), b'E');
    drop(pins);
    step(&mut core, &mut tx, "rollback to s").unwrap();
    assert!(
        step(&mut core, &mut tx, "select * from t")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    step(
        &mut core,
        &mut Session::default(),
        "insert into t values(3)",
    )
    .unwrap();
    assert_eq!(
        step(&mut core, &mut tx, "select * from missing")
            .err()
            .unwrap()
            .code,
        "42P01"
    );
    step(&mut core, &mut tx, "rollback to s").unwrap();
    assert!(rows(&core, &tx).is_empty());
    tx.last_commit = Some((
        ArchiveSource {
            cluster: 2,
            history: 3,
        },
        core.applied,
    ));
    core.abort_open();
    assert_eq!(
        step(&mut core, &mut tx, "rollback to s")
            .err()
            .unwrap()
            .code,
        "08003"
    );
    assert!(tx.last_commit.is_none());
    assert_eq!(tx.savepoint_depth(), 0);
}

#[test]
fn savepoint_checkpoint_rejects_foreign_or_future_writer() {
    // The catalog follows the full outcome table during restore. Even
    // an existing writer cannot own an earlier marker or outlive commit.
    let mut heap = Heap::default();
    heap.transactions.outcomes.insert(2, Outcome::Committed(4));
    for (lsn, writer) in [(1, 2), (4, 2), (5, 2), (3, 1)] {
        assert_eq!(
            heap.mark(lsn, writer, 0, true),
            Err("invalid savepoint writer")
        );
    }
    assert!(heap.catalog.records.is_empty());
    heap.mark(3, 2, 0, true).unwrap();
    assert_eq!(heap.transactions.markers.owner(3), Some(2));
}

#[test]
fn savepoint_names_require_identifiers() {
    for command in ["savepoint", "release", "rollback to"] {
        for name in ["42", "'literal'"] {
            assert!(sql::parse(&format!("{command} {name}")).is_err());
        }
    }
}

#[test]
fn quoted_savepoint_names_round_trip_through_error_cleanup() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "begin").unwrap();
    for name in ["_pg3_1".to_owned(), "x".repeat(63), "A\";--π".into()] {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        step(&mut core, &mut session, &format!("savepoint {quoted}")).unwrap();
        session.fail();
        let cleanup = session.failed_rollback().unwrap();
        assert!(matches!(cleanup.phase, sql::Phase::AbortFailed));
        assert_eq!(cleanup.sql.as_ref(), format!("ROLLBACK TO {quoted}"));
        step(&mut core, &mut session, &cleanup.sql).unwrap();
        let release = if name.starts_with('_') { name } else { quoted };
        step(&mut core, &mut session, &format!("release {release}")).unwrap();
    }
    for name in ["x".repeat(64), format!("\"{}\"", "x".repeat(64))] {
        assert!(sql::parse(&format!("savepoint {name}")).is_err());
    }
}
