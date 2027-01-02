use super::*;

#[test]
fn checkpoint_preserves_mixed_slot_owners() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t (v int)").unwrap();
    for (value, outcome) in [(1, "commit"), (2, "rollback"), (10, "")] {
        step(&mut core, &mut session, "begin").unwrap();
        step(
            &mut core,
            &mut session,
            &format!("insert into t values ({value})"),
        )
        .unwrap();
        if !outcome.is_empty() {
            step(&mut core, &mut session, outcome).unwrap();
        }
    }
    let bytes = core.checkpoint(u64::MAX).unwrap();
    assert!(core.checkpoint(bytes.len() as u64 - 1).is_err());
    let position = core.applied;
    drop(core);
    for outcome in ["commit", "rollback"] {
        let mut restored = Core::restore(position, &bytes).unwrap();
        assert_eq!(restored.checkpoint(bytes.len() as u64).unwrap(), bytes);
        let mut writer = Session {
            transaction: Transaction {
                state: State::Active(restored.first_open()),
                ..Default::default()
            },
            ..Session::default()
        };
        step(&mut restored, &mut writer, "insert into t values (20)").unwrap();
        assert_eq!(rows(&restored, &Session::default()), [1]);
        step(&mut restored, &mut writer, outcome).unwrap();
        let expected = if outcome == "commit" {
            vec![1, 10, 20]
        } else {
            vec![1]
        };
        assert_eq!(rows(&restored, &Session::default()), expected);
    }
}

#[test]
fn checkpoint_validates_page_order_and_slot_references() {
    let mut core = Core::default();
    for db in [2, 0, 1] {
        let mut writer = Session::new(DatabaseId(db));
        step(&mut core, &mut writer, "create table t (v int)").unwrap();
        step(&mut core, &mut writer, "begin").unwrap();
        step(
            &mut core,
            &mut writer,
            &format!("insert into t values ({db})"),
        )
        .unwrap();
        step(&mut core, &mut writer, "commit").unwrap();
    }
    let bytes = core.checkpoint(u64::MAX).unwrap();
    let restore = |image: &[u8]| Core::restore(core.applied, image);
    let restored = restore(&bytes).unwrap();
    for db in 0..3 {
        assert_eq!(rows(&restored, &Session::new(DatabaseId(db))), [db as i32]);
    }
    for end in [0, 35, 36 + SIZE, bytes.len() - 1] {
        assert!(restore(&bytes[..end]).is_err());
    }
    // Damage the version, first page ID, and each field of the final owner record.
    for offset in [
        3,
        36 + 10,
        bytes.len() - 24,
        bytes.len() - 16,
        bytes.len() - 8,
    ] {
        let mut bad = bytes.clone();
        bad[offset] = 255;
        assert!(restore(&bad).is_err());
    }
}

#[test]
fn checkpoint_preserves_time_floor_and_later_proof_is_validated() {
    let mut core = Core::default();
    let session = Session::default();
    let create = core
        .decide(&session, "create table t (v int)", 1)
        .proposal
        .unwrap();
    let timed = redo::stamp(create, 0, 100, false);
    core.apply_committed(1, &timed).unwrap();
    let floor = core.last_time;
    assert!(floor > 0);
    let mut restored = Core::restore(1, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(restored.last_time, floor);
    let insert = restored
        .decide(&session, "insert into t values (1)", 2)
        .proposal
        .unwrap();
    assert!(restored.apply_committed(2, &insert).is_err());
    let mut record = redo::stamp(insert, floor, 10, false);
    record[1..9].copy_from_slice(&(floor - 1).to_le_bytes());
    assert!(restored.apply_committed(2, &record).is_err());
    let unknown = redo::stamp(outcome(1, true), floor, floor + 1, false);
    assert!(restored.apply_through(2, &unknown, Some(floor)).is_err());
    record[1..9].copy_from_slice(&(floor + 1).to_le_bytes());
    assert!(!restored.apply_through(2, &record, Some(floor)).unwrap());
    assert_eq!(restored.applied, 1);
    assert_eq!(restored.last_time, floor);
    assert!(rows(&restored, &session).is_empty());
}

#[test]
fn legacy_base_accepts_first_timed_write() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t (v int)").unwrap();
    let image = core.checkpoint(u64::MAX).unwrap();
    let legacy = [b"VEC1".as_slice(), &image[12..]].concat();
    let mut restored = Core::restore(1, &legacy).unwrap();
    assert_eq!(restored.last_time, 0);
    let insert = restored
        .decide(&session, "insert into t values (1)", 2)
        .proposal
        .unwrap();
    restored
        .apply_committed(2, &redo::stamp(insert, 0, 42, false))
        .unwrap();
    assert_eq!(restored.last_time, 42);
    assert_eq!(rows(&restored, &session), [1]);
}

#[test]
fn reject_invalid_fence_labels_and_lengths() {
    let mut core = Core::default();
    let mut image = core.checkpoint(u64::MAX).unwrap();
    image[..4].copy_from_slice(b"VEC3");
    for time in [0, u64::MAX] {
        assert!(core.apply_committed(1, &redo::fence(time)).is_err());
        image[4..12].copy_from_slice(&time.to_le_bytes());
        assert!(Core::restore(0, &image).is_err());
    }
    let mut record = redo::fence(1);
    assert!(core.apply_committed(1, &record[..8]).is_err());
    record.push(0);
    assert!(core.apply_committed(1, &record).is_err());
}

#[test]
fn rejected_extensions_leave_the_catalog_unchanged() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "CREATE TABLE t(v int)").unwrap();
    let before = core.heap.lock().unwrap().tables.clone();
    for sql in [
        "CREATE EXTENSION third_party_fixture",
        "CREATE EXTENSION IF NOT EXISTS third_party_fixture",
    ] {
        step(&mut core, &mut session, "BEGIN").unwrap();
        let decision = core.decide(&session, sql, core.applied + 1);
        assert!(decision.proposal.is_none());
        assert_eq!(decision.reply.err().unwrap().code, "0A000");
        session = decision.session;
        assert_eq!(session.status(), b'E');
        step(&mut core, &mut session, "ROLLBACK").unwrap();
        assert!(core.heap.lock().unwrap().tables == before);
    }
}

#[test]
fn finish_writer_validates_without_consuming_the_reservation() {
    for commit in [false, true] {
        let mut transactions = Transactions::default();
        transactions.begin(1);
        transactions.finish(1, commit, 2, true).unwrap();
        assert!(transactions.open.contains(&1));
        assert!(transactions.outcomes[&1] == Outcome::Open);
        transactions.finish(1, commit, 2, false).unwrap();
        assert!(!transactions.open.contains(&1));
        let expected = if commit {
            Outcome::Committed(2)
        } else {
            Outcome::Aborted
        };
        assert!(transactions.outcomes[&1] == expected);
        assert!(transactions.finish(1, commit, 3, false).is_err());
    }
}
