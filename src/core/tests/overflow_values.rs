use super::*;
use sql::Scalar::{Bytea, Text};

fn value(c: &mut Core, s: &mut Session, q: &str) -> sql::Scalar {
    let mut result = step(c, s, q).unwrap();
    let mut buf = [vec![]];
    assert_eq!(result.pull_rows(&mut buf).unwrap(), Some(1));
    buf[0].pop().unwrap()
}

fn restore(c: &Core) -> Core {
    let image = c.checkpoint(c.checkpoint_size()).unwrap();
    assert!(c.checkpoint(image.len() as u64 - 1).is_err());
    let restored = Core::restore(c.applied, &image).unwrap();
    assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
    restored
}

#[test]
fn overflow_snapshot_replacement_reuse_and_rollback() {
    let mut c = Core::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut w = Session::default();
    let mut r = Session::default();
    let text = "aλ".repeat(1800);
    let bytes = "b".repeat(5000);
    step(
        &mut c,
        &mut w,
        "create table t(k int primary key,a text,b bytea)",
    )
    .unwrap();
    step(
        &mut c,
        &mut w,
        &format!("insert into t values(1,'{text}','{bytes}')"),
    )
    .unwrap();
    let old = c.heap.lock().unwrap().overflow.written;
    assert_eq!(old, 10400);
    let change = c
        .decide(&w, "update t set k=2 where k=1", c.applied + 1)
        .proposal
        .unwrap();
    assert!(change.len() < SIZE + 200);
    c.apply_committed(c.applied + 1, &change).unwrap();
    {
        let h = c.heap.lock().unwrap();
        assert_eq!(h.overflow.reads.get(), 0);
        assert_eq!(h.overflow.written, old);
    }
    let point = "select a from t where k=2";
    step(&mut c, &mut r, "begin isolation level repeatable read").unwrap();
    assert_eq!(value(&mut c, &mut r, point), Text(text.clone()));
    let mut delayed = step(&mut c, &mut w, "select b from t").unwrap();
    for ch in ['c', 'd', 'e'] {
        let q = format!(
            "update t set a='{}',b='{}'",
            ch.to_string().repeat(5000),
            ch.to_string().repeat(5000)
        );
        step(&mut c, &mut w, &q).unwrap();
        assert_eq!(value(&mut c, &mut r, point), Text(text.clone()));
    }
    let mut buf = [vec![]];
    assert_eq!(delayed.pull_rows(&mut buf).unwrap(), Some(1));
    assert_eq!(buf[0], [Bytea(bytes.into_bytes())]);
    drop(delayed);
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 40400);
    step(&mut c, &mut r, "commit").unwrap();
    step(&mut c, &mut w, "update t set k=k+1").unwrap();
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 10000);
    let mut c = restore(&c);
    let a = "select a from t";
    assert_eq!(value(&mut c, &mut w, a), Text("e".repeat(5000)));
    step(&mut c, &mut w, "begin").unwrap();
    step(&mut c, &mut w, "savepoint s").unwrap();
    step(&mut c, &mut w, &format!("update t set a='{text}'")).unwrap();
    assert_eq!(value(&mut c, &mut w, a), Text(text));
    step(&mut c, &mut w, "rollback to s").unwrap();
    assert_eq!(value(&mut c, &mut w, a), Text("e".repeat(5000)));
    step(&mut c, &mut w, "commit").unwrap();
    step(&mut c, &mut w, "update t set k=k+1").unwrap();
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 10000);
    let mut c = restore(&c);
    assert_eq!(
        value(&mut c, &mut w, "select b from t where k=4"),
        Bytea(vec![b'e'; 5000])
    );
}

#[test]
fn overflow_rejects_malformed_records_before_installing_payloads() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(x text)").unwrap();
    let q = format!("insert into t values('{}')", "w".repeat(5000));
    let data = c.decide(&s, q.as_str(), 2).proposal.unwrap();
    for n in [1, 9, 10, 11, 12, 1000, data.len() - 1] {
        assert!(c.apply_committed(2, &data[..n]).is_err());
    }
    for (at, b) in [
        (1, 2),
        (9, 2),
        (11, 0),
        (12, 255),
        (data.len() - 11, 1),
        (data.len() - 3, 3),
        (data.len() - 1, 0),
    ] {
        let mut bad = data.clone();
        bad[at] = b;
        assert!(c.apply_committed(2, &bad).is_err(), "{at}");
        assert_eq!(c.applied, 1);
        assert_eq!(c.heap.lock().unwrap().overflow.bytes, 0);
    }
    c.apply_committed(2, &data).unwrap();
    let image = c.checkpoint(u64::MAX).unwrap();
    for at in [4, 12, 20, 22, 23] {
        let mut bad = image.clone();
        bad[at] = 255;
        assert!(Core::restore(2, &bad).is_err(), "{at}");
    }
    assert!(Core::restore(2, &image[5023..]).is_err());
    let mut c = restore(&c);
    let q = format!(
        "update t set x='{}' where x='{}'",
        "j".repeat(5000),
        "w".repeat(5000)
    );
    step(&mut c, &mut s, &q).unwrap();
    assert_eq!(
        value(&mut c, &mut s, "select x from t"),
        Text("j".repeat(5000))
    );
}

#[test]
fn overflow_collation_and_projection_materialize_the_right_value() {
    let mut c = Core::default();
    let mut s = Session::default();
    let wide = "X".repeat(4200);
    step(
        &mut c,
        &mut s,
        "create table t(v text collate vedb_ascii unique)",
    )
    .unwrap();
    step(&mut c, &mut s, &format!("insert into t values('{wide}')")).unwrap();
    step(&mut c, &mut s, "alter table t upgrade collation").unwrap();
    step(&mut c, &mut s, "alter table t validate collation").unwrap();
    assert_eq!(
        step(
            &mut c,
            &mut s,
            &format!("insert into t values('{}')", wide.to_lowercase())
        )
        .err()
        .unwrap()
        .code,
        "23505"
    );
    let new = "Y".repeat(4500);
    step(&mut c, &mut s, &format!("update t set v='{new}'")).unwrap();
    assert_eq!(
        value(&mut c, &mut s, "select v from t where v>'x'"),
        Text(new)
    );
    step(&mut c, &mut s, "create table u(a text,b text)").unwrap();
    step(
        &mut c,
        &mut s,
        &format!("insert into u values('{wide}',null)"),
    )
    .unwrap();
    step(&mut c, &mut s, "update u set b=a").unwrap();
    assert_eq!(value(&mut c, &mut s, "select b from u"), Text(wide.clone()));
    assert_eq!(value(&mut c, &mut s, "select a from u"), Text(wide));
}

#[test]
fn overflow_follower_cancels_only_after_reclamation() {
    let mut c = Core::default();
    let mut w = Session::default();
    step(&mut c, &mut w, "create table t(v text)").unwrap();
    step(
        &mut c,
        &mut w,
        &format!("insert into t values('{}')", "a".repeat(4500)),
    )
    .unwrap();
    let mut replica = restore(&c);
    let mut r = Session::replica();
    let mut delayed = step(&mut replica, &mut r, "select v from t").unwrap();
    let mut other = step(&mut replica, &mut r, "select v from t").unwrap();
    let mut row = [vec![]];
    for q in ["update t set v='b'", "update t set v='c'"] {
        let at = c.applied + 1;
        let change = c.decide(&w, q, at).proposal.unwrap();
        c.apply_committed(at, &change).unwrap();
        replica.apply_committed(at, &change).unwrap();
        if at == 3 {
            assert_eq!(other.pull_rows(&mut row).unwrap(), Some(1));
            assert_eq!(row[0], [Text("a".repeat(4500))]);
        }
    }
    assert_eq!(delayed.pull_rows(&mut row).unwrap_err().code, "40001");
    assert_eq!(
        replica.checkpoint(u64::MAX).unwrap(),
        c.checkpoint(u64::MAX).unwrap()
    );
}

#[test]
fn overflow_batch_undoes_partial_staging_at_the_record_limit() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(a text,b text)").unwrap();
    for _ in 0..2 {
        step(&mut c, &mut s, "insert into t values('a','b')").unwrap();
    }
    // The second row's first field fits. Its second field requires a
    // new record, so both new payloads must move to the next batch.
    let q = sql::Query::from(&format!(
        "update t set a='{}',b='{}'",
        "a".repeat(4096),
        "b".repeat(4096)
    ));
    let Some(sql::Action::Update(_, probe)) = q.lock_action(false) else {
        panic!()
    };
    let mut batch = c.decide(&s, probe, c.applied + 1).reply.unwrap();
    for n in 1..=2 {
        let at = c.applied + 1;
        let decision = c.decide(&s, q.clone().update_batch(batch), at);
        batch = decision.reply.unwrap();
        assert_eq!(batch.has_update_candidates(), n == 1);
        assert_eq!(batch.tag, format!("UPDATE {n}"));
        c.apply_committed(at, &decision.proposal.unwrap()).unwrap();
        s = decision.session;
        assert_eq!(c.heap.lock().unwrap().overflow.bytes, n * 8192);
        c = restore(&c);
    }
    assert_eq!(
        value(&mut c, &mut Session::default(), "select b from t"),
        Text("b".into())
    );
    step(&mut c, &mut s, "commit").unwrap();
    assert_eq!(
        value(&mut c, &mut s, "select b from t"),
        Text("b".repeat(4096))
    );
}

#[test]
fn overflow_combined_width_projection_and_restored_undo() {
    let mut c = Core::default();
    let mut s = Session::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let a = "a".repeat(2500);
    let b = "b".repeat(2500);
    step(
        &mut c,
        &mut s,
        "create table t(k int primary key,a text,b text)",
    )
    .unwrap();
    step(
        &mut c,
        &mut s,
        &format!("insert into t values(1,'{a}','{b}')"),
    )
    .unwrap();
    let mut c = restore(&c);
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 2500);
    for q in ["select k from t", "select k from t where k=1"] {
        assert_eq!(value(&mut c, &mut s, q), sql::Scalar::Integer(1));
    }
    step(&mut c, &mut s, "update t set k=2").unwrap();
    assert_eq!(c.heap.lock().unwrap().overflow.reads.get(), 0);
    assert_eq!(c.heap.lock().unwrap().overflow.written, 0);
    let old = c.applied;
    let mut r = Session::default();
    let mut pin = step(&mut c, &mut r, "select a from t").unwrap();
    step(&mut c, &mut s, &format!("update t set a='{b}'")).unwrap();
    let mut restored = restore(&c);
    {
        let mut h = restored.heap.lock().unwrap();
        let (page, slot) = h.version((0, 0), None, old, old).unwrap();
        let p = h.pages.pin(DatabaseId::default(), page, true).unwrap();
        let f = tuple::fields(name(&p, 74).unwrap()).unwrap();
        assert_eq!(h.overflow.row(&p, slot, &f).unwrap()[1], Text(a.clone()));
    }
    let mut row = [vec![]];
    assert_eq!(pin.pull_rows(&mut row).unwrap(), Some(1));
    assert_eq!(row[0], [Text(a)]);
    assert_eq!(
        value(&mut restored, &mut s, "select a from t where b=a"),
        Text(b)
    );
}

#[test]
fn overflow_pinned_churn_sweeps_in_windows_and_resumes_at_capacity() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k int,v text)").unwrap();
    step(
        &mut c,
        &mut s,
        &format!("insert into t values(0,'{}')", "x".repeat(8191)),
    )
    .unwrap();
    let pin = step(&mut c, &mut s, "select v from t").unwrap();
    for _ in 0..300 {
        step(&mut c, &mut s, "update t set k=k+1").unwrap();
    }
    let q = format!("update t set v='{}'", "z".repeat(12288));
    for _ in 0..681 {
        step(&mut c, &mut s, &q).unwrap();
    }
    let extra = format!("update t set v='{}'", "y".repeat(4097));
    step(
        &mut c,
        &mut s,
        &format!("update t set v='{}'", "y".repeat(8193)),
    )
    .unwrap();
    assert_eq!(step(&mut c, &mut s, &extra).err().unwrap().code, "54000");
    step(
        &mut c,
        &mut s,
        &format!("update t set v='{}'", "y".repeat(4096)),
    )
    .unwrap();
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 8 * 1024 * 1024);
    drop(pin);
    step(&mut c, &mut s, "update t set k=1").unwrap();
    assert!(c.heap.lock().unwrap().overflow.bytes > 4096);
    let mut c = restore(&c);
    for _ in 0..12 {
        step(&mut c, &mut s, "update t set k=1").unwrap();
    }
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 4096);
    step(&mut c, &mut s, &q).unwrap();
}

#[test]
fn overflow_sort_and_group_dependencies_use_input_slots() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k int,v text)").unwrap();
    for (k, v) in [(1, "z"), (2, "a")] {
        step(
            &mut c,
            &mut s,
            &format!("insert into t values({k},'{}')", v.repeat(5000)),
        )
        .unwrap();
    }
    let mut query = |q: &str, reads| {
        let rows = step(&mut c, &mut s, q).unwrap().collect_rows();
        assert_eq!(c.heap.lock().unwrap().overflow.reads.get(), reads, "{q}");
        rows
    };
    assert_eq!(query("select k from t group by k order by k", 0), [1, 2]);
    assert_eq!(query("select k from t order by v", 2), [2, 1]);
    assert_eq!(query("select count(v) from t group by k", 4), [1, 1]);
    assert_eq!(query("select count(*) from t group by v", 6), [1, 1]);
}

#[test]
fn overflow_delete_and_sweep_before_drop_releases_payloads() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table helper(k int)").unwrap();
    step(&mut c, &mut s, "insert into helper values(0)").unwrap();
    for cleanup in [true, false] {
        step(&mut c, &mut s, "create table t(v text)").unwrap();
        step(
            &mut c,
            &mut s,
            &format!("insert into t values('{}')", "a".repeat(5000)),
        )
        .unwrap();
        if cleanup {
            step(&mut c, &mut s, "delete from t").unwrap();
            step(&mut c, &mut s, "update helper set k=k+1").unwrap();
            assert_eq!(c.heap.lock().unwrap().overflow.bytes, 0);
        }
        step(&mut c, &mut s, "drop table t").unwrap();
        step(&mut c, &mut s, "update helper set k=k+1").unwrap();
        c = restore(&c);
        assert_eq!(
            c.heap.lock().unwrap().overflow.bytes,
            if cleanup { 0 } else { 5000 }
        );
    }
}

#[test]
fn first_row_overflow_failure_reports_the_storage_limit_without_a_partial_batch() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(a text,b text)").unwrap();
    let previous = "x".repeat(8192);
    step(
        &mut c,
        &mut s,
        &format!("insert into t values('{previous}',null)"),
    )
    .unwrap();
    let before = c.checkpoint(u64::MAX).unwrap();
    let err = step(
        &mut c,
        &mut s,
        &format!("update t set b='{}'", "b".repeat(4097)),
    )
    .err()
    .unwrap();
    assert_eq!(
        (err.code, err.message),
        ("54000", "overflow storage limit exceeded")
    );
    assert_eq!(c.checkpoint(u64::MAX).unwrap(), before);
    step(
        &mut c,
        &mut s,
        &format!("update t set b='{}'", "b".repeat(4096)),
    )
    .unwrap();
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 12288);
    assert_eq!(
        value(&mut restore(&c), &mut s, "select a from t"),
        Text(previous)
    );
}

#[test]
fn exact_tuple_capacity_includes_carried_references_numeric_and_fixed_fields() {
    for extra in [0, 1] {
        let mut c = Core::default();
        let mut s = Session::default();
        step(
            &mut c,
            &mut s,
            "create table t(k int,n numeric,a text,b text,c text)",
        )
        .unwrap();
        // Bitmap, int4, numeric, reference and two variable-width prefixes
        // occupy 1 + 4 + 6 + 13 + 4 = 28 of 3956 bytes.
        let a = "a".repeat(3073);
        let b = "b".repeat(2000);
        let tail = "c".repeat(1928 + extra);
        step(
            &mut c,
            &mut s,
            &format!("insert into t values(1,1234,'{a}','{b}','{tail}')"),
        )
        .unwrap();
        let bytes = 3073 + extra * 2000;
        assert_eq!(c.heap.lock().unwrap().overflow.bytes, bytes);
        step(&mut c, &mut s, "update t set k=2").unwrap();
        assert_eq!(c.heap.lock().unwrap().overflow.written, bytes as u64);
        assert_eq!(
            value(&mut restore(&c), &mut s, "select c from t"),
            Text(tail)
        );
    }
}

#[test]
fn overflow_envelope_charges_every_payload_and_rejects_tiny_values() {
    for (lengths, valid) in [
        (vec![11], false),
        (vec![12], true),
        (vec![12288], true),
        (vec![4096, 4096, 4096], true),
        (vec![4096, 4096, 4097], false),
        (vec![12289], false),
    ] {
        let mut frame = vec![6];
        frame.extend(1u64.to_le_bytes());
        frame.push(lengths.len() as u8);
        for n in lengths {
            frame.extend((n as u16).to_le_bytes());
            frame.resize(frame.len() + n, 0);
        }
        frame.extend(b"tail");
        if valid {
            let (envelope, rest) = overflow::split(&frame).unwrap();
            assert!(envelope.is_some());
            assert_eq!(rest, b"tail");
        } else {
            assert!(overflow::split(&frame).is_err());
        }
    }
    let mut batch = overflow::Staged::new(1);
    for _ in 0..255 {
        batch.push(vec![1; 12]).unwrap();
    }
    assert!(batch.push(vec![1; 12]).is_err());
}

#[test]
fn overflow_checkpoint_checks_creation_order_position_and_owner_slots() {
    fn encoded(keys: &[(u64, u8)], owners: &[(u64, u64)]) -> Vec<u8> {
        let mut data = (keys.len() as u64).to_le_bytes().to_vec();
        for &(generation, ordinal) in keys {
            data.extend(generation.to_le_bytes());
            data.push(ordinal);
            data.extend(12u16.to_le_bytes());
            data.extend([1; 12]);
        }
        data.extend((owners.len() as u64).to_le_bytes());
        data.extend([0; 16]);
        for &(page, slot) in owners {
            data.extend(page.to_le_bytes());
            data.extend(slot.to_le_bytes());
        }
        data
    }
    for (keys, owners, valid) in [
        (vec![(1, 0), (1, 1), (2, 0)], vec![(0, 1), (1, 0)], true),
        (vec![(3, 0)], vec![(0, 1)], false),
        (vec![(1, 0), (1, 0)], vec![(0, 1)], false),
        (vec![(2, 0), (1, 0)], vec![(0, 1)], false),
        (vec![(1, 0)], vec![(0, 1), (0, 1)], false),
    ] {
        let data = encoded(&keys, &owners);
        let mut input = data.as_slice();
        let store = overflow::Store::read(&mut input, 2);
        assert_eq!(store.is_ok(), valid);
        if valid {
            assert!(input.is_empty());
            let mut out = vec![];
            store.unwrap().write(&mut out);
            assert_eq!(&out[4..], data);
        }
    }
}

#[test]
fn overflow_preflight_checks_only_eligible_page_commands_and_slot_bounds() {
    let mut heap = Heap::default();
    let envelope = [6, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    assert!(
        heap.check_overflow(1, &Command::Noop, overflow::split(&envelope).unwrap().0)
            .is_err()
    );
    // The full page validator checks descriptors for legacy and empty
    // pages. This preflight only decodes populated typed images.
    for (count, ok) in [
        (0x8000u16, true),
        (1319, true),
        (1320, false),
        (0x8001, false),
    ] {
        let mut page = [0; SIZE];
        page[8..10].copy_from_slice(&count.to_le_bytes());
        let cmd = Command::Image(DatabaseId::default(), 0, &page, None);
        assert_eq!(heap.check_overflow(1, &cmd, None).is_ok(), ok);
    }
}

#[test]
fn overflow_replay_rejects_missing_envelope_wrong_owner_and_oversized_carried_row() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k int,a text,b text)").unwrap();
    for k in 1..=2 {
        step(
            &mut c,
            &mut s,
            &format!("insert into t values({k},'{}',null)", "x".repeat(8192)),
        )
        .unwrap();
    }
    let at = c.applied + 1;
    let q = format!("update t set b='{}' where k=1", "z".repeat(4096));
    let bytes = c.decide(&s, q.as_str(), at).proposal.unwrap();
    let mut oversized = bytes.clone();
    oversized[10..12].copy_from_slice(&4097u16.to_le_bytes());
    // One home follows the page and the final two tuple bytes are b's length.
    let end = oversized.len() - 10;
    oversized[end - 2..end].copy_from_slice(&4097u16.to_le_bytes());
    oversized.insert(12, b'z');
    assert!(c.apply_committed(at, &oversized).is_err());
    let carried = c
        .decide(&s, "update t set k=3 where k=1", at)
        .proposal
        .unwrap();
    let (_, unwrapped) = overflow::split(&carried).unwrap();
    assert!(c.apply_committed(at, unwrapped).is_err());
    let mut wrong = carried.clone();
    let end = wrong.len();
    wrong[end - 2..].copy_from_slice(&1u16.to_le_bytes());
    assert!(c.apply_committed(at, &wrong).is_err());
    c.apply_committed(at, &bytes).unwrap();
    assert_eq!(
        value(&mut c, &mut s, "select b from t where k=1"),
        Text("z".repeat(4096))
    );
}

#[test]
fn overflow_sweep_observes_committed_and_aborted_insert_owners() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(v text)").unwrap();
    step(&mut c, &mut s, "create table helper(k int)").unwrap();
    step(&mut c, &mut s, "insert into helper values(1)").unwrap();
    for (outcome, v) in [("commit", "a"), ("rollback", "b")] {
        step(&mut c, &mut s, "begin").unwrap();
        step(
            &mut c,
            &mut s,
            &format!("insert into t values('{}')", v.repeat(5000)),
        )
        .unwrap();
        step(&mut c, &mut s, outcome).unwrap();
    }
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 10000);
    step(&mut c, &mut s, "update helper set k=2").unwrap();
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 5000);
    assert_eq!(
        value(&mut restore(&c), &mut s, "select v from t"),
        Text("a".repeat(5000))
    );
}

#[test]
fn overflow_checkpoint_preserves_sweep_cursor_across_noop() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(v text)").unwrap();
    let q = format!("insert into t values('{}')", "a".repeat(3073));
    for _ in 0..129 {
        step(&mut c, &mut s, &q).unwrap();
    }
    // Full sweeps wrap through slot 0. With 129 owners the window
    // starts at slot 1 and stops just past slot 128.
    let cursor = |c: &Core| {
        let image = c.checkpoint(u64::MAX).unwrap();
        let at = 12 + 129 * (11 + 3073) + 8;
        (redo::word(&image[at..]), redo::word(&image[at + 8..]))
    };
    assert_eq!(cursor(&c), (0, 129));
    c.apply_committed(c.applied + 1, &[]).unwrap();
    assert_eq!(cursor(&c), (0, 129));
}

#[test]
fn overflow_restore_rejects_a_well_formed_payload_exceeding_row_budget() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(a text,b text)").unwrap();
    step(
        &mut c,
        &mut s,
        &format!(
            "insert into t values('{}','{}')",
            "a".repeat(8192),
            "b".repeat(4096)
        ),
    )
    .unwrap();
    let mut image = c.checkpoint(u64::MAX).unwrap();
    // Increase both copies of the final field length and supply its extra
    // byte. The two references are individually valid, together one over.
    let end = image.len();
    let length = 12 + 11 + 8192 + 9;
    for offset in [length, end - 2] {
        image[offset..offset + 2].copy_from_slice(&4097u16.to_le_bytes());
    }
    image.insert(length + 2, b'b');
    assert!(Core::restore(c.applied, &image).is_err());
}

#[test]
fn overflow_threshold_and_spill_savings_use_binary_lengths() {
    for (a, b, tail, expected) in [
        (3072, 0, 0, 0),
        (3073, 0, 0, 3073),
        // Replacing a saves 2489 bytes. A second spill is needed
        // precisely when 1 + 6 + 11 + b + tail exceeds 3956.
        (2500, 2000, 1938, 2500),
        (2500, 2000, 1939, 4500),
    ] {
        let mut c = Core::default();
        let mut s = Session::default();
        step(&mut c, &mut s, "create table t(a bytea,b text,c text)").unwrap();
        let q = format!(
            "insert into t values('{}','{}','{}')",
            "a".repeat(a),
            "b".repeat(b),
            "c".repeat(tail)
        );
        step(&mut c, &mut s, &q).unwrap();
        assert_eq!(c.heap.lock().unwrap().overflow.bytes, expected);
        assert_eq!(
            value(&mut c, &mut s, "select a from t"),
            Bytea(vec![b'a'; a])
        );
    }
}

#[test]
fn overflow_append_skips_retired_references_in_existing_slots() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k int,v text)").unwrap();
    step(
        &mut c,
        &mut s,
        &format!("insert into t values(1,'{}')", "a".repeat(5000)),
    )
    .unwrap();
    step(&mut c, &mut s, "update t set v='small'").unwrap();
    step(&mut c, &mut s, "update t set k=2").unwrap();
    assert_eq!(c.heap.lock().unwrap().overflow.bytes, 0);
    // The full page image still contains the original slot, whose payload
    // has already been reclaimed. Only the appended slot needs validation.
    step(&mut c, &mut s, "insert into t values(3,'new')").unwrap();
    assert_eq!(
        c.heap.lock().unwrap().tables.values().next().unwrap().len(),
        1
    );
    let mut c = restore(&c);
    assert_eq!(
        value(&mut c, &mut s, "select v from t where k=2"),
        Text("small".into())
    );
    assert_eq!(
        value(&mut c, &mut s, "select v from t where k=3"),
        Text("new".into())
    );
}

#[test]
fn overflow_checkpoint_admits_exactly_eight_mib() {
    // Same sequence of payloads in both images, except the last length.
    let mut image = 1024u64.to_le_bytes().to_vec();
    for generation in 1..=1024u64 {
        image.extend(generation.to_le_bytes());
        image.push(0);
        image.extend(8192u16.to_le_bytes());
        image.resize(image.len() + 8192, 0);
    }
    let last = image.len() - 8194;
    image.extend([0; 24]);
    let exact = overflow::Store::read(&mut image.as_slice(), 1024).unwrap();
    assert_eq!(exact.bytes, 8 * 1024 * 1024);
    image[last..last + 2].copy_from_slice(&8193u16.to_le_bytes());
    image.push(0);
    assert!(overflow::Store::read(&mut image.as_slice(), 1024).is_err());
}
