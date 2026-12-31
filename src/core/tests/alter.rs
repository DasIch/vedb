use super::*;

fn restore(c: &Core) -> Core {
    let image = c.checkpoint(c.checkpoint_size()).unwrap();
    let restored = Core::restore(c.applied, &image).unwrap();
    assert!(restored.alter_active);
    assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
    restored
}

#[test]
fn alter_default_is_metadata_only_and_replays_with_mixed_layouts() {
    for create in ["create table t(k int)", "create table t(k int primary key)"] {
        let mut c = Core::default();
        c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
        let mut w = Session::default();
        step(&mut c, &mut w, create).unwrap();
        step(&mut c, &mut w, "insert into t values(1)").unwrap();
        let page = *c
            .heap
            .lock()
            .unwrap()
            .pages
            .pin(DatabaseId(0), 0, false)
            .unwrap();
        let before = step(&mut c, &mut w, "select * from t").unwrap();
        step(&mut c, &mut w, "alter table t add v integer default 4").unwrap();
        {
            let mut heap = c.heap.lock().unwrap();
            assert_eq!(heap.pages.len(), 1);
            assert_eq!(*heap.pages.pin(DatabaseId(0), 0, false).unwrap(), page);
        }
        assert_eq!(before.collect_rows(), [1]);
        step(&mut c, &mut w, "insert into t(k) values(2)").unwrap();
        step(
            &mut c,
            &mut w,
            "alter table public.t add column x int default -5",
        )
        .unwrap();
        step(&mut c, &mut w, "insert into t values(3,default,8)").unwrap();
        c = restore(&c);
        assert_eq!(
            step(&mut c, &mut w, "select x from t where k=1")
                .unwrap()
                .collect_rows(),
            [-5]
        );
        assert_eq!(
            step(&mut c, &mut w, "select v from t")
                .unwrap()
                .collect_rows(),
            [4, 4, 4]
        );
        step(&mut c, &mut w, "update t set k=7 where k=1").unwrap();
        c = restore(&c);
        assert_eq!(
            step(&mut c, &mut w, "select x from t where k=7")
                .unwrap()
                .collect_rows(),
            [-5]
        );
        assert!(
            step(&mut c, &mut w, "select x from t where k=1")
                .unwrap()
                .collect_rows()
                .is_empty()
        );
    }
}

#[test]
fn alter_rollback_discards_default_and_physical_insert() {
    let mut c = Core::default();
    let mut s = Session::default();
    for sql in [
        "create table t(k int)",
        "insert into t values(1)",
        "begin",
        "alter table t add v int default 3",
        "insert into t values(2,7)",
        "rollback",
        "insert into t values(4)",
        "alter table t add x int default 9",
    ] {
        step(&mut c, &mut s, sql).unwrap();
    }
    c = restore(&c);
    assert_eq!(
        step(&mut c, &mut s, "select x from t")
            .unwrap()
            .collect_rows(),
        [9, 9]
    );
}

#[hegel::test]
fn alter_default_on_unindexed_rows(tc: TestCase) {
    let n = tc.draw(gs::integers::<i32>());
    let mut c = Core::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut w = Session::default();
    step(&mut c, &mut w, "create table t(v text)").unwrap();
    step(&mut c, &mut w, "insert into t values('old')").unwrap();
    let base = c.checkpoint(u64::MAX).unwrap();
    let mut replay = Core::restore(c.applied, &base).unwrap();
    for q in [
        &format!("alter table t add k int default {n}"),
        "insert into t(v) values('new')",
        "update t set v='changed' where v='old'",
    ] {
        let index = c.applied + 1;
        let d = c.decide(&w, q, index);
        d.reply.unwrap();
        w = d.session;
        let redo = d.proposal.unwrap();
        c.apply_committed(index, &redo).unwrap();
        replay.apply_committed(index, &redo).unwrap();
    }
    let mut restored = restore(&c);
    for heap in [&mut c, &mut replay, &mut restored] {
        let keys = step(heap, &mut w, &format!("select k from t where k={n}"))
            .unwrap()
            .collect_rows();
        assert_eq!(keys, [n, n]);
    }
}

#[test]
fn alter_rejects_malformed_transitions_and_unsupported_sql() {
    for descriptor in [
        "!A;!A;v",
        "!P!A;v",
        "!A;!C11!tv",
        "!A;!@1/1/1/1;k",
        "!@0/1/1/1;!A;v",
        "!@0/1/1/1;!@0/1/1/1;v",
        "!@0/1/1/1/2;v",
        "!@1/1/1/1;!A7;!ik,iv",
        "!A;!@0/1;v",
        "!A7;v",
        "!A7;!iv,tb",
        "!Ax;!iv,ik",
        "!A40000;!iv,sk",
    ] {
        assert!(tuple::fields(descriptor).is_err(), "{descriptor}");
    }
    for (old, new, writer) in [
        ("v", "!A;!lv", None),
        ("v", "!A;!lk", Some(1)),
        ("!Pv", "!A;!lv", Some(1)),
        ("!tv", "!A;!lv", Some(1)),
        ("v", "!A;v", Some(1)),
        ("!A4;!iv,ik", "!A5;!lv,ik", Some(1)),
        ("!A4;!iv,ik", "!A6,7;!iv,ik,ix", None),
        ("!iv,ik", "!A;!lv,lk", Some(1)),
        ("v", "!A;!iv,ik", None),
        ("v", "!A7;!iv,lk", None),
    ] {
        assert!(
            !super::super::alter::transition(old, new, writer),
            "{old} {new}"
        );
    }
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k integer, v text)").unwrap();
    for (q, code) in [
        ("alter table t add column k int default 1", "42701"),
        ("alter table t add column x int default now()", "0A000"),
        ("alter table t alter column x type bigint", "42703"),
        ("alter table t alter column v type bigint", "42804"),
        ("alter table t alter column k type int", "0A000"),
        ("alter table t alter column k type bigint", "0A000"),
        ("alter table t alter column k type text", "0A000"),
        ("alter table u add column x int default 1", "42P01"),
    ] {
        assert_eq!(step(&mut c, &mut s, q).err().unwrap().code, code);
    }
    step(&mut c, &mut s, "alter table t add a int default 40000").unwrap();
    assert_eq!(
        step(&mut c, &mut s, "alter table t alter a type smallint")
            .err()
            .unwrap()
            .code,
        "22003"
    );
    assert_eq!(
        step(
            &mut c,
            &mut Session::replica(),
            "alter table t add b int default 7"
        )
        .err()
        .unwrap()
        .code,
        "25006"
    );
}

#[test]
fn alter_checks_layout_history_across_savepoint_and_restart() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k integer)").unwrap();
    let physical = name(
        &c.heap
            .lock()
            .unwrap()
            .pages
            .pin(DatabaseId(0), 0, false)
            .unwrap(),
        10,
    )
    .unwrap()
    .to_string();
    let image = |id, lsn, descriptor: &str| {
        let mut page = catalog::empty_page(lsn, &physical, descriptor);
        let fields = tuple::fields(descriptor).unwrap();
        let row = vec![sql::Scalar::Integer(3); fields.len()];
        assert!(
            !tuple::Encoded::new(&page, &fields, row)
                .unwrap()
                .append(&mut page)
        );
        Command::Image(DatabaseId(0), id, &page, None).encode()
    };
    assert!(c.apply_committed(2, &image(1, 2, "!A;!lk")).is_err());
    for sql in [
        "begin",
        "savepoint s",
        "alter table t add v int default 7",
        "insert into t values(3,3)",
        "rollback to s",
        "commit",
    ] {
        step(&mut c, &mut s, sql).unwrap();
    }
    c = restore(&c);
    assert!(rows(&c, &s).is_empty());
    let wrong = image(2, c.applied + 1, "!A7;!ik,iv");
    assert!(c.apply_committed(c.applied + 1, &wrong).is_err());
    let mut data = c.checkpoint(u64::MAX).unwrap();
    let desc = b"!A7;!ik,iv";
    let at = data.windows(desc.len()).rposition(|w| w == desc).unwrap();
    data[at + 2] = b'8';
    assert!(Core::restore(c.applied, &data).is_err());
}

#[test]
fn alter_snapshot_predating_rewrite_sees_only_own_inserts() {
    let mut c = Core::default();
    let mut w = Session::default();
    let mut r = Session::default();
    for q in [
        "create table t(k int primary key)",
        "insert into t values(40000)",
        "create table u(a integer)",
        "insert into u values(40000)",
    ] {
        step(&mut c, &mut w, q).unwrap();
    }
    step(&mut c, &mut r, "begin isolation level repeatable read").unwrap();
    step(&mut c, &mut r, "select a from u").unwrap();
    step(&mut c, &mut w, "update t set k=1").unwrap();
    let q = sql::Query::from("alter table t alter k type smallint");
    let Some(sql::Action::Rewrite(_, probe)) = q.lock_action(false) else {
        panic!()
    };
    let d = c.decide(&w, probe, c.applied + 1);
    c.apply_committed(c.applied + 1, &d.proposal.unwrap())
        .unwrap();
    let d = c.decide(&d.session, q.update_batch(d.reply.unwrap()), c.applied + 1);
    c.apply_committed(c.applied + 1, &d.proposal.unwrap())
        .unwrap();
    w = d.session;
    step(&mut c, &mut w, "commit").unwrap();
    step(&mut c, &mut w, "alter table t add v int default 1").unwrap();
    for q in [
        "select k from t",
        "select k from t where k=40000",
        "select t.k from t join u on t.k=u.a",
    ] {
        assert!(step(&mut c, &mut r, q).unwrap().collect_rows().is_empty());
    }
    step(&mut c, &mut r, "insert into t(k) values(2)").unwrap();
    assert_eq!(
        step(&mut c, &mut r, "select k from t")
            .unwrap()
            .collect_rows(),
        [2]
    );
    step(&mut c, &mut r, "rollback").unwrap();
    assert_eq!(
        step(&mut c, &mut r, "select k from t")
            .unwrap()
            .collect_rows(),
        [1]
    );
}

#[test]
fn alter_reinsert_preserves_last_append_lineage_until_next_append() {
    for indexed in [false, true] {
        let mut c = Core::default();
        if indexed {
            c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
        }
        let mut s = Session::default();
        for sql in [
            "create table t(k int)",
            "begin",
            "alter table t add v int default 7",
            "insert into t values(1)",
            "commit",
            "delete from t",
            "insert into t values(2)",
        ] {
            step(&mut c, &mut s, sql).unwrap();
        }
        c = restore(&c);
        assert_eq!(
            step(&mut c, &mut s, "select k from t")
                .unwrap()
                .collect_rows(),
            [2]
        );
        // The second append now owns the page LSN, freeing the old home.
        step(&mut c, &mut s, "insert into t values(3)").unwrap();
        assert!(
            c.heap
                .lock()
                .unwrap()
                .retention_stats(c.applied)
                .contains("reused_homes=1 ")
        );
        c = restore(&c);
        assert_eq!(
            step(&mut c, &mut s, "select v from t where k=3")
                .unwrap()
                .collect_rows(),
            [7]
        );
        assert_eq!(
            step(&mut c, &mut s, "select k from t order by k")
                .unwrap()
                .collect_rows(),
            [2, 3]
        );
    }
}

#[test]
fn alter_own_rewrite_uses_new_rows_only_for_its_table() {
    let mut c = Core::default();
    let mut s = Session::default();
    let mut writer = Session::default();
    for q in [
        "create table t(k integer primary key)",
        "insert into t values(40000)",
        "create table u(a integer)",
        "insert into u values(2)",
    ] {
        step(&mut c, &mut writer, q).unwrap();
    }
    step(&mut c, &mut s, "begin isolation level repeatable read").unwrap();
    step(&mut c, &mut s, "select a from u").unwrap();
    for q in [
        "insert into u values(3)",
        "delete from t",
        "insert into t values(2)",
    ] {
        step(&mut c, &mut writer, q).unwrap();
    }
    let q = sql::Query::from("alter table t alter k type smallint");
    let Some(sql::Action::Rewrite(_, probe)) = q.lock_action(true) else {
        panic!()
    };
    let d = c.decide(&s, probe, c.applied + 1);
    c.apply_committed(c.applied + 1, &d.proposal.unwrap())
        .unwrap();
    let d = c.decide(&d.session, q.update_batch(d.reply.unwrap()), c.applied + 1);
    c.apply_committed(c.applied + 1, &d.proposal.unwrap())
        .unwrap();
    s = d.session;
    for q in [
        "select k from t",
        "select k from t where k=2",
        "select t.k from t join u on t.k=u.a",
        "select a from u",
    ] {
        assert_eq!(step(&mut c, &mut s, q).unwrap().collect_rows(), [2]);
    }
    assert_eq!(
        step(&mut c, &mut s, "update t set k=4 where k=2")
            .unwrap()
            .tag,
        "UPDATE 1"
    );
    step(&mut c, &mut s, "commit").unwrap();
    c = restore(&c);
    assert_eq!(rows(&c, &s), [4]);
}

#[test]
fn alter_after_rollback_uses_replacement_segment_for_append_and_update() {
    for existing in [false, true] {
        let mut c = Core::default();
        let mut w = Session::default();
        step(&mut c, &mut w, "create table t(k int)").unwrap();
        if existing {
            step(&mut c, &mut w, "insert into t values(0)").unwrap();
        }
        for sql in [
            "begin",
            "savepoint s",
            "rollback to s",
            "alter table t add v int default 7",
        ] {
            step(&mut c, &mut w, sql).unwrap();
        }
        let sql = if existing {
            "update t set k=1"
        } else {
            "insert into t values(1)"
        };
        step(&mut c, &mut w, sql).unwrap();
        step(&mut c, &mut w, "commit").unwrap();
        c = restore(&c);
        assert_eq!(
            step(&mut c, &mut w, "select v from t where k=1")
                .unwrap()
                .collect_rows(),
            [7]
        );
    }
}

#[test]
fn alter_layout_requires_an_append_strictly_between_change_and_cut() {
    let mut c = Core::default();
    let mut s = Session::default();
    let db = DatabaseId(0);
    for sql in [
        "create table t(k integer)",
        "begin",
        "savepoint s",
        "alter table t add v int default 7",
    ] {
        step(&mut c, &mut s, sql).unwrap();
    }
    let change = c.applied;
    step(&mut c, &mut s, "insert into t values(3,3)").unwrap();
    let append = c.applied;
    step(&mut c, &mut s, "rollback to s").unwrap();
    let cut = c.applied;
    let mut heap = c.heap.lock().unwrap();
    let segment = *heap.markers.discarded.keys().next().unwrap();
    let page = *heap.pages.pin(db, 1, false).unwrap();
    assert!(heap.validate_new_page(db, 0, &page).is_err());
    let check = |lsn: u64| {
        let mut image = page;
        image[..8].copy_from_slice(&lsn.to_le_bytes());
        heap.check_layout(db, &image, Some(segment))
    };
    assert!(check(change).is_err());
    check(append).unwrap();
    assert!(check(cut).is_err());
}

#[test]
fn alter_rejects_incompatible_physical_layouts() {
    for (old, new) in [
        ("!@1/1/1/1;k", "!A7;!ik,iv"),
        ("!C11!tk", "!A7;!tk,iv"),
        ("!Pk", "!A7;!ik,iv"),
        ("k", "!A;!lv"),
        ("k", "!A;!ik,iv"),
        ("!tk", "!A;!ik"),
        ("k", "!A;!tk"),
    ] {
        let root = catalog::empty_page(1, "#0", old);
        let page = catalog::empty_page(3, "#0", new);
        assert!(
            !super::super::alter::compatible(&root, &page).unwrap(),
            "{old} {new}"
        );
        assert!(
            !super::super::alter::transition(old, new, Some(2)),
            "{old} {new}"
        );
    }
}

#[test]
fn alter_descriptor_limits_and_rewrite_preconditions() {
    for n in [54, 55] {
        let mut c = Core::default();
        let mut s = Session::default();
        step(&mut c, &mut s, "create table t(k int)").unwrap();
        let sql = format!("alter table t add {} int default 7", "v".repeat(n));
        assert_eq!(
            step(&mut c, &mut s, &sql).err().map(|d| d.code),
            (n == 55).then_some("54000")
        );
    }
    let mut c = Core::default();
    let mut s = Session::default();
    step(
        &mut c,
        &mut s,
        "create table u(k int generated always as identity)",
    )
    .unwrap();
    assert_eq!(
        step(&mut c, &mut s, "alter table u add v int default 1")
            .err()
            .unwrap()
            .code,
        "0A000"
    );
    step(&mut c, &mut s, "create table t(k int)").unwrap();
    let mut request = sql::Query::from("alter table t alter k type int");
    request.update_count = Some(0);
    for started in [false, true] {
        request.candidates = (!started).then(Default::default);
        if started {
            step(&mut c, &mut s, "begin").unwrap();
            step(&mut c, &mut s, "insert into t values(3)").unwrap();
        }
        assert_eq!(
            c.decide(&s, request.clone(), c.applied + 1)
                .reply
                .err()
                .unwrap()
                .code,
            "55000"
        );
    }
}

#[test]
fn alter_distinguishes_legacy_roots() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table a(k int)").unwrap();
    step(&mut c, &mut s, "create table b(k int)").unwrap();
    let heap = c.heap.lock().unwrap();
    assert_eq!(heap.catalog.legacy_root(DatabaseId(0), "b"), Some(1));
    assert_eq!(heap.catalog.legacy_root(DatabaseId(0), "absent"), None);
}

#[test]
fn alter_partial_postings_still_scan_missing_defaults() {
    let mut c = Core::default();
    let mut s = Session::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    for sql in [
        "create table t(v text)",
        "insert into t values('a')",
        "insert into t values('b')",
        "alter table t add k int default 7",
    ] {
        step(&mut c, &mut s, sql).unwrap();
    }
    // Exercise a partial partition explicitly. Unindexed old pages
    // normally have no partition, which always forces a scan.
    c.heap
        .lock()
        .unwrap()
        .secondary
        .append(0, 0, vec![None, None]);
    step(&mut c, &mut s, "update t set k=8 where v='a'").unwrap();
    assert_eq!(
        step(&mut c, &mut s, "select k from t where k=7")
            .unwrap()
            .collect_rows(),
        [7]
    );
    step(&mut c, &mut s, "update t set v='c' where v='b'").unwrap();
    let heap = c.heap.lock().unwrap();
    assert_eq!(
        heap.secondary.candidates(0, None, 7..=7).unwrap(),
        [false, true]
    );
}

#[test]
fn alter_update_rejects_mismatched_anchor_and_layout() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k int)").unwrap();
    step(&mut c, &mut s, "insert into t values(1)").unwrap();
    let mut heap = c.heap.lock().unwrap();
    let db = DatabaseId(0);
    let anchor = *heap.pages.pin(db, 0, false).unwrap();
    let table = name(&anchor, 10).unwrap();
    let column = name(&anchor, 74).unwrap();
    for (physical, descriptor) in [("other", column), (table, "!A;!lx")] {
        let mut page = catalog::empty_page(3, physical, descriptor);
        page[9] = 0x80;
        assert!(
            heap.apply_update(
                3,
                db,
                (redo::Destination::append(1), &page),
                update::Batch {
                    writer: None,
                    homes: vec![(0, 0)]
                },
                crate::core::secondary::Source::Derived,
                catalog::Apply::Validate
            )
            .is_err()
        );
    }
}

#[test]
fn alter_private_destinations_require_a_transactional_new_name() {
    let mut c = Core::default();
    let mut s = Session::default();
    for (sql, destination) in [
        ("create table t(k int)", None),
        ("begin", None),
        ("create schema other", None),
        ("create table other.t(k int)", Some("other.t")),
        ("alter table t add v int default 7", None),
        ("alter table t rename to u", Some("public.u")),
        ("drop table u", None),
    ] {
        let reply = step(&mut c, &mut s, sql).unwrap();
        assert_eq!(reply.private_destination(), destination, "{sql}");
    }
}

#[test]
fn alter_rejects_invalid_names_and_default_expressions_before_binding() {
    let c = Core::default();
    let s = Session::default();
    for q in [
        "alter table public._bad add v int default 1",
        "alter table t add 7 int default 1",
        "alter table t alter 7 type integer",
        "alter table t add v int default",
        "alter table t add v int default abc",
    ] {
        assert_eq!(c.decide(&s, q, 1).reply.err().unwrap().code, "0A000", "{q}");
    }
    assert_eq!(
        c.decide(&s, "alter table t alter k type int4", 1)
            .reply
            .err()
            .unwrap()
            .code,
        "42P01"
    );
}

#[test]
fn alter_rejects_update_with_an_unpublished_but_compatible_layout() {
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, "create table t(k int)").unwrap();
    step(&mut c, &mut s, "insert into t values(1)").unwrap();
    let db = DatabaseId(0);
    let anchor = *c.heap.lock().unwrap().pages.pin(db, 0, false).unwrap();
    let mut page = catalog::empty_page(3, name(&anchor, 10).unwrap(), "!A;!lk");
    let fields = tuple::fields("!A;!lk").unwrap();
    let row = vec![sql::Scalar::Integer(1)];
    tuple::Encoded::new(&page, &fields, row)
        .unwrap()
        .append(&mut page);
    let image =
        Command::Update(db, redo::Destination::append(1), &page, None, vec![(0, 0)]).encode();
    assert!(c.apply_committed(3, &image).is_err());
}
