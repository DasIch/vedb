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
