use super::*;

#[test]
fn deleted_home_respects_cursor_cutoff_recovery_and_rollback() {
    for outcome in ["commit", "rollback"] {
        let mut core = Core::default();
        let mut writer = Session::default();
        let mut reader = Session::default();
        for sql in [
            "create table t(v int)",
            "insert into t values(1)",
            "insert into t values(3)",
            "update t set v=2 where v=3",
        ] {
            step(&mut core, &mut writer, sql).unwrap();
        }
        let query = "select v from t where v>=1";
        let mut old = step(&mut core, &mut reader, query).unwrap();
        let mut buf = [0];
        assert_eq!(old.pull(&mut buf).unwrap(), 1);
        assert_eq!(buf, [1]);
        step(&mut core, &mut writer, "begin").unwrap();
        assert_eq!(
            step(&mut core, &mut writer, "delete from t where v=2")
                .unwrap()
                .tag,
            "DELETE 1"
        );
        assert_eq!(
            step(&mut core, &mut writer, "update t set v=7 where v=2")
                .unwrap()
                .tag,
            "UPDATE 0"
        );
        assert_eq!(
            step(&mut core, &mut writer, "delete from t where v=2")
                .unwrap()
                .tag,
            "DELETE 0"
        );
        assert_eq!(rows(&core, &writer), [1]);
        assert_eq!(rows(&core, &reader), [1, 2]);
        let seed = core.checkpoint(core.checkpoint_size()).unwrap();
        let mut replay = Core::restore(core.applied, &seed).unwrap();
        assert_eq!(rows(&replay, &writer), [1]);
        let mut promoted = Core::restore(core.applied, &seed).unwrap();
        promoted.abort_open();
        assert_eq!(rows(&promoted, &reader), [1, 2]);
        let lsn = core.applied + 1;
        let end = core.decide(&writer, outcome, lsn);
        let record = redo::stamp(end.proposal.unwrap(), 0, 100, false);
        if outcome == "commit" {
            assert!(!replay.apply_through(lsn, &record, Some(99)).unwrap());
            assert_eq!(rows(&replay, &reader), [1, 2]);
        }
        assert!(replay.apply_through(lsn, &record, Some(100)).unwrap());
        core.apply_committed(lsn, &record).unwrap();
        assert_eq!(old.collect_rows(), [2]);
        let expected = if outcome == "commit" {
            vec![1]
        } else {
            vec![1, 2]
        };
        for c in [&mut core, &mut replay] {
            assert_eq!(rows(c, &reader), expected);
            assert_eq!(
                step(c, &mut reader, query).unwrap().collect_rows(),
                expected
            );
        }
    }
}

#[test]
fn delete_conflict_and_invalid_tombstone() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    step(&mut core, &mut a, "create table t(v int)").unwrap();
    step(&mut core, &mut a, "insert into t values(1)").unwrap();
    step(&mut core, &mut a, "begin isolation level repeatable read").unwrap();
    step(&mut core, &mut a, "select v from t").unwrap();
    let lsn = core.applied + 1;
    let data = core.decide(&b, "delete from t", lsn).proposal.unwrap();
    for at in [1, 27 + 8, 27 + HEADER] {
        let mut bad = data.clone();
        bad[at] ^= if at == 1 { 2 } else { 1 };
        assert!(core.apply_committed(lsn, &bad).is_err());
    }
    assert_eq!(rows(&core, &a), [1]);
    step(&mut core, &mut b, "delete from t").unwrap();
    assert_eq!(rows(&core, &a), [1]);
    assert!(rows(&core, &b).is_empty());
    assert_eq!(
        step(&mut core, &mut a, "delete from t").err().unwrap().code,
        "40001"
    );
    assert_eq!(
        step(&mut core, &mut Session::replica(), "delete from t")
            .err()
            .unwrap()
            .code,
        "25006"
    );
}

#[test]
fn nested_loop_preserves_outer_order_and_limits_matches() {
    let mut core = Core::default();
    let mut session = Session::default();
    for table in ["a", "b", "c", "d"] {
        step(
            &mut core,
            &mut session,
            &format!("create table {table}(k int,v int)"),
        )
        .unwrap();
        for v in [1, 2] {
            step(
                &mut core,
                &mut session,
                &format!("insert into {table} values (0,{v})"),
            )
            .unwrap();
        }
    }
    let from = "from a join b on a.k=b.k join c on a.k=c.k join d on a.k=d.k";
    let greedy = cfg!(feature = "join-bench") && option_env!("VEDB_JOIN_BENCH") == Some("greedy");
    for (suffix, pushed) in [
        ("order by c.v desc, c.k limit 9", !greedy),
        ("order by c.v desc, a.v limit 9", false),
        ("where c.k=0 order by c.v desc limit 9", false),
    ] {
        let sql = format!("select c.v {from} {suffix}");
        let result = step(&mut core, &mut session, &sql).unwrap();
        let Rows::Join(join) = &result.rows else {
            panic!("expected join")
        };
        assert_eq!(join.outer_sort.is_some(), pushed);
        assert_eq!(result.workspace_bytes(), 128 * 1024);
        assert_eq!(result.collect_rows(), [2, 2, 2, 2, 2, 2, 2, 2, 1]);
    }
}

#[test]
fn outer_sort_requires_safe_keys_and_positive_savings() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table a(k int,v int)",
        "create table b(k int,v int)",
        "create table c(k bigint,v int)",
        "create table d(k int,v text)",
        "insert into a values(1,1)",
        "insert into b values(1,1)",
        "insert into c values(1,1)",
        "insert into d values(1,'x')",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    let mut check = |from: &str, pushed: bool| {
        let sql = format!("select x.k from {from} on x.k=y.k order by x.v");
        let result = step(&mut core, &mut session, &sql).unwrap();
        let Rows::Join(join) = &result.rows else {
            panic!("expected join")
        };
        assert_eq!(join.outer_sort.is_some(), pushed, "{sql}");
        assert_eq!(result.collect_rows(), [1]);
    };
    check("a x join b y", true);
    check("a x join c y", false);
    check("d x join b y", false);
    // Two rows of two fields tie the estimated four-field result.
    for table in ["a", "b"] {
        step(
            &mut core,
            &mut session,
            &format!("insert into {table} values(2,2)"),
        )
        .unwrap();
    }
    let result = step(
        &mut core,
        &mut session,
        "select a.k from a join b on a.k=b.k order by a.v",
    )
    .unwrap();
    let Rows::Join(join) = &result.rows else {
        panic!("expected join")
    };
    assert!(join.outer_sort.is_none());
    assert_eq!(result.collect_rows(), [1, 2]);
}
