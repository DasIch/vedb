use super::*;

#[hegel::test]
fn update_history_matches_private_and_committed_values(tc: TestCase) {
    let mut core = Core::default();
    let mut writer = Session::default();
    let reader = Session::default();
    step(&mut core, &mut writer, "create table t(v int)").unwrap();
    step(&mut core, &mut writer, "insert into t values(0)").unwrap();
    let mut committed = 0;
    for value in tc.draw(gs::vecs(gs::integers::<i16>()).min_size(1).max_size(8)) {
        step(&mut core, &mut writer, "begin").unwrap();
        let old = step(&mut core, &mut writer, "select * from t").unwrap();
        let value = i32::from(value);
        let sql = format!("update t set v={value} where v={committed}");
        assert_eq!(step(&mut core, &mut writer, &sql).unwrap().tag, "UPDATE 1");
        assert_eq!(rows(&core, &writer), [value]);
        let own = step(&mut core, &mut writer, "select * from t").unwrap();
        step(&mut core, &mut writer, "update t set v=-v::int").unwrap();
        assert_eq!(old.collect_rows(), [committed]);
        assert_eq!(own.collect_rows(), [value]);
        assert_eq!(rows(&core, &reader), [committed]);
        let image = core.checkpoint(core.checkpoint_size()).unwrap();
        core = Core::restore(core.applied, &image).unwrap();
        assert_eq!(rows(&core, &writer), [-value]);
        let outcome = if tc.draw(gs::booleans()) {
            committed = -value;
            "commit"
        } else {
            "rollback"
        };
        step(&mut core, &mut writer, outcome).unwrap();
        assert_eq!(rows(&core, &reader), [committed]);
    }
}

#[test]
fn update_errors_and_corrupt_relocation_leave_the_home_unchanged() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table t(v int)",
        "insert into t values(1)",
        "insert into t values(2)",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    for (sql, code) in [
        ("update t set v=1,v=2", "42601"),
        ("update t set missing=1", "42703"),
        ("update t set v=1 where v", "42804"),
        ("update t set v=1 returning v", "0A000"),
    ] {
        assert_eq!(step(&mut core, &mut session, sql).err().unwrap().code, code);
    }
    let sql = "update t set v=null";
    assert_eq!(
        step(&mut core, &mut Session::replica(), sql)
            .err()
            .unwrap()
            .code,
        "25006"
    );
    let index = core.applied + 1;
    let data = core.decide(&session, sql, index).proposal.unwrap();
    for i in [1, 2, 19, 27, data.len() - 1] {
        let mut bad = data.clone();
        bad[i] = 255;
        assert!(core.apply_committed(index, &bad).is_err());
    }
    assert_eq!(rows(&core, &session), [1, 2]);
    core.apply_committed(index, &data).unwrap();
    assert_eq!(
        step(&mut core, &mut session, "select 1 from t where v is null")
            .unwrap()
            .collect_rows(),
        [1, 1]
    );
}

#[test]
fn batched_update_replays_relocations_under_one_outcome() {
    for outcome in ["commit", "rollback"] {
        let mut core = Core::default();
        let mut writer = Session::default();
        let mut other = Session::default();
        step(&mut core, &mut writer, "create table t(k int,v text)").unwrap();
        for k in 0..4 {
            step(
                &mut core,
                &mut writer,
                &format!("insert into t values({k},'old')"),
            )
            .unwrap();
        }
        let old_keys = |c: &Core| {
            let mut rows = c
                .decide(
                    &Session::default(),
                    "select k from t where v='old'",
                    c.applied + 1,
                )
                .reply
                .unwrap()
                .collect_rows();
            rows.sort_unstable();
            rows
        };
        let query = sql::Query::from(&format!("update t set v='{}' where k<3", "x".repeat(3000)));
        let Some(sql::Action::Update(_, probe)) = query.lock_action(false) else {
            panic!()
        };
        // A recheck without batching must reject the entire oversized write.
        let locked = core
            .decide(&writer, probe.clone(), core.applied + 1)
            .reply
            .unwrap();
        let single = core.decide(&writer, query.clone().recheck(locked), core.applied + 1);
        assert_eq!(single.reply.err().unwrap().code, "54000");
        assert!(single.proposal.is_none());
        let mut batch = core.decide(&writer, probe, core.applied + 1).reply.unwrap();
        for page in 1..=3 {
            let index = core.applied + 1;
            let decision = core.decide(&writer, query.clone().update_batch(batch), index);
            // Only page two has both an applied writer and a remaining
            // locked home. Do not speculatively rebind pages one or three.
            let continuation = decision.update_continuation(query.clone(), index);
            assert_eq!(continuation.is_some(), page == 2);
            batch = decision.reply.unwrap();
            let redo = decision.proposal.unwrap();
            assert!(redo.len() < SIZE + 128);
            assert_eq!(batch.tag, format!("UPDATE {page}"));
            assert_eq!(batch.has_update_candidates(), page < 3);
            core.apply_committed(index, &redo).unwrap();
            writer = decision.session;
            assert_eq!(writer.status(), b'T');
            if page == 1 {
                // Commit an unrelated row on the same home page while the
                // first relocation is provisional.
                step(&mut core, &mut other, "update t set v='short' where k=3").unwrap();
            }
            core = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
            assert_eq!(old_keys(&core), [0, 1, 2]);
        }
        let index = core.applied + 1;
        let end = core.decide(&writer, outcome, index);
        assert!(end.reply.is_ok());
        assert_eq!(old_keys(&core), [0, 1, 2]);
        let record = redo::stamp(end.proposal.unwrap(), 0, 100, false);
        if outcome == "commit" {
            assert!(!core.apply_through(index, &record, Some(99)).unwrap());
            assert_eq!(old_keys(&core), [0, 1, 2]);
            let mut promoted =
                Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
            promoted.abort_open();
            assert!(promoted.unfinished().is_empty());
            assert_eq!(old_keys(&promoted), [0, 1, 2]);
        }
        assert!(core.apply_through(index, &record, Some(100)).unwrap());
        let restored = Core::restore(index, &core.checkpoint(u64::MAX).unwrap()).unwrap();
        assert_eq!(
            old_keys(&restored),
            if outcome == "commit" {
                vec![]
            } else {
                vec![0, 1, 2]
            }
        );
    }
}

#[test]
fn update_batch_limits_and_embedded_conflicts_are_atomic() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    step(&mut core, &mut a, "create table t(v int)").unwrap();
    for i in 0..65 {
        step(&mut core, &mut a, &format!("insert into t values({i})")).unwrap();
    }
    assert_eq!(
        step(&mut core, &mut a, "update t set v=0")
            .err()
            .unwrap()
            .code,
        "54000"
    );
    step(&mut core, &mut a, "begin").unwrap();
    let sql = "update t set v=9 where v<64";
    assert_eq!(step(&mut core, &mut a, sql).unwrap().tag, "UPDATE 64");
    assert_eq!(step(&mut core, &mut b, sql).err().unwrap().code, "55P03");
    step(&mut core, &mut a, "rollback").unwrap();
    assert_eq!(rows(&core, &b), (0..65).collect::<Vec<_>>());
    assert_eq!(step(&mut core, &mut b, sql).unwrap().tag, "UPDATE 64");
}

#[test]
fn update_rechecks_grants_and_restores_database_scoped_targets() {
    let mut core = Core::default();
    let mut admin = Session::default();
    step(&mut core, &mut admin, "create database app").unwrap();
    let (db, _lease) = core.connect("app").unwrap();
    let mut owner = Session::new(db).authenticated(RoleId::new(1).unwrap());
    let mut user = Session::new(db).authenticated(RoleId::new(2).unwrap());
    for sql in [
        "create table t(v int)",
        "insert into t values(1)",
        "grant select,insert on t to public",
    ] {
        step(&mut core, &mut owner, sql).unwrap();
    }
    let sql = "update t set v=2 where v=1";
    assert_eq!(step(&mut core, &mut user, sql).err().unwrap().code, "42501");
    step(&mut core, &mut owner, "grant all on t to public").unwrap();
    let query = sql::Query::from(sql);
    let Some(sql::Action::Update(_, probe)) = query.lock_action(false) else {
        panic!()
    };
    let homes = core.decide(&user, probe, core.applied + 1).reply.unwrap();
    step(&mut core, &mut owner, "revoke all on t from public").unwrap();
    let denied = core.decide(&user, query.recheck(homes), core.applied + 1);
    assert_eq!(denied.reply.err().unwrap().code, "42501");
    step(&mut core, &mut owner, sql).unwrap();
    let restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(rows(&restored, &owner), [2]);
}
#[test]
fn sort_limit_snapshot_and_budget() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut sql = |query: &str| step(&mut core, &mut session, query);
    sql("create table t(a int,b text)").unwrap();
    for x in ["5", "null", "1", "3", "2"] {
        sql(&format!("insert into t values({x},'{x}')")).unwrap();
    }
    let mut scan = sql("select a as k from t order by k asc nulls last limit 3").unwrap();
    assert_eq!(
        scan.ordering,
        [sql::SortKey {
            fold_ascii: false,
            slot: 0,
            descending: false,
            nulls_first: false
        }]
    );
    sql("insert into t values(0,'0')").unwrap();
    sql("update t set a=4 where a=1").unwrap();
    let mut buffer = [0; 4];
    assert_eq!(scan.pull(&mut buffer).unwrap(), 3);
    assert_eq!(&buffer[..3], &[1, 2, 3]);
    assert_eq!(scan.pull(&mut buffer).unwrap(), 0);
    assert_eq!(scan.tag, "SELECT 3");
    let scan = sql("select b::int from t order by a desc nulls last limit 2").unwrap();
    assert!(scan.ordering.is_empty());
    assert_eq!(scan.collect_rows(), [5, 1]);
    assert_eq!(sql("select a from t limit 1").unwrap().collect_rows(), [5]);
    assert!(sql("select 1 limit 0").unwrap().collect_rows().is_empty());
    assert!(
        sql("select a from t order by a limit 0")
            .unwrap()
            .collect_rows()
            .is_empty()
    );
    for q in [
        "select a,a from t order by a limit 1",
        "select a,a from t group by a order by a limit 1",
        "select t.a,a from t group by t.a order by T.a limit 1",
    ] {
        assert_eq!(
            grouped(sql(q).unwrap()).unwrap(),
            [vec![sql::Scalar::Integer(0); 2]]
        );
    }
    for (q, code) in [
        ("select * from t order by a nulls bad", "42601"),
        ("select * from t order by absent", "42703"),
        ("select a from t order by other.a", "42P01"),
        (
            "select count(*),count(a) from t group by a order by count",
            "42702",
        ),
        ("select * from t limit -9223372036854775808", "2201W"),
        ("select * from t limit -9223372036854775809", "22003"),
        ("select a,b as a from t order by a", "42702"),
        ("select a::text as k from t order by k", "0A000"),
        ("select * from t limit -1", "2201W"),
        ("select * from t limit", "42601"),
        ("select * from t limit 9223372036854775808", "22003"),
    ] {
        assert_eq!(sql(q).err().unwrap().code, code);
    }
    for i in 1..=35 {
        sql(&format!("insert into t values({i},'{}')", "a".repeat(3500))).unwrap();
    }
    let mut scan = sql("select a from t order by a limit 1").unwrap();
    let mut buffer = [vec![]];
    let outcome = (0..100)
        .map(|_| scan.pull_rows(&mut buffer))
        .find(|x| !matches!(x, Ok(None)))
        .expect("sort did not terminate");
    assert_eq!(outcome.unwrap(), Some(1));
    assert_eq!(buffer[0], [sql::Scalar::Integer(0)]);
    drop(scan);
    assert_eq!(
        sql("select a from t where a=0 order by a nulls first limit all")
            .unwrap()
            .collect_rows(),
        [0]
    );
}
