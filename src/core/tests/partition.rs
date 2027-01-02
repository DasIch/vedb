use super::*;

fn setup() -> (Core, Session) {
    let mut c = Core::default();
    let mut s = Session::default();
    c.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    for q in [
        "create table t(k int primary key) partition by range(k)",
        "create table a partition of t for values from (-10) to (0)",
        "create table b partition of t for values from (0) to (10)",
        "insert into t values(-1)",
    ] {
        step(&mut c, &mut s, q).unwrap_or_else(|e| panic!("{q}: {e:?}"));
    }
    (c, s)
}

#[test]
fn partition_move_recovers_one_visible_version_at_each_outcome() {
    for commit in [false, true] {
        let (mut c, mut s) = setup();
        step(&mut c, &mut s, "begin").unwrap();
        step(&mut c, &mut s, "update t set k=0 where k=-1").unwrap();
        assert_eq!(rows(&c, &s), [0]);
        assert_eq!(rows(&c, &Session::default()), [-1]);
        let image = c.checkpoint(c.checkpoint_size()).unwrap();
        let mut recovered = Core::restore(c.applied, &image).unwrap();
        if commit {
            let decision = c.decide(&s, "commit", c.applied + 1);
            recovered
                .apply_committed(c.applied + 1, &decision.proposal.unwrap())
                .unwrap();
        }
        recovered.abort_open();
        let mut reader = Session::default();
        assert_eq!(rows(&recovered, &reader), [if commit { 0 } else { -1 }]);
        for (table, expected) in [("a", (!commit).then_some(-1)), ("b", commit.then_some(0))] {
            let result = step(
                &mut recovered,
                &mut reader,
                &format!("select * from {table}"),
            )
            .unwrap()
            .collect_rows();
            assert_eq!(result, expected.as_slice());
        }
    }
}

#[test]
fn partition_scan_has_only_overlapping_intervals() {
    let (mut c, mut s) = setup();
    step(&mut c, &mut s, "insert into t values(0)").unwrap();
    for (predicate, expected) in [
        ("k<0", std::iter::once(-10..=-1).collect()),
        ("k>=0", std::iter::once(0..=9).collect()),
        ("k>=10", vec![]),
        ("k<=0", vec![-10..=-1, 0..=9]),
    ] {
        let result = step(
            &mut c,
            &mut s,
            &format!("select k from t where {predicate}"),
        )
        .unwrap();
        let Rows::Scan(mut scan) = result.result.rows else {
            panic!("expected scan")
        };
        let mut output = [vec![]];
        scan.pull_page(&mut output).unwrap();
        let hits = scan
            .candidates
            .as_deref()
            .expect("complete secondary index");
        for (slot, key) in [-1, 0].into_iter().enumerate() {
            assert_eq!(
                hits.get(slot).copied().unwrap_or(false),
                expected.iter().any(|r| r.contains(&key)),
                "{predicate}"
            );
        }
        assert_eq!(scan.plan.unwrap().partitions, Some((0, expected)));
    }
}

#[test]
fn partition_rollback_releases_range() {
    let (mut c, mut s) = setup();
    step(&mut c, &mut s, "begin").unwrap();
    step(&mut c, &mut s, "savepoint p").unwrap();
    let create = "create table d partition of t for values from (10) to (20)";
    step(&mut c, &mut s, create).unwrap();
    step(&mut c, &mut s, "insert into t values(10)").unwrap();
    step(&mut c, &mut s, "rollback to p").unwrap();
    step(&mut c, &mut s, "commit").unwrap();
    assert_eq!(
        step(&mut c, &mut s, "insert into t values(10)")
            .err()
            .unwrap()
            .code,
        "23514"
    );
    step(&mut c, &mut s, create).unwrap();
    assert_eq!(rows(&c, &s), [-1]);
}

#[test]
fn partition_catalog_validates_parents_bounds_and_capacity() {
    let (mut c, mut s) = setup();
    for invalid in [
        "!B1,10,20;!Pk",
        "!B0,10,20;!Pv",
        "!B0,-1,1;!Pk",
        "!B0,3,3;!Pk",
        "!B0,3,4",
    ] {
        assert!(
            c.heap
                .lock()
                .unwrap()
                .validate_partition(s.database, None, invalid)
                .is_err()
        );
    }
    for i in 10..41 {
        let q = format!(
            "create table p{i} partition of t for values from ({i}) to ({})",
            i + 1
        );
        let result = step(&mut c, &mut s, &q);
        if i == 40 {
            assert_eq!(result.err().unwrap().code, "54000");
        } else {
            result.unwrap();
        }
    }
    let image = c.checkpoint(c.checkpoint_size()).unwrap();
    c = Core::restore(c.applied, &image).unwrap();
    step(&mut c, &mut s, "insert into t values(39)").unwrap();
    assert_eq!(rows(&c, &s), [-1, 39]);
}

#[hegel::test]
fn partition_routes_to_exactly_one_child(tc: TestCase) {
    let key = tc.draw(gs::integers::<i8>());
    let (mut c, mut s) = setup();
    let result = step(&mut c, &mut s, &format!("update t set k={key}"));
    if (-10..10).contains(&key) {
        result.unwrap();
    } else {
        assert_eq!(result.err().unwrap().code, "23514");
    }
    let expected = if (-10..10).contains(&key) {
        i32::from(key)
    } else {
        -1
    };
    for (name, visible) in [("a", expected < 0), ("b", expected >= 0)] {
        assert_eq!(
            step(&mut c, &mut s, &format!("select k from {name}"))
                .unwrap()
                .collect_rows(),
            visible.then_some(expected).as_slice()
        );
    }
}

#[test]
fn partition_probes_skip_excluded_sibling_before_visit_limit() {
    let mut c = Core::default();
    let mut s = Session::default();
    for q in [
        "create table t(k int) partition by range(k)",
        "create table a partition of t for values from (-10) to (0)",
        "create table b partition of t for values from (0) to (10)",
        "insert into t values(-1)",
    ] {
        step(&mut c, &mut s, q).unwrap();
    }
    for _ in 0..4096 {
        step(&mut c, &mut s, "insert into t values(0)").unwrap();
    }
    // A nonmatching key in the selected interval consumes one visit per
    // candidate even though the row-lock result stays empty.
    let probe = |core: &Core, session: &Session| {
        let mut query = sql::Query::from("delete from t where k=1");
        query.context.probe = true;
        core.decide(session, query, core.applied + 1).reply
    };
    assert!(probe(&c, &s).unwrap().update_homes().is_empty());
    step(&mut c, &mut s, "insert into t values(0)").unwrap();
    assert_eq!(probe(&c, &s).err().unwrap().code, "54000");
    for sql in [
        "select k from t where k<0 for key share",
        "update t set k=-2 where k<0",
        "delete from t where k<0",
    ] {
        let mut q = sql::Query::from(sql);
        q.context.probe = true;
        let result = c.decide(&s, q, c.applied + 1).reply.unwrap();
        assert_eq!(result.update_homes().len(), 1);
    }
    step(&mut c, &mut s, "update t set k=1 where k<0").unwrap();
    step(&mut c, &mut s, "delete from t where k<0").unwrap();
    assert_eq!(rows(&c, &s).len(), 4098);
}

#[test]
fn partition_decode_rejects_empty_interval_and_nested_layouts() {
    for base in ["!R!Pk", "!B0,3,4;!Pk", "!@1/1/1/1;k", "!A;!Pk"] {
        assert!(tuple::fields(base).is_ok(), "{base}");
        for prefix in ["!R", "!B1,3,4;"] {
            let nested = format!("{prefix}{base}");
            assert!(tuple::fields(&nested).is_err(), "{nested}");
        }
    }
    for base in ["!Rk", "!B0,3,4;k"] {
        assert!(tuple::fields(base).is_ok(), "{base}");
        for prefix in ["!P", "!U", "!A;", "!@1/1/1/1;"] {
            assert!(tuple::fields(&format!("{prefix}k")).is_ok(), "{prefix}");
            let nested = format!("{prefix}{base}");
            assert!(tuple::fields(&nested).is_err(), "{nested}");
        }
    }
    assert!(tuple::fields("!R!P!Rk").is_err());
    assert!(tuple::fields("!B0,3,3;!Pk").is_err());
    assert!(tuple::fields("!B0,3,4;!Pk").is_ok());
}

#[test]
fn partition_definitions_check_key_and_each_bound() {
    let mut c = Core::default();
    let mut s = Session::default();
    for sql in [
        "create table t(k int,v int) partition by range(v)",
        "create table t(k int generated always as identity) partition by range(k)",
    ] {
        assert_eq!(step(&mut c, &mut s, sql).err().unwrap().code, "0A000");
    }
    step(
        &mut c,
        &mut s,
        "create table t(k smallint) partition by range(k)",
    )
    .unwrap();
    for (low, high) in [(-32769, 0), (0, 32768)] {
        let query = format!("create table bad partition of t for values from ({low}) to ({high})");
        assert_eq!(step(&mut c, &mut s, &query).err().unwrap().code, "22003");
    }
    // Define the high interval first so the shared edge tests the new
    // child's exclusive upper bound against an existing lower bound.
    for sql in [
        "create table b partition of t for values from (0) to (32767)",
        "create table a partition of t for values from (-32768) to (0)",
    ] {
        step(&mut c, &mut s, sql).unwrap();
    }
}

#[test]
fn partition_creation_locks_qualified_parent_and_reserves_child_name() {
    let ddl =
        sql::Query::from("create table public.a partition of public.t for values from (0) to (1)");
    for explicit in [false, true] {
        let Some(sql::Action::Reserve(Some(parent), child)) = ddl.lock_action(explicit) else {
            panic!("expected both locks")
        };
        assert_eq!(parent, "public.t");
        assert_eq!(child, "a");
    }
}

#[test]
fn partition_rejects_unsupported_layouts_and_child_operations() {
    let (mut c, mut s) = setup();
    for (q, code) in [
        ("create table t(k int)", "42P07"),
        ("create table u(k int) partition by range(v)", "42703"),
        (
            "create table u(k int unique,v int) partition by range(v)",
            "0A000",
        ),
        (
            "create table d partition of t for values from (10) to (10)",
            "42P17",
        ),
        (
            "create table d partition of absent for values from (10) to (11)",
            "42P01",
        ),
        (
            "create table d partition of a for values from (10) to (11)",
            "42P17",
        ),
        ("alter table t add v int default 0", "0A000"),
        ("drop table a", "0A000"),
        ("insert into a values(-2)", "0A000"),
        ("update b set k=1", "0A000"),
        ("select a.k from a join b on a.k=b.k", "0A000"),
    ] {
        assert_eq!(step(&mut c, &mut s, q).err().unwrap().code, code, "{q}");
    }
    for table in ["a", "t"] {
        step(&mut c, &mut s, "begin").unwrap();
        let q = sql::Query::from(&format!("lock table {table} in access exclusive mode"))
            .with_lock_grant();
        assert_eq!(
            c.decide(&s, q, c.applied + 1).reply.err().unwrap().code,
            "0A000"
        );
        step(&mut c, &mut s, "rollback").unwrap();
    }
}

#[test]
fn partition_parent_counts_descriptor_prefix_against_budget() {
    let mut c = Core::default();
    let mut s = Session::default();
    for len in [61, 62] {
        let key = "k".repeat(len);
        let q = format!("create table t{len}({key} int) partition by range({key})");
        let result = step(&mut c, &mut s, &q);
        if len == 61 {
            result.unwrap();
        } else {
            assert_eq!(result.err().unwrap().code, "54000");
        }
    }
}

#[test]
fn parent_root_distinguishes_child_descriptors_from_other_relations() {
    assert_eq!(crate::core::partition::parent_root("k"), None);
    assert_eq!(crate::core::partition::parent_root("!R!Pk"), None);
    assert_eq!(crate::core::partition::parent_root("!B0,-7,4;!Pk"), Some(0));
    assert_eq!(
        crate::core::partition::parent_root("!B19,-7,4;!Pk"),
        Some(19)
    );
}

#[test]
fn discovery_links_each_partition_and_index_to_its_own_parent() {
    let mut core = Core::default();
    core.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut session = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut session, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    // Reserve root zero for an ordinary table and use identical bounds in both trees.
    run("create table plain(k int primary key)");
    for (parent, child) in [("alpha", "a"), ("beta", "b")] {
        run(&format!(
            "create table {parent}(k int primary key) partition by range(k)"
        ));
        run(&format!(
            "create table {child} partition of {parent} for values from (-7) to (4)"
        ));
    }
    let links = grouped(run("select c.relname,p.relname from pg_inherits i
        join pg_class c on c.oid=i.inhrelid join pg_class p on p.oid=i.inhparent
        order by c.relname"))
    .unwrap();
    assert_eq!(
        links
            .iter()
            .map(|r| [r[0].text(), r[1].text()])
            .collect::<Vec<_>>(),
        [
            ["a", "alpha"],
            ["a_pkey", "alpha_pkey"],
            ["b", "beta"],
            ["b_pkey", "beta_pkey"]
        ]
    );
    let constraints = grouped(run("select c.conname,p.conname from pg_constraint c
        join pg_constraint p on p.oid=c.conparentid order by c.conname"))
    .unwrap();
    assert_eq!(
        constraints
            .iter()
            .map(|r| [r[0].text(), r[1].text()])
            .collect::<Vec<_>>(),
        [["a_pkey", "alpha_pkey"], ["b_pkey", "beta_pkey"]]
    );
}
