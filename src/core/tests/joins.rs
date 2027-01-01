use super::*;

#[test]
fn join_restarts_only_the_inner_cursor_and_preserves_bind_bounds() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "create table a(k int,v text)",
        "create table b(v bigint,k smallint)",
        "insert into a values(1,'x')",
        "insert into a values(1,'y')",
        "insert into a values(null,'z')",
        "insert into b values(7,1)",
        "insert into b values(8,1)",
        "insert into b values(9,null)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    let sql = "select b.v::int from a inner join b on b.k=a.k";
    let query = sql::Query::from(sql);
    assert!(matches!(query.lock_action(false),Some(sql::Action::Join(names)) if names==["a","b"]));
    assert!(query.references_relation());
    let mut set = step(&mut core, &mut user, sql).unwrap();
    assert!(set.is_scan() && set.ordering.is_empty());
    assert_eq!(set.fields[0].name, "v");
    let mut buf = [0];
    assert_eq!(set.pull_step(&mut buf).unwrap(), None);
    assert_eq!(set.pull_step(&mut buf).unwrap(), Some(1));
    assert_eq!(buf, [7]);
    for q in [
        "insert into a values(1,'new')",
        "insert into b values(10,1)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    assert_eq!(set.collect_rows(), [8, 7, 8]);
    let query = "select b.v::int from a as l join b on l.k=b.k where l.v='x'";
    assert_eq!(
        step(&mut core, &mut user, query).unwrap().collect_rows(),
        [7, 8, 10]
    );

    // Larger left input forces the right side to become the physical outer.
    step(&mut core, &mut user, "insert into a values(2,'other')").unwrap();
    assert_eq!(
        step(&mut core, &mut user, query).unwrap().collect_rows(),
        [7, 8, 10]
    );
    let mut explain = step(&mut core, &mut user, &format!("explain analyze {sql}")).unwrap();
    let mut rows = vec![];
    let mut buf = [vec![]];
    for _ in query_steps() {
        match explain.pull_rows(&mut buf).unwrap() {
            None => continue,
            Some(0) => break,
            Some(1) => rows.push(buf[0][0].clone()),
            _ => panic!(),
        }
    }
    assert_eq!(explain.tag, "EXPLAIN");
    assert_eq!(
        rows,
        [
            "Nested Loop expansions=6 estimated rows=1 actual rows=9",
            "Outer Scan on b estimated rows=4 actual rows=4",
            "Inner Scan on a estimated rows=20 actual rows=15",
        ]
        .map(|s| sql::Scalar::Text(s.into()))
    );
    assert_eq!(explain.pull_rows(&mut buf).unwrap(), Some(0));
    let mut error = step(
        &mut core,
        &mut user,
        "select a.v::int from a join b on a.k=b.k",
    )
    .unwrap();
    assert_eq!(error.pull_rows(&mut buf).unwrap(), None);
    assert_eq!(error.pull_rows(&mut buf).unwrap_err().code, "22P02");
}

#[test]
fn join_checks_both_roots_and_rejects_illegal_keys() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    for q in [
        "create table a(k int,v text)",
        "create table b(k int)",
        "grant select on a to public",
    ] {
        step(&mut core, &mut owner, q).unwrap();
    }
    let sql = "select * from a join b on a.k=b.k";
    assert_eq!(
        step(&mut core, &mut reader, sql).err().unwrap().code,
        "42501"
    );
    step(&mut core, &mut owner, "grant select on b to public").unwrap();
    let (_, kind, _) = sql::Query::prepare(sql, None).unwrap();
    assert!(kind == sql::Kind::Read);
    let set = step(&mut core, &mut reader, sql).unwrap();
    assert_eq!(
        set.fields
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["k", "v", "k"]
    );
    step(&mut core, &mut owner, "drop table b").unwrap();
    step(&mut core, &mut owner, "create table b(k int)").unwrap();
    assert!(!set.same_relation(&step(&mut core, &mut owner, sql).unwrap()));
    for (q, state) in [
        ("select k from a join b on a.k=b.k", "42702"),
        ("select z.k from a join b on a.k=b.k", "42P01"),
        ("select * from a join b on a.v=b.k", "42883"),
        ("select * from a join a on a.k=a.k", "42712"),
        ("select * from a join b on a.k=a.k", "0A000"),
        ("select * from a join b on a.k=1", "0A000"),
        ("select * from a join b on a.k>b.k", "0A000"),
        ("explain analyze select * from a", "0A000"),
    ] {
        assert_eq!(
            step(&mut core, &mut owner, q).err().unwrap().code,
            state,
            "{q}"
        );
    }
    assert!(
        step(
            &mut core,
            &mut owner,
            "select x.k from a x join a y on x.k=y.k"
        )
        .unwrap()
        .collect_rows()
        .is_empty()
    );
}

#[hegel::test]
fn join_preserves_each_matching_pair(tc: TestCase) {
    use sql::Scalar::Integer;
    let mut core = Core::default();
    let mut session = Session::default();
    let [a, b] = ["a", "b"].map(|table| {
        step(
            &mut core,
            &mut session,
            &format!("create table {table}(k int,id int)"),
        )
        .unwrap();
        let keys = tc.draw(gs::vecs(gs::integers::<usize>().max_value(3)).max_size(8));
        for (i, &key) in keys.iter().enumerate() {
            let value = ["null", "-1", "0", "1"][key];
            step(
                &mut core,
                &mut session,
                &format!("insert into {table} values({value},{i})"),
            )
            .unwrap();
        }
        keys
    });
    let mut expected = vec![];
    for (i, x) in a.iter().enumerate() {
        for (j, y) in b.iter().enumerate() {
            if *x != 0 && x == y {
                expected.push(vec![Integer(i as i64), Integer(j as i64)]);
            }
        }
    }
    for order in ["a join b", "b join a"] {
        let sql = format!("select a.id,b.id from {order} on b.k=a.k");
        let mut set = step(&mut core, &mut session, &sql).unwrap();
        let mut actual = vec![];
        let mut buffer = [vec![]];
        // At most eight outer rows, eight candidates plus EOF per pass and final EOF.
        for _ in 0..=80 {
            match set.pull_rows(&mut buffer).unwrap() {
                None => continue,
                Some(0) => break,
                Some(1) => actual.push(std::mem::take(&mut buffer[0])),
                _ => unreachable!(),
            }
        }
        assert_eq!(set.tag, format!("SELECT {}", expected.len()));
        actual.sort();
        assert_eq!(actual, expected);
    }
}

#[test]
fn suspended_join_restarts_inner_at_old_version_after_update() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "create table a(k int)",
        "create table b(k int,v int)",
        "insert into a values(1)",
        "insert into a values(1)",
        "insert into b values(1,5)",
        "insert into b values(1,6)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    let sql = "select b.v from a join b on a.k=b.k";
    let mut old = step(&mut core, &mut user, sql).unwrap();
    let mut row = [0];
    assert_eq!(old.pull(&mut row).unwrap(), 1);
    assert_eq!(row, [5]);
    step(&mut core, &mut user, "update b set v=7 where v=6").unwrap();
    assert_eq!(old.collect_rows(), [6, 5, 6]);
    assert_eq!(
        step(&mut core, &mut user, sql).unwrap().collect_rows(),
        [5, 7, 5, 7]
    );
}

#[test]
fn joins_compare_exact_numeric_keys_without_rounding() {
    let mut core = Core::default();
    let mut session = Session::default();
    for q in [
        "create table n(k numeric)",
        "create table i(k bigint)",
        "insert into n values(1.00)",
        "insert into n values(1.01)",
        "insert into i values(1)",
        "insert into i values(2)",
    ] {
        step(&mut core, &mut session, q).unwrap();
    }
    for order in ["n join i", "i join n"] {
        let q = format!("select i.k from {order} on n.k=i.k");
        assert_eq!(
            step(&mut core, &mut session, &q).unwrap().collect_rows(),
            [1]
        );
    }
}

#[test]
fn temporal_joins_keep_the_bind_zone_through_a_clock_fold() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "set time zone 'Europe/Berlin'",
        "create table civil(k timestamp)",
        "create table moments(k timestamptz,id int)",
        "insert into civil values('2025-10-26 02:30:00')",
        "insert into civil values(null)",
        "insert into moments values('2025-10-26 00:30:00+00',1)",
        "insert into moments values('2025-10-26 01:30:00+00',2)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    for order in ["civil join moments", "moments join civil"] {
        let q = format!("select id from {order} on civil.k=moments.k");
        let old = step(&mut core, &mut user, &q).unwrap();
        step(&mut core, &mut user, "set time zone 'UTC'").unwrap();
        assert_eq!(old.collect_rows(), [2]);
        assert!(
            step(&mut core, &mut user, &q)
                .unwrap()
                .collect_rows()
                .is_empty()
        );
        step(&mut core, &mut user, "set time zone 'Europe/Berlin'").unwrap();
    }
}

#[test]
fn identity_descriptor_accepts_63_bytes_and_restores_the_reservation() {
    // A single int4 field is stored as its bare name. Catalog identifiers
    // are ASCII-only, so vary the name independently of the metadata.
    let prefix = "!@-1/7/3/2;";
    let definition = sql::Sequence {
        identity: Some((0, true)),
        start: 7,
        step: 3,
        cache: 2,
    };
    for bytes in [62, 63, 64] {
        let name = "x".repeat(bytes - prefix.len());
        let fields = [sql::Field {
            name: name.clone(),
            ty: sql::Type::Int4,
        }];
        let encoded = sequence::descriptor(&fields, Some(definition));
        if bytes == 64 {
            assert_eq!(encoded.unwrap_err().code, "54000");
            continue;
        }
        let text = encoded.unwrap_or_else(|err| panic!("{bytes}-byte descriptor rejected {err:?}"));
        assert_eq!(text, format!("{prefix}{name}"));
        let (decoded, seq) = sequence::decode(&text).unwrap();
        assert_eq!(decoded, fields);
        assert_eq!(seq.identity, definition.identity);
        assert_eq!((seq.start, seq.step, seq.cache), (7, 3, 2));

        let mut core = Core::default();
        let mut session = Session::default();
        let ddl = format!(
            "create table t({name} int generated always as identity (start 7 increment by 3 cache 2))"
        );
        step(&mut core, &mut session, &ddl).unwrap();
        let next = format!("select nextval('t_{name}_seq')");
        let allocate = |core: &mut Core| {
            let mut session = Session::default();
            // The first decision commits the reservation before issuing a value.
            assert!(step(core, &mut session, &next).unwrap().tag.is_empty());
            step(core, &mut session, &next).unwrap().collect_rows()
        };
        assert_eq!(allocate(&mut core), [7]);
        let checkpoint = core.checkpoint(core.checkpoint_size()).unwrap();
        let mut restored = Core::restore(core.applied, &checkpoint).unwrap();
        // The first reservation included 10, even though only 7 was issued.
        assert_eq!(allocate(&mut restored), [13]);
    }
}

#[test]
fn joins_read_identity_values_without_advancing_the_sequence() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in [
        "create table items(id bigint generated always as identity, v int)",
        "create table refs(k int)",
        "insert into refs values(1)",
        // The reservation commits independently before the row insert.
        "insert into items(v) values(42)",
        "insert into items(v) values(42)",
    ] {
        step(&mut core, &mut user, q).unwrap();
    }
    for order in ["items join refs", "refs join items"] {
        let q = format!("select items.v from {order} on items.id=refs.k");
        assert_eq!(step(&mut core, &mut user, &q).unwrap().collect_rows(), [42]);
    }
    assert_eq!(
        step(&mut core, &mut user, "select currval('items_id_seq')")
            .unwrap()
            .collect_rows(),
        [1]
    );
}

#[test]
fn join_diagnostics_mark_the_reference_or_invalid_alias() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in ["create table a(k int)", "create table b(k int)"] {
        step(&mut core, &mut user, q).unwrap();
    }
    for (q, code, position) in [
        ("select a.id from a join b on a.k=b.k", "42703", 8),
        ("select a.k from a join b on a.missing=b.k", "42703", 29),
        ("select * from a as left join b on left.k=b.k", "42601", 20),
        ("select * from a order join b on order.k=b.k", "42601", 23),
        ("select * from a user join b on user.k=b.k", "42601", 17),
    ] {
        let diagnostic = step(&mut core, &mut user, q).err().unwrap();
        assert_eq!(
            (diagnostic.code, diagnostic.position),
            (code, position),
            "{q}"
        );
    }
}
