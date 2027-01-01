use super::*;

#[test]
fn dense_page_scans_bound_evaluations_across_filters_and_group_buffers() {
    use sql::Scalar::{Integer, Null};

    // The spill directory holds 128 keys. Even starting full, one step
    // can seal at most one directory if it visits at most 128 visible
    // rows on one page. Smaller evaluation budgets are safe too.
    const MAX_EVALUATIONS: usize = 128;
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k smallint)");
    for _ in 0..129 {
        run("insert into t values(null)");
        run("insert into t values(1)");
    }
    // A distinct final key exposes a dropped partial batch.
    run("insert into t values(2)");

    let mut trace = |query, width| {
        let mut result = run(query);
        let Rows::Scan(scan) = &result.rows else {
            panic!("expected heap scan");
        };
        assert_eq!((scan.pages, scan.last_count), (1, 259));
        let end = scan.last_count;
        let mut buffer = vec![vec![]; width];
        let mut yields = vec![];
        let mut rows = vec![];
        let mut previous = 0;
        let mut check_step = |next: usize| {
            assert!(
                next > previous && next - previous <= MAX_EVALUATIONS,
                "scan advanced from {previous} to {next}"
            );
            previous = next;
        };
        for _ in query_steps() {
            match result.pull_rows(&mut buffer).unwrap() {
                None => {
                    let Rows::Scan(scan) = &result.rows else {
                        panic!("expected heap scan");
                    };
                    // Every slot is visible and neither query uses index pruning,
                    // so the slot delta counts evaluations even with no output.
                    assert!(scan.candidates.is_none());
                    check_step(scan.slot);
                    yields.push(scan.slot);
                }
                Some(0) => break,
                Some(n) => rows.extend_from_slice(&buffer[..n]),
            }
        }
        check_step(end);
        rows.sort();
        (yields, rows)
    };

    let (_, rejected) = trace("select k from t where k+0<0", 1);
    assert!(rejected.is_empty());
    let query = "select k,count(*),count(k) from t group by k";
    let narrow = trace(query, 2);
    assert_eq!(narrow, trace(query, 128));
    assert_eq!(
        narrow.1,
        [
            vec![Null, Integer(129), Integer(0)],
            vec![Integer(1), Integer(129), Integer(129)],
            vec![Integer(2), Integer(1), Integer(1)],
        ]
    );
}

#[test]
fn filtered_projection_compacts_in_order_across_buffer_refills() {
    use sql::Scalar::{Bool, Integer};
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k int,v int)");
    for pair in ["1,null", "2,1", "3,2", "4,null", "5,2", "6,1", "7,2"] {
        run(&format!("insert into t values({pair})"));
    }
    let mut pull = |sql, width, batch| {
        let mut result = run(sql);
        let Rows::Scan(scan) = &result.rows else {
            panic!("expected scan");
        };
        assert_eq!(scan.plan.as_ref().unwrap().can_batch(), batch, "{sql}");
        let mut buffer = vec![vec![]; width];
        let mut rows = vec![];
        for _ in query_steps() {
            match result.pull_rows(&mut buffer).unwrap() {
                Some(0) => break,
                Some(n) => rows.extend_from_slice(&buffer[..n]),
                None => continue,
            }
        }
        rows
    };
    let expected = vec![
        vec![Bool(false), Integer(3)],
        vec![Bool(true), Integer(5)],
        vec![Bool(true), Integer(7)],
    ];
    for width in [1, 2, 3, 4, 5, 128] {
        assert_eq!(pull("select k>3,k from t where v>1", width, true), expected);
        assert_eq!(
            pull("select k>3,k from t where v+0>1", width, false),
            expected
        );
    }
    for sql in [
        "select k>3,k+0 from t where v>1",
        "select k>3,k from t where v>1 order by k",
    ] {
        assert_eq!(pull(sql, 2, false), expected);
    }
    assert_eq!(
        pull("select k>3,k from t where v>1 limit 2", 5, true),
        expected[..2]
    );
    assert_eq!(pull("select k from t", 5, false).len(), 7);
    // Keep the reporting workload in tests/batch_scan.py eligible.
    let report = "select k,count(*),count(v) from t where v > 1 or k is null group by k";
    assert_eq!(pull(report, 2, true).len(), 3);
}

#[test]
fn nullable_group_batches_flush_partial_buffers_without_early_yields() {
    use sql::Scalar::Integer;
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k int,v int)");
    for pair in ["1,null", "2,3", "1,4", "2,null", "1,5"] {
        run(&format!("insert into t values({pair})"));
    }
    let query = "select k,count(*) from t where v is not null group by k";
    let expected = vec![vec![Integer(1), Integer(2)], vec![Integer(2), Integer(1)]];
    // Two full buffers and one remaining row all fit in one page step.
    let mut result = run(query);
    let mut buffer = [vec![], vec![]];
    assert_eq!(result.pull_rows(&mut buffer).unwrap(), Some(2));
    buffer.sort();
    assert_eq!(buffer.as_slice(), expected);
    assert_eq!(result.pull_rows(&mut buffer).unwrap(), Some(0));
    assert_eq!(grouped(run(query)).unwrap(), expected);
    assert_eq!(
        grouped(run(
            "select k,count(*) from t where v>0 and (k=1 or k=2) group by k"
        ))
        .unwrap(),
        expected
    );
    assert_eq!(
        grouped(run("select k,count(*) from t where v+0>0 group by k")).unwrap(),
        expected
    );
}

#[hegel::test]
fn grouped_counts_match_filtered_multisets(tc: TestCase) {
    use sql::Scalar::{Integer, Null};
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k int,v int)");
    let mut rows = vec![];
    for value in tc.draw(gs::vecs(gs::integers::<u8>().max_value(15)).max_size(32)) {
        let k = match value % 4 {
            0 => "NULL".into(),
            n => n.to_string(),
        };
        let v = match value / 4 {
            0 => "NULL".into(),
            n => n.to_string(),
        };
        run(&format!("insert into t values({k},{v})"));
        rows.push((value % 4, value / 4));
    }
    let old = run(
        "select k as key,count(*),count(v) as n,count(k) from t where v is null or v > 1 group by k",
    );
    run("insert into t values(99,99)");
    let mut expected = vec![];
    for k in 0..4 {
        let matches = rows.iter().filter(|&&(key, v)| key == k && v != 1);
        let all = matches.clone().count() as i64;
        if all > 0 {
            let present = matches.filter(|&&(_, v)| v != 0).count() as i64;
            expected.push(vec![
                if k == 0 { Null } else { Integer(k.into()) },
                Integer(all),
                Integer(present),
                Integer(if k == 0 { 0 } else { all }),
            ]);
        }
    }
    assert_eq!(grouped(old).unwrap(), expected);
}

#[test]
fn grouping_spills_distinct_keys_and_combines_repeated_counts() {
    use sql::Scalar::{Integer, Text};
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql);
    run("create table t(k text, v int)").unwrap();
    for (q, code) in [
        ("select * from t group by k", "0A000"),
        ("select k::int from t group by k", "0A000"),
        ("select count(*) from t", "0A000"),
        ("select count(true) from t group by k", "0A000"),
        ("select v from t group by k", "42803"),
        ("select count(x) from t group by k", "42703"),
    ] {
        assert_eq!(run(q).err().unwrap().code, code);
    }
    let q = "select k,count(*) from t group by k";
    for n in (0..128).chain(std::iter::repeat_n(0, 256)) {
        run(&format!("insert into t values('{n:0256}',{n})")).unwrap();
    }
    let mut partial = run(q).unwrap();
    assert_eq!(partial.pull_rows(&mut [vec![]]).unwrap(), None);
    drop(partial);
    let rows = grouped(run(q).unwrap()).unwrap();
    assert_eq!(rows.len(), 128);
    assert_eq!(rows[0], [Text("0".repeat(256)), Integer(257)]);
    run("insert into t values('x',128)").unwrap();
    run(&format!("insert into t values('{:0256}',0)", 0)).unwrap();
    let rows = grouped(run(q).unwrap()).unwrap();
    assert_eq!(rows.len(), 129);
    assert_eq!(rows[0], [Text("0".repeat(256)), Integer(258)]);
    assert_eq!(
        grouped(run("select v from t group by v").unwrap())
            .unwrap()
            .len(),
        129
    );
    assert_eq!(
        grouped(run("select k from t where v=128 group by k").unwrap()).unwrap(),
        [vec![Text("x".into())]]
    );
}

#[test]
fn grouping_spills_excess_key_bytes_even_with_few_groups() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k bytea)");
    for n in 0..=16 {
        run(&format!("insert into t values('{n:02048}')"));
    }
    let q = "select count(*) from t group by k";
    assert_eq!(
        grouped(run(q)).unwrap(),
        vec![vec![sql::Scalar::Integer(1)]; 17]
    );
}

#[test]
fn grouping_numeric_keys_uses_value_equality_and_charges_text_length() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create table t(k numeric)");
    for key in ["1.00", "1.0", "1"] {
        run(&format!("insert into t values({key})"));
    }
    let q = "select count(*) from t group by k";
    assert_eq!(grouped(run(q)).unwrap(), [vec![sql::Scalar::Integer(3)]]);
    for n in 10..27 {
        run(&format!("insert into t values('{n}{}')", "0".repeat(2046)));
    }
    run("insert into t values(1.000)");
    let mut expected = vec![vec![sql::Scalar::Integer(1)]; 17];
    expected.push(vec![sql::Scalar::Integer(4)]);
    assert_eq!(grouped(run(q)).unwrap(), expected);
}

#[test]
fn aggregate_join_keeps_duplicate_pairs_and_skips_null_keys() {
    use sql::Scalar::Integer;
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql);
    run("create table a(k int)").unwrap();
    run("create table b(k int,v int)").unwrap();
    for (k, v) in [("1", "4"), ("1", "null"), ("2", "7"), ("null", "9")] {
        run(&format!("insert into a values({k})")).unwrap();
        run(&format!("insert into b values({k},{v})")).unwrap();
    }
    let query = "select x.k,count(*),count(y.v) from a x join b y on x.k=y.k group by x.k";
    assert_eq!(
        grouped(run(query).unwrap()).unwrap(),
        [
            vec![Integer(1), Integer(4), Integer(2)],
            vec![Integer(2), Integer(1), Integer(1)]
        ]
    );
    for (suffix, keys) in [
        ("order by x.k asc limit 2", vec![1, 2]),
        ("order by x.k desc limit 1", vec![2]),
        ("order by k", vec![1, 2]),
    ] {
        let mut result = run(&format!("{query} {suffix}")).unwrap();
        assert_eq!(result.ordering[0].slot, 0);
        let mut row = [vec![]];
        let mut actual = vec![];
        for _ in query_steps() {
            match result.pull_rows(&mut row).unwrap() {
                None => continue,
                Some(0) => break,
                Some(_) => actual.push(row[0][0].clone()),
            }
        }
        assert_eq!(actual, keys.into_iter().map(Integer).collect::<Vec<_>>());
    }
    assert_eq!(
        run(&format!("{query} order by y.v")).err().unwrap().code,
        "42803"
    );
    assert_eq!(
        run("select count(*) from a group by k order by k")
            .err()
            .unwrap()
            .code,
        "0A000"
    );
    assert_eq!(
        run("select x.k from a x join b y on x.k=y.k order by y.v desc nulls last limit 1")
            .unwrap()
            .collect_rows(),
        [2]
    );
    assert_eq!(
        run(&format!("explain analyze {query}")).err().unwrap().code,
        "0A000"
    );
    assert_eq!(
        run(&query.replace("count(y.v)", "count(k)"))
            .err()
            .unwrap()
            .code,
        "42702"
    );
}

#[test]
fn grouping_diagnostics_point_to_offending_token() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(k int,v int)").unwrap();
    for (query, code, position) in [
        ("select count( from t group by k", "42601", 15),
        ("select v,count(*) from t group by k", "42803", 8),
        ("select count(*) from t group by null", "42601", 33),
        ("select count(*) from t group by true", "42601", 33),
    ] {
        let diagnostic = step(&mut core, &mut session, query).err().unwrap();
        assert_eq!((diagnostic.code, diagnostic.position), (code, position));
    }
}
