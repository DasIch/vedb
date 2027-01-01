use super::*;

#[test]
fn typed_base_preserves_boundaries_nulls_and_snapshot_across_page_growth() {
    use sql::Scalar::{Integer, Null, Text};
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table old(v int)",
        "insert into old values(1)",
        "insert into old values(null)",
        "insert into old values(3)",
        "create table typed(v text)",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    let full = "x".repeat(SIZE - slot(1) - 3);
    step(
        &mut core,
        &mut session,
        &format!("insert into typed values('{full}')"),
    )
    .unwrap();
    let mut scan = step(&mut core, &mut session, "select * from typed").unwrap();
    assert_eq!(
        step(
            &mut core,
            &mut session,
            &format!("insert into typed values('{}')", "x".repeat(12 * 1024 + 1))
        )
        .err()
        .unwrap()
        .code,
        "54000"
    );
    step(&mut core, &mut session, "insert into typed values(null)").unwrap();
    let mut batch = [vec![]];
    assert_eq!(scan.pull_rows(&mut batch).unwrap(), Some(1));
    assert_eq!(batch[0], [Text(full.clone())]);
    assert_eq!(scan.pull_rows(&mut batch).unwrap(), Some(0));
    let image = core.checkpoint(u64::MAX).unwrap();
    let mut restored = Core::restore(core.applied, &image).unwrap();
    assert_eq!(restored.checkpoint(u64::MAX).unwrap(), image);
    for (name, expected) in [
        ("old", vec![Integer(1), Null, Integer(3)]),
        ("typed", vec![Text(full), Null]),
    ] {
        let mut set = step(
            &mut restored,
            &mut session,
            &format!("select * from {name}"),
        )
        .unwrap();
        let mut got = vec![];
        for _ in query_steps() {
            match set.pull_rows(&mut batch).unwrap() {
                Some(0) => break,
                None => continue,
                Some(1) => got.push(batch[0].pop().unwrap()),
                _ => unreachable!(),
            }
        }
        assert_eq!(got, expected);
    }
}

#[test]
fn malformed_typed_page_fails_before_publication() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(v text,b bool)").unwrap();
    let insert = core
        .decide(&session, "insert into t values('a',true)", 2)
        .proposal
        .unwrap();
    for (offset, invalid) in [
        (18, 1),
        (19 + HEADER, 0),
        (19 + SIZE - 1, 2),
        (19 + SIZE - 2, 0xff),
        (19 + SIZE - 3, 0xff),
    ] {
        let mut bad = insert.clone();
        bad[offset] = invalid;
        assert!(core.apply_committed(2, &bad).is_err());
        assert_eq!(core.applied, 1);
    }
    core.apply_committed(2, &insert).unwrap();
}

#[test]
fn typed_projections_and_predicates() {
    use sql::Scalar::{Bool, Bytea, Integer, Null, Text};
    let mut core = Core::default();
    let mut session = Session::default();
    step(
        &mut core,
        &mut session,
        "create table t(a smallint,b int,c bigint,d text,e bytea,f boolean)",
    )
    .unwrap();
    step(
        &mut core,
        &mut session,
        r"insert into t values(-12,23,2147483648,'9','\001\\',true)",
    )
    .unwrap();
    step(
        &mut core,
        &mut session,
        "insert into t(f,a) values('off',null)",
    )
    .unwrap();
    for (q, expected) in [
        (
            r#"select +2, CAST('yes' AS bool), FALSE::text, '3'::int2, NULL::int4, '45'::bigint, 'foo'::bytea AS "ABC""#,
            vec![
                Integer(2),
                Bool(true),
                Text("false".into()),
                Integer(3),
                Null,
                Integer(45),
                Bytea(b"foo".to_vec()),
            ],
        ),
        (
            "select b::bigint as v, cast(d as integer), f::int4, e::text from t where (a<=0 and b>=23) or f is null",
            vec![Integer(23), Integer(9), Integer(1), Text("\\x015c".into())],
        ),
        (
            "select not f, a is null, f and null, f or null, 0::bool from t where f is false",
            vec![Bool(true), Bool(true), Bool(false), Null, Bool(false)],
        ),
        (
            "select a<b,c>b,b<>a, d='9',e from t where f is not false and a!=0",
            vec![
                Bool(true),
                Bool(true),
                Bool(true),
                Bool(true),
                Bytea(vec![1, 92]),
            ],
        ),
        (
            "select null and false, null or true, true or null, not null, null=1, 'a'::text::bytea",
            vec![
                Bool(false),
                Bool(true),
                Bool(true),
                Null,
                Null,
                Bytea(vec![97]),
            ],
        ),
    ] {
        let mut set = step(&mut core, &mut session, q).unwrap();
        let mut batch = [vec![], vec![]];
        assert_eq!(set.pull_rows(&mut batch).unwrap(), Some(1), "{q}");
        assert_eq!(batch[0], expected);
    }
    for (q, code) in [
        ("insert into t(a,a) values(1,2)", "42701"),
        ("create table u(a int,a text)", "42701"),
        ("insert into t(a) values(1,2)", "42601"),
        ("select *", "42601"),
        ("select 'yes'::int", "22P02"),
        ("select 'o'::bool", "22P02"),
        ("select '99999999999999999999'::int8", "22003"),
        ("select 32768::int2", "22003"),
        ("select 2147483648::int4", "22003"),
        ("select 1::bytea", "42846"),
        ("select 1::xyz", "42704"),
        ("select b from t where a", "42804"),
        ("select d = 1 from t", "42883"),
        ("select missing from t", "42703"),
        ("select '1'::int,", "42601"),
        ("select * from t order by b offset 2", "0A000"),
        (r"select '\1234\a'::bytea", "22P02"),
        (r"select '\x0'::bytea", "22023"),
    ] {
        assert_eq!(
            step(&mut core, &mut session, q).err().unwrap().code,
            code,
            "{q}"
        );
    }
}

#[hegel::test]
fn nullable_row_codec_round_trip(tc: TestCase) {
    use sql::Scalar::{Bool, Bytea, Integer, Null, Text};
    let fields = tuple::fields("!sa,ib,lc,td,xe,bf,ig,th,bi").unwrap();
    assert_eq!(
        tuple::descriptor(&fields).unwrap(),
        "!sa,ib,lc,td,xe,bf,ig,th,bi"
    );
    let mut page = catalog::empty_page(1, "#0", "!sa,ib,lc,td,xe,bf,ig,th,bi");
    let mut out = vec![];
    for nulls in tc.draw(gs::vecs(gs::integers::<u16>()).min_size(1).max_size(10)) {
        let bytes = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(64));
        let mut row = vec![
            Integer(tc.draw(gs::integers::<i16>()).into()),
            Integer(tc.draw(gs::integers::<i32>()).into()),
            Integer(tc.draw(gs::integers::<i64>())),
            Text("Σπ".repeat(bytes.len())),
            Bytea(bytes),
            Bool(false),
            Integer(42),
            Text(String::new()),
            Bool(true),
        ];
        for (i, v) in row.iter_mut().enumerate() {
            if nulls & (1 << i) != 0 {
                *v = Null;
            }
        }
        assert!(
            !tuple::Encoded::new(&page, &fields, row.clone())
                .unwrap()
                .append(&mut page)
        );
        out.push(row);
    }
    tuple::validate(&page, 0).unwrap();
    for (i, row) in out.iter().enumerate() {
        assert_eq!(&tuple::inline_fields(&page, i, &fields).unwrap(), row);
    }
}

#[test]
fn filtered_page_yields_before_eof_and_invalid_descriptors_fail_closed() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table t(a int,b bool)").unwrap();
    for _ in 0..128 {
        step(&mut core, &mut session, "insert into t values(0,null)").unwrap();
    }
    step(&mut core, &mut session, "insert into t values(1,true)").unwrap();
    let mut set = step(
        &mut core,
        &mut session,
        "select -2::int4, +3::int8, b is not unknown from t where b",
    )
    .unwrap();
    let mut buffer = [vec![]];
    assert_eq!(set.pull_rows(&mut buffer).unwrap(), None);
    assert_eq!(set.pull_rows(&mut buffer).unwrap(), Some(1));
    assert_eq!(
        buffer[0],
        [
            sql::Scalar::Integer(-2),
            sql::Scalar::Integer(3),
            sql::Scalar::Bool(true)
        ]
    );
    assert_eq!(set.pull_rows(&mut buffer).unwrap(), Some(0));
    for malformed in ["!", "!zx", "!ia,ta", "!t1", "!ta,", "1"] {
        assert!(tuple::fields(malformed).is_err());
    }
    for (q, code) in [
        ("select -1::text", "42883"),
        ("select 1 is unknown", "42804"),
        ("select 1=2=3", "42601"),
        ("select a from t where a ! = 1", "42601"),
    ] {
        assert_eq!(step(&mut core, &mut session, q).err().unwrap().code, code);
    }
}
