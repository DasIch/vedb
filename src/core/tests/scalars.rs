use super::*;

#[test]
fn numeric_redo_rejects_noncanonical_values_before_publication() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table n(x numeric)").unwrap();
    let insert = core
        .decide(&session, "insert into n values(1.0)", 2)
        .proposal
        .unwrap();
    for payload in [b"01.", b"1e0", b"nan", b"1.x", b"1.\xff"] {
        let mut bad = insert.clone();
        bad[19 + SIZE - 3..19 + SIZE].copy_from_slice(payload);
        assert!(core.apply_committed(2, &bad).is_err());
        assert_eq!(core.applied, 1);
    }
    core.apply_committed(2, &insert).unwrap();
    let restored = Core::restore(2, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(restored.applied, 2);
}

#[test]
fn numeric_projection_arithmetic_and_wire_values() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (expr, expected) in [
        ("0.1+0.2", "0.3"),
        ("1.2e3 - .5", "1199.5"),
        ("1.23e-2 * 10", "0.1230"),
        ("1.0/3", "0.33333333333333333333"),
        ("-1.0/6", "-0.16666666666666666667"),
        ("15.5%2", "1.5"),
        ("round(-1.235,2)", "-1.24"),
        ("round(25.0,-1)", "30"),
        ("round(1.0,3)", "1.000"),
        ("round(1.5)", "2"),
        ("round('NaN'::numeric)", "NaN"),
        ("'NaN'::numeric+1", "NaN"),
        ("'NaN'::numeric='NaN'::numeric", "t"),
        ("'NaN'::numeric>100", "t"),
        ("0.00100=1e-3", "t"),
        ("-(1.2+2)", "-3.2"),
        ("(-1.5)::int", "-2"),
        ("cast(3 as decimal)", "3"),
        (
            "'123456789012345678901234567890.00'::numeric",
            "123456789012345678901234567890.00",
        ),
        (
            "1::int2 + 2::int4 * 3::int8 - 7::int / 2::int % 2::int",
            "6",
        ),
    ] {
        let mut set = step(&mut core, &mut session, &format!("select {expr}")).unwrap();
        let mut rows = [vec![]];
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(1), "{expr}");
        assert_eq!(rows[0][0].text(), expected, "{expr}");
    }
    for (expr, words) in [
        ("-12345.6700", vec![3u16, 1, 0x4000, 4, 1, 2345, 6700]),
        ("0.00", vec![0, 0, 0, 2]),
        ("'NaN'::numeric", vec![0, 0, 0xc000, 0]),
        ("0.00001", vec![1, 65534, 0, 5, 1000]),
    ] {
        let mut set = step(&mut core, &mut session, &format!("select {expr}")).unwrap();
        let mut rows = [vec![]];
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(1));
        assert_eq!(
            rows[0][0].binary(sql::Type::Numeric),
            words
                .into_iter()
                .flat_map(u16::to_be_bytes)
                .collect::<Vec<_>>(),
            "{expr}"
        );
    }
}

#[test]
fn numeric_errors_preserve_sqlstate() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (expr, code) in [
        ("1.0/0", "22012"),
        ("1.0%0", "22012"),
        ("1e+", "42601"),
        ("'NaN'::numeric::int", "0A000"),
        ("'x'::numeric", "22P02"),
        ("'1efoo'::numeric", "22P02"),
        ("'1e99999999999999'::numeric", "22003"),
        ("32767.5::int2", "22003"),
        ("1e131073", "22003"),
        ("1e131072", "22003"),
        ("true+true", "42883"),
        ("1::int/0", "22012"),
    ] {
        assert_eq!(
            step(&mut core, &mut session, &format!("select {expr}"))
                .err()
                .unwrap()
                .code,
            code,
            "{expr}"
        );
    }
}

#[test]
fn numeric_updates_keep_exact_values_across_checkpoint() {
    let mut core = Core::default();
    let mut session = Session::default();
    step(&mut core, &mut session, "create table n(x numeric)").unwrap();
    step(&mut core, &mut session, "insert into n values(0.10)").unwrap();
    let update = core
        .decide(&session, "update n set x=x+0.20 where x=0.1", 3)
        .proposal
        .unwrap();

    core.apply_committed(3, &update).unwrap();
    let mut restored = Core::restore(3, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    let mut result = step(&mut restored, &mut session, "select x from n where x=0.3").unwrap();
    let mut rows = [vec![]];
    assert_eq!(result.pull_rows(&mut rows).unwrap(), Some(1));
    assert_eq!(rows[0][0].text(), "0.30");
}

#[test]
fn civil_time_and_instants_survive_checkpoint_and_zone_changes() {
    let mut core = Core::default();
    let mut client = Session::default();
    for sql in [
        "create table moments (wall timestamp without time zone, moment timestamp with time zone)",
        "begin",
        "set time zone 'Europe/Berlin'",
        "set local timezone to UTC",
        "commit",
        "insert into moments values(timestamp '2024-03-31 02:30',timestamptz '2024-03-31 02:30')",
        "insert into moments values('2024-10-27 02:30:00.1', timestamp $$2024-10-27 02:30:00.1$$::timestamptz)",
        "begin",
        "reset timezone",
        "rollback",
    ] {
        step(&mut core, &mut client, sql).unwrap();
    }
    let mut core = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    let mut other = Session::default();
    for (session, zone, expected) in [
        (
            &mut client,
            "Europe/Berlin",
            ["2024-03-31 03:30:00+02", "2024-10-27 02:30:00.1+01"],
        ),
        (
            &mut other,
            "UTC",
            ["2024-03-31 01:30:00+00", "2024-10-27 01:30:00.1+00"],
        ),
    ] {
        assert_eq!(
            step(&mut core, session, "show timezone")
                .unwrap()
                .text
                .as_deref(),
            Some(zone)
        );
        let mut set = step(
            &mut core,
            session,
            "select wall,moment,moment::text,moment::timestamp from moments",
        )
        .unwrap();
        let mut rows = [vec![], vec![]];
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(2));
        for ((row, local), instant) in rows
            .iter()
            .zip(["2024-03-31 02:30:00", "2024-10-27 02:30:00.1"])
            .zip(expected)
        {
            assert_eq!(row[0].text(), local);
            assert_eq!(row[1].text(), instant);
            assert_eq!(row[2].text(), instant);
            assert_eq!(row[3].text(), &instant[..instant.len() - 3]);
        }
    }
}

#[test]
fn timestamp_input_and_diagnostics() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(&mut core, &mut s, "set timezone='UTC'").unwrap();
    for suffix in ["Z", " UTC", "+00", "+00:00", "+0000"] {
        let q = format!("select '2000-01-01 00:00{suffix}'::text::timestamptz");
        let mut set = step(&mut core, &mut s, &q).unwrap();
        let mut row = [vec![]];
        set.pull_rows(&mut row).unwrap();
        assert_eq!(row[0][0].binary(sql::Type::Timestamptz), [0; 8]);
    }
    for (sql, code) in [
        ("select timestamp '2024-02-30'", "22008"),
        ("select timestamptz 'bad'", "22007"),
        ("select timestamptz '2024-10-27 02:30+16'", "22009"),
        (
            "select timestamptz '2024-10-27 02:30 Europe/Nowhere'",
            "22007",
        ),
        ("select timestamptz '2024-10-27 02:30:00.1234567'", "0A000"),
        ("select timestamp '2024-10-27 02:30:00.x'", "22007"),
        ("select timestamp '0000-01-01'", "22008"),
        ("select timestamp with time zone 1", "42601"),
        ("set time zone 'No/Zone'", "22023"),
    ] {
        assert_eq!(
            step(&mut core, &mut s, sql).err().unwrap().code,
            code,
            "{sql}"
        );
    }
}

#[test]
fn numeric_first_column_with_identity_activates_both_formats() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create table t(amount numeric,id bigint generated always as identity)",
    )
    .unwrap();
    let insert = "insert into t(amount) values(0.30)";
    step(&mut core, &mut s, insert).unwrap();
    step(&mut core, &mut s, insert).unwrap();
    let mut restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(
        step(&mut restored, &mut s, "select id from t where amount=0.3")
            .unwrap()
            .collect_rows(),
        [1]
    );
}

#[test]
fn timestamp_identity_reservation_preserves_session_zone() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(
        &mut core,
        &mut s,
        "create table t(moment timestamptz,id bigint generated always as identity)",
    )
    .unwrap();
    step(&mut core, &mut s, "set time zone 'Europe/Berlin'").unwrap();
    let insert = "insert into t(moment) values('2024-07-01 12:00:00')";
    step(&mut core, &mut s, insert).unwrap();
    step(&mut core, &mut s, insert).unwrap();
    let mut restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    assert_eq!(
        step(
            &mut restored,
            &mut Session::default(),
            "select id from t where moment='2024-07-01 10:00:00+00'"
        )
        .unwrap()
        .collect_rows(),
        [1]
    );
}
