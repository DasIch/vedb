use super::*;

const CREATE: &str = "create table t(k text collate vedb_ascii unique)";
const UPGRADE: &str = "alter table t upgrade collation";
const VALIDATE: &str = "alter table t validate collation";
const REVERT: &str = "alter table t revert collation";

fn values(mut result: ResultSet) -> Vec<String> {
    let mut out = Vec::new();
    let mut row = [vec![]];
    for _ in query_steps() {
        match result.pull_rows(&mut row).unwrap() {
            Some(0) => return out,
            None => continue,
            Some(_) => out.push(row[0][0].text()),
        }
    }
    unreachable!("query steps require EOF")
}

fn range(
    core: &mut Core,
    session: &mut Session,
    predicate: &str,
    indexed: bool,
    expected: &[&str],
) {
    let query = format!("select * from t where {predicate} order by k");
    let result = step(core, session, &query).unwrap();
    let Rows::Scan(scan) = &result.rows else {
        panic!()
    };
    assert_eq!(scan.plan.as_ref().unwrap().text_hits.is_some(), indexed);
    assert_eq!(values(result), expected);
    let forced = format!("select * from t where ({predicate}) or false order by k");
    assert_eq!(values(step(core, session, &forced).unwrap()), expected);
}

#[test]
fn collation_upgrade_collision_and_repair() {
    let mut c = Core::default();
    let mut s = Session::default();
    for q in [
        CREATE,
        "insert into t values('a')",
        "insert into t values('Z')",
        "insert into t values('A')",
        "create table raw(k text)",
        "insert into raw values('A')",
        "create table i(k int unique)",
    ] {
        step(&mut c, &mut s, q).unwrap();
    }
    range(&mut c, &mut s, "k >= 'Z'", true, &["Z", "a"]);
    let old = step(&mut c, &mut s, "select * from t order by k").unwrap();
    step(&mut c, &mut s, UPGRADE).unwrap();
    assert_eq!(values(old), ["A", "Z", "a"]);
    range(&mut c, &mut s, "k >= 'Z'", false, &["Z"]);
    assert_eq!(
        values(step(&mut c, &mut s, "select * from t where k='A'").unwrap()),
        ["a", "A"]
    );
    assert_eq!(step(&mut c, &mut s, VALIDATE).err().unwrap().code, "23505");
    c = Core::restore(c.applied, &c.checkpoint(u64::MAX).unwrap()).unwrap();
    assert!(c.collation_active);
    for q in [
        "insert into t values('b')",
        "update t set k='z'",
        "delete from t",
    ] {
        assert_eq!(step(&mut c, &mut s, q).err().unwrap().code, "55000");
    }
    assert!(values(step(&mut c, &mut s, "select * from raw where k='a'").unwrap()).is_empty());
    step(&mut c, &mut s, "insert into i values(7)").unwrap();
    assert_eq!(
        step(&mut c, &mut s, "select * from i where k=7")
            .unwrap()
            .collect_rows(),
        [7]
    );
    for q in [REVERT, "delete from t where k='A'", UPGRADE, VALIDATE] {
        step(&mut c, &mut s, q).unwrap();
    }
    c = Core::restore(c.applied, &c.checkpoint(u64::MAX).unwrap()).unwrap();
    for (p, want) in [
        ("k >= 'A'", vec!["a", "Z"]),
        ("'A' <= k", vec!["a", "Z"]),
        ("k > 'A'", vec!["Z"]),
        ("'A' < k", vec!["Z"]),
        ("k <= 'A'", vec!["a"]),
        ("'A' >= k", vec!["a"]),
        ("k < 'Z'", vec!["a"]),
        ("'Z' > k", vec!["a"]),
        ("k = 'A'", vec!["a"]),
    ] {
        range(&mut c, &mut s, p, true, &want);
    }
    assert_eq!(
        values(step(&mut c, &mut s, "select * from t order by k desc").unwrap()),
        ["Z", "a"]
    );
    for q in [
        "insert into t values('A')",
        "update t set k='A' where k='z'",
    ] {
        assert_eq!(step(&mut c, &mut s, q).err().unwrap().code, "23505");
    }
    for q in [
        "insert into t values('x')",
        "insert into t values(null)",
        "insert into t values(null)",
        "update t set k='Q' where k='X'",
    ] {
        step(&mut c, &mut s, q).unwrap();
    }
    range(&mut c, &mut s, "k='q'", true, &["Q"]);
}

#[test]
fn collation_pending_and_snapshots() {
    let mut c = Core::default();
    let mut s = Session::default();
    let mut b = Session::default();
    for q in [
        CREATE,
        "insert into t values('a')",
        "begin",
        "update t set k='b'",
    ] {
        step(&mut c, &mut s, q).unwrap();
    }
    range(&mut c, &mut b, "k='a'", false, &["a"]);
    range(&mut c, &mut s, "k='b'", true, &["b"]);
    for q in [UPGRADE, "insert into t values('b')"] {
        assert_eq!(step(&mut c, &mut b, q).err().unwrap().code, "55P03");
    }
    step(&mut c, &mut s, "rollback").unwrap();
    step(&mut c, &mut s, "begin isolation level repeatable read").unwrap();
    range(&mut c, &mut s, "k='a'", true, &["a"]);
    step(&mut c, &mut b, "delete from t").unwrap();
    range(&mut c, &mut s, "k='a'", false, &["a"]);
    assert_eq!(step(&mut c, &mut s, UPGRADE).err().unwrap().code, "25001");
    step(&mut c, &mut s, "rollback").unwrap();
    step(&mut c, &mut s, UPGRADE).unwrap();
    step(&mut c, &mut s, VALIDATE).unwrap();
    range(&mut c, &mut s, "k='a'", true, &[]);
}

#[test]
fn collation_grants_and_admin_guards() {
    let mut c = Core::default();
    let mut s = Session::default();
    for q in [
        "create table x(k int collate vedb_ascii unique)",
        "create table x(k text collate vedb_ascii unique, v int)",
    ] {
        assert_eq!(step(&mut c, &mut s, q).err().unwrap().code, "0A000");
    }
    step(&mut c, &mut s, CREATE).unwrap();
    let insert = sql::Query::from("insert into t values('a')").with_lock_grant();
    let grant = c.decide(&s, insert.clone(), c.applied + 1).reply.unwrap();
    assert_eq!(grant.unique_keys(), [(0, 0)]);
    assert!(
        c.decide(&s, insert.with_unique_grants(grant), c.applied + 1)
            .proposal
            .is_some()
    );
    step(&mut c, &mut s, "insert into t values('a')").unwrap();
    let Some(sql::Action::Update(_, probe)) =
        sql::Query::from("update t set k='b'").lock_action(false)
    else {
        panic!()
    };
    let selected = c.decide(&s, probe, c.applied + 1);
    assert!(selected.proposal.is_none());
    assert_eq!(selected.reply.unwrap().update_homes(), &[(0, 0)]);
    let upgrade = sql::Query::from(UPGRADE);
    assert!(matches!(
        upgrade.lock_action(false),
        Some(sql::Action::Acquire(_, sql::Mode::AccessExclusive, false))
    ));
    assert!(upgrade.references_relation());
    assert!(!sql::Query::from("select 1").references_relation());
    assert!(
        matches!(sql::Query::from("grant select on t to public").lock_action(false), Some(sql::Action::Acquire(t,sql::Mode::ShareUpdateExclusive,false)) if t=="t")
    );
    let describe = c.decide(&s, upgrade.before_wait().unwrap(), c.applied + 1);
    assert!(describe.proposal.is_none() && describe.reply.is_ok());
    let mut other = Session::default();
    step(&mut c, &mut other, "begin").unwrap();
    step(&mut c, &mut other, "alter table t rename to x").unwrap();
    assert_eq!(step(&mut c, &mut s, UPGRADE).err().unwrap().code, "55P03");
    step(&mut c, &mut other, "rollback").unwrap();
    step(&mut c, &mut s, UPGRADE).unwrap();
    assert_eq!(step(&mut c, &mut s, UPGRADE).err().unwrap().code, "55000");
    assert_eq!(
        step(&mut c, &mut s, "select k,count(*) from t group by k")
            .err()
            .unwrap()
            .code,
        "0A000"
    );
    step(&mut c, &mut s, VALIDATE).unwrap();
    assert_eq!(step(&mut c, &mut s, REVERT).err().unwrap().code, "55000");
}

#[test]
fn collation_rejects_bad_descriptors_and_overflow() {
    for d in ["!C12!tx", "!C23!tx", "!C11!ix", "!C11!tx,ty"] {
        assert!(tuple::fields(d).is_err());
    }
    assert!(!super::super::collation::transition("!C11!tx", "!C22!tx"));
    assert!(!super::super::collation::transition("!C11!tx", "!C21!ty"));
    let mut c = Core::default();
    let mut s = Session::default();
    step(&mut c, &mut s, CREATE).unwrap();
    let q = |i| format!("insert into t values('{i}{}')", "s".repeat(2200));
    for i in 0..64 {
        step(&mut c, &mut s, &q(i)).unwrap();
    }
    step(&mut c, &mut s, "insert into t values('small')").unwrap();
    let mut keys = (0..64)
        .map(|i| format!("{i}{}", "s".repeat(2200)))
        .collect::<Vec<_>>();
    keys.sort();
    range(
        &mut c,
        &mut s,
        "k<'a'",
        true,
        &keys.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    assert_eq!(step(&mut c, &mut s, &q(64)).err().unwrap().code, "54000");
    step(&mut c, &mut s, UPGRADE).unwrap();
    step(&mut c, &mut s, VALIDATE).unwrap();
    let expected = format!("9{}", "s".repeat(2200));
    range(&mut c, &mut s, "k>='9s'", true, &[&expected, "small"]);
}

#[test]
fn collation_tree_survives_validation_and_read_barriers() {
    let mut c = Core::default();
    let mut s = Session::default();
    for q in [CREATE, "insert into t values('A')", UPGRADE, VALIDATE] {
        step(&mut c, &mut s, q).unwrap();
    }
    assert!(c.heap.lock().unwrap().text_index.is_some());
    c.apply_committed(c.applied + 1, &Command::Noop.encode())
        .unwrap();
    assert!(c.heap.lock().unwrap().text_index.is_some());
    range(&mut c, &mut s, "k='a'", true, &["A"]);
    step(&mut c, &mut s, "insert into t values('B')").unwrap();
    assert!(c.heap.lock().unwrap().text_index.is_none());
    range(&mut c, &mut s, "k='b'", true, &["B"]);
}

#[test]
fn collation_rejects_malformed_maintenance_and_catalog_redo() {
    assert!(
        sql::Query::from("alter table 42 upgrade collation")
            .lock_action(false)
            .is_none()
    );
    let mut c = Core::default();
    step(&mut c, &mut Session::default(), CREATE).unwrap();
    let mut heap = c.heap.lock().unwrap();
    let binding = heap.lookup(Session::default().database, "t", None).unwrap();
    let change = |descriptor: &str| Change {
        relation: binding.relation,
        expected_version: binding.version,
        before: "t".into(),
        after: "t".into(),
        edit: None,
        descriptor: descriptor.into(),
    };
    let mut bytes = Vec::new();
    change("!tk").encode(&mut bytes);
    assert!(Change::decode(&bytes).is_err());
    let skip_validation = change("!C22!tk");
    assert!(
        heap.apply_catalog(
            c.applied + 1,
            skip_validation,
            None,
            catalog::Apply::Validate
        )
        .is_err()
    );
}

#[test]
fn collation_pending_tracks_live_savepoint_segments() {
    for change in [
        "insert into t values('b')",
        "update t set k='b'",
        "alter table t rename to u",
    ] {
        let mut c = Core::default();
        let mut writer = Session::default();
        let mut other = Session::default();
        for q in [
            CREATE,
            "insert into t values('a')",
            "begin",
            "savepoint outer_s",
            "savepoint inner_s",
            change,
        ] {
            step(&mut c, &mut writer, q).unwrap();
        }
        if !change.starts_with("alter") {
            range(&mut c, &mut writer, "k='b'", true, &["b"]);
            assert_eq!(
                step(&mut c, &mut other, "insert into t values('b')")
                    .err()
                    .unwrap()
                    .code,
                "55P03"
            );
        }
        assert_eq!(
            step(&mut c, &mut other, UPGRADE).err().unwrap().code,
            "55P03"
        );
        step(&mut c, &mut writer, "rollback to outer_s").unwrap();
        step(&mut c, &mut other, "insert into t values('b')").unwrap();
        step(&mut c, &mut other, UPGRADE).unwrap();
        step(&mut c, &mut writer, "commit").unwrap();
        step(&mut c, &mut other, VALIDATE).unwrap();
        range(&mut c, &mut other, "k='B'", true, &["b"]);
    }
}
