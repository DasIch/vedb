use super::*;

#[test]
fn discovery_uses_database_scoped_identity_and_transactional_acl() {
    fn query(core: &mut Core, who: &mut Session, sql: &str) -> Vec<sql::Row> {
        let mut set = step(core, who, sql).unwrap();
        let mut out = vec![];
        let mut chunk = [vec![]];
        for _ in query_steps() {
            match set.pull_rows(&mut chunk).unwrap() {
                Some(0) => break,
                Some(1) => out.push(std::mem::take(&mut chunk[0])),
                None => continue,
                _ => unreachable!(),
            }
        }
        out
    }
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    step(&mut core, &mut owner, "create table t(v int, note text)").unwrap();
    let classes = "select relname, oid, reltype from pg_catalog.pg_class where relnamespace=2200";
    let types =
        "select typname, oid, typrelid from pg_type where typtype='c' and typnamespace=2200";
    let columns =
        "select column_name, data_type from information_schema.columns order by ordinal_position";
    let attrs =
        "select attname,attrelid,atttypid from pg_attribute where attrelid=16384 order by attnum";
    for sql in [classes, types, columns, attrs] {
        assert!(query(&mut core, &mut reader, sql).is_empty());
    }
    step(&mut core, &mut owner, "begin").unwrap();
    access_step(&mut core, &mut owner, "grant select on t to reader", 2);
    assert!(query(&mut core, &mut reader, classes).is_empty());
    step(&mut core, &mut owner, "commit").unwrap();
    let before = query(&mut core, &mut reader, classes).remove(0);
    let ty = query(&mut core, &mut reader, types).remove(0);
    assert_eq!(before[1], ty[2]);
    assert_eq!(before[2], ty[1]);
    let attr = query(&mut core, &mut reader, attrs);
    assert_eq!(attr[0][1], before[1]);
    assert_eq!(attr[0][2], sql::Scalar::Integer(23));
    assert_eq!(attr[1][2], sql::Scalar::Integer(25));
    assert_eq!(
        query(&mut core, &mut reader, columns)[0][1].text(),
        "integer"
    );
    step(&mut core, &mut owner, "alter table t rename to u").unwrap();
    let base = core.checkpoint(u64::MAX).unwrap();
    core = Core::restore(core.applied, &base).unwrap();
    let after = query(&mut core, &mut reader, classes).remove(0);
    assert_eq!(after[0].text(), "u");
    assert_eq!(before[1..], after[1..]);
    let mut different = Session::new(DatabaseId(15)).authenticated(RoleId::new(1).unwrap());
    assert!(query(&mut core, &mut different, classes).is_empty());
    access_step(&mut core, &mut owner, "revoke select on u from reader", 2);
    for sql in [classes, types, columns, attrs] {
        assert!(query(&mut core, &mut reader, sql).is_empty());
    }
    step(&mut core, &mut owner, "drop table u").unwrap();
    step(&mut core, &mut owner, "create table t(v int)").unwrap();
    assert_ne!(before[1], query(&mut core, &mut owner, classes)[0][1]);
}

fn one(mut set: Output) -> Vec<String> {
    let mut batch = [vec![]];
    assert_eq!(set.pull_rows(&mut batch).unwrap(), Some(1));
    let values = batch[0].iter().map(sql::Scalar::text).collect();
    assert_eq!(set.pull_rows(&mut batch).unwrap(), Some(0));
    values
}

#[test]
fn driver_lookup_freezes_the_composite_name_at_bind() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(&mut core, &mut user, "create table discovery(v int)").unwrap();
    let driver = "SELECT typname AS name, oid, typarray AS array_oid,
        oid::regtype::text AS regtype, typdelim AS delimiter
        FROM pg_type t WHERE t.oid = to_regtype($1) ORDER BY t.oid";
    assert_eq!(
        step(&mut core, &mut user, driver).err().unwrap().code,
        "42P02"
    );
    assert_eq!(
        sql::Query::prepare(driver, Some(23)).err().unwrap().code,
        "0A000"
    );
    let (prepared, _, parameter) = sql::Query::prepare(driver, None).unwrap();
    assert!(parameter && prepared.text_count() == 1 && prepared.retains_snapshot());
    let description = core
        .decide(&user, prepared.clone(), core.applied + 1)
        .reply
        .unwrap();
    let fields = description
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.ty.name(), f.ty.size()))
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        [
            ("name", "name", 64),
            ("oid", "oid", 4),
            ("array_oid", "oid", 4),
            ("regtype", "text", -1),
            ("delimiter", "char", 1)
        ]
    );
    let fetch = |core: &Core, user: &Session, name: Option<&str>| {
        core.decide(user, prepared.bind_texts(&[name]), core.applied + 1)
            .reply
            .unwrap()
    };
    let bound = fetch(&core, &user, Some("public.discovery"));
    assert_eq!(
        one(fetch(&core, &user, Some("PUBLIC.Discovery")))[0],
        "discovery"
    );
    step(
        &mut core,
        &mut user,
        "alter table discovery rename to renamed",
    )
    .unwrap();
    let old = one(bound);
    let new = one(fetch(&core, &user, Some("renamed")));
    assert_eq!(old[0], "discovery");
    assert_eq!(old[3], old[0]);
    assert_eq!(new[0], "renamed");
    assert_eq!(old[1..3], new[1..3]);
    assert_ne!(old[1], old[2]);
    assert_eq!(new[4], ",");
    for name in [
        None,
        Some("discovery"),
        Some("elsewhere.renamed"),
        Some("public."),
        Some(".renamed"),
        Some("public.renamed.extra"),
    ] {
        assert_eq!(
            fetch(&core, &user, name).pull_rows(&mut [vec![]]).unwrap(),
            Some(0)
        );
    }
}

#[test]
fn dump_selection_and_typed_predicates() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |q: &str| step(&mut core, &mut user, q).unwrap();
    run("create table discovery(v int)");
    run("create sequence other");
    let oid = one(run(
        "SELECT c.oid FROM pg_catalog.pg_class c
        LEFT JOIN pg_catalog.pg_namespace n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
        WHERE c.relkind OPERATOR(pg_catalog.=) ANY (array['r','S','v','m','f','p'])
        AND c.relname OPERATOR(pg_catalog.~) '^(discovery)$' COLLATE pg_catalog.default
        AND n.nspname OPERATOR(pg_catalog.~) '^(public)$' COLLATE pg_catalog.default",
    ));
    assert_eq!(oid, ["16384"]);
    for value in ["16384", "'16384'", "'040000'", "'0x4000'"] {
        assert_eq!(
            one(run(&format!(
                "select relname from pg_class where oid={value}"
            ))),
            ["discovery"]
        );
    }
    assert_eq!(
        one(run("select nspname from pg_namespace where oid=2200")),
        ["public"]
    );
    assert_eq!(
        one(run("select relname from pg_class where relkind='S'")),
        ["other"]
    );
    assert_eq!(
        one(run(
            "select table_name from information_schema.tables where table_schema='public' and table_type='BASE TABLE'"
        )),
        ["discovery"]
    );
    assert_eq!(
        one(run(
            "select column_name from information_schema.columns where ordinal_position='01'"
        )),
        ["v"]
    );
    assert_eq!(
        one(run(
            "select attname from pg_attribute where attrelid=16384 and attnum='1'"
        )),
        ["v"]
    );
    assert_eq!(
        run("select oid from pg_class where oid='-1'")
            .pull_rows(&mut [vec![]])
            .unwrap(),
        Some(0)
    );
}

#[test]
fn invalid_discovery_filters_fail_even_with_no_rows() {
    let mut core = Core::default();
    let mut user = Session::default();
    for (q, code) in [
        ("select oid from pg_class where oid='bogus'", "22P02"),
        ("select oid from pg_class where oid='016384'", "22P02"),
        ("select oid from pg_class where oid='4294967296'", "22003"),
        ("select oid from pg_class where oid='-2147483649'", "22003"),
        ("select oid from pg_class where oid ~ '^(bad)$'", "42883"),
        (
            "select oid from pg_class where oid=any(array['3'])",
            "42883",
        ),
        ("select oid from pg_class where relname ~ '.*'", "0A000"),
        ("select oid from pg_class where relname=bad", "42601"),
        ("select missing from pg_class", "42703"),
        (
            "select oid from pg_class c join pg_namespace n on c.relnamespace=n.oid",
            "42702",
        ),
        (
            "select c.oid from pg_class c join pg_namespace c on c.relnamespace=c.oid",
            "42712",
        ),
        ("select oid::regtype::text from pg_class", "0A000"),
    ] {
        assert_eq!(
            step(&mut core, &mut user, q).err().unwrap().code,
            code,
            "{q}"
        );
    }
}

#[test]
fn column_type_names_and_snapshot_budget() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(
        &mut core,
        &mut user,
        "create table t(a smallint,b bigint,c bool,d timestamp,e timestamptz)",
    )
    .unwrap();
    let mut set = step(
        &mut core,
        &mut user,
        "select data_type from information_schema.columns order by ordinal_position",
    )
    .unwrap();
    assert_eq!(set.fields[0].ty.name(), "character varying");
    let mut rows = vec![vec![]; 5];
    assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(5));
    assert_eq!(
        rows.iter().map(|r| r[0].text()).collect::<Vec<_>>(),
        [
            "smallint",
            "bigint",
            "boolean",
            "timestamp without time zone",
            "timestamp with time zone"
        ]
    );
    for i in 0..100 {
        step(&mut core, &mut user, &format!("create table t{i}(v int)")).unwrap();
    }
    let columns = ["table_name"; 32].join(",");
    let query = format!("select {columns} from information_schema.tables");
    assert_eq!(
        step(&mut core, &mut user, &query).err().unwrap().code,
        "54000"
    );
    assert_eq!(
        one(step(
            &mut core,
            &mut user,
            "select table_name from information_schema.tables where table_name='t'"
        )
        .unwrap()),
        ["t"]
    );
}

#[test]
fn discovery_order_prefers_output_alias_unless_qualified() {
    let mut core = Core::default();
    let mut user = Session::default();
    for q in ["create table z(v int)", "create table a(v int)"] {
        step(&mut core, &mut user, q).unwrap();
    }
    for (key, expected) in [("oid", ["a", "z"]), ("c.oid", ["z", "a"])] {
        let q =
            format!("select relname as oid from pg_class c where relnamespace=2200 order by {key}");
        let mut set = step(&mut core, &mut user, &q).unwrap();
        let mut rows = [vec![], vec![]];
        assert_eq!(set.pull_rows(&mut rows).unwrap(), Some(2));
        assert_eq!(rows.map(|row| row[0].text()), expected);
    }
    let q = "select relname as oid,oid from pg_class order by oid";
    assert_eq!(step(&mut core, &mut user, q).err().unwrap().code, "42702");
}

#[test]
fn discovery_joins_each_table_to_its_own_namespace() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |q: &str| step(&mut core, &mut user, q).unwrap();
    run("create schema east");
    run("create table east.t(v int)");
    run("create table public.t(v int)");
    let namespace = one(run("select oid from pg_namespace where nspname='east'"));
    let table = one(run(
        "select c.relname,c.relnamespace from pg_class c join pg_namespace n on c.relnamespace=n.oid where n.nspname='east'",
    ));
    assert_eq!(table[0], "t");
    assert_eq!(table[1], namespace[0]);
    assert_ne!(table[1], "2200");
}

#[test]
fn qualified_rename_overrides_search_path_and_keeps_the_source_schema() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    for sql in [
        "create schema east",
        "create schema west",
        "create table east.t(v int)",
        "create table west.t(v int)",
        "insert into east.t values(1)",
        "insert into west.t values(2)",
        "set search_path = west, east",
        "alter table east.t rename to renamed",
    ] {
        run(sql);
    }
    assert_eq!(run("select v from t").collect_rows(), [2]);
    assert_eq!(run("select v from east.renamed").collect_rows(), [1]);
}

#[test]
fn logical_positions_retain_both_unsigned_halves() {
    let high = sql::Scalar::Lsn(0xfedc_ba98_0000_000a);
    assert_eq!(high.text(), "FEDCBA98/A");
    assert_eq!(sql::Type::PgLsn.size(), 8);
    assert_eq!(sql::Type::PgLsn.name(), "pg_lsn");
    assert_eq!(
        high.binary(sql::Type::PgLsn),
        [254, 220, 186, 152, 0, 0, 0, 10]
    );
    assert!(sql::Scalar::Lsn(u32::MAX.into()) < sql::Scalar::Lsn(1 << 32));
}

#[test]
fn logical_position_casts_reject_wrong_wire_types_at_prepare() {
    for expr in [
        "restart_lsn::boolean",
        "restart_lsn::integer",
        "cast(two_phase_at as bigint)",
    ] {
        let sql = format!("select {expr} from pg_replication_slots");
        let err = sql::Query::prepare(&sql, None).err().unwrap();
        assert_eq!(
            (err.code, err.position),
            ("42846", if expr.starts_with("cast") { 8 } else { 19 })
        );
    }
    let sql = "select slot_name, restart_lsn::boolean from pg_replication_slots";
    let err = sql::Query::prepare(sql, None).err().unwrap();
    assert_eq!((err.code, err.position), ("42846", 30));
    for ty in ["text", "name", "varchar"] {
        let sql = format!("select restart_lsn::{ty} from pg_replication_slots");
        sql::Query::prepare(&sql, None).unwrap();
    }
}

#[test]
fn discovery_filters_publication_and_slot_by_login_and_bound_names() {
    let mut core = Core::default();
    let mut owner = actor(1);
    assert_eq!(
        one(step(&mut core, &mut owner, "SHOW wal_level").unwrap()),
        ["replica"]
    );
    core.apply_committed(1, redo::ACTIVATE_LOGICAL).unwrap();
    assert_eq!(
        one(step(&mut core, &mut owner, "SHOW wal_level").unwrap()),
        ["logical"]
    );
    step(&mut core, &mut owner, "create table cdc_a(id int)").unwrap();
    let oid = one(step(
        &mut core,
        &mut owner,
        "select oid from pg_class where relname='cdc_a'",
    )
    .unwrap())[0]
        .parse()
        .unwrap();
    let next = core.applied + 1;
    let create = core.decide(&Session::default(), SlotRequest::Create, next);
    core.apply_committed(next, &create.proposal.unwrap())
        .unwrap();
    let id = create.reply.unwrap().slot.as_ref().unwrap().id;
    let mut reader = actor(2);
    reader.set_login(
        "cdc",
        "db",
        Some(Arc::new(Publication {
            slot: id,
            name: "vedb_pub".into(),
            tables: [(oid, "cdc_a".into())].into(),
        })),
    );
    let startup = one(step(
        &mut core,
        &mut reader,
        "SELECT version(), current_user, current_database()",
    )
    .unwrap());
    assert!(startup[0].contains("VEDB"));
    assert_eq!(
        one(step(&mut core, &mut reader, "SELECT version()").unwrap()),
        startup[..1]
    );
    assert_eq!(&startup[1..], ["cdc", "db"]);
    let roles = "SELECT oid, rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolreplication FROM pg_roles WHERE pg_has_role('cdc', oid, 'member')";
    assert_eq!(
        one(step(&mut core, &mut reader, roles).unwrap()),
        ["2", "cdc", "f", "t", "f", "f", "t", "t"]
    );
    let publication = "SELECT puballtables FROM pg_publication WHERE pubname = 'vedb_pub'";
    assert_eq!(
        one(step(&mut core, &mut reader, publication).unwrap()),
        ["f"]
    );
    let empty = |mut set: Output| assert_eq!(set.pull_rows(&mut [vec![]]).unwrap(), Some(0));
    empty(step(&mut core, &mut owner, publication).unwrap());
    assert_eq!(
        one(step(&mut core, &mut reader, "select * from pg_publication").unwrap()),
        [
            "NULL", "vedb_pub", "NULL", "f", "t", "t", "t", "f", "f", "n"
        ]
    );
    let identity = "SELECT relreplident FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname=$1 and c.relname=$2";
    let query = sql::Query::prepare(identity, Some(1043)).unwrap().0;
    let names = [Some("public"), Some("cdc_a")];
    let fetch = |core: &Core, user: &Session, request: sql::Query| {
        core.decide(user, request, core.applied + 1).reply.unwrap()
    };
    empty(fetch(&core, &reader, query.bind_texts(&names)));
    access_step(&mut core, &mut owner, "grant select on cdc_a to reader", 2);
    assert_eq!(one(fetch(&core, &reader, query.bind_texts(&names))), ["f"]);
    assert_eq!(one(fetch(&core, &owner, query.bind_texts(&names))), ["d"]);
    empty(fetch(
        &core,
        &reader,
        query.bind_texts(&[None, Some("cdc_a")]),
    ));
    let slots =
        "select * from pg_replication_slots where slot_name = $1 and database = $2 and plugin = $3";
    let query = sql::Query::prepare(slots, None).unwrap().0;
    assert_eq!(query.text_count(), 3);
    let name = format!("vedb_{id}");
    let values = [Some(name.as_str()), Some("db"), Some("pgoutput")];
    let row = one(fetch(&core, &reader, query.bind_texts(&values)));
    assert_eq!(row[0], name);
    assert_eq!(row[1], "pgoutput");
    assert_eq!(
        &row[2..10],
        ["logical", "1", "db", "f", "f", "NULL", "NULL", "NULL"]
    );
    assert_eq!(
        &row[12..],
        [
            "reserved", "NULL", "f", "NULL", "NULL", "f", "NULL", "f", "f"
        ]
    );
    assert_eq!(row[10], format!("0/{id:X}"));
    assert_eq!(row[11], format!("0/{id:X}"));
    let confirmed = "select vedb_confirmed_flush_lsn()";
    assert_eq!(
        one(step(&mut core, &mut reader, confirmed).unwrap()),
        [row[11].clone()]
    );
    assert_eq!(
        step(&mut core, &mut owner, confirmed).err().unwrap().code,
        "55000"
    );
    reader.replica = true;
    assert_eq!(
        step(&mut core, &mut reader, confirmed).err().unwrap().code,
        "55000"
    );
    reader.replica = false;
    reader.slot_active = true;
    assert_eq!(
        one(fetch(&core, &reader, query.bind_texts(&values)))[6],
        "t"
    );
    assert!(
        sql::Query::prepare(
            "select slot_name from pg_replication_slots where database=$2",
            None
        )
        .is_err()
    );
    for i in 0..3 {
        let mut wrong = values;
        wrong[i] = Some("wrong");
        empty(fetch(&core, &reader, query.bind_texts(&wrong)));
    }
    empty(fetch(&core, &owner, query.bind_texts(&values)));
    let next = core.applied + 1;
    core.slots.invalidate();
    let error = step(&mut core, &mut reader, confirmed).err().unwrap();
    assert_eq!(error.code, "55000");
    assert_eq!(error.message, "logical slot expired, take a new snapshot");
    let expired = one(fetch(&core, &reader, query.bind_texts(&values)));
    assert_eq!(&expired[10..13], ["NULL", "NULL", "lost"]);
    assert_eq!(expired[18], "wal_removed");
    let drop = core.decide(&Session::default(), SlotRequest::Drop(id), next);
    core.apply_committed(next, &drop.proposal.unwrap()).unwrap();
    empty(fetch(&core, &reader, query.bind_texts(&values)));
}

#[test]
fn discovery_checks_role_scope_and_projection_limits() {
    let mut core = Core::default();
    let mut reader = actor(2);
    reader.set_login("cdc", "postgres", None);
    let roles =
        "select rolname from pg_roles where pg_has_role('cdc',oid,'member') and rolname='cdc'";
    assert_eq!(one(step(&mut core, &mut reader, roles).unwrap()), ["cdc"]);
    for sql in [
        roles.replace("'member'", "'usage', 1"),
        "select version(), unknown".into(),
    ] {
        assert!(sql::Query::prepare(&sql, None).is_err());
    }
    let columns = vec!["version()"; 32].join(",");
    assert!(sql::Query::prepare(&format!("select {columns}"), None).is_ok());
    assert_eq!(
        sql::Query::prepare(&format!("select {columns},current_catalog"), None)
            .err()
            .unwrap()
            .code,
        "54000"
    );
    let mut big = actor(u64::MAX);
    big.set_login("cdc", "postgres", None);
    assert_eq!(
        step(&mut core, &mut big, roles).err().unwrap().code,
        "54000"
    );
    let mut anonymous = Session::default();
    assert_eq!(
        step(&mut core, &mut anonymous, roles)
            .unwrap()
            .pull_rows(&mut [vec![]])
            .unwrap(),
        Some(0)
    );
    let wrong = step(
        &mut core,
        &mut reader,
        &roles.replace("'cdc',oid", "'other',oid"),
    )
    .err()
    .unwrap();
    assert_eq!(wrong.code, "42704");
    assert_eq!(
        one(step(
            &mut core,
            &mut reader,
            "select current_catalog,pg_is_in_recovery()"
        )
        .unwrap()),
        ["postgres", "f"]
    );
}

#[test]
fn discovery_rejects_cross_schema_parameter_and_non_equality_join() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(&mut core, &mut user, "create schema east").unwrap();
    step(&mut core, &mut user, "create table east.t(v int)").unwrap();
    let lookup = sql::Query::prepare("select typname from pg_type where oid=to_regtype($1)", None)
        .unwrap()
        .0;
    let fetch = |name| {
        core.decide(&user, lookup.bind_texts(&[Some(name)]), core.applied + 1)
            .reply
            .unwrap()
    };
    assert_eq!(one(fetch("east.t")), ["t"]);
    assert_eq!(
        fetch("public.east.t").pull_rows(&mut [vec![]]).unwrap(),
        Some(0)
    );
    for query in [
        "select c.oid from pg_class c join pg_namespace n on c.relnamespace ~ n.oid",
        "select relname from pg_class where oid=$1",
        "select oid from pg_type where oid=to_regtype($1) and typname=$3",
    ] {
        assert!(sql::Query::prepare(query, None).is_err());
    }
    assert_eq!(
        one(step(
            &mut core,
            &mut user,
            "select relname from pg_class where relkind='r' and relname='t'"
        )
        .unwrap()),
        ["t"]
    );
    assert_eq!(
        one(step(
            &mut core,
            &mut user,
            "select table_name from information_schema.tables where table_type='BASE TABLE'"
        )
        .unwrap()),
        ["t"]
    );
}

#[test]
fn session_functions_follow_visible_schemas_and_transactional_path() {
    let mut core = Core::default();
    let mut owner = actor(1);
    owner.set_login("owner", "db", None);
    let mut peer = actor(2);
    let query = "select pg_catalog.version(),current_database(),pg_catalog.current_schema()";
    for session in [&mut owner, &mut peer] {
        step(&mut core, session, "set search_path = missing,app,public").unwrap();
    }
    let startup = one(step(&mut core, &mut owner, query).unwrap());
    assert!(startup[0].starts_with("PostgreSQL 18."));
    assert_eq!(startup[1..], ["db", "public"]);
    assert_eq!(
        one(step(&mut core, &mut owner, "select pg_catalog.version()").unwrap()),
        startup[..1]
    );
    step(&mut core, &mut owner, "begin").unwrap();
    step(&mut core, &mut owner, "create schema app").unwrap();
    assert_eq!(one(step(&mut core, &mut owner, query).unwrap())[2], "app");
    step(&mut core, &mut owner, "commit").unwrap();
    let schema = "select current_schema()";
    assert_eq!(one(step(&mut core, &mut peer, schema).unwrap()), ["public"]);
    for name in ["pg_catalog", "information_schema", "public"] {
        step(
            &mut core,
            &mut owner,
            &format!("set search_path = {name},app"),
        )
        .unwrap();
        assert_eq!(one(step(&mut core, &mut owner, schema).unwrap()), [name]);
    }
    step(&mut core, &mut owner, "set search_path = missing").unwrap();
    assert_eq!(
        grouped(step(&mut core, &mut owner, schema).unwrap()).unwrap(),
        [vec![sql::Scalar::Null]]
    );
    for bad in [
        "select pg_catalog.current_user",
        "select pg_catalog.current_schema",
        "select version(),pg_catalog.nope()",
        "select pg_catalog.version(",
    ] {
        assert!(sql::parse(bad).is_err(), "{bad}");
    }
}

#[test]
fn driver_literal_lookup_uses_the_named_composite() {
    let mut core = Core::default();
    let mut user = Session::default();
    for sql in [
        "create table first_type(i int)",
        "create table other_type(i int)",
    ] {
        step(&mut core, &mut user, sql).unwrap();
    }
    let lookup = "select typname from pg_type where oid = to_regtype('first_type')";
    assert_eq!(
        one(step(&mut core, &mut user, lookup).unwrap()),
        ["first_type"]
    );
    let mismatch = format!("{lookup} and oid = to_regtype($1)");
    assert!(sql::parse(&mismatch).is_err());
    let missing = lookup.replace("first_type", "hstore");
    assert!(
        grouped(step(&mut core, &mut user, &missing).unwrap())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn show_isolation_tracks_the_outer_transaction() {
    let mut core = Core::default();
    let mut user = Session::default();
    for level in ["read committed", "read uncommitted", "repeatable read"] {
        step(
            &mut core,
            &mut user,
            &format!("begin isolation level {level}"),
        )
        .unwrap();
        step(&mut core, &mut user, "begin").unwrap();
        let show = step(&mut core, &mut user, "show transaction isolation level").unwrap();
        assert_eq!(show.text.as_deref(), Some(level));
        assert_eq!(show.fields[0].name, "transaction_isolation");
        step(&mut core, &mut user, "commit").unwrap();
        let show = step(&mut core, &mut user, "show transaction_isolation").unwrap();
        assert_eq!(show.text.as_deref(), Some("read committed"));
    }
}

#[test]
fn default_path_uses_the_login_schema_and_resets_transactionally() {
    let mut core = Core::default();
    let mut user = actor(1);
    user.set_login("alice", "db", None);
    step(&mut core, &mut user, "create schema alice").unwrap();
    let schema = "select current_schema";
    for (command, expected) in [
        ("begin", "alice"),
        ("set search_path = public", "public"),
        ("commit", "public"),
        ("begin", "public"),
        ("reset search_path", "alice"),
        ("rollback", "public"),
        ("set search_path = default", "alice"),
    ] {
        step(&mut core, &mut user, command).unwrap();
        assert_eq!(one(step(&mut core, &mut user, schema).unwrap()), [expected]);
    }
    user.set_login("alice,other", "db", None);
    assert_eq!(one(step(&mut core, &mut user, schema).unwrap()), ["public"]);
}

#[test]
fn inaccessible_login_schema_never_shadows_public_on_the_default_path() {
    let mut core = Core::default();
    let mut alice = actor(2);
    alice.set_login("alice", "db", None);
    let mut owner = actor(1);
    for command in [
        "create schema alice",
        "create table alice.t(v int)",
        "create sequence alice.serial start 6",
    ] {
        step(&mut core, &mut owner, command).unwrap();
    }
    for command in [
        "create table t(v int)",
        "insert into t values(3)",
        "create sequence serial start 42",
        "set search_path = missing",
        "reset search_path",
    ] {
        step(&mut core, &mut alice, command).unwrap();
    }
    assert_eq!(
        one(step(&mut core, &mut alice, "select current_schema()").unwrap()),
        ["public"]
    );
    for query in ["select v from public.t", "select v from t"] {
        assert_eq!(
            step(&mut core, &mut alice, query).unwrap().collect_rows(),
            [3]
        );
    }
    let next = "select nextval('serial')";
    let mut reply = step(&mut core, &mut alice, next).unwrap();
    if reply.tag.is_empty() {
        reply = step(&mut core, &mut alice, next).unwrap();
    }
    assert_eq!(reply.collect_rows(), [42]);
}

#[test]
fn default_path_locks_only_the_resolved_private_destination() {
    let mut core = Core::default();
    let mut user = actor(1);
    user.set_login("alice", "db", None);
    let lock = |session: &Session| session.lock_relation("t".into());
    assert_eq!(lock(&user), "t");
    step(&mut core, &mut user, "begin").unwrap();
    step(&mut core, &mut user, "create table t(v int)").unwrap();
    assert_eq!(lock(&user), "public.t");
    step(&mut core, &mut user, "create schema alice").unwrap();
    step(&mut core, &mut user, "create table t(v int)").unwrap();
    assert_eq!(lock(&user), "alice.t");
    assert_eq!(user.lock_relation("public.t".into()), "public.t");
    assert_eq!(user.lock_relation("missing".into()), "missing");
    step(&mut core, &mut user, "set search_path = app").unwrap();
    assert_eq!(lock(&user), "app.t");
}

#[test]
fn session_select_establishes_a_snapshot_only_on_execution() {
    let mut core = Core::default();
    let mut reader = Session::default();
    step(
        &mut core,
        &mut reader,
        "begin isolation level repeatable read",
    )
    .unwrap();
    step(&mut core, &mut reader, "show transaction isolation level").unwrap();
    assert!(reader.transaction.snapshot.is_none());
    let sql = "select current_schema()";
    let (describe, _, _) = sql::Query::prepare(sql, None).unwrap();
    let description = core.decide(&reader, describe, core.applied + 1);
    description.reply.unwrap();
    assert!(description.session.transaction.snapshot.is_none());
    step(&mut core, &mut reader, sql).unwrap();
    assert!(reader.transaction.snapshot.is_some());
}

#[test]
fn catalog_joins_bind_each_source_before_scanning() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(
        &mut core,
        &mut user,
        "create table sample(a integer,b integer)",
    )
    .unwrap();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    assert_eq!(
        run("select c.oid from pg_class c inner join pg_namespace n on c.oid=n.oid")
            .pull_rows(&mut [vec![]])
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        one(run(
            "select t.typname from pg_class c join pg_type t on c.oid=t.typrelid where c.relnamespace=2200"
        )),
        ["sample"]
    );
    assert_eq!(
        one(run(
            "select array(select a.attname from pg_attribute a where a.attrelid=c.oid order by a.attnum) from pg_class c where c.relname='sample'"
        )),
        ["{a,b}"]
    );
    assert_eq!(
        one(run(
            "select array_agg(v.a order by v.ord), array_agg(v.b order by v.ord), min(v.ord), bool_and(v.a>0) from (select unnest('2 1'::int2vector) as a, unnest('42 43'::oidvector) as b,generate_subscripts('2 1'::int2vector,1) as ord) v"
        )),
        ["{2,1}", "{42,43}", "0", "t"]
    );
}

#[test]
fn catalog_parameters_follow_explicit_casts_and_keep_nulls() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(&mut core, &mut user, "create table sample(a integer)").unwrap();
    let (stmt,_,_)=sql::Query::prepare(
        "select c.relname from pg_class c join pg_namespace n on c.relnamespace=n.oid
        where c.relname=$1::varchar and c.relkind=any(array[$2::varchar,$3::varchar,$4::varchar,$5::varchar,$6::varchar])
        and pg_table_is_visible(c.oid) and n.nspname != $7::varchar", Some(0)).unwrap();
    assert_eq!(stmt.catalog_types(), Some(vec![1043; 7]));
    let fetch = |values: &[Option<&str>]| {
        core.decide(&user, stmt.bind_texts(values), core.applied + 1)
            .reply
            .unwrap()
    };
    let mut params = ["sample", "p", "f", "m", "v", "r", "pg_catalog"].map(Some);
    assert_eq!(one(fetch(&params)), ["sample"]);
    for value in [Some("u"), None] {
        params[5] = value;
        assert_eq!(fetch(&params).pull_rows(&mut [vec![]]).unwrap(), Some(0));
    }
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    assert_eq!(
        one(run(
            "select nspname from pg_namespace where nspname not like 'pg/_' || '%' escape '/' and nspname like 'p%'"
        )),
        ["public"]
    );
    assert_eq!(
        one(run(
            "select array_position(array[3,4],4),json_build_object('a',1)"
        )),
        ["2", "{\"a\" : 1}"]
    );
}

#[test]
fn catalog_expression_binding_and_grouping() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql);
    for (sql, expected) in [
        ("select bool_and(true) is null", "f"),
        (
            "select json_build_object('a',array[1,2])",
            "{\"a\" : [1,2]}",
        ),
        ("select array_position('2 1'::int2vector,2::smallint)", "0"),
        ("select array_position('2 1'::oidvector,1::oid)", "1"),
        ("select 'int4'::pg_catalog.regtype", "integer"),
        ("select t.x from (select 1 as x) t where t.x='1'", "1"),
    ] {
        assert_eq!(one(run(sql).unwrap()), [expected], "{sql}");
    }
    for (sql, code) in [
        (
            "select v.x,min(v.x) from (select 1 as x) v where false",
            "42803",
        ),
        ("select v.x,min(v.x) from (select 1 as x) v", "42803"),
        ("select array[1,'x']", "22P02"),
        ("select v.x from (select 1 as x) v where v.x", "42804"),
        (
            "select (select a.relname from pg_namespace a where a.nspname='public') from pg_class a where a.relname='absent'",
            "42703",
        ),
    ] {
        assert_eq!(run(sql).err().unwrap().code, code, "{sql}");
    }
}

#[test]
fn catalog_derived_types_are_bound_before_projection() {
    let mut core = Core::default();
    let mut user = Session::default();
    for (sql, code) in [
        (
            "select cast(v.a as text), bool_and(true) from (select 1 as a) v",
            "42803",
        ),
        ("select v.x+1,min(v.x) from (select 1 as x) v", "42803"),
        ("select v.x from (select 1 as x) v where v.x=true", "42883"),
    ] {
        assert_eq!(
            step(&mut core, &mut user, sql).err().unwrap().code,
            code,
            "{sql}"
        )
    }
    let (mut query, _, _) =
        sql::Query::prepare("select v.x from (select $1 as x) v", Some(21)).unwrap();
    query.declare_catalog_types(&[21]).unwrap();
    let mut result = core
        .decide(&user, query.bind_texts(&[Some("42")]), core.applied + 1)
        .reply
        .unwrap();
    assert_eq!(result.fields[0].ty, sql::Type::Int2);
    let mut row = [vec![]];
    assert_eq!(result.pull_rows(&mut row).unwrap(), Some(1));
    assert_eq!(row[0][0].binary(sql::Type::Int2), 42i16.to_be_bytes());
}

#[test]
fn catalog_declared_operands_and_group_ownership() {
    for (sql, code) in [
        (
            "select v.x from (select 1 as x) v where v.x='1'::text",
            "42883",
        ),
        (
            "select v.x from (select 1 as x) v where '1'::varchar=v.x",
            "42883",
        ),
        (
            "select (select v.x), min(v.x) from (select 1 as x) v",
            "42803",
        ),
        (
            "select (select (select v.x)), min(v.x) from (select 1 as x) v",
            "42803",
        ),
    ] {
        assert_eq!(
            sql::Query::prepare(sql, None).err().unwrap().code,
            code,
            "{sql}"
        )
    }
    for predicate in ["v.x", "v.x=true", "true=v.x"] {
        let text = format!("select v.x from (select $1 as x) v where {predicate}");
        let (query, _, _) = sql::Query::prepare_typed(&text, &[16]).unwrap();
        assert_eq!(query.catalog_types(), Some(vec![16]));
        assert!(query.retains_snapshot());
        let core = Core::default();
        assert_eq!(
            one(core
                .decide(
                    &Session::default(),
                    query.bind_texts(&[Some("t")]),
                    core.applied + 1
                )
                .reply
                .unwrap()),
            ["t"]
        );
    }
}

#[test]
fn catalog_array_text_distinguishes_null_from_quoted_values() {
    let mut core = Core::default();
    let mut user = Session::default();
    let sql = "select array['','null',null,'a,b','space here','plain']";
    assert_eq!(
        one(step(&mut core, &mut user, sql).unwrap()),
        [r#"{"","null",NULL,"a,b","space here",plain}"#]
    );
}

#[test]
fn catalog_outer_join_and_correlation_distinguish_missing_rows() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    run("create table sample(a integer,b integer)");
    let joined = run(
        "select case when a.attnum is not null then a.attnum + 1 else 0 end,
                exists(select 1 from pg_attribute x where x.attrelid=c.oid),
                (select x.attname from pg_attribute x where x.attrelid=c.oid and x.attnum=2),
                (select x.attname from pg_attribute x where x.attrelid=c.oid and x.attnum=3)
         from pg_class c left outer join pg_attribute a on a.attrelid=c.oid and a.attnum>2
         where c.relname in ('missing','sample') and not (c.relkind='S' or c.oid<1)",
    );
    assert_eq!(one(joined), ["0", "t", "b", "NULL"]);
    let aggregate = run(
        "select c.relname,array_agg(case when a.attnum=1 then a.attnum+1 end order by a.attnum asc)
         from pg_class c inner join pg_attribute a on a.attrelid=c.oid
         where c.relname='sample' or c.relname='other' group by c.relname order by c.relname",
    );
    assert_eq!(one(aggregate), ["sample", "{2,NULL}"]);
    assert_eq!(
        one(run(
            "select array_agg(attname order by attnum) from pg_attribute where attname in ('missing')"
        )),
        ["NULL"]
    );
    assert_eq!(
        one(run(
            "select case when false then null else 42 end from (select 1 as x) v"
        )),
        ["42"]
    );
    let info = one(run(
        "select pg_catalog.version(),current_database() from pg_class c join pg_namespace n on c.relnamespace=n.oid where c.relname='sample'",
    ));
    assert!(info[0].starts_with("PostgreSQL 18."));
    assert_eq!(
        run("select generate_subscripts(array[1,2],2)")
            .pull_rows(&mut [vec![]])
            .unwrap(),
        Some(0)
    );
}

#[test]
fn catalog_array_and_json_types_survive_projection() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    let arrays = run(
        "select array[true,false],array['hi'::name],array[1::smallint],array[2],array['x'],array['y'::varchar],array[3::oid]",
    );
    assert_eq!(
        arrays
            .fields
            .iter()
            .map(|f| f.ty.name())
            .collect::<Vec<_>>(),
        [
            "bool[]",
            "name[]",
            "int2[]",
            "int4[]",
            "text[]",
            "varchar[]",
            "oid[]"
        ]
    );
    assert_eq!(
        one(arrays),
        ["{t,f}", "{hi}", "{1}", "{2}", "{x}", "{y}", "{3}"]
    );
    let json = run(
        "select json_build_object('a',null,'b',false,'c','str','d',array[true,null],'e',array['x','y'])",
    );
    assert_eq!(json.fields[0].ty.name(), "json");
    let actual: serde_json::Value = serde_json::from_str(&one(json)[0]).unwrap();
    assert_eq!(
        actual,
        serde_json::json!({"a":null,"b":false,"c":"str","d":[true,null],"e":["x","y"]})
    );
    assert_eq!(
        one(run(
            r#"select array_position('{"a\"b","a,b"}'::text[],'a"b'),array_position(null::int[],1)"#
        )),
        ["1", "NULL"]
    );
    for (name, display, oid) in [
        ("int4", "integer", 23u32),
        ("int2", "smallint", 21),
        ("int8", "bigint", 20),
        ("bool", "boolean", 16),
        ("oid", "oid", 26),
        ("text", "text", 25),
    ] {
        let mut set = run(&format!("select '{name}'::pg_catalog.regtype"));
        let ty = set.fields[0].ty;
        assert_eq!(ty.name(), "regtype");
        assert_eq!(ty.size(), 4);
        let mut row = [vec![]];
        assert_eq!(set.pull_rows(&mut row).unwrap(), Some(1));
        assert_eq!(row[0][0].text(), display);
        assert_eq!(row[0][0].binary(ty), oid.to_be_bytes());
    }
}

#[test]
fn malformed_catalog_inputs_fail_before_rows_escape() {
    let mut core = Core::default();
    let mut user = Session::default();
    for (sql, code) in [
        ("select 'absent'::pg_catalog.regtype", "42704"),
        ("select array[1::nosuchtype]", "42704"),
        ("select array[1 : :int]", "42601"),
        ("select array['bad'::int]", "22P02"),
        ("select array_position('{1,,2}'::int[],1)", "22P02"),
        ("select array_position('{\"oops}'::text[],'x')", "22P02"),
        ("select json_build_object('a')", "22023"),
        ("select json_build_object(null,1)", "22004"),
        (
            "select case when 1 then 2 end from (select 1 as x) v",
            "42804",
        ),
        (
            "select case when true then 1 else false end from (select 1 as x) v",
            "42804",
        ),
        (
            "select v.x from (select 1 as x) v where true and v.x",
            "42804",
        ),
        (
            "select v.x from (select 1 as x) v where 'hello' like 'h%' escape 'ab'",
            "22025",
        ),
        (
            "select (select nspname from pg_namespace) from (select 1 as x) v",
            "21000",
        ),
        (
            "select (select oid,nspname from pg_namespace) from (select 1 as x) v",
            "42601",
        ),
        ("select exists(1) from pg_class", "42601"),
        (
            "select unknown_fn(c.oid) from pg_class c join pg_namespace n on n.oid=c.relnamespace",
            "42883",
        ),
    ] {
        assert_eq!(
            step(&mut core, &mut user, sql).err().unwrap().code,
            code,
            "{sql}"
        );
    }
    let deep = format!("select array[{}1{}]", "(".repeat(18), ")".repeat(18));
    assert_eq!(
        sql::Query::prepare(&deep, None).err().unwrap().code,
        "54000"
    );
    let (stmt, _, _) = sql::Query::prepare("select array_position($1::int[],2)", None).unwrap();
    for (raw, code) in [
        ("{1,bad}".into(), "22P02"),
        (format!("{{{}}}", vec!["1"; 257].join(",")), "54000"),
    ] {
        assert_eq!(
            core.decide(&user, stmt.bind_texts(&[Some(&raw)]), core.applied + 1)
                .reply
                .err()
                .unwrap()
                .code,
            code
        );
    }
}

#[test]
fn catalog_visible_oid_tracks_later_tables_and_projection_descriptors() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    run("create table first_table(a int)");
    run("create table another(a int)");
    let set = run(
        "select c.relname::text,c.relname || '_id' as key_name,1::int,2+1,exists(select a.attname from pg_attribute a where a.attrelid=c.oid),array(select a.attname from pg_attribute a where a.attrelid=c.oid) from pg_class c where c.relname='another' and pg_table_is_visible(c.oid)",
    );
    assert_eq!(
        set.fields
            .iter()
            .map(|f| (f.name.as_str(), f.ty))
            .collect::<Vec<_>>(),
        [
            ("relname", sql::Type::Text),
            ("key_name", sql::Type::Text),
            ("int4", sql::Type::Int4),
            ("?column?", sql::Type::Int4),
            ("exists", sql::Type::Bool),
            ("array", sql::Type::NameArray)
        ]
    );
    assert_eq!(one(set), ["another", "another_id", "1", "3", "t", "{a}"]);
    assert_eq!(
        one(run(
            "select case when v.x=1 then v.x else null end from (select 1 as x) v"
        )),
        ["1"]
    );
}

#[test]
fn catalog_array_positions_and_case_respect_element_types() {
    let mut core = Core::default();
    let mut user = Session::default();
    let set=step(&mut core,&mut user,
        "select array_position(array['a'::name,'b'::name],'b'::name),array_position(array[true,false],false),case when v.i is not null then v.i else 0 end from (select 42 as i) v"
    ).unwrap();
    assert_eq!(one(set), ["2", "2", "42"]);
}

#[test]
fn catalog_projection_limits_charge_payloads_before_returning_rows() {
    let core = Core::default();
    let user = Session::default();
    for width in [32, 33] {
        let text = format!(
            "select {} from (select 1 as x) q",
            vec!["q.x"; width].join(",")
        );
        let result = sql::Query::prepare(&text, None);
        if width == 32 {
            assert!(result.is_ok())
        } else {
            assert_eq!(result.err().unwrap().code, "54000")
        }
    }
    let (stmt, _, _) = sql::Query::prepare("select $1::text from (select 1 as x) q", None).unwrap();
    let fetch = |value: &str| {
        core.decide(&user, stmt.bind_texts(&[Some(value)]), core.applied + 1)
            .reply
    };
    let fits = "a".repeat(90 * 1024);
    assert_eq!(one(fetch(&fits).unwrap()), [fits]);
    assert_eq!(fetch(&"é".repeat(48 * 1024)).err().unwrap().code, "54000");
    assert_eq!(one(fetch("again").unwrap()), ["again"]);
}

#[test]
fn catalog_predicates_and_escaped_patterns_follow_three_valued_logic() {
    let mut core = Core::default();
    let mut user = Session::default();
    for (expr, expected) in [
        ("1 in (2,null)", "NULL"),
        ("1 in (1,null)", "t"),
        ("1 in (2,3)", "f"),
        ("null in (null,2)", "NULL"),
        ("true or null", "t"),
        ("false or null", "NULL"),
        ("false and null", "f"),
        ("true and null", "NULL"),
        ("not false", "t"),
        ("not true", "f"),
        ("1<1", "f"),
        ("1>1", "f"),
        ("1!=2", "t"),
        ("2+3", "5"),
        ("1=any(array[2,null])", "NULL"),
        ("1=any(array[1,null])", "t"),
        ("'pg_x' like 'pg/_%' escape '/'", "t"),
        ("'pgxx' like 'pg/_%' escape '/'", "f"),
        ("'abc' like 'a_c'", "t"),
        ("'abc' like '%b%'", "t"),
        ("'ab' like 'ab%'", "t"),
        ("'abc' like 'd%'", "f"),
        ("'aX' like 'a/%' escape '/'", "f"),
        ("'abc' like 'a_cz'", "f"),
        ("'a%' like 'a/%' escape '/'", "t"),
        ("'xyz' not like 'x%'", "f"),
        ("'xyz' like ''", "f"),
        ("'' like '%'", "t"),
        ("'é' like '_'", "t"),
    ] {
        let sql = format!("select {expr} from (select 1 as x) q");
        assert_eq!(
            one(step(&mut core, &mut user, &sql).unwrap()),
            [expected],
            "{sql}"
        );
    }
}

#[test]
fn catalog_ordered_aggregation_sorts_and_pads_unequal_expansions() {
    let mut core = Core::default();
    let mut user = Session::default();
    let set=step(&mut core,&mut user,
        "select array_agg(v.i order by v.n),array_agg(v.n order by v.n),array_agg(v.x order by v.i),array_agg(v.ord order by v.i)
         from (select unnest(array[2,1,3]) as i,unnest(array[1,2]) as n,42 as x,generate_subscripts(array[2,1,3],1) as ord) v"
    ).unwrap();
    assert_eq!(one(set), ["{2,1,3}", "{1,2,NULL}", "{42,42,42}", "{2,1,3}"]);
    let mut ordered = step(
        &mut core,
        &mut user,
        "select v.i from (select unnest(array[3,null,1]) as i) v order by v.i",
    )
    .unwrap();
    let mut rows = [vec![], vec![], vec![]];
    assert_eq!(ordered.pull_rows(&mut rows).unwrap(), Some(3));
    assert_eq!(rows.map(|r| r[0].text()), ["1", "3", "NULL"]);
}

#[test]
fn catalog_array_text_accepts_the_limit_and_requires_complete_items() {
    let core = Core::default();
    let user = Session::default();
    let (stmt, _, _) =
        sql::Query::prepare("select array_position($1::text[],'last')", None).unwrap();
    let fetch = |value: &str| {
        core.decide(&user, stmt.bind_texts(&[Some(value)]), core.applied + 1)
            .reply
    };
    let full = format!("{{{},last}}", vec!["x"; 255].join(","));
    assert_eq!(one(fetch(&full).unwrap()), ["256"]);
    for raw in [r#"{one,"two}"#, r#"{one,two\}"#, r#"{"}"#, r#"{\}"#] {
        assert_eq!(fetch(raw).err().unwrap().code, "22P02", "{raw}");
    }
    assert_eq!(one(fetch(r#"{one\,two,last}"#).unwrap()), ["2"]);
}

#[test]
fn catalog_outer_join_preserves_slots_for_following_sources() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(&mut core, &mut user, "create table sample(a integer)").unwrap();
    let sql = "select c.relname,a.attname,n.nspname from pg_class c
             left join pg_attribute a on a.attrelid=c.oid and a.attnum=2
             join pg_namespace n on n.oid=c.relnamespace where c.relname='sample'";
    assert_eq!(
        one(step(&mut core, &mut user, sql).unwrap()),
        ["sample", "NULL", "public"]
    );
    for items in ["null,1", "1,null"] {
        let text = format!(
            "select array_agg(v.i order by v.i) from (select unnest(array[{items}]) as i) v"
        );
        assert_eq!(
            one(step(&mut core, &mut user, &text).unwrap()),
            ["{1,NULL}"]
        );
    }
}

#[test]
fn catalog_depth_and_filter_position_follow_nested_scopes() {
    let mut query = String::from("select 1 as x");
    for _ in 0..16 {
        query = format!("select q.x from ({query}) q");
    }
    assert!(sql::Query::prepare(&query, None).is_ok());
    let deeper = format!("select q.x from ({query}) q");
    assert_eq!(
        sql::Query::prepare(&deeper, None).err().unwrap().code,
        "54000"
    );
    let invalid = "select v.x from (select 1 as x) v where v.x";
    let error = sql::Query::prepare(invalid, None).err().unwrap();
    assert_eq!(error.code, "42804");
    assert_eq!(error.position, invalid.rfind("v.x").unwrap() + 1);
    let mut core = Core::default();
    let mut user = Session::default();
    let mut set = step(
        &mut core,
        &mut user,
        "select v.x from (select 1 as x) v where null",
    )
    .unwrap();
    assert_eq!(set.pull_rows(&mut [vec![]]).unwrap(), Some(0));
    let set=step(&mut core,&mut user,"select pg_namespace.nspname from pg_catalog.pg_namespace where pg_namespace.nspname in ('public') order by pg_namespace.nspname asc").unwrap();
    assert_eq!(one(set), ["public"]);
}

#[test]
fn catalog_nested_aggregates_check_correlated_operands_and_sort_keys() {
    for expr in ["min(q.y+v.x)", "array_agg(q.y order by v.x)"] {
        let text = format!(
            "select (select {expr} from (select 1 as y) q),min(v.x) from (select 2 as x) v"
        );
        assert_eq!(
            sql::Query::prepare(&text, None).err().unwrap().code,
            "42803"
        );
        assert!(sql::Query::prepare(&format!("{text} group by v.x"), None).is_ok());
    }
    let mut core = Core::default();
    let mut user = Session::default();
    let set = step(
        &mut core,
        &mut user,
        "select cast(min(v.x) as text) from (select unnest(array[2,1]) as x) v",
    )
    .unwrap();
    assert_eq!(one(set), ["1"]);
}

#[test]
fn catalog_any_distinguishes_empty_arrays_from_null_arrays() {
    let mut core = Core::default();
    let mut user = Session::default();
    let sql = "select v.x=any('{}'::int[]),v.x=any(null::int[]),v.x=any(array[1]),
        v.x=any(array[1,null]),1=any(null::int[]),1=any('{}'::int[]),
        1=any(array[1,null]),2=any(array[1,null]),2=any(array[1])
        from (select null::int as x) v";
    assert_eq!(
        one(step(&mut core, &mut user, sql).unwrap()),
        ["f", "NULL", "NULL", "NULL", "NULL", "f", "t", "NULL", "f"]
    );
}

#[test]
fn catalog_parameters_and_multitoken_operators_consume_exactly_their_tokens() {
    let sql = "select v.x + $1 + $2, $3 || $4 is not null from (select 1 as x) v";
    let (query, _, _) = sql::Query::prepare_typed(sql, &[23, 23, 25, 25]).unwrap();
    let core = Core::default();
    let values = [Some("2"), Some("3"), Some("a"), Some("b")];
    let reply = core
        .decide(
            &Session::default(),
            query.bind_texts(&values),
            core.applied + 1,
        )
        .reply
        .unwrap();
    assert_eq!(one(reply), ["6", "t"]);
    for bad in ["v.x + $1 +", "$1 ||", "$1 is not"] {
        let sql = format!("select ({bad}) from (select 1 as x) v");
        assert_eq!(
            sql::Query::prepare(&sql, None).err().unwrap().code,
            "42601",
            "{sql}"
        );
    }
}

#[test]
fn catalog_missing_operand_reports_from_at_the_clause_boundary() {
    for (sql, position) in [
        ("select v.x + from (select 1 as x) v", 14),
        ("select v.x + $1 + from (select 1 as x) v", 19),
    ] {
        let err = sql::Query::prepare(sql, None).err().unwrap();
        assert_eq!((err.code, err.position), ("42601", position), "{sql}");
    }
    let sql = r#"select "from" + v."From", "a""b", v."From" from (select 1 as "from", 2 as "From", 3 as "a""b") v"#;
    let set = step(&mut Core::default(), &mut Session::default(), sql).unwrap();
    assert_eq!(set.fields[1].name, "a\"b");
    assert_eq!(set.fields[2].name, "From");
    assert_eq!(one(set), ["3", "3", "2"]);
}

#[test]
fn catalog_operator_operands_share_the_expression_depth_limit() {
    for (prefix, suffix) in [
        ("v.x in (", ")"),
        ("v.x =", ""),
        ("v.x like 'a%' escape", ""),
    ] {
        for depth in [15, 16] {
            let operand = format!("{}'/'{}", "(".repeat(depth), ")".repeat(depth));
            let sql = format!("select {prefix} {operand}{suffix} from (select 'abc' as x) v");
            let result = sql::Query::prepare(&sql, None);
            if depth == 15 {
                assert!(result.is_ok(), "{sql}");
            } else {
                assert_eq!(result.err().unwrap().code, "54000", "{sql}");
            }
        }
    }
}

#[test]
fn catalog_null_tests_apply_to_complete_predicates() {
    let sql = "select v.x = 'a' is null, v.x like 'a%' escape '/' is null from (select null::text as x) v";
    let set = step(&mut Core::default(), &mut Session::default(), sql).unwrap();
    assert_eq!(one(set), ["t", "t"]);
}

#[test]
fn catalog_any_compares_oid_with_integer_array_elements() {
    let sql = "select v.x = any(array[1,2]), v.x = any(array[3,4]) from (select 2::oid as x) v";
    let set = step(&mut Core::default(), &mut Session::default(), sql).unwrap();
    assert_eq!(one(set), ["t", "f"]);
    let bad = "select v.x = any(array['2'::text]) from (select 2::oid as x) v";
    assert_eq!(sql::Query::prepare(bad, None).err().unwrap().code, "42883");
}

#[test]
fn catalog_function_binding_rejects_unknown_names_and_wrong_argument_types() {
    for call in ["missing_function()", "bool_and(v.x)"] {
        let sql = format!("select {call} from (select 1 as x) v");
        let err = sql::Query::prepare(&sql, None).err().unwrap();
        assert_eq!((err.code, err.position), ("42883", 8), "{sql}");
    }
}

#[test]
fn discovery_distinguishes_login_capabilities_from_role_membership() {
    let mut core = Core::default();
    let mut reader = actor(2);
    reader.set_login("cdc", "postgres", None);
    reader.set_roles(Arc::new([
        LoginRole {
            id: RoleId::new(1).unwrap(),
            name: "admin".into(),
            admin: true,
            replication: false,
        },
        LoginRole {
            id: RoleId::new(2).unwrap(),
            name: "cdc".into(),
            admin: false,
            replication: true,
        },
    ]));
    let login = include_str!("../../../tests/debezium/login.sql")
        .lines()
        .next()
        .unwrap();
    assert_eq!(
        one(step(&mut core, &mut reader, login).unwrap()),
        ["t", "t", "f", "f", "f", "f"]
    );
    for (sql, expected) in [
        (
            "select pg_has_role(current_user, 'admin', 'member'),pg_has_role('admin','usage'),pg_has_role(2::oid,2::oid,'set')",
            vec!["f", "f", "t"],
        ),
        (
            "select oid,rolname,rolcreatedb,rolreplication from pg_roles where pg_has_role('admin',oid,'member')",
            vec!["1", "admin", "t", "f"],
        ),
        (
            "select oid,datname,datallowconn,datistemplate,encoding from pg_database where datname=current_database()",
            vec!["1", "postgres", "t", "f", "6"],
        ),
        (
            "select has_database_privilege('postgres','CONNECT'),has_database_privilege(2::oid,1::oid,'temp'),has_database_privilege('cdc','postgres','create')",
            vec!["t", "t", "t"],
        ),
        (
            "select pg_has_role(41::oid,'member'),has_database_privilege(41::oid,'connect') is null,pg_has_role(41::oid,1::oid,'member'),pg_has_role(41::oid,41::oid,'usage')",
            vec!["f", "t", "f", "t"],
        ),
        (
            "select pg_has_role('admin',current_user,'SET'),pg_has_role('cdc',2::oid,'USAGE'),pg_has_role(41::oid,42::oid,'member')",
            vec!["f", "t", "f"],
        ),
        (
            "select has_database_privilege('postgres','TEMPORARY'),has_database_privilege(999999::oid,'postgres','connect'),has_database_privilege(null::oid,'connect') is null",
            vec!["t", "t", "t"],
        ),
        (
            "select pg_has_role(null,'member') is null, cast(1 as bool) is true, cast(0 as bool) is true",
            vec!["t", "t", "f"],
        ),
    ] {
        assert_eq!(
            one(step(&mut core, &mut reader, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"))),
            expected,
            "{sql}"
        );
    }
    for (sql, code) in [
        ("select pg_has_role('missing','member')", "42704"),
        (
            "select has_database_privilege('missing','connect')",
            "3D000",
        ),
        (
            "select has_database_privilege('missing','postgres','connect')",
            "42704",
        ),
        ("select pg_has_role('missing','admin','member')", "42704"),
        ("select pg_has_role(41::oid,41::oid,'invalid')", "22023"),
        ("select pg_has_role('admin','invalid')", "22023"),
        ("select pg_has_role(true,'member')", "42883"),
        ("select pg_has_role('member') from pg_roles", "42883"),
        ("select pg_has_role('cdc',true,'member')", "42883"),
        ("select has_database_privilege('postgres',1::oid)", "42883"),
        (
            "select has_database_privilege('cdc','postgres',false)",
            "42883",
        ),
        (
            "select has_database_privilege('postgres','select')",
            "22023",
        ),
        ("select rolpassword from pg_roles", "42703"),
        ("select oid is true from pg_roles", "42804"),
    ] {
        assert_eq!(
            step(&mut core, &mut reader, sql).err().unwrap().code,
            code,
            "{sql}"
        );
    }
}

#[test]
fn discovery_inventory_matches_wire_types_and_reverse_links() {
    use sql::{
        Scalar::{Integer, Registered},
        Type::*,
        typed::Source,
    };
    for source in [
        Source::Types,
        Source::Routines,
        Source::Operators,
        Source::Casts,
        Source::Collations,
    ] {
        assert!(
            source
                .inventory()
                .windows(2)
                .all(|pair| pair[0][0] < pair[1][0])
        );
    }
    for (name, oid) in [
        (r#"pg_catalog."char""#, 18),
        (r#"pg_catalog."char"[]"#, 1002),
        ("timestamp with time zone", 1184),
    ] {
        assert_eq!(
            sql::typed::Metadata::builtin_type(name).unwrap()[0],
            Integer(oid)
        );
    }
    let types = Source::Types.inventory();
    let procs = Source::Routines.inventory();
    for ty in [
        Regproc,
        Regtype,
        Json,
        Int2Vector,
        OidVector,
        BoolArray,
        NameArray,
        Int2Array,
        Int4Array,
        TextArray,
        VarcharArray,
        OidArray,
        Char,
        Name,
        Oid,
        Xid,
        Inet,
        Varchar,
        Bool,
        Bytea,
        Int8,
        Int2,
        Int4,
        Text,
        Numeric,
        Timestamp,
        Timestamptz,
        Float4,
        PgLsn,
    ] {
        let row = types.iter().find(|r| r[0] == Integer(ty as i64)).unwrap();
        assert_eq!(row[7], Integer(i64::from(ty.size())));
    }
    for row in types {
        assert!(matches!(row[5], Integer(11 | 13699)));
        if row[2] != Integer(0) {
            assert!(types.iter().any(|a| a[0] == row[2] && a[13] == row[0]));
        }
        for item in &row[14..20] {
            let Registered(id, name) = item else { panic!() };
            assert_eq!(item.binary(Regproc), id.to_be_bytes());
            assert!(
                *id == 0
                    || procs
                        .iter()
                        .any(|r| r[0] == Integer(i64::from(*id)) && r[1].text() == *name)
            );
        }
    }
    for row in procs {
        assert!(types.iter().any(|t| t[0] == row[18]));
        for arg in row[17].text().split_ascii_whitespace() {
            assert!(types.iter().any(|t| t[0].text() == arg));
        }
    }
    assert_eq!(Integer(1).binary(Float4), 1f32.to_be_bytes());
    assert!(!types.iter().any(|r| r[1].text() == "float8"));
}

#[test]
fn discovery_builtin_sanity_controls_and_driver_queries() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    for (sql, expected) in [
        (
            "select oid,typarray,typinput,typoutput from pg_type where typname='int4'",
            vec!["23", "1007", "int4in", "int4out"],
        ),
        (
            "select oid from pg_type where oid=to_regtype('int4')",
            vec!["23"],
        ),
        ("select proname from pg_proc where oid=1242", vec!["boolin"]),
        ("select collname from pg_collation where oid=950", vec!["C"]),
        (
            "select oprcode from pg_operator where oid=96",
            vec!["int4eq"],
        ),
        (
            "select castmethod from pg_cast where castsource=23 and casttarget=20",
            vec!["f"],
        ),
        (
            "select 'pg_catalog.int4in'::regproc::oid, 'int4[]'::regtype, 'pg_catalog.int4'::regtype",
            vec!["42", "integer[]", "integer"],
        ),
        (
            "select format_type(23,null),format_type(1184,0),format_type(1700,655366),format_type(1043,14),format_type(1007,-1)",
            vec![
                "integer",
                "timestamp(0) with time zone",
                "numeric(10,2)",
                "character varying(10)",
                "integer[]",
            ],
        ),
        (
            "select pg_type_is_visible(23), pg_type_is_visible(9999999), to_regtype('absent'),format_type(9999999,null),format_type(0,null)",
            vec!["t", "NULL", "NULL", "???", "-"],
        ),
        (
            "select 1397::regproc,0::regproc,9999999::regproc,42::regproc,9999999::regtype,null::regtype",
            vec![
                "pg_catalog.abs",
                "-",
                "9999999",
                "int4in",
                "9999999",
                "NULL",
            ],
        ),
        (
            "select current_schemas(true),current_schemas(false)",
            vec!["{pg_catalog,public}", "{public}"],
        ),
    ] {
        assert_eq!(one(run(sql)), expected, "{sql}");
    }
    assert_eq!(
        one(run(
            "select p.proname from pg_operator o join pg_proc p on o.oprcode=p.oid where o.oid=96"
        )),
        ["int4eq"]
    );
    assert_eq!(
        one(run(
            "select p.proname from pg_type t join pg_proc p on p.oid=t.typinput where t.oid=23"
        )),
        ["int4in"]
    );
    assert_eq!(
        one(run(
            "select pg_type_is_visible('integer'::regtype),format_type(null,null)"
        )),
        ["t", "NULL"]
    );
    for sql in [
        include_str!("../../../tests/catalog/type_sanity.sql"),
        include_str!("../../../tests/catalog/opr_sanity.sql"),
        "select extname from pg_extension where extname='pageinspect'",
        "select enumlabel,enumsortorder from pg_enum",
        "select rngtypid,rngsubtype from pg_range",
    ] {
        assert!(grouped(run(sql)).unwrap().is_empty());
    }
    for sql in [
        include_str!("../../../tests/catalog/jdbc_types.sql"),
        include_str!("../../../tests/catalog/enums_types.sql"),
    ] {
        let rows = grouped(run(sql)).unwrap();
        assert_eq!(rows.len(), sql::typed::Source::Types.inventory().len());
        assert!(
            rows.iter()
                .any(|row| row.contains(&sql::Scalar::Integer(23)))
        );
    }
}

#[test]
fn discovery_custom_type_names_and_errors() {
    let mut core = Core::default();
    let mut user = Session::default();
    for sql in [
        "create schema east",
        "create table east.x(a integer)",
        "create table public.x(a integer)",
    ] {
        step(&mut core, &mut user, sql).unwrap();
    }
    for (path, first, second) in [
        ("east,public", "x", "public.x"),
        ("public,east", "east.x", "x"),
    ] {
        step(&mut core, &mut user, &format!("set search_path={path}")).unwrap();
        assert_eq!(one(step(&mut core,&mut user,"select to_regtype('east.x'),to_regtype('public.x'),to_regtype('east.x[]'),to_regtype('public._x')").unwrap()),
            [first.into(),second.into(),format!("{first}[]"),format!("{second}[]")]);
        assert_eq!(
            one(step(
                &mut core,
                &mut user,
                "select typname from pg_type where oid=to_regtype('east.x[]')"
            )
            .unwrap()),
            ["_x"]
        );
        assert_eq!(
            one(step(
                &mut core,
                &mut user,
                "select format_type('east.x'::regtype,null),format_type('public.x'::regtype,null)"
            )
            .unwrap()),
            [first, second]
        );
    }
    for (sql, code) in [
        ("select 'abs'::regproc", "42725"),
        ("select 'nosuch'::regproc", "42883"),
        ("select to_regtype('array')", "42601"),
        ("select to_regtype('timestamp(2) foo')", "42601"),
        ("select 'nosuch'::regtype", "42704"),
        (
            "select distinct on (typname) oid from pg_type order by oid",
            "42P10",
        ),
        (
            "select t.oid from pg_type t join pg_namespace n using (absent)",
            "42703",
        ),
        (
            "select current_schemas(true) from generate_series(1,999999) as s(r) join pg_type t on t.oid=s.r",
            "54000",
        ),
        (
            "select current_schemas(true) from generate_series('a',1) as s(r) join pg_type t on t.oid=s.r",
            "42883",
        ),
    ] {
        assert_eq!(
            step(&mut core, &mut user, sql).err().unwrap().code,
            code,
            "{sql}"
        );
    }
}

#[test]
fn discovery_catalog_path_handles_shadowed_builtin_names() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    run("create schema east");
    run("create table east.int4(a integer)");
    run("create table east.text(a integer)");
    let sql = "select pg_type_is_visible(23), pg_type_is_visible(25), format_type(23,null),format_type(25,null),'pg_catalog.text'::regtype, 'int4'::regtype";
    run("set search_path=east,pg_catalog");
    assert_eq!(
        one(run(sql)),
        [
            "f",
            "f",
            "integer",
            "pg_catalog.text",
            "pg_catalog.text",
            "int4"
        ]
    );
    assert_eq!(
        one(run(
            "select typtype from pg_type where oid=to_regtype('int4')"
        )),
        ["c"]
    );
    run("set search_path=pg_catalog,east");
    assert_eq!(
        one(run(sql)),
        ["t", "t", "integer", "text", "text", "integer"]
    );
    assert_eq!(
        one(run(
            "select typtype from pg_type where oid=to_regtype('int4')"
        )),
        ["b"]
    );
}

#[test]
fn discovery_alias_membership_and_signatures() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    assert_eq!(
        one(run(
            "select oid from pg_type where oid in ('int4'::regtype)"
        )),
        ["23"]
    );
    assert_eq!(
        one(run(
            "select oid from pg_type where typinput=any(array[42::oid,null])"
        )),
        ["23"]
    );
    assert_eq!(
        one(run(
            "select typinput in (42,null),typinput not in (0,null),typinput=any(array[0::oid,null]) from pg_type where oid=23"
        )),
        ["t", "NULL", "NULL"]
    );
    assert_eq!(
        one(run(
            r#"select to_regtype('char'),to_regtype('"char"')::oid,to_regtype('"char"[]')::oid"#
        )),
        ["NULL", "18", "1002"]
    );
    run("create schema east");
    run("create table east.int4(v integer)");
    run("set search_path=east,pg_catalog");
    assert_eq!(
        one(run(
            "select to_regtype('int4[]'),to_regtype('integer[]'),to_regtype('east.int4[]')"
        )),
        ["int4[]", "integer[]", "int4[]"]
    );
    for query in [
        "select current_schemas(1)",
        "select format_type(true,null)",
        "select format_type(23,false)",
        "select pg_type_is_visible(false)",
        "select to_regtype(1)",
        "select array_lower(1,1)",
    ] {
        assert_eq!(
            sql::Query::prepare(query, None).err().unwrap().code,
            "42883",
            "{query}"
        );
    }
    let prepared = sql::Query::prepare("select format_type($1,$2),current_schemas($3)", None)
        .unwrap()
        .0;
    let result = core
        .decide(
            &user,
            prepared.bind_texts(&[Some("1184"), Some("3"), Some("false")]),
            core.applied + 1,
        )
        .reply
        .unwrap();
    assert_eq!(
        one(result),
        ["timestamp(3) with time zone", "{east,pg_catalog}"]
    );
}

#[test]
fn discovery_driver_uses_scalar_resolution_and_checks_modifiers() {
    let mut core = Core::default();
    let mut user = Session::default();
    for sql in [
        "create schema east",
        "create table east.text(v int)",
        "set search_path=east,pg_catalog",
    ] {
        step(&mut core, &mut user, sql).unwrap();
    }
    let driver = "select oid,oid::regtype::text as spelling from pg_type where oid=to_regtype($1)";
    let original = sql::Query::prepare(driver, None).unwrap().0;
    assert_eq!(
        core.decide(&user, original, core.applied + 1)
            .reply
            .err()
            .unwrap()
            .code,
        "42846"
    );
    let prepared = sql::Query::prepare(&driver.replace("::text", "::pg_catalog.text"), None)
        .unwrap()
        .0;
    for (name, oid, display) in [
        ("pg_catalog.text[]", "1009", "pg_catalog.text[]"),
        ("23", "23", "integer"),
        ("varchar(42)", "1043", "character varying"),
        ("decimal[]", "1231", "numeric[]"),
        ("numeric(8,-2)[]", "1231", "numeric[]"),
        (
            "timestamp(3) with time zone",
            "1184",
            "timestamp with time zone",
        ),
    ] {
        let q = prepared.bind_texts(&[Some(name)]);
        assert_eq!(
            one(core.decide(&user, q, core.applied + 1).reply.unwrap()),
            [oid, display]
        );
        let sql = format!("select to_regtype('{name}'), format_type({oid},null)");
        assert_eq!(
            one(step(&mut core, &mut user, &sql).unwrap()),
            [display, display]
        );
    }
    for (name, code) in [
        ("text(1)", "42601"),
        ("varchar(0)", "22023"),
        ("varchar(-1)", "42601"),
        ("varchar(42", "42601"),
        ("varchar()", "42601"),
        ("varchar(x)", "42601"),
        ("varchar(1)abc", "42601"),
        ("numeric(1001)", "22023"),
        ("numeric(x)", "22P02"),
        ("numeric(1,2,3)", "22023"),
        ("numeric(1,1001)", "22023"),
        ("varchar)", "42601"),
    ] {
        let q = prepared.bind_texts(&[Some(name)]);
        assert_eq!(
            core.decide(&user, q, core.applied + 1)
                .reply
                .err()
                .unwrap()
                .code,
            code,
            "{name}"
        );
    }
    assert_eq!(
        sql::Query::prepare("select format_type($1,$1)", None)
            .err()
            .unwrap()
            .code,
        "42P08"
    );
    assert_eq!(
        step(&mut core, &mut user, "select 'generate_series'::regproc")
            .err()
            .unwrap()
            .code,
        "42725"
    );
}

#[test]
fn discovery_large_catalog_point_lookups_and_alias_boundaries() {
    let mut core = Core::default();
    let mut user = Session::default();
    for i in 0..55 {
        step(
            &mut core,
            &mut user,
            &format!("create table t{i}(v integer)"),
        )
        .unwrap();
    }
    let lookup = sql::Query::prepare("select typname from pg_type where typname=$1", None)
        .unwrap()
        .0;
    let bound = lookup.bind_texts(&[Some("t54")]);
    assert_eq!(
        one(core.decide(&user, bound, core.applied + 1).reply.unwrap()),
        ["t54"]
    );
    let nested =
        "select (select t.typname from pg_type t where t.typname='t0') from (select 1 as a) x";
    assert_eq!(one(step(&mut core, &mut user, nested).unwrap()), ["t0"]);
    let prepared =
        sql::Query::prepare("select typname from pg_type where oid=to_regtype($1)", None)
            .unwrap()
            .0;
    for name in ["t0", "int4", "hstore", "t54"] {
        let q = prepared.bind_texts(&[Some(name)]);
        let result = core.decide(&user, q, core.applied + 1).reply.unwrap();
        if name == "hstore" {
            assert!(grouped(result).unwrap().is_empty());
        } else {
            assert_eq!(one(result), [name]);
        }
    }
    for (sql, expected) in [
        ("select oid from pg_type where oid=23", vec!["23"]),
        (
            "select typname from pg_type where typname='t0' and typtype='c'",
            vec!["t0"],
        ),
        (
            "select 'int4'::regtype::int4, 'int4in'::regproc::int4",
            vec!["23", "42"],
        ),
        (
            r#"select to_regtype('"int4"'),to_regtype('int4[][]'),to_regtype('"INT4"')"#,
            vec!["integer", "integer[]", "NULL"],
        ),
        (
            "select oid,proargtypes,prorettype from pg_proc where oid=2335",
            vec!["2335", "2776", "2277"],
        ),
    ] {
        assert_eq!(one(step(&mut core, &mut user, sql).unwrap()), expected);
    }
    for (sql, code) in [
        ("select true::regtype", "42846"),
        ("select 'array_agg'::regproc", "42725"),
        (r#"select to_regtype('"bad')"#, "42601"),
    ] {
        assert_eq!(step(&mut core, &mut user, sql).err().unwrap().code, code);
    }
}

#[test]
fn discovery_sql_aliases_and_composite_io_contracts() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    assert_eq!(
        one(run(
            "select to_regtype('int')::oid, to_regtype('int[]')::oid, \
                 to_regtype('decimal')::oid, to_regtype('decimal[]')::oid, \
                 to_regtype('pg_catalog.int'),to_regtype('timestamp with time zone')::oid"
        )),
        ["23", "1007", "1700", "1231", "NULL", "1184"]
    );
    assert_eq!(
        one(run(
            "select typname from pg_type where typinput='int4in'::regproc and typoutput='int4out'::regproc"
        )),
        ["int4"]
    );
    run("create table payload(v int)");
    let fields = "select typtype,typcategory,typlen,typbyval,typalign,typstorage, \
                  typinput,typoutput,typreceive,typsend from pg_type where typname=";
    assert_eq!(
        one(run(&format!("{fields}'payload'"))),
        [
            "c",
            "C",
            "-1",
            "f",
            "d",
            "x",
            "record_in",
            "record_out",
            "record_recv",
            "record_send"
        ]
    );
    assert_eq!(
        one(run(&format!("{fields}'_payload'"))),
        [
            "b",
            "A",
            "-1",
            "f",
            "d",
            "x",
            "array_in",
            "array_out",
            "array_recv",
            "array_send"
        ]
    );
    assert_eq!(
        one(run(
            "select t.typarray=a.oid, a.typelem=t.oid, t.typrelid=c.oid, \
                 c.reltype=t.oid, a.typrelid, a.typarray, t.typelem \
                 from pg_type t join pg_type a on a.oid=t.typarray \
                 join pg_class c on c.reltype=t.oid where t.typname='payload'"
        )),
        ["t", "t", "t", "t", "0", "0", "0"]
    );
}

#[test]
fn discovery_oid_alias_inputs_use_declared_and_inferred_types() {
    let core = Core::default();
    let user = Session::default();
    let sql = "select $1::regtype, $2::regproc";
    for declared in [&[][..], &[2206, 24][..]] {
        let q = sql::Query::prepare_typed(sql, declared).unwrap().0;
        assert_eq!(q.catalog_types(), Some(vec![2206, 24]));
        let result = core
            .decide(&user, q.bind_texts(&[Some("int4"), Some("\"int4in\"")]), 1)
            .reply
            .unwrap();
        assert_eq!(one(result), ["integer", "int4in"]);
    }
    let mut core = core;
    let mut user = user;
    assert_eq!(
        one(step(
            &mut core,
            &mut user,
            r#"select to_regtype('"integer"'),to_regtype('"int4"'),'"int4in"'::regproc"#
        )
        .unwrap()),
        ["NULL", "integer", "int4in"]
    );
    for sql in [
        "select typname from pg_type where typinput='int4in'",
        "select 'int4'::regtype='int4'",
    ] {
        assert_eq!(step(&mut core, &mut user, sql).err().unwrap().code, "22P02");
    }
}

#[test]
fn discovery_full_namespace_ambiguity_and_type_syntax() {
    let mut core = Core::default();
    let mut user = Session::default();
    for name in ["unnest", "pg_catalog.unnest", "bool", "pg_catalog.bool"] {
        let sql = format!("select '{name}'::regproc");
        assert_eq!(
            step(&mut core, &mut user, &sql).err().unwrap().code,
            "42725"
        );
    }
    assert_eq!(
        one(step(
            &mut core,
            &mut user,
            "select 1397::regproc,2331::regproc,2557::regproc,1402::regproc"
        )
        .unwrap()),
        [
            "pg_catalog.abs",
            "pg_catalog.unnest",
            "pg_catalog.bool",
            "\"current_schema\""
        ]
    );
    for (name, expected) in [
        ("pg_catalog.int[]", "NULL"),
        ("\"int\"[]", "NULL"),
        ("pg_catalog . int4", "integer"),
        ("timestamp  with time zone", "timestamp with time zone"),
        ("int4 [ ]", "integer[]"),
        ("int4[5]", "integer[]"),
        ("int4 ARRAY", "integer[]"),
        ("int4 ARRAY[3]", "integer[]"),
        ("\"pg_catalog\" . \"int4\" [5]", "integer[]"),
    ] {
        let sql = format!("select to_regtype('{name}')");
        assert_eq!(
            one(step(&mut core, &mut user, &sql).unwrap()),
            [expected],
            "{name}"
        );
    }
}

#[test]
fn discovery_remainder_and_sequence_signatures_preserve_type_links() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut user, sql).unwrap();
    assert_eq!(
        one(run(
            "select o.oid, o.oprresult, p.oid, p.proname, p.proargtypes, p.prorettype \
        from pg_operator o join pg_proc p on o.oprcode=p.oid \
        where o.oprname='%' and o.oprleft=1700 and o.oprright=1700"
        )),
        ["1762", "1700", "1729", "numeric_mod", "1700 1700", "1700"]
    );
    for (name, id) in [("nextval", "1574"), ("currval", "1575")] {
        assert_eq!(
            one(run(&format!(
                "select oid,proargtypes,prorettype from pg_proc where proname='{name}'"
            ))),
            [id, "2205", "20"]
        );
    }
    assert_eq!(
        one(run(
            "select oid,typarray from pg_type where typname='regclass'"
        )),
        ["2205", "2210"]
    );
    assert_eq!(
        one(run(
            "select proname,proargtypes from pg_proc where oid=2706"
        )),
        ["pg_has_role", "19 26 25"]
    );
    run("create table sample(a integer)");
    assert_eq!(
        one(run(
            r#"select to_regtype('"_int4"'),to_regtype('pg_catalog."_int4"'),to_regtype('"_sample"'),to_regtype('public."_sample"')"#
        )),
        ["integer[]", "integer[]", "sample[]", "sample[]"]
    );
}

#[test]
fn discovery_text_payloads_fill_the_catalog_snapshot_budget_exactly() {
    // Each of 48 rows owns 128 bytes plus 32 copies of its relation
    // name. Choose the name length so each projected row costs 2048 bytes.
    let width = (2048 - 128) / 32 - std::mem::size_of::<sql::Scalar>();
    let mut core = Core::default();
    let mut user = Session::default();
    for i in 0..48 {
        let name = format!("t{i:0digits$}", digits = width - 1);
        step(&mut core, &mut user, &format!("create table {name}(v int)")).unwrap();
    }
    let sql = format!(
        "select {} from pg_class where relnamespace=2200",
        ["relname"; 32].join(",")
    );
    let rows = grouped(step(&mut core, &mut user, &sql).unwrap()).unwrap();
    assert_eq!(rows.len(), 48);
    assert!(
        rows.iter()
            .all(|row| row.len() == 32 && row[0].text().len() == width)
    );
    // Keep the row count and scalar widths unchanged. Only the text grows.
    let name = rows[0][0].text();
    step(
        &mut core,
        &mut user,
        &format!("alter table {name} rename to {name}x"),
    )
    .unwrap();
    let err = step(&mut core, &mut user, &sql).err().unwrap();
    assert_eq!(err.code, "54000");
    assert_eq!(err.message, "catalog result exceeds snapshot budget");
}

#[test]
fn discovery_oid_alias_casts_preserve_high_bits_except_in_signed_int4() {
    let mut core = Core::default();
    let mut user = Session::default();
    for alias in ["regtype", "regproc"] {
        for (oid, signed) in [
            ("2147483647", "2147483647"),
            ("2147483648", "-2147483648"),
            ("4294967295", "-1"),
        ] {
            let sql = format!(
                "select '{oid}'::{alias}::int4, '{oid}'::{alias}::int8, '{oid}'::{alias}::oid"
            );
            assert_eq!(
                one(step(&mut core, &mut user, &sql).unwrap()),
                [signed, oid, oid],
                "{sql}"
            );
        }
    }
}

#[test]
fn discovery_conjunctive_joins_follow_catalog_oids() {
    let mut core = Core::default();
    let mut user = Session::default();
    let query = "select a.attname from pg_class c left join pg_attribute a
        on a.attnum>0 and c.oid=a.attrelid and not a.attisdropped
        where c.relname='pg_class' and a.attname='relname'";
    assert_eq!(one(step(&mut core, &mut user, query).unwrap()), ["relname"]);
    let query = "select o.opcname from (select 1979::oid as id) t
        join pg_opclass o on o.oid=t.id where o.opcdefault";
    assert_eq!(
        one(step(&mut core, &mut user, query).unwrap()),
        ["int2_ops"]
    );
}

#[test]
fn discovery_join_keys_and_catalog_comparison_boundaries() {
    let mut core = Core::default();
    let mut user = Session::default();
    let sql = "select n.oid,r.a,r.b from pg_namespace n join (select 1 as a,2 as b,'public'::name as nspname) r using(nspname)";
    assert_eq!(
        one(step(&mut core, &mut user, sql).unwrap()),
        ["2200", "1", "2"]
    );
    let sql = "select oid>=22,oid>=23,oid>=24 from pg_type where oid=23";
    assert_eq!(
        one(step(&mut core, &mut user, sql).unwrap()),
        ["t", "t", "f"]
    );
}

#[test]
fn discovery_format_type_modifier_boundaries() {
    let mut core = Core::default();
    let mut user = Session::default();
    // The four-byte header leaves 65535, whose signed eleven-bit scale is -1.
    assert_eq!(
        one(step(&mut core, &mut user,
            "select format_type(1043,3),format_type(1700,3),format_type(1700,65539),format_type(1114,-1)"
        ).unwrap()),
        ["character varying","numeric","numeric(0,-1)","timestamp without time zone"]
    );
}

#[test]
fn discovery_catalog_array_bounds_and_depth() {
    let mut core = Core::default();
    let mut user = Session::default();
    let sql = "select array_lower(current_schemas(true),1),array_upper(current_schemas(true),2),
               array_lower(proargtypes,1) from pg_proc where oid=1402";
    assert_eq!(
        one(step(&mut core, &mut user, sql).unwrap()),
        ["1", "NULL", "0"]
    );
    let nested = format!(
        "select {}0{} from pg_proc",
        "proargtypes[".repeat(17),
        "]".repeat(17)
    );
    assert_eq!(
        sql::Query::prepare(&nested, None).err().unwrap().code,
        "54000"
    );
    assert_eq!(
        sql::Query::prepare("select array_lower()", None)
            .err()
            .unwrap()
            .code,
        "42883"
    );
    assert_eq!(
        sql::Query::prepare("select current_schemas($1)", Some(23))
            .err()
            .unwrap()
            .code,
        "42883"
    );
}

#[test]
fn discovery_regtype_labels_and_composite_visibility() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(&mut core, &mut user, "create table sample(a integer)").unwrap();
    let sql = "select 'int4'::regtype,oid::regtype,pg_type_is_visible(oid)
               from pg_type where typname='sample'";
    let set = step(&mut core, &mut user, sql).unwrap();
    assert_eq!(set.fields[0].name, "regtype");
    assert_eq!(set.fields[1].name, "oid");
    assert_eq!(one(set), ["integer", "sample", "t"]);
}

#[test]
fn discovery_projects_defaults_and_system_relation_links() {
    let mut core = Core::default();
    core.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    run("create table sample(id int primary key,note text)");
    run("alter table sample add column score int default 7");
    assert_eq!(one(run("select to_regclass('sample')")), ["sample"]);
    assert_eq!(one(run("select to_regclass('absent')")), ["NULL"]);
    assert_eq!(
        one(run(
            "select pg_table_is_visible(1259),to_regclass('pg_class')::oid"
        )),
        ["t", "1259"]
    );
    assert_eq!(
        one(run(
            "select attname,atttypid from pg_attribute where attrelid=1259 and attname='oid'"
        )),
        ["oid", "26"]
    );
    assert_eq!(
        one(run(
            "select c.relname,a.atttypid from pg_class c join pg_attribute a on c.oid=a.attrelid where c.oid=1259 and a.attname='relname'"
        )),
        ["pg_class", "19"]
    );
    assert_eq!(
        one(run(
            "select attnotnull,attcollation from pg_attribute where attrelid='sample'::regclass and attname='note'"
        )),
        ["f", "100"]
    );
    assert_eq!(
        one(run(
            "select is_nullable,is_identity,column_default from information_schema.columns where column_name='id'"
        )),
        ["NO", "NO", "NULL"]
    );
    assert_eq!(
        one(run(
            "select pg_get_expr(adbin,adrelid),adnum from pg_attrdef"
        )),
        ["7", "3"]
    );
    assert_eq!(
        one(run(
            "select column_default from information_schema.columns where column_name='score'"
        )),
        ["7"]
    );
    run("create table parts(v int) partition by range(v)");
    run("create table part partition of parts for values from (0) to (10)");
    assert_eq!(
        one(run(
            "select relkind,relispartition from pg_class where relname='parts'"
        )),
        ["p", "f"]
    );
    assert_eq!(
        one(run(
            "select relkind,relispartition from pg_class where relname='part'"
        )),
        ["r", "t"]
    );
}

#[test]
fn discovery_references_real_catalog_positions_and_types() {
    use sql::{Scalar::Integer, typed::Source};
    let types = Source::Types.inventory();
    let classes = Source::Class.inventory();
    for class in classes {
        if class[3].text() == "i" {
            assert_eq!(class[4], Integer(0));
            continue;
        }
        assert!(
            types
                .iter()
                .any(|t| t[0] == class[4] && t[4] == class[0] && t[5] == class[2])
        );
    }
    for t in types.iter().filter(|t| t[4] != Integer(0)) {
        assert!(classes.iter().any(|c| c[4] == t[0] && c[0] == t[4]));
    }
    for a in Source::Attribute.inventory() {
        assert!(types.iter().any(|t| t[0] == a[2]), "{}", a[1].text());
    }
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    run("set search_path = information_schema,public");
    assert_eq!(
        one(run(
            "select to_regclass('columns'),pg_table_is_visible(13787)"
        )),
        ["columns", "t"]
    );
    run("set search_path = public");
    assert_eq!(
        one(run(
            "select attnum from pg_attribute where attrelid=1259 and attname='relkind'"
        )),
        ["18"]
    );
    run("create sequence seq");
    assert_eq!(
        one(run(
            "select array_agg(attname order by attnum) from pg_attribute where attrelid='seq'::regclass"
        )),
        ["{last_value,log_cnt,is_called}"]
    );
    run("create table t(k text collate vedb_ascii unique)");
    assert_eq!(
        one(run(
            "select collation_name from information_schema.columns where table_name='t'"
        )),
        ["vedb_ascii"]
    );
    assert_eq!(
        one(run(
            "select c.collname from pg_attribute a join pg_collation c on c.oid=a.attcollation where a.attrelid='t'::regclass"
        )),
        ["vedb_ascii"]
    );
    run("create table d(v int)");
    run("alter table d add column n int default -7");
    assert_eq!(
        one(run("select pg_get_expr(adbin,adrelid) from pg_attrdef")),
        ["'-7'::integer"]
    );
}

#[test]
fn discovery_catalog_namespace_and_expression_boundaries() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    assert_eq!(
        one(run(
            "select attnotnull from pg_attribute where attrelid=1259 and attname='oid'"
        )),
        ["t"]
    );
    assert_eq!(
        one(run(
            "select to_regclass('pg_class')::oid,1259::regclass,pg_table_is_visible(1259)"
        )),
        ["1259", "pg_class", "t"]
    );
    run("create table public.pg_class(k int)");
    assert_eq!(one(run("select to_regclass('pg_class')::oid")), ["1259"]);
    run("set search_path = public, pg_catalog");
    assert_eq!(
        one(run(
            "select pg_table_is_visible(1259),to_regclass('pg_catalog.pg_class')"
        )),
        ["f", "pg_catalog.pg_class"]
    );
    assert_eq!(one(run("select to_regclass('pg_class')::oid")), ["16384"]);
    assert_eq!(
        one(run(
            "select pg_table_is_visible(16384),pg_table_is_visible(9999999)"
        )),
        ["t", "NULL"]
    );
    assert_eq!(
        one(run(
            "select pg_table_is_visible(1259) and ('unknown_'||'relation')::regclass=1"
        )),
        ["f"]
    );
    assert_eq!(
        one(run(
            "select pg_table_is_visible(16384) or ('unknown_'||'relation')::regclass=1"
        )),
        ["t"]
    );
    assert_eq!(one(run("select format_type('23',null)")), ["integer"]);
    assert_eq!(
        sql::Query::prepare("select format_type(true,1)", None)
            .err()
            .unwrap()
            .code,
        "42883"
    );
    assert_eq!(
        sql::Query::prepare("select format_type($1,$2)", None)
            .unwrap()
            .0
            .catalog_types(),
        Some(vec![26, 23])
    );
    assert_eq!(
        sql::typed::Metadata::builtin_type("information_schema.yes_or_no").unwrap()[0].text(),
        "13726"
    );
    assert!(sql::typed::Metadata::builtin_type("yes_or_no").is_none());
}

#[test]
fn discovery_information_schema_visibility_and_constant_casts() {
    let mut core = Core::default();
    let mut user = Session::default();
    let visibility =
        "select pg_type_is_visible('information_schema.columns'::regtype),to_regtype('columns')";
    assert_eq!(
        one(step(&mut core, &mut user, visibility).unwrap()),
        ["f", "NULL"]
    );
    step(
        &mut core,
        &mut user,
        "set search_path = information_schema,public",
    )
    .unwrap();
    assert_eq!(
        one(step(&mut core, &mut user, visibility).unwrap()),
        ["t", "columns"]
    );
    step(&mut core, &mut user, "set search_path=public").unwrap();
    for sql in [
        "select pg_table_is_visible(1259) or 'unknown_relation'::regclass=1",
        "select pg_table_is_visible(999999) and 'unknown_relation'::regclass=1",
    ] {
        assert_eq!(step(&mut core, &mut user, sql).err().unwrap().code, "42P01");
    }
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    assert_eq!(
        one(run("select relnatts from pg_class where oid=1259")),
        ["34"]
    );
    for name in ["is_nullable", "is_identity"] {
        assert_eq!(
            one(run(&format!(
                "select attcollation from pg_attribute where attrelid=13787 and attname='{name}'"
            ))),
            ["950"]
        );
    }
    run("create table d(v int)");
    run("alter table d add column n int default 7");
    assert_eq!(
        one(run(
            "select pg_get_expr(adbin,999999),pg_get_expr(adbin,0),pg_get_expr(adbin,adrelid) from pg_attrdef"
        )),
        ["NULL", "7", "7"]
    );
}

#[test]
fn discovery_monitoring_views_and_attribute_layouts() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    assert_eq!(
        one(run(
            "select 0::regclass,to_regclass('-'),to_regclass('-')::oid"
        )),
        ["-", "-", "0"]
    );
    for name in ["pg_stat_activity", "pg_locks"] {
        assert_eq!(
            one(run(&format!("select to_regclass('pg_catalog.{name}')"))),
            [name]
        );
        assert_eq!(
            one(run(&format!(
                "select atttypid from pg_attribute where attrelid='pg_catalog.{name}'::regclass and attname='pid'"
            ))),
            ["23"]
        );
    }
    for (id, name, expected) in [
        (13787, "column_default", ["13716", "950", "0"]),
        (13787, "ordinal_position", ["13713", "0", "0"]),
        (13787, "table_name", ["13718", "950", "0"]),
        (2604, "adbin", ["194", "950", "0"]),
        (1255, "proargtypes", ["30", "0", "1"]),
    ] {
        assert_eq!(
            one(run(&format!(
                "select atttypid,attcollation,attndims from pg_attribute where attrelid={id} and attname='{name}'"
            ))),
            expected
        );
    }
}

#[test]
fn discovery_nested_alias_inputs_are_checked_before_short_circuiting() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "select pg_table_is_visible(1259) or 'missing'::regclass::oid=1",
        "select pg_table_is_visible(1259) or 'missing'::regclass::text='other'",
        "select 'missing'::regclass::oid from pg_description",
    ] {
        assert_eq!(
            step(&mut core, &mut session, sql).err().unwrap().code,
            "42P01",
            "{sql}"
        );
    }
    let mut descriptions = step(
        &mut core,
        &mut session,
        "select objoid,classoid,objsubid,description from pg_description",
    )
    .unwrap();
    assert_eq!(descriptions.pull_rows(&mut [vec![]]).unwrap(), Some(0));
    assert_eq!(sql::Type::PgNodeTree.name(), "pg_node_tree");
    assert_eq!(sql::Type::YesOrNo.name(), "yes_or_no");
}

#[test]
fn discovery_type_display_obeys_namespace_precedence_without_renaming_integers() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut session, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let display = "select 23::regtype,13789::regtype,pg_type_is_visible(13789)";
    assert_eq!(
        one(run(display)),
        ["integer", "information_schema.columns", "f"]
    );
    run("set search_path=public,information_schema");
    assert_eq!(one(run(display)), ["integer", "columns", "t"]);
    run("create table public.columns(v int)");
    assert_eq!(
        one(run(display)),
        ["integer", "information_schema.columns", "f"]
    );
    run("set search_path=information_schema,public");
    assert_eq!(one(run(display)), ["integer", "columns", "t"]);
    run("create schema hidden");
    run("create table hidden.sample(id int)");
    assert_eq!(
        one(run(
            "select to_regclass('hidden.sample'),to_regclass('sample'),999999::regclass"
        )),
        ["hidden.sample", "NULL", "999999"]
    );
    run("set search_path=public,hidden");
    assert_eq!(one(run("select to_regclass('sample')")), ["sample"]);
}

#[test]
fn key_catalog_restore_and_permissions() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    step(
        &mut core,
        &mut owner,
        "create table keyed(k int generated always as identity primary key)",
    )
    .unwrap();
    let query = "select conname,oid,conindid,pg_get_constraintdef(oid),pg_get_indexdef(conindid) from pg_constraint where contype='p'";
    let empty = |mut set: Output| assert_eq!(set.pull_rows(&mut [vec![]]).unwrap(), Some(0));
    empty(step(&mut core, &mut reader, query).unwrap());
    access_step(&mut core, &mut owner, "grant select on keyed to reader", 2);
    let before = one(step(&mut core, &mut reader, query).unwrap());
    assert_eq!(before[0], "keyed_pkey");
    assert_eq!(before[3], "PRIMARY KEY (k)");
    empty(
        step(
            &mut core,
            &mut reader,
            "select constraint_name from information_schema.table_constraints",
        )
        .unwrap(),
    );
    assert_eq!(
        one(step(
            &mut core,
            &mut reader,
            "select column_name from information_schema.key_column_usage"
        )
        .unwrap()),
        ["k"]
    );
    step(&mut core, &mut owner, "alter table keyed rename to moved").unwrap();
    let serial = "select pg_get_serial_sequence('moved','k')";
    assert_eq!(
        one(step(&mut core, &mut owner, serial).unwrap()),
        ["public.keyed_k_seq"]
    );
    let checkpoint = core.checkpoint(u64::MAX).unwrap();
    core = Core::restore(core.applied, &checkpoint).unwrap();
    let after = one(step(&mut core, &mut reader, query).unwrap());
    assert_eq!(before[..4], after[..4]);
    assert_eq!(
        after[4],
        "CREATE UNIQUE INDEX keyed_pkey ON public.moved USING btree (k)"
    );
    assert_eq!(
        one(step(&mut core, &mut owner, serial).unwrap()),
        ["public.keyed_k_seq"]
    );
    access_step(
        &mut core,
        &mut owner,
        "revoke select on moved from reader",
        2,
    );
    empty(step(&mut core, &mut reader, query).unwrap());
}

#[test]
fn discovery_logical_keys_and_dependencies() {
    let mut core = Core::default();
    core.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    run("create table parent(k bigint primary key) partition by range(k)");
    run("create table leaf partition of parent for values from (0) to (4)");
    run("create table other(note text,k smallint unique)");
    run("create table folded(k text collate vedb_ascii unique)");
    run("create table plain(k int)");
    run("create sequence ticket as smallint increment -3 start -2 cache 4");
    run("create table autoid(id integer generated always as identity)");
    for (sql, expected) in [
        (
            "select partstrat,partattrs,partclass,partcollation,partexprs from pg_partitioned_table",
            vec!["r", "1", "3124", "0", "NULL"],
        ),
        (
            "select a.relname from pg_inherits i join pg_class a on a.oid=i.inhparent join pg_class b on b.oid=i.inhrelid where b.relname='leaf_pkey'",
            vec!["parent_pkey"],
        ),
        (
            "select conname,conkey,pg_get_constraintdef(oid) from pg_constraint where conname='other_k_key'",
            vec!["other_k_key", "{2}", "UNIQUE (k)"],
        ),
        (
            "select constraint_type,is_deferrable,initially_deferred,enforced,nulls_distinct from information_schema.table_constraints where table_name='other'",
            vec!["UNIQUE", "NO", "NO", "YES", "YES"],
        ),
        (
            "select constraint_type,nulls_distinct from information_schema.table_constraints where table_name='autoid'",
            vec!["CHECK", "NULL"],
        ),
        (
            "select constraint_name,column_name,ordinal_position,position_in_unique_constraint from information_schema.key_column_usage where table_name='leaf'",
            vec!["leaf_pkey", "k", "1", "NULL"],
        ),
        (
            "select pg_get_indexdef(indexrelid,1,true),pg_get_indexdef(indexrelid,2,false),indkey,indclass,indoption from pg_index where indrelid='other'::regclass",
            vec!["k", "", "2", "1979", "0"],
        ),
        (
            "select amname,opcname,opcdefault from pg_index i join pg_class c on c.oid=i.indexrelid join pg_am a on a.oid=c.relam join pg_opclass o on o.oid=i.indclass[0] where c.relname='folded_k_key'",
            vec!["btree", "text_ops", "t"],
        ),
        (
            "select pg_get_serial_sequence('plain','k'),pg_get_constraintdef(0),pg_get_indexdef(0)",
            vec!["NULL", "NULL", "NULL"],
        ),
        (
            "select data_type,start_value,min_value,max_value,increment_by,cache_size,last_value from pg_sequences where sequencename='ticket'",
            vec!["smallint", "-2", "-32768", "-1", "-3", "4", "NULL"],
        ),
        (
            "select seqtypid,seqstart,seqincrement,seqmax,seqmin,seqcache,seqcycle from pg_sequence where seqrelid='ticket'::regclass",
            vec!["21", "-2", "-3", "-1", "-32768", "4", "f"],
        ),
        (
            "select pg_get_indexdef(2662)",
            vec!["CREATE UNIQUE INDEX pg_class_oid_index ON pg_catalog.pg_class USING btree (oid)"],
        ),
    ] {
        assert_eq!(one(run(sql)), expected, "{sql}");
    }
    assert_eq!(
        grouped(run("select inhrelid from pg_inherits"))
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        grouped(run("select deptype from pg_depend where deptype='P'"))
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        grouped(run("select deptype from pg_depend where deptype='S'"))
            .unwrap()
            .len(),
        2
    );
    assert!(
        grouped(run(
            "select indkey from pg_index where indrelid='plain'::regclass"
        ))
        .unwrap()
        .is_empty()
    );
}

#[test]
fn discovery_generated_names_follow_grants_and_search_path() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    step(
        &mut core,
        &mut owner,
        "create table t$x(k$y int generated always as identity primary key)",
    )
    .unwrap();
    let names = "select to_regclass('t$x_pkey'),to_regclass('t$x_k$y_seq')";
    assert_eq!(
        one(step(&mut core, &mut reader, names).unwrap()),
        ["NULL", "NULL"]
    );
    access_step(&mut core, &mut owner, "grant select on t$x to reader", 2);
    step(&mut core, &mut owner, "alter table t$x rename to changed").unwrap();
    assert_eq!(
        one(step(&mut core, &mut reader, names).unwrap()),
        [r#""t$x_pkey""#, r#""t$x_k$y_seq""#]
    );
    for (sql, expected) in [
        (
            "select pg_get_indexdef('t$x_pkey'::regclass)",
            r#"CREATE UNIQUE INDEX "t$x_pkey" ON public.changed USING btree ("k$y")"#,
        ),
        (
            "select pg_get_serial_sequence('changed','k$y')",
            r#"public."t$x_k$y_seq""#,
        ),
        (
            "select attname from pg_attribute where attrelid='t$x_pkey'::regclass and attnum=1",
            "k$y",
        ),
        (
            "select attname from pg_attribute where attrelid='t$x_k$y_seq'::regclass and attnum=3",
            "is_called",
        ),
    ] {
        assert_eq!(one(step(&mut core, &mut reader, sql).unwrap()), [expected]);
    }
    access_step(
        &mut core,
        &mut owner,
        "revoke select on changed from reader",
        2,
    );
    assert_eq!(
        one(step(&mut core, &mut reader, names).unwrap()),
        ["NULL", "NULL"]
    );
}

#[test]
fn discovery_generated_oid_slots_and_dependency_positions() {
    let mut core = Core::default();
    let mut user = Session::default();
    user.set_login("tester", "postgres", None);
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    run("create table t(a text,b int generated always as identity primary key)");
    for (sql, expected) in [
        (
            "select oid,relkind,relam,relnatts,reloptions from pg_class where relname='t_pkey'",
            vec!["16386", "i", "403", "1", "NULL"],
        ),
        (
            "select oid,relkind,relam,relnatts from pg_class where relname='t_b_seq'",
            vec!["16389", "S", "0", "3"],
        ),
        (
            "select oid,conrelid,conindid,conparentid,conkey from pg_constraint where conname='t_pkey'",
            vec!["16387", "16384", "16386", "0", "{2}"],
        ),
        (
            "select oid,conrelid,conindid,conparentid,conkey from pg_constraint where conname='t_b_not_null'",
            vec!["16390", "16384", "0", "0", "{2}"],
        ),
        (
            "select classid,objsubid,refclassid,refobjid,refobjsubid,deptype from pg_depend where objid=16389 and refclassid=1259",
            vec!["1259", "0", "1259", "16384", "2", "i"],
        ),
        (
            "select indkey,indclass,indoption,indnkeyatts,indnullsnotdistinct,indisprimary,indisunique,indpred from pg_index where indexrelid=16386",
            vec!["2", "1978", "0", "1", "f", "t", "t", "NULL"],
        ),
        (
            "select pg_get_indexdef(16386,0,true),pg_get_indexdef(16386,1,true),pg_get_indexdef(16386,2,true)",
            vec![
                "CREATE UNIQUE INDEX t_pkey ON public.t USING btree (b)",
                "b",
                "",
            ],
        ),
        ("select sequenceowner from pg_sequences", vec!["tester"]),
        ("select pg_table_is_visible(2662)", vec!["t"]),
        (
            "select start_value,min_value,max_value,increment_by,last_value from pg_sequences",
            vec!["1", "1", "2147483647", "1", "NULL"],
        ),
    ] {
        assert_eq!(one(run(sql)), expected, "{sql}");
    }
    run("create table other(a int primary key,b bigint generated always as identity)");
    for (name, key) in [
        ("other_a_not_null", "{1}"),
        ("other_b_not_null", "{2}"),
        ("other_pkey", "{1}"),
    ] {
        assert_eq!(
            one(run(&format!(
                "select conkey from pg_constraint where conname='{name}'"
            ))),
            [key]
        );
    }
}

#[test]
fn discovery_key_parent_and_signature_controls() {
    let mut core = Core::default();
    core.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut owner = actor(1);
    let mut reader = actor(2);
    step(
        &mut core,
        &mut owner,
        "create table p(k int primary key) partition by range(k)",
    )
    .unwrap();
    step(
        &mut core,
        &mut owner,
        "create table child partition of p for values from (0) to (3)",
    )
    .unwrap();
    assert_eq!(
        one(step(
            &mut core,
            &mut owner,
            "select conparentid from pg_constraint where conrelid='child'::regclass and contype='n'"
        )
        .unwrap()),
        ["0"]
    );
    assert_eq!(one(step(&mut core,&mut owner,"select c.conparentid=p.oid from pg_constraint c join pg_constraint p on p.oid=c.conparentid where c.conname='child_pkey'").unwrap()),["t"]);
    let bad = step(&mut core, &mut owner, "select pg_get_constraintdef(true)")
        .err()
        .unwrap();
    assert_eq!(bad.code, "42883");
    step(&mut core, &mut owner, "create table writable(k int unique)").unwrap();
    access_step(
        &mut core,
        &mut owner,
        "grant insert on writable to reader",
        2,
    );
    assert_eq!(one(step(&mut core,&mut reader,"select constraint_name from information_schema.table_constraints where table_name='writable'").unwrap()),["writable_k_key"]);
}

#[test]
fn discovery_generated_index_and_ordinary_table_share_visibility_order() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    run("create schema east");
    run("create table east.t(k int primary key)");
    run("create table public.t_pkey(x int)");
    for (path, kind) in [("east,public", "i"), ("public,east", "r")] {
        run(&format!("set search_path={path}"));
        assert_eq!(
            one(run(
                "select relkind from pg_class where relname='t_pkey' and pg_table_is_visible(oid)"
            )),
            [kind]
        );
        assert_eq!(
            one(run(
                "select relkind from pg_class where oid='t_pkey'::regclass"
            )),
            [kind]
        );
    }
}

#[test]
fn discovery_visibility_respects_the_first_user_oid_and_catalog_precedence() {
    let mut core = Core::default();
    let mut session = Session::default();
    let mut run = |sql: &str| step(&mut core, &mut session, sql).unwrap();
    // The first user object must compete with a later generated index.
    run("create table public.t_pkey(x int)");
    assert_eq!(
        one(run("select oid from pg_class where relname='t_pkey'")),
        ["16384"]
    );
    run("create schema east");
    run("create table east.t(k int primary key)");
    run("set search_path=east,public");
    assert_eq!(one(run("select pg_table_is_visible(16384)")), ["f"]);
    assert_eq!(
        one(run(
            "select relkind from pg_class where oid='t_pkey'::regclass"
        )),
        ["i"]
    );
    run("set search_path=public");
    assert_eq!(
        one(run(
            "select pg_table_is_visible(16384),pg_table_is_visible('east.t_pkey'::regclass)"
        )),
        ["t", "f"]
    );
    // Implicit pg_catalog still precedes a sequence with the same spelling.
    run("create sequence pg_class");
    let visible =
        "select relkind from pg_class where relname='pg_class' and pg_table_is_visible(oid)";
    assert_eq!(one(run(visible)), ["r"]);
    run("set search_path=public,pg_catalog");
    assert_eq!(one(run(visible)), ["S"]);
    run("set search_path=pg_catalog,public");
    assert_eq!(one(run(visible)), ["r"]);
}

#[test]
fn discovery_sequence_owner_and_progress_follow_privileges() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    owner.set_login("writer", "postgres", None);
    reader.set_login("reader", "postgres", None);
    step(
        &mut core,
        &mut owner,
        "create table ticket(id bigint generated always as identity (cache 4))",
    )
    .unwrap();
    let next = "select nextval('ticket_id_seq')";
    let mut result = step(&mut core, &mut owner, next).unwrap();
    if result.tag.is_empty() {
        result = step(&mut core, &mut owner, next).unwrap();
    }
    assert_eq!(result.collect_rows(), [1]);
    let query = "select sequenceowner,data_type,last_value from pg_sequences";
    assert_eq!(
        one(step(&mut core, &mut owner, query).unwrap()),
        ["writer", "bigint", "4"]
    );
    access_step(&mut core, &mut owner, "grant select on ticket to reader", 2);
    assert_eq!(
        one(step(&mut core, &mut reader, query).unwrap()),
        ["NULL", "bigint", "NULL"]
    );
    reader.set_roles(Arc::new([LoginRole {
        id: RoleId::new(1).unwrap(),
        name: "writer".into(),
        admin: false,
        replication: false,
    }]));
    assert_eq!(
        one(step(&mut core, &mut reader, query).unwrap()),
        ["writer", "bigint", "NULL"]
    );
    assert_eq!(
        one(step(
            &mut core,
            &mut reader,
            "select pg_get_constraintdef(oid) from pg_constraint where contype='n'"
        )
        .unwrap()),
        ["NOT NULL id"]
    );
    assert_eq!(
        step(
            &mut core,
            &mut reader,
            "select pg_get_serial_sequence('ticket','missing')"
        )
        .err()
        .unwrap()
        .code,
        "42703"
    );
}

#[test]
fn discovery_namespace_join_and_nested_constant_validation() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (name, schema) in [
        ("columns", "information_schema"),
        ("pg_class", "pg_catalog"),
    ] {
        let sql = format!(
            "select n.nspname from pg_class c left join pg_namespace n on n.oid operator(pg_catalog.=) c.relnamespace where c.relname='{name}'"
        );
        assert_eq!(one(step(&mut core, &mut session, &sql).unwrap()), [schema]);
    }
    for sql in [
        "select array_agg('absent'::regclass::oid) from pg_description",
        "select array_agg(objoid order by 'absent'::regclass) from pg_description",
        "select pg_table_is_visible(1259) or exists(select 'absent'::regclass from pg_description)",
    ] {
        assert_eq!(
            step(&mut core, &mut session, sql).err().unwrap().code,
            "42P01",
            "{sql}"
        );
    }
    step(
        &mut core,
        &mut session,
        "set search_path=information_schema,public",
    )
    .unwrap();
    assert_eq!(
        one(step(
            &mut core,
            &mut session,
            "select to_regtype('public.columns'),to_regtype('columns')"
        )
        .unwrap()),
        ["NULL", "columns"]
    );
    assert_eq!(
        sql::Query::prepare("select pg_table_is_visible($1)", None)
            .unwrap()
            .0
            .catalog_types(),
        Some(vec![26])
    );
    assert_eq!(
        sql::Query::prepare("select pg_table_is_visible(false)", None)
            .err()
            .unwrap()
            .code,
        "42883"
    );
}

#[test]
fn discovery_partition_dependency_targets() {
    let mut core = Core::default();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    run("create table parent(k bigint primary key) partition by range(k)");
    run("create table leaf partition of parent for values from (0) to (4)");
    let parent = one(run(
        "select oid,conrelid,conindid from pg_constraint where conname='parent_pkey'",
    ));
    let leaf = one(run(
        "select oid,conrelid,conindid,conparentid from pg_constraint where conname='leaf_pkey'",
    ));
    assert_eq!(leaf[3], parent[0]);
    assert_eq!(
        one(run(
            "select constraint_type from information_schema.table_constraints where constraint_name='parent_pkey'"
        )),
        ["PRIMARY KEY"]
    );
    let mut edge = |class, obj: &str, sub, target, kind: &str, reference: &str, column| {
        let sql = format!(
            "select refobjid,refobjsubid from pg_depend where classid={class} and objid={obj} and objsubid={sub} and refclassid={target} and deptype='{kind}'"
        );
        assert_eq!(
            one(run(&sql)),
            [reference.to_owned(), format!("{column}")],
            "{sql}"
        );
    };
    edge(1259, &leaf[1], 0, 1259, "a", &parent[1], 0);
    edge(1259, &parent[1], 1, 1259, "i", &parent[1], 0);
    edge(1259, &leaf[2], 0, 2606, "i", &leaf[0], 0);
    edge(2606, &leaf[0], 0, 1259, "a", &leaf[1], 1);
    for (class, i) in [(1259, 2), (2606, 0)] {
        edge(class, &leaf[i], 0, class, "P", &parent[i], 0);
        edge(class, &leaf[i], 0, 1259, "S", &leaf[1], 0);
    }
}

#[test]
fn discovery_sequence_types_and_helper_signatures() {
    let mut core = Core::default();
    let mut user = Session::default();
    step(&mut core, &mut user, "create sequence numbered as integer").unwrap();
    assert_eq!(
        one(step(
            &mut core,
            &mut user,
            "select data_type,min_value,max_value from pg_sequences where sequencename='numbered'"
        )
        .unwrap()),
        ["integer", "1", "2147483647"]
    );
    for (sql, types) in [
        ("select pg_get_indexdef($1,$2,$3)", vec![26, 23, 16]),
        ("select pg_get_serial_sequence($1,$2)", vec![25, 25]),
    ] {
        assert_eq!(
            sql::Query::prepare(sql, None).unwrap().0.catalog_types(),
            Some(types)
        );
    }
    for sql in [
        "select pg_get_indexdef(true)",
        "select pg_get_indexdef(0,false,true)",
        "select pg_get_indexdef(0,0,1)",
        "select pg_get_serial_sequence(true,'id')",
        "select pg_get_serial_sequence('t',false)",
    ] {
        assert_eq!(
            sql::Query::prepare(sql, None).err().unwrap().code,
            "42883",
            "{sql}"
        );
    }
}

#[test]
fn discovery_ordinary_constraint_oid_slots_and_dependencies() {
    let mut core = Core::default();
    core.apply_committed(1, redo::ACTIVATE_INDEX).unwrap();
    let mut user = Session::default();
    let mut run =
        |sql: &str| step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    run("create table keyed(k int primary key)");
    run("create table other(note text,k smallint unique)");
    for (name, id, index, table, column) in [
        ("keyed_pkey", "16387", "16386", "16384", "1"),
        ("keyed_k_not_null", "16388", "0", "16384", "1"),
        ("other_k_key", "16405", "16404", "16387", "2"),
    ] {
        assert_eq!(
            one(run(&format!(
                "select oid,conindid,conrelid from pg_constraint where conname='{name}'"
            ))),
            [id, index, table]
        );
        assert_eq!(
            one(run(&format!(
                "select refclassid,refobjid,refobjsubid from pg_depend where classid=2606 and objid={id} and deptype='a'"
            ))),
            ["1259", table, column]
        );
        if index != "0" {
            assert_eq!(
                one(run(&format!(
                    "select refclassid,refobjid,refobjsubid from pg_depend where classid=1259 and objid={index} and deptype='i'"
                ))),
                ["2606", id, "0"]
            );
        }
    }
}

#[test]
fn discovery_jdbc_metadata_after_rename_and_rollback() {
    let mut core = Core::default();
    let mut user = Session::default();
    for sql in [
        "create schema east",
        "create schema west",
        "create table east.a_b (id int primary key)",
        "alter table east.a_b add column v int default 5",
        "create table east.axb (other int)",
        "create table west.a_b (name text, k int primary key)",
    ] {
        step(&mut core, &mut user, sql).unwrap();
    }
    let mut query = |sql: &str| {
        let mut output = step(&mut core, &mut user, sql).unwrap();
        let mut rows = vec![];
        let mut buf = [vec![]];
        // The largest fixture is pgJDBC's lookup of three attributes.
        for _ in 0..3 {
            match output.pull_rows(&mut buf).unwrap() {
                Some(0) => return rows,
                Some(1) => rows.push(buf[0].iter().map(sql::Scalar::text).collect::<Vec<_>>()),
                other => panic!("unexpected batch {other:?} for {sql}"),
            }
        }
        assert_eq!(output.pull_rows(&mut buf).unwrap(), Some(0), "{sql}");
        rows
    };
    let tables = include_str!("../../../tests/catalog/jdbc_tables.sql");
    let columns = include_str!("../../../tests/catalog/jdbc_columns.sql");
    let keys = include_str!("../../../tests/catalog/jdbc_keys.sql");
    let indexes = include_str!("../../../tests/catalog/jdbc_indexes.sql");
    let attrs = include_str!("../../../tests/catalog/jdbc_attributes.sql");
    assert_eq!(
        query(tables),
        [["NULL", "east", "a_b", "TABLE", "NULL", "", "", "", "", ""]]
    );
    let fields = query(columns);
    assert_eq!(fields.len(), 2);
    assert_eq!(&fields[0][1..6], ["east", "a_b", "id", "23", "t"]);
    assert_eq!(&fields[1][1..6], ["east", "a_b", "v", "23", "f"]);
    assert_eq!(&fields[0][9..13], ["1", "NULL", "NULL", "NULL"]);
    assert_eq!(&fields[1][9..13], ["2", "NULL", "NULL", "5"]);
    assert_eq!(
        query(keys),
        [["NULL", "east", "a_b", "id", "1", "a_b_pkey"]]
    );
    assert_eq!(
        query(indexes),
        [[
            "NULL", "east", "a_b", "f", "NULL", "a_b_pkey", "3", "1", "id", "A", "0", "1", "NULL",
            "NULL"
        ]]
    );
    assert_eq!(query(attrs).len(), 3);
    query("begin");
    query("alter table east.a_b rename to renamed");
    assert!(query(columns).is_empty());
    assert_eq!(query(&columns.replace("a\\_b", "renamed"))[0][2], "renamed");
    query("rollback");
    assert_eq!(query(columns), fields);
}

#[test]
fn discovery_jdbc_catalog_expression_boundaries() {
    let mut core = Core::default();
    let mut user = Session::default();
    for (sql, expected) in [
        (
            "select * from (select 2 as x union all select 1) v order by 1 limit 1",
            vec!["1"],
        ),
        (
            "select x,0-x from (select 2 as x union all select 1) v order by (2) desc limit 1",
            vec!["1", "-1"],
        ),
        (
            "select nullif(1,'1'),case 1 when '1' then 5 else 6 end from pg_type where oid=23",
            vec!["NULL", "5"],
        ),
        (
            "select oid as typname from pg_type where oid in (23,20) order by typname desc limit 1",
            vec!["23"],
        ),
        (
            "select oid as typname from pg_type where oid in (23,20) order by typname limit 1",
            vec!["20"],
        ),
        (
            "select oid as typname from pg_type where oid in (23,20) order by pg_type.typname limit 1",
            vec!["23"],
        ),
        (
            "select * from (select 2 as x union all select 1) v order by x desc limit 1",
            vec!["2"],
        ),
        (
            "select case when false then 4 when true then 7 end from pg_type where oid=23",
            vec!["7"],
        ),
        (
            "select case null when null then 4 else 6 end from pg_type where oid=23",
            vec!["6"],
        ),
        (
            "select case typname when 'int2' then 1 when 'int4' then 2 end from pg_type where oid=23",
            vec!["2"],
        ),
        (
            "select nullif(typname,'int4'),nullif(typname,null) from pg_type where oid=23",
            vec!["NULL", "int4"],
        ),
        (
            "select trim(both 'xy' from 'xabcxy'), 3::smallint & 1::smallint from pg_type where oid=23",
            vec!["abc", "1"],
        ),
        (
            "select typname ~ '^int',typname !~ '^int',typname ~ '^x' from pg_type where oid=23",
            vec!["t", "f", "f"],
        ),
        (
            "select (v.k).x,(v.k).n from (select information_schema._pg_expandarray('3 2'::int2vector) as k) v where (v.k).n=2",
            vec!["2", "2"],
        ),
        (
            "select (information_schema._pg_expandarray('7'::int2vector)).x from pg_type where oid=23",
            vec!["7"],
        ),
        (
            "select x,row_number() over(partition by p order by x) as \"pos\" from (select 8 as x,1 as p union all select 9,2 union all select 7,1) v order by \"pos\" desc limit 1",
            vec!["8", "2"],
        ),
    ] {
        assert_eq!(
            one(step(&mut core, &mut user, sql).unwrap_or_else(|e| panic!("{sql} {e:?}"))),
            expected,
            "{sql}"
        );
    }
    for (sql, state) in [
        (
            "select * from (select 1 as x) a join (select 1 as x) b using (x)",
            "0A000",
        ),
        (
            "select row_number() over(partition by oid order by oid),unnest(array[1,2]) from pg_type where oid=23",
            "0A000",
        ),
        ("select * from pg_type where oid=23", "0A000"),
        ("select oid from pg_type order by 0", "42P10"),
        ("select oid from pg_type order by -1", "42P10"),
        ("select oid from pg_type order by 2", "42P10"),
        ("select oid from pg_type order by 'oid'", "42601"),
        ("select trim(both 1 from '121') from pg_type", "42883"),
        ("select trim(both '1' from 121) from pg_type", "42883"),
        ("select nullif(1,true) from pg_type", "42883"),
        ("select * from (select 1 union all select true) v", "42804"),
        ("select * from (select 1 union all select 1,2) v", "42601"),
        (
            "select * from (select 2 as x union all select oid::int4 from pg_type where oid=23 limit 0) v",
            "0A000",
        ),
        (
            "select * from (select 2 as x union all select oid::int4 from pg_type where oid=23 order by oid) v",
            "0A000",
        ),
        ("select * from (select 1 as a) v limit -1", "2201W"),
        (
            "select oid as \"a\",oid as \"a\" from pg_type order by \"a\"",
            "42702",
        ),
        ("select oid from pg_type order by \"bad\"", "42703"),
        ("select typname ~ '^a.*' from pg_type", "0A000"),
        ("select 1 & 2 from pg_type", "42883"),
        (
            "select information_schema._pg_expandarray(1) from pg_type",
            "42883",
        ),
        (
            "select information_schema._pg_expandarray(indkey) from pg_index",
            "0A000",
        ),
        (
            "select case when true then 1 else false end from pg_type",
            "42804",
        ),
        ("select case when 1 then 1 end from pg_type", "42804"),
        (
            "select row_number() over(partition by oid order by oid),row_number() over(partition by oid order by oid) from pg_type",
            "0A000",
        ),
    ] {
        assert_eq!(
            step(&mut core, &mut user, sql).err().unwrap().code,
            state,
            "{sql}"
        );
    }
}

#[test]
fn discovery_jdbc_derived_table_boundaries() {
    // All UNION branches inherit the same depth from the derived table.
    for later in [false, true] {
        for depth in [15, 16] {
            let nested = format!("{}1{}", "(".repeat(depth), ")".repeat(depth));
            let branches = if later {
                format!("select 1 as x union all select {nested}")
            } else {
                format!("select {nested} as x union all select 1")
            };
            let sql = format!("select * from ({branches}) v");
            let result = sql::Query::prepare(&sql, None);
            if depth == 15 {
                assert!(result.is_ok(), "{sql}");
            } else {
                assert_eq!(result.err().unwrap().code, "54000", "{sql}");
            }
        }
    }

    let mut core = Core::default();
    let mut user = Session::default();
    for (sql, expected) in [
        (
            "select * from (select oid from pg_type where oid in (23,20) order by oid desc limit 1) v",
            vec!["23"],
        ),
        // Attribute 7 is in the second position, not attribute 2.
        (
            "select (v.k).x,(v.k).n from (select information_schema._pg_expandarray('3 7'::int2vector) as k) v where (v.k).n=2",
            vec!["7", "2"],
        ),
        // Without filtering the second input before visiting pg_proc the
        // Cartesian product exhausts the catalog snapshot budget.
        (
            "select t.proname,p.proname from pg_proc v, pg_proc t, pg_proc p where v.oid=1242 and t.oid=1242 and p.oid=1242",
            vec!["boolin", "boolin"],
        ),
    ] {
        assert_eq!(
            one(step(&mut core, &mut user, sql).unwrap()),
            expected,
            "{sql}"
        );
    }
}

#[test]
fn connector_snapshot_positions_follow_durable_writer_and_applied_prefix() {
    let lsn = "select (case pg_is_in_recovery() when 't' then pg_last_wal_receive_lsn() else pg_current_wal_lsn() end) AS pg_current_wal_lsn";
    let xid = "select (case pg_is_in_recovery() when 't' then '0'::xid8 else pg_current_xact_id() end) AS pg_current_txid";
    let mut core = Core::default();
    let mut reader = Session::default();
    let mut other = Session::default();
    step(&mut core, &mut other, "create table t(v int)").unwrap();
    step(
        &mut core,
        &mut reader,
        "begin isolation level repeatable read",
    )
    .unwrap();
    for (q, name, ty) in [
        (lsn, "pg_current_wal_lsn", sql::Type::PgLsn),
        (xid, "pg_current_txid", sql::Type::Xid8),
    ] {
        let d = core.decide(&reader, sql::Query::prepare(q, None).unwrap().0, 2);
        let output = d.reply.unwrap();
        assert_eq!(output.fields[0].name, name);
        assert_eq!(output.fields[0].ty, ty);
        assert!(d.proposal.is_none());
        assert!(d.session.transaction.state.writer().is_none());
    }
    assert_eq!(one(step(&mut core, &mut reader, lsn).unwrap()), ["0/1"]);
    assert_eq!(one(step(&mut core, &mut reader, xid).unwrap()), ["2"]);
    assert_eq!(reader.transaction.state.writer(), Some(2));
    step(&mut core, &mut other, "insert into t values(3)").unwrap();
    assert_eq!(one(step(&mut core, &mut reader, xid).unwrap()), ["2"]);
    assert_eq!(one(step(&mut core, &mut reader, lsn).unwrap()), ["0/3"]);
    step(&mut core, &mut reader, "commit").unwrap();
    assert_eq!(core.applied, 4);
    assert!(core.heap.lock().unwrap().transactions.open.is_empty());
    reader.replica = true;
    assert_eq!(one(step(&mut core, &mut reader, xid).unwrap()), ["0"]);
    assert_eq!(one(step(&mut core, &mut reader, lsn).unwrap()), ["0/4"]);
}

#[test]
fn connector_catalog_window_holds_admission_credit_until_released() {
    let columns = include_str!("../../../tests/catalog/jdbc_columns.sql")
        .replace("AND n.nspname LIKE 'east' AND c.relname LIKE 'a\\_b'", "");
    let core = Core::default();
    let mut reader = Session::default();
    let budget = 2 * 1024 * 1024;
    let pool = Arc::new(tokio::sync::Semaphore::new(budget - 1));
    reader.set_temp_pool(pool.clone());
    let run = || core.decide(&reader, columns.as_str(), 1).reply;
    assert_eq!(run().err().unwrap().code, "53300");
    pool.add_permits(1);
    let mut output = run().unwrap();
    assert_eq!(pool.available_permits(), 0);
    let mut chunk = vec![vec![]; 512];
    assert!(output.pull_rows(&mut chunk).unwrap().unwrap() > 300);
    assert_eq!(run().err().unwrap().code, "53300");
    drop(output);
    assert_eq!(pool.available_permits(), budget);
}

#[test]
fn connector_timestamp_uses_injected_transaction_start() {
    let core = Core::default();
    let reader = Session::default();
    let mut query = sql::Query::from("SELECT CURRENT_TIMESTAMP");
    let start = chrono::DateTime::from_timestamp_micros(1_000_001)
        .unwrap()
        .with_timezone(&chrono_tz::UTC);
    query.set_transaction_start(Some(start));
    let mut data = core.decide(&reader, query, 1).reply.unwrap();
    let mut row = [vec![]];
    assert_eq!(data.pull_rows(&mut row).unwrap(), Some(1));
    assert_eq!(row[0], [sql::Scalar::Timestamptz(start)]);
}

#[test]
fn connector_transaction_id_is_lazy_and_rolls_back_with_writes() {
    let mut core = Core::default();
    let mut user = Session::default();
    let id = "select pg_current_xact_id()";
    assert_eq!(step(&mut core, &mut user, id).err().unwrap().code, "0A000");
    step(&mut core, &mut user, "create table t(v int)").unwrap();
    step(&mut core, &mut user, "begin").unwrap();
    let skip = "select case when true then '7'::xid8 else pg_current_xact_id() end";
    assert_eq!(one(step(&mut core, &mut user, skip).unwrap()), ["7"]);
    assert!(user.transaction.state.writer().is_none());
    let mut value = step(&mut core, &mut user, id).unwrap();
    let mut row = [vec![]];
    assert_eq!(value.pull_rows(&mut row).unwrap(), Some(1));
    assert_eq!(row[0][0].binary(sql::Type::Xid8), 2u64.to_be_bytes());
    step(&mut core, &mut user, "insert into t values(3)").unwrap();
    assert_eq!(one(step(&mut core, &mut user, id).unwrap()), ["2"]);
    step(&mut core, &mut user, "rollback").unwrap();
    assert!(rows(&core, &user).is_empty());
    assert!(core.heap.lock().unwrap().transactions.open.is_empty());
    step(&mut core, &mut user, "begin").unwrap();
    step(&mut core, &mut user, "insert into t values(4)").unwrap();
    assert_eq!(one(step(&mut core, &mut user, id).unwrap()), ["5"]);
    assert_eq!(core.applied, 5);
    step(&mut core, &mut user, "commit").unwrap();
    assert_eq!(rows(&core, &user), [4]);
}

#[test]
fn connector_rejects_invalid_xid8_operators_before_allocating_a_writer() {
    let mut core = Core::default();
    for (expression, code) in [
        ("pg_current_xact_id() = '18446744073709551616'", "22003"),
        ("pg_current_xact_id() = '09'", "22P02"),
        ("not pg_current_xact_id()", "42804"),
        ("1 where pg_current_xact_id()", "42804"),
        (
            "1 from (select 1) a join (select 1) b on pg_current_xact_id()",
            "42804",
        ),
        ("(array['x'])[pg_current_xact_id()]", "42804"),
        ("array_position(array['x'],pg_current_xact_id())", "42883"),
        (
            "generate_subscripts(array['x'],pg_current_xact_id())",
            "42883",
        ),
        ("unnest(pg_current_xact_id())", "42883"),
        ("array[1,'1'::xid8]", "42804"),
        ("array[pg_current_xact_id(),1]", "42804"),
        // An unknown literal takes the xid8 input path before execution.
        ("array[pg_current_xact_id(),'bad']", "22P02"),
        ("nullif(pg_current_xact_id(),1)", "42883"),
        ("pg_current_xact_id() + 1", "42883"),
        ("1 - pg_current_xact_id()", "42883"),
        ("pg_current_xact_id() = pg_current_wal_lsn()", "42883"),
        ("pg_current_wal_lsn() <> pg_current_xact_id()", "42883"),
        ("pg_current_xact_id() in (1,2)", "42883"),
        ("pg_current_xact_id() like '1'", "42883"),
        ("pg_current_xact_id() = any(array['1'])", "42883"),
        ("pg_current_xact_id() || pg_current_xact_id()", "42883"),
        ("pg_current_xact_id()::int", "42846"),
        ("pg_current_xact_id() = 1::xid8", "42846"),
    ] {
        let sql = format!("select {expression}");
        assert_eq!(
            sql::Query::prepare(&sql, None).err().unwrap().code,
            code,
            "{sql}"
        );
        let mut reader = Session::default();
        step(&mut core, &mut reader, "begin").unwrap();
        let decision = core.decide(&reader, sql.as_str(), 1);
        assert_eq!(decision.reply.err().unwrap().code, code, "{sql}");
        assert!(decision.proposal.is_none());
        assert!(decision.session.transaction.state.writer().is_none());
    }
    let mut reader = Session::default();
    step(&mut core, &mut reader, "begin").unwrap();
    assert_eq!(
        one(step(
            &mut core,
            &mut reader,
            "select pg_current_xact_id()::xid8 = '1', pg_current_xact_id()::text, \
             pg_current_xact_id() || 'foo', 'bar' || pg_current_xact_id()"
        )
        .unwrap()),
        ["t", "1", "1foo", "bar1"]
    );
}

#[test]
fn connector_xid8_preserves_unsigned_identity_and_json_spelling() {
    let mut core = Core::default();
    let mut reader = Session::default();
    step(&mut core, &mut reader, "begin").unwrap();
    let mut result = step(&mut core, &mut reader, "select json_build_object('id',pg_current_xact_id()), '-1'::xid8, '077'::xid8, ' 0xF '::xid8, '18446744073709551615'::xid8").unwrap();
    let mut rows = [vec![]];
    assert_eq!(result.pull_rows(&mut rows).unwrap(), Some(1));
    let row = &rows[0];
    assert_eq!(row[0].text(), r#"{"id" : "1"}"#);
    assert_eq!(row[1].binary(sql::Type::Xid8), u64::MAX.to_be_bytes());
    assert_eq!(row[1], row[4]);
    assert_eq!(row[1].text(), u64::MAX.to_string());
    assert_eq!(row[2].text(), "63");
    assert_eq!(row[3].text(), "15");
}

#[test]
fn catalog_count_validates_empty_inputs_and_aggregate_placement() {
    let mut core = Core::default();
    let mut session = Session::default();
    for (sql, expected) in [
        (
            "select count(*) from pg_extension where extname='pageinspect'",
            "0",
        ),
        (
            "select 1 from pg_extension where extname='pageinspect' order by count(*)",
            "1",
        ),
        ("select oid from pg_type where oid=23 group by 1", "23"),
        ("select count(*) from pg_type where oid in (23,25)", "2"),
    ] {
        assert_eq!(one(step(&mut core, &mut session, sql).unwrap()), [expected]);
    }
    for sql in [
        "select count(*) from pg_extension where count(*)=0",
        "select count(*) from pg_extension group by count(*)",
        "select oid from pg_type where oid=23 order by count(*)",
        "select count(*) from pg_extension group by 1",
        "select count(*) as n from pg_extension group by n",
        "select min(count(*)) from pg_extension",
        "select e.oid from pg_extension e join pg_type t on count(*)=0",
    ] {
        assert_eq!(
            step(&mut core, &mut session, sql).err().unwrap().code,
            "42803",
            "{sql}"
        );
    }
}
