use super::*;

#[hegel::test]
fn grant_histories_use_committed_access(tc: TestCase) {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut reader = actor(2);
    step(&mut core, &mut owner, "create table t(v int)").unwrap();
    let mut select = false;
    let mut insert = false;
    for op in tc.draw(
        gs::vecs(gs::integers::<u8>().max_value(15))
            .min_size(1)
            .max_size(32),
    ) {
        let permission = if op & 1 == 0 { "SELECT" } else { "INSERT" };
        let grant = op & 2 == 0;
        let commit = op & 4 == 0;
        let command = if grant {
            format!("grant {permission} on t to reader")
        } else {
            format!("revoke {permission} on table t from reader")
        };
        step(&mut core, &mut owner, "begin").unwrap();
        access_step(&mut core, &mut owner, &command, 2);
        if op & 8 == 0 {
            let base = core.checkpoint(u64::MAX).unwrap();
            core = Core::restore(core.applied, &base).unwrap();
            assert_eq!(core.checkpoint(u64::MAX).unwrap(), base);
        }
        assert_eq!(
            step(&mut core, &mut reader, "select v from t").is_ok(),
            select
        );
        step(
            &mut core,
            &mut owner,
            if commit { "commit" } else { "rollback" },
        )
        .unwrap();
        if commit {
            if permission == "SELECT" {
                select = grant
            } else {
                insert = grant
            }
        }
        for (sql, allowed) in [
            ("select * from t", select),
            ("insert into t values(19)", insert),
        ] {
            let result = step(&mut core, &mut reader, sql);
            assert_eq!(result.err().map(|e| e.code), (!allowed).then_some("42501"));
        }
    }
}

#[test]
fn access_follows_identity_and_owner() {
    let mut core = Core::default();
    let mut owner = actor(1);
    let mut admin = Session::default().administrator(RoleId::new(9).unwrap());
    let mut reader = actor(2);
    let mut other = Session::new(DatabaseId(7)).authenticated(owner.role().unwrap());
    for client in [&mut owner, &mut other] {
        step(&mut core, client, "create table t(v int)").unwrap();
    }
    for sql in [
        "alter table t rename to u",
        "grant select on t to public",
        "drop table t",
    ] {
        assert_eq!(
            step(&mut core, &mut reader, sql).err().unwrap().code,
            "42501"
        );
    }
    let change =
        sql::Query::from("alter table t owner to other").with_grantee(reader.role().unwrap());
    assert_eq!(
        core.decide(&owner, change, core.applied + 1)
            .reply
            .err()
            .unwrap()
            .code,
        "42501"
    );
    access_step(
        &mut core,
        &mut owner,
        "grant select,insert on t to reader",
        2,
    );
    step(&mut core, &mut reader, "insert into t values(12)").unwrap();
    assert_eq!(rows(&core, &reader), [12]);
    reader.database = DatabaseId(7);
    assert_eq!(
        step(&mut core, &mut reader, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    reader.database = DatabaseId(0);
    step(&mut core, &mut owner, "alter table t rename to u").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from u")
            .unwrap()
            .collect_rows(),
        [12]
    );
    step(&mut core, &mut owner, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    access_step(&mut core, &mut admin, "alter table u owner to reader", 2);
    assert_eq!(
        step(&mut core, &mut owner, "select * from u")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    step(&mut core, &mut reader, "drop table u").unwrap();
    step(&mut core, &mut owner, "create table u(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from u")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    assert_eq!(
        step(&mut core, &mut owner, "grant all on u to missing")
            .err()
            .unwrap()
            .code,
        "42704"
    );
    step(&mut core, &mut owner, "grant all privileges on t to public").unwrap();
    assert!(rows(&core, &reader).is_empty());
    step(&mut core, &mut owner, "revoke select on t from public").unwrap();
    assert_eq!(
        step(&mut core, &mut reader, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    step(&mut core, &mut reader, "insert into t values(1)").unwrap();
    let image = core.checkpoint(u64::MAX).unwrap();
    let recovered = Core::restore(core.applied, &image).unwrap();
    assert_eq!(rows(&recovered, &owner), [1]);
    assert_eq!(
        recovered
            .decide(&reader, "select * from t", core.applied + 1)
            .reply
            .err()
            .unwrap()
            .code,
        "42501"
    );
}

#[test]
fn legacy_requires_explicit_assignment_and_invalid_access_fails_closed() {
    let mut core = Core::default();
    let mut dev = Session::default();
    let mut owner = actor(1);
    let mut admin = Session::default().administrator(RoleId::new(9).unwrap());
    step(&mut core, &mut dev, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut dev, "grant insert on t to public")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    assert_eq!(
        step(&mut core, &mut owner, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    access_step(&mut core, &mut admin, "alter table t owner to app", 1);
    assert!(rows(&core, &owner).is_empty());
    assert_eq!(
        step(&mut core, &mut dev, "select * from t")
            .err()
            .unwrap()
            .code,
        "42501"
    );
    for sql in [
        "grant insert on t to public",
        "revoke select on t from public",
        "create table newtable(v int)",
    ] {
        let redo = core.decide(&owner, sql, core.applied + 1).proposal.unwrap();
        for n in 1..redo.len() {
            assert!(
                redo::decode(&redo[..n]).is_err(),
                "accepted truncated {sql} at {n}"
            );
        }
        for (offset, byte) in [(10, 0), (10, 4), (9, 9)] {
            let mut damaged = redo.clone();
            damaged[redo.len() - offset] = byte;
            assert!(redo::decode(&damaged).is_err());
        }
    }
}

#[test]
fn database_incarnations_survive_checkpoints() {
    let mut core = Core::default();
    let mut admin = Session::default();
    step(&mut core, &mut admin, "create database app").unwrap();
    let (old, lease) = core.connect("app").unwrap();
    let mut stale = Session::new(old);
    step(&mut core, &mut stale, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut core, &mut admin, "drop database app")
            .err()
            .unwrap()
            .code,
        "55006"
    );
    drop(lease);
    step(&mut core, &mut admin, "drop database app").unwrap();
    step(&mut core, &mut admin, "create database app").unwrap();
    let mut restored = Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap()).unwrap();
    let (new, _lease) = restored.connect("app").unwrap();
    assert!(new != old);
    let mut fresh = Session::new(new);
    step(&mut restored, &mut fresh, "create table t(v int)").unwrap();
    assert_eq!(
        step(&mut restored, &mut stale, "insert into t values(3)")
            .err()
            .unwrap()
            .code,
        "08003"
    );
    assert!(rows(&restored, &fresh).is_empty());
}

#[test]
fn database_ddl_requires_idle_administrator_on_primary() {
    let mut core = Core::default();
    let role = RoleId::new(1).unwrap();
    let mut admin = Session::default().administrator(role);
    let mut user = Session::default().authenticated(role);
    let mut replica = Session::replica().administrator(role);
    let create = "create database sandbox";
    let drop = "drop database sandbox";
    for sql in [create, drop] {
        assert_eq!(step(&mut core, &mut user, sql).err().unwrap().code, "42501");
        assert_eq!(
            step(&mut core, &mut replica, sql).err().unwrap().code,
            "25006"
        );
        step(&mut core, &mut admin, "begin").unwrap();
        assert_eq!(
            step(&mut core, &mut admin, sql).err().unwrap().code,
            "25001"
        );
        step(&mut core, &mut admin, "rollback").unwrap();
        step(&mut core, &mut admin, sql).unwrap();
        let code = if sql == create { "42P04" } else { "3D000" };
        assert_eq!(step(&mut core, &mut admin, sql).err().unwrap().code, code);
    }
}
