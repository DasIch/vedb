use super::*;

#[test]
fn catalog_versions_and_scans_survive_rename_and_name_reuse() {
    let mut core = Core::default();
    let mut a = Session::default();
    let mut b = Session::default();
    let binding = |core: &Core, s: &Session, name: &str| {
        core.heap
            .lock()
            .unwrap()
            .lookup(s.database, name, s.transaction.state.writer())
            .cloned()
    };
    step(&mut core, &mut a, "begin").unwrap();
    step(&mut core, &mut a, "create table t(v int)").unwrap();
    step(&mut core, &mut a, "insert into t values(7)").unwrap();
    let original = binding(&core, &a, "t").unwrap();
    assert!(binding(&core, &b, "t").is_none());
    let mut old = step(&mut core, &mut a, "select * from t").unwrap();
    let mut batch = [0; 1];
    step(&mut core, &mut a, "commit").unwrap();
    for finish in ["rollback", "commit"] {
        step(&mut core, &mut a, "begin").unwrap();
        step(&mut core, &mut a, "alter table t rename to u").unwrap();
        step(&mut core, &mut a, "insert into u values (8)").unwrap();
        let renamed = binding(&core, &a, "u").unwrap();
        assert!(original.relation == renamed.relation && original.version < renamed.version);
        assert!(binding(&core, &a, "t").is_none());
        assert!(binding(&core, &b, "t").as_ref() == Some(&original));
        let image = core.checkpoint(core.checkpoint_size()).unwrap();
        assert!(image.starts_with(b"VEC5"));
        core = Core::restore(core.applied, &image).unwrap();
        assert_eq!(core.checkpoint(u64::MAX).unwrap(), image);
        assert!(binding(&core, &a, "u").as_ref() == Some(&renamed));
        step(&mut core, &mut a, finish).unwrap();
        if finish == "rollback" {
            assert_eq!(rows(&core, &b), [7]);
            assert!(binding(&core, &b, "t").as_ref() == Some(&original));
            assert!(binding(&core, &b, "u").is_none());
        }
    }
    assert_eq!(
        step(&mut core, &mut b, "select * from u")
            .unwrap()
            .collect_rows(),
        [7, 8]
    );
    let suspended = step(&mut core, &mut b, "select * from u").unwrap();
    step(&mut core, &mut a, "drop table u").unwrap();
    step(&mut core, &mut a, "create table u(x int)").unwrap();
    step(&mut core, &mut a, "insert into u values(99)").unwrap();
    assert!(binding(&core, &b, "u").unwrap().relation != original.relation);
    assert_eq!(suspended.collect_rows(), [7, 8]);
    assert_eq!(old.pull(&mut batch).unwrap(), 1);
    assert_eq!(batch, [7]);
    let image = core.checkpoint(u64::MAX).unwrap();
    let mut restored = Core::restore(core.applied, &image).unwrap();
    assert_eq!(
        step(&mut restored, &mut b, "select x from u")
            .unwrap()
            .collect_rows(),
        [99]
    );
    for offset in [4, 12, 20, 28, 29, 37, 45] {
        let mut bad = image.clone();
        bad[offset] = 255;
        assert!(Core::restore(core.applied, &bad).is_err());
    }
}

#[test]
fn stale_catalog_redo_cannot_rebind_after_a_rename_cycle() {
    let mut core = Core::default();
    let mut s = Session::default();
    step(&mut core, &mut s, "create table t(v int)").unwrap();
    let stale = core.decide(&s, "drop table t", 2).proposal.unwrap();
    step(&mut core, &mut s, "alter table t rename to u").unwrap();
    step(&mut core, &mut s, "alter table u rename to t").unwrap();
    assert!(core.apply_committed(4, &stale).is_err());
    assert_eq!(core.applied, 3);
    assert!(rows(&core, &s).is_empty());
}

// A model with two possible names and at most one visible row. The model
// copies a transaction's entire private namespace on successful commit.
#[hegel::test]
fn catalog_histories_across_recovery(tc: TestCase) {
    let actions = tc.draw(
        gs::vecs(gs::integers::<u8>().max_value(7))
            .min_size(1)
            .max_size(32),
    );
    let mut core = Core::default();
    let mut writer = Session::default();
    let mut reader = Session::default();
    let mut committed = None;
    for (i, action) in actions.into_iter().enumerate() {
        let mut private = committed;
        step(&mut core, &mut writer, "begin").unwrap();
        if action & 1 == 0
            && let Some((name, _)) = private.take()
        {
            step(&mut core, &mut writer, &format!("drop table {name}")).unwrap();
        }
        let target = if action & 2 == 0 { "t" } else { "u" };
        match private {
            Some((name, value)) if name != target => {
                step(
                    &mut core,
                    &mut writer,
                    &format!("alter table {name} rename to {target}"),
                )
                .unwrap();
                private = Some((target, value));
            }
            None => {
                step(
                    &mut core,
                    &mut writer,
                    &format!("create table {target}(v int)"),
                )
                .unwrap();
                step(
                    &mut core,
                    &mut writer,
                    &format!("insert into {target} values({i})"),
                )
                .unwrap();
                private = Some((target, i as i32));
            }
            _ => {}
        }
        let bytes = core.checkpoint(core.checkpoint_size()).unwrap();
        core = Core::restore(core.applied, &bytes).unwrap();
        for (session, model) in [(&mut writer, private), (&mut reader, committed)] {
            if let Some((name, value)) = model {
                assert_eq!(
                    step(&mut core, session, &format!("select * from {name}"))
                        .unwrap()
                        .collect_rows(),
                    [value]
                );
            }
            for name in ["t", "u"] {
                assert_eq!(
                    core.heap
                        .lock()
                        .unwrap()
                        .lookup(session.database, name, session.transaction.state.writer())
                        .is_some(),
                    model.is_some_and(|(t, _)| t == name)
                );
            }
        }
        if action & 4 == 0 {
            step(&mut core, &mut writer, "commit").unwrap();
            committed = private;
        } else {
            step(&mut core, &mut writer, "rollback").unwrap();
        }
    }
}

#[test]
fn catalog_restore_requires_writer_commit_after_change() {
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "begin",
        "create table t(v int)",
        "alter table t rename to u",
    ] {
        step(&mut core, &mut session, sql).unwrap();
    }
    let writer = session.transaction.state.writer().unwrap();
    let rename = core.applied;
    assert!(writer < rename);
    step(&mut core, &mut session, "commit").unwrap();
    let restore = || Core::restore(core.applied, &core.checkpoint(u64::MAX).unwrap());
    restore().unwrap();
    core.heap
        .lock()
        .unwrap()
        .transactions
        .outcomes
        .insert(writer, Outcome::Committed(rename));
    assert_eq!(
        restore().err().unwrap().to_string(),
        "invalid catalog writer"
    );
}
