use super::*;
pub(super) enum Cut<'a> {
    Inspect(&'a mut Option<u64>),
    Replay(Option<u64>),
    Commit(u64),
    Time(u64),
}

pub fn inspect_from(base: Option<u64>, target: Option<u64>, query: Option<&str>) -> io::Result<()> {
    let archive = Archive::config(None, Role::Restore)?;
    let (core, position) = match base {
        None => replay(&archive, target)?,
        Some(b) => resume(&archive, archive.load(b)?, target)?,
    };
    println!(
        "cluster={} history={} position={} open={}",
        archive.cluster,
        archive.history,
        position,
        core.open_count()
    );
    if let Some(sql) = query {
        let decision = core.decide(&Session::default(), sql, position + 1);
        let mut result = decision.reply.map_err(|e| io::Error::other(e.message))?;
        if decision.proposal.is_some() || result.fields.is_empty() {
            return Err(io::Error::other("expected SELECT"));
        }
        let mut rows = [vec![]];
        loop {
            let Some(count) = result
                .pull_rows(&mut rows)
                .map_err(|e| io::Error::other(e.message))?
            else {
                continue;
            };
            if count == 0 {
                break;
            }
            for value in &rows[..count] {
                println!(
                    "{}",
                    value
                        .iter()
                        .map(crate::sql::Scalar::text)
                        .collect::<Vec<_>>()
                        .join("\t")
                );
            }
        }
    }
    Ok(())
}

pub(crate) fn replay(archive: &Archive, target: Option<u64>) -> io::Result<(Core, u64)> {
    resume(archive, Core::default(), target)
}

fn resume(archive: &Archive, core: Core, target: Option<u64>) -> io::Result<(Core, u64)> {
    replay_to(archive, core, Cut::Replay(target))
}

pub(super) fn entry_redo(entry: &Entry) -> io::Result<&[u8]> {
    match entry.get_entry_type() {
        EntryType::EntryNormal => Ok(entry.data.as_ref()),
        EntryType::EntryConfChangeV2 => Ok(&[]),
        _ => Err(io::Error::other("unsupported membership entry")),
    }
}

pub(super) fn replay_to(archive: &Archive, core: Core, cut: Cut<'_>) -> io::Result<(Core, u64)> {
    replay_staged(archive, core, cut, None)
}

pub(super) fn replay_staged(
    archive: &Archive,
    mut core: Core,
    mut cut: Cut<'_>,
    mut staging: Option<&mut base::Staging>,
) -> io::Result<(Core, u64)> {
    let target = match cut {
        Cut::Inspect(_) => None,
        Cut::Replay(index) => index,
        Cut::Commit(index) => Some(index),
        Cut::Time(t) if core.last_time == 0 || core.last_time > t => {
            return Err(io::Error::other(
                "no coverage from this base, need a timestamped base at or before target",
            ));
        }
        Cut::Time(_) => None,
    };
    let limit = match cut {
        Cut::Time(t) => Some(t),
        _ => None,
    };
    let mut position = core.applied;
    if target.is_some_and(|t| t < position) {
        return Err(io::Error::other("target precedes base"));
    }
    while target != Some(position) {
        let index = position + 1;
        let through = core.coverage();
        if limit.is_some_and(|t| through.is_some_and(|end| end >= t)) {
            break;
        }
        let coverage = || {
            format!(
                "unverified target, covered through utc-us:{}",
                through.unwrap()
            )
        };
        let checked = |error: io::Error| match cut {
            Cut::Time(_) => io::Error::other(format!("{}: {error}", coverage())),
            _ => error,
        };
        let request = match &mut staging {
            Some(budget) => budget.segment(archive, &core, index),
            None => archive.request(index, None),
        };
        let Some(bytes) = request.map_err(checked)? else {
            if matches!(cut, Cut::Time(_)) {
                return Err(io::Error::other(coverage()));
            }
            if target.is_some() {
                return Err(io::Error::other(format!("missing segment {index}")));
            }
            break;
        };
        let entry = archive.verify(index, &bytes).map_err(checked)?;
        let redo = entry_redo(&entry)?;
        if let Some(budget) = &mut staging {
            // Activation materializes the existing partitions in the next
            // backup. Later writes grow only the affected leaves and masks.
            let extra = if redo == crate::core::redo::ACTIVATE_INDEX {
                core.index_size()
            } else if core.index_active {
                Core::MAX_INDEX_GROWTH
            } else {
                0
            };
            budget.reserve(
                core.checkpoint_size() + Core::MAX_CHECKPOINT_GROWTH + extra,
                bytes.len() as u64,
            )?;
        }
        if !core
            .apply_through(index, redo, limit)
            .map_err(io::Error::other)
            .map_err(checked)?
        {
            break;
        }
        let is_commit = || crate::core::redo::decode(redo).is_ok_and(|command| command.is_commit());
        match &mut cut {
            Cut::Inspect(last) if is_commit() => **last = Some(index),
            Cut::Commit(target) if *target == index && !is_commit() => {
                return Err(io::Error::other("target is not a SQL commit"));
            }
            _ => {}
        }
        position = index;
    }
    Ok((core, position))
}

#[test]
fn archive_stops_at_commit_and_checks_coordinates() {
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let entries = [1, 2].map(|index| Entry {
        index,
        term: 1,
        ..Default::default()
    });
    store.wl().append(&entries).unwrap();
    store.wl().mut_hard_state().commit = 1;
    let first = committed(&store, 1).unwrap().unwrap();
    assert_eq!(first, entries[0]);
    assert!(committed(&store, 2).unwrap().is_none());
    let mut archive = Archive {
        client: Client::emulator(),
        bucket: "test".into(),
        cluster: 17,
        history: 9,
    };
    let mut bytes = archive.seal(&first).unwrap();
    assert_eq!(archive.verify(1, &bytes).unwrap(), first);
    assert!(archive.verify(2, &bytes).is_err());
    archive.cluster += 1;
    assert!(archive.verify(1, &bytes).is_err());
    archive.cluster -= 1;
    archive.history += 1;
    assert!(archive.verify(1, &bytes).is_err());
    archive.history -= 1;
    bytes[28] ^= 1;
    assert!(archive.verify(1, &bytes).is_err());
    bytes[3] = b'2';
    assert!(archive.verify(1, &bytes).is_err());
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn archive_fence_beyond_a_gap_does_not_close_time() {
    let archive = Archive::for_test(39);
    let put = |index, data: Vec<u8>| {
        let bytes = archive
            .seal(&Entry {
                index,
                term: 1,
                data: data.into(),
                ..Default::default()
            })
            .unwrap();
        archive.request(index, Some(&bytes)).unwrap();
    };
    let restore = |target| {
        let mut core = Core::default();
        core.apply_committed(1, &crate::core::redo::fence(10))
            .unwrap();
        replay_to(&archive, core, Cut::Time(target))
    };

    put(3, crate::core::redo::fence(20));
    let err = restore(20).err().unwrap();
    assert!(err.to_string().contains("covered through utc-us:10"));
    put(2, vec![]);
    assert_eq!(restore(19).unwrap().1, 2);
    assert_eq!(restore(20).unwrap().1, 3);
    let err = restore(21).err().unwrap();
    assert!(err.to_string().contains("covered through utc-us:20"));
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn restore_format_transition_from_a_retained_base() {
    use crate::core::redo;
    let archive = Archive::for_test(57);
    let mut core = Core::default();
    let session = Session::default();
    let create = core
        .decide(&session, "create table t(v int)", 1)
        .proposal
        .unwrap();
    core.apply_committed(1, &redo::stamp(create, 0, 10, false))
        .unwrap();
    let image = core.checkpoint(8192).unwrap();
    assert!(image.starts_with(b"VEC2"));
    base::publish_base(&archive, 1, &image).unwrap();
    let insert = core
        .decide(&session, "insert into t values(57)", 3)
        .proposal
        .unwrap();
    for (index, data) in [
        (2, redo::ACTIVATE.to_vec()),
        (3, redo::stamp(insert, 10, 20, true)),
        (4, redo::fence(21)),
    ] {
        let bytes = archive
            .seal(&Entry {
                index,
                term: 1,
                data: data.into(),
                ..Default::default()
            })
            .unwrap();
        archive.request(index, Some(&bytes)).unwrap();
    }
    assert!(replay_to(&archive, archive.load(1).unwrap(), Cut::Commit(2)).is_err());
    for cut in [Cut::Commit(3), Cut::Time(20)] {
        let (restored, position) = replay_to(&archive, archive.load(1).unwrap(), cut).unwrap();
        assert_eq!(position, 3);
        assert!(restored.activated);
        let seed = restored.checkpoint(8192).unwrap();
        assert!(seed.starts_with(b"VEC4VEC2"));
        let boot = Core::restore(position, &seed).unwrap();
        let result = boot.decide(&session, "select * from t", 4);
        assert_eq!(result.reply.unwrap().collect_rows(), [57]);
    }
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn restore_catalog_from_before_and_inside_a_mixed_transaction() {
    use crate::core::redo;
    let archive = Archive::for_test(67);
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table t(v int)",
        "begin",
        "insert into t values(67)",
        "alter table t rename to u",
        "commit",
        "drop table u",
    ] {
        let index = core.applied + 1;
        let decision = core.decide(&session, sql, index);
        decision.reply.unwrap();
        session = decision.session;
        let Some(record) = decision.proposal else {
            continue;
        };
        let data = redo::stamp(record, core.commit_floor(), index * 10, false);
        core.apply_committed(index, &data).unwrap();
        let bytes = archive
            .seal(&Entry {
                index,
                term: 1,
                data: data.into(),
                ..Default::default()
            })
            .unwrap();
        archive.request(index, Some(&bytes)).unwrap();
        if matches!(index, 1 | 3) {
            base::publish_base(&archive, index, &core.checkpoint(8192).unwrap()).unwrap();
        }
    }
    for start in [1, 3] {
        for cut in [Cut::Commit(4), Cut::Time(40)] {
            let (restored, position) =
                replay_to(&archive, archive.load(start).unwrap(), cut).unwrap();
            assert_eq!(position, 4);
            let result = restored.decide(&session, "select * from u", 5);
            assert_eq!(result.reply.unwrap().collect_rows(), [67]);
            assert_eq!(
                restored
                    .decide(&session, "select * from t", 5)
                    .reply
                    .err()
                    .unwrap()
                    .code,
                "42P01"
            );
        }
        let (mut before, _) =
            replay_to(&archive, archive.load(start).unwrap(), Cut::Time(39)).unwrap();
        before.abort_open();
        assert!(
            before
                .decide(&session, "select * from t", 4)
                .reply
                .unwrap()
                .collect_rows()
                .is_empty()
        );
        assert_eq!(
            before
                .decide(&session, "select * from u", 4)
                .reply
                .err()
                .unwrap()
                .code,
            "42P01"
        );
    }
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn restore_typed_rows_across_format_boundary() {
    let archive = Archive::for_test(68);
    let mut core = Core::default();
    let session = Session::default();
    for sql in [
        "create table old(v int)",
        "create table t(a int,b text,c bytea,d bool,e numeric)",
        r"insert into t values(68,'π','\xff',null,0.1+0.2)",
        "insert into t values(69)",
    ] {
        let index = core.applied + 1;
        let record = core.decide(&session, sql, index).proposal.unwrap();
        core.apply_committed(index, &record).unwrap();
        let bytes = archive
            .seal(&Entry {
                index,
                term: 1,
                data: record.into(),
                ..Default::default()
            })
            .unwrap();
        archive.request(index, Some(&bytes)).unwrap();
        if matches!(index, 1 | 3) {
            base::publish_base(&archive, index, &core.checkpoint(16384).unwrap()).unwrap();
        }
    }
    for start in [1, 3] {
        let (restored, position) =
            replay_to(&archive, archive.load(start).unwrap(), Cut::Commit(4)).unwrap();
        assert_eq!(position, 4);
        assert!(restored.typed_active);
        assert!(restored.numeric_active);
        for (predicate, n) in [
            (r"b='π' and c='\xff' and d is null and e=0.30", 68),
            ("b is null and c is null", 69),
        ] {
            let result =
                restored.decide(&session, &format!("select a from t where {predicate}"), 5);
            assert_eq!(result.reply.unwrap().collect_rows(), [n]);
        }
    }
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn restore_update_from_before_or_during_relocation() {
    use crate::core::redo;
    let archive = Archive::for_test(76);
    let mut core = Core::default();
    let mut session = Session::default();
    for sql in [
        "create table t(v int)",
        "insert into t values(1)",
        "begin",
        "update t set v=2",
        "commit",
        "update t set v=3",
    ] {
        let index = core.applied + 1;
        let decision = core.decide(&session, sql, index);
        decision.reply.unwrap();
        session = decision.session;
        let Some(record) = decision.proposal else {
            continue;
        };
        let data = redo::stamp(record, core.commit_floor(), index * 10, false);
        core.apply_committed(index, &data).unwrap();
        let bytes = archive
            .seal(&Entry {
                index,
                term: 1,
                data: data.into(),
                ..Default::default()
            })
            .unwrap();
        archive.request(index, Some(&bytes)).unwrap();
        if matches!(index, 2 | 3) {
            base::publish_base(&archive, index, &core.checkpoint(16384).unwrap()).unwrap();
        }
    }
    for start in [2, 3] {
        for (cut, expected) in [(Cut::Time(39), 1), (Cut::Time(40), 2), (Cut::Commit(5), 3)] {
            let (mut restored, _) = replay_to(&archive, archive.load(start).unwrap(), cut).unwrap();
            restored.abort_open();
            let result = restored.decide(&session, "select * from t", restored.applied + 1);
            assert_eq!(result.reply.unwrap().collect_rows(), [expected]);
        }
    }
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn secondary_relocation_from_base_or_redo() {
    use crate::core::{
        redo,
        secondary_fixture::{check, relocate, setup},
    };
    let archive = Archive::for_test(77);
    let mut core = Core::default();
    let mut session = Session::default();
    setup(|sql| {
        let index = core.applied + 1;
        let decision = core.decide(&session, sql, index);
        decision.reply.unwrap();
        session = decision.session;
        let data = redo::stamp(decision.proposal.unwrap(), core.commit_floor(), 10, false);
        core.apply_committed(index, &data).unwrap();
    });
    let legacy = core.applied;
    base::publish_base(&archive, legacy, &core.checkpoint(16384).unwrap()).unwrap();
    let base = legacy + 1;
    core.apply_committed(base, redo::ACTIVATE_INDEX).unwrap();
    let activation = archive
        .seal(&Entry {
            index: base,
            term: 1,
            data: redo::ACTIVATE_INDEX.to_vec().into(),
            ..Default::default()
        })
        .unwrap();
    archive.request(base, Some(&activation)).unwrap();
    // Publish the second base with the writer still open. The change commits
    // at time 30 and the short commit at 40 establishes coverage beyond it.
    for sql in [
        "begin",
        &relocate(),
        "commit",
        "update t set v='b' where id=0",
    ] {
        let index = core.applied + 1;
        let decision = core.decide(&session, sql, index);
        decision.reply.unwrap();
        session = decision.session;
        let Some(record) = decision.proposal else {
            continue;
        };
        let data = redo::stamp(record, core.commit_floor(), 10 + (index - base) * 10, false);
        core.apply_committed(index, &data).unwrap();
        let bytes = archive
            .seal(&Entry {
                index,
                term: 1,
                data: data.into(),
                ..Default::default()
            })
            .unwrap();
        archive.request(index, Some(&bytes)).unwrap();
        if index == base + 1 {
            let image = core.checkpoint(16384).unwrap();
            assert!(image.starts_with(b"VSI1"));
            base::publish_base(&archive, index, &image).unwrap();
        }
    }
    for start in [legacy, base + 1] {
        for target in [29, 30] {
            let (mut restored, position) =
                replay_to(&archive, archive.load(start).unwrap(), Cut::Time(target)).unwrap();
            assert_eq!(position, base + if target == 30 { 2 } else { 1 });
            assert!(restored.index_active);
            restored.abort_open();
            check(
                |sql| {
                    restored
                        .decide(&Session::default(), sql, position + 1)
                        .reply
                        .unwrap()
                },
                target == 30,
            );
        }
    }
}
