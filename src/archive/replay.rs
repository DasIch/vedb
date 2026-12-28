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
        if decision.proposal.is_some() || result.column.is_none() {
            return Err(io::Error::other("expected SELECT"));
        }
        let mut rows = [0; 128];
        loop {
            let count = result.pull(&mut rows)?;
            if count == 0 {
                break;
            }
            for value in &rows[..count] {
                println!("{value}");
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
