//! A retained checkpoint is an explicit recovery anchor. Never skip forward
//! on an object listing, a partial upload or a cached uploader cursor.
use super::{Archive, Core, Cut, MemStorage, committed, entry_redo, number, replay_to};
use std::io;

pub(crate) fn configured_base() -> io::Result<Option<u64>> {
    std::env::var_os("VEDB_ARCHIVE_BASE")
        .map(|_| number("VEDB_ARCHIVE_BASE"))
        .transpose()
}

// Run only in the archive worker. Compare canonical images, allowing older
// checkpoint encodings. Each committed entry is copied under a short lock.
pub(super) fn verify_local(
    archive: &Archive,
    store: &MemStorage,
    origin: u64,
    seed: Option<&[u8]>,
    base: u64,
) -> io::Result<()> {
    if base > store.rl().hard_state().commit {
        return Err(io::Error::other("base outside local committed history"));
    }
    let budget = crate::config::restore_bytes()?;
    // A snapshot receiver can start beyond its retained archive base.
    // Reverify the bridge before claiming coverage or publishing a suffix.
    let anchor = if base == 0 {
        Core::default()
    } else {
        archive.load_bounded(base, budget)?
    };
    let expected = if base < origin {
        replay_to(archive, anchor, Cut::Replay(Some(origin)))?.0
    } else {
        anchor
    }
    .checkpoint(budget)?;
    let mut local = match seed {
        Some(image) => Core::restore(origin, image)?,
        None => Core::default(),
    };
    for index in origin + 1..=base {
        let entry =
            committed(store, index)?.ok_or_else(|| io::Error::other("missing local WAL"))?;
        local
            .apply_committed(index, entry_redo(&entry)?)
            .map_err(io::Error::other)?;
    }
    if expected != local.checkpoint(budget)? {
        return Err(io::Error::other("base conflicts with local history"));
    }
    Ok(())
}

fn show(value: Option<u64>) -> String {
    value.map_or_else(|| "unknown".into(), |n| n.to_string())
}

pub fn inspect_archive(selected: Option<u64>) -> io::Result<()> {
    let archive = Archive::config(None, super::Role::Restore)?;
    let base = match selected {
        Some(index) => Some(index),
        None => configured_base()?,
    };
    let initial = match base {
        Some(index) => archive.load_bounded(index, crate::config::restore_bytes()?)?,
        None => Core::default(),
    };
    let start = (initial.last_time != 0).then_some(initial.last_time);
    let mut last_commit = None;
    let (core, position) = replay_to(&archive, initial, Cut::Inspect(&mut last_commit))?;
    let observed = crate::database::utc_micros();
    let age = start.and_then(|time| observed.checked_sub(time));
    // Both restore commands require a retained base. A timestamp must be
    // reachable from it and ties need a later commit or an inclusive fence.
    let through = start.and_then(|time| core.coverage().filter(|end| *end >= time));
    println!(
        "cluster={} history={} position={} open={} base={} base_age_us={} restorable_commit={} utc_from_us={} utc_through_us={} observed_us={}",
        archive.cluster,
        archive.history,
        position,
        core.open_count(),
        show(base),
        show(age),
        show(base.and(last_commit)),
        show(through.and(start)),
        show(through),
        show((observed != 0).then_some(observed)),
    );
    Ok(())
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn restart_requires_a_matching_committed_base_including_the_seed() {
    let archive = Archive::for_test(53);
    let mut core = Core::default();
    core.apply_committed(1, &crate::core::redo::fence(12))
        .unwrap();
    let seed = core.checkpoint(8192).unwrap();
    core.apply_committed(2, &[]).unwrap();
    super::base::publish_base(&archive, 2, &core.checkpoint(8192).unwrap()).unwrap();
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let entries = [1, 2].map(|index| super::Entry {
        index,
        term: 1,
        ..Default::default()
    });
    store.wl().append(&entries).unwrap();
    store.wl().mut_hard_state().commit = 1;
    assert!(verify_local(&archive, &store, 1, Some(&seed), 2).is_err());
    store.wl().mut_hard_state().commit = 2;
    // Without the seed, the local state lacks the archived time fence.
    let conflict = verify_local(&archive, &store, 0, None, 2).unwrap_err();
    assert!(
        conflict
            .to_string()
            .contains("conflicts with local history")
    );
    verify_local(&archive, &store, 1, Some(&seed), 2).unwrap();
}
