use super::*;
/// Bootstrap three new voters from an inclusive SQL commit.
pub fn restore(
    base: u64,
    target: u64,
    path: &std::path::Path,
    peers: crate::Peers,
) -> io::Result<()> {
    restore_cut(base, Cut::Commit(target), path, peers)
}

pub fn restore_time(
    base: u64,
    micros: u64,
    path: &std::path::Path,
    peers: crate::Peers,
) -> io::Result<()> {
    restore_cut(base, Cut::Time(micros), path, peers)
}

fn restore_cut(base: u64, cut: Cut, path: &std::path::Path, peers: crate::Peers) -> io::Result<()> {
    let archive = Archive::config(None, Role::Restore)?;
    if matches!(cut, Cut::Commit(target) if target <= base) {
        return Err(io::Error::other("SQL commit must follow base"));
    }
    let budget = crate::config::restore_bytes()?;
    let initial = archive.load_bounded(base, budget)?;
    let (mut core, target) = replay_to(&archive, initial, cut)?;
    core.abort_open();
    let mut random = std::fs::File::open("/dev/urandom")?;
    let mut fresh = |old| loop {
        let mut bytes = [0; 8];
        random.read_exact(&mut bytes)?;
        let id = u64::from_le_bytes(bytes);
        if id != 0 && id != old {
            break Ok::<_, io::Error>(id);
        }
    };
    let cluster = fresh(archive.cluster)?;
    let history = fresh(archive.history)?;
    crate::database::Cluster::seed(
        path,
        peers,
        cluster,
        history,
        &core.checkpoint(budget)?,
        target,
    )?;
    println!(
        "cluster={cluster} history={history} position={target} open={}",
        core.open_count()
    );
    Ok(())
}
