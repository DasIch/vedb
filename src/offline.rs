use super::{io, setting, transfer};
pub(super) async fn dispatch(args: &[std::ffi::OsString]) -> io::Result<()> {
    match args {
        [cmd, dir, file] if cmd == "snapshot-handoff" => {
            transfer::handoff(dir.as_ref(), file.as_ref()).await
        }
        [cmd, base, file] if cmd == "install-snapshot" => {
            let env = |name| std::env::var(name).map_err(io::Error::other);
            vedb::Cluster::install_snapshot(
                std::path::Path::new(&env("VEDB_DATA_DIR")?),
                env("VEDB_NODE_ID")?.parse().map_err(io::Error::other)?,
                env("VEDB_PEERS")?.parse()?,
                env("VEDB_CLUSTER_ID")?.parse().map_err(io::Error::other)?,
                base.to_string_lossy().parse().map_err(io::Error::other)?,
                file.as_ref(),
            )
        }
        [cmd, dir, target] if cmd == "transfer-leadership" => {
            let target = target.to_string_lossy().parse().map_err(io::Error::other)?;
            return transfer::request(dir.as_ref(), target).await;
        }
        [cmd, base @ ..] if cmd == "archive-position" && base.len() <= 1 => {
            vedb::inspect_archive(setting("BASE", base.first().cloned())?)
        }
        [cmd, base, target, path, ports] if cmd == "archive-restore" => {
            let peers = ports.to_string_lossy().parse::<vedb::Peers>()?;
            let target = target.to_string_lossy();
            let base = base.to_string_lossy().parse().map_err(io::Error::other)?;
            match target.strip_prefix("utc-us:") {
                Some(t) => vedb::restore_time(
                    base,
                    t.parse().map_err(io::Error::other)?,
                    path.as_ref(),
                    peers,
                ),
                None => vedb::restore(
                    base,
                    target.parse().map_err(io::Error::other)?,
                    path.as_ref(),
                    peers,
                ),
            }
        }
        [cmd, base @ .., index, budget] if cmd == "archive-backup" && base.len() <= 1 => {
            vedb::backup(
                base.first()
                    .map(|b| b.to_string_lossy().parse())
                    .transpose()
                    .map_err(io::Error::other)?,
                index.to_string_lossy().parse().map_err(io::Error::other)?,
                budget.to_string_lossy().parse().map_err(io::Error::other)?,
            )
        }
        [cmd, base @ .., index, sql] if cmd == "archive-replay" && base.len() <= 1 => {
            vedb::inspect_from(
                base.first()
                    .map(|b| b.to_string_lossy().parse())
                    .transpose()
                    .map_err(io::Error::other)?,
                Some(index.to_string_lossy().parse().map_err(io::Error::other)?),
                Some(
                    sql.to_str()
                        .ok_or_else(|| io::Error::other("invalid SQL"))?,
                ),
            )
        }
        [cmd, source, target] if cmd == "upgrade" => {
            vedb::upgrade(source.as_ref(), target.as_ref())
        }
        _ => Err(io::Error::other(
            "usage: vedb [transfer-leadership DIR MEMBER_ID | snapshot-handoff DIR FILE | install-snapshot BASE FILE | upgrade SOURCE TARGET | archive-position [BASE] | archive-restore BASE COMMIT|utc-us:MICROS DIR PORTS | archive-backup [BASE] INDEX BYTES | archive-replay [BASE] INDEX SELECT]",
        )),
    }
}
