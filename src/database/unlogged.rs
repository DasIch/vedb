//! Only orderly shutdown creates an image. Force consumption before
//! admitting SQL so a later crash cannot resurrect a previous image.
use super::*;

const FILE: &str = "unlogged.clean";

// Reserve a full image per table, including space for variable-length rows.
fn snapshot_reservation(tables: u64) -> u64 {
    tables.saturating_mul(1 << 20)
}

impl Core {
    pub(super) fn save_unlogged(
        &self,
        journal: &Journal,
        member: u64,
        term: u64,
    ) -> io::Result<()> {
        let tables = self.local_table_count();
        if tables == 0 {
            return Ok(());
        }
        journal.room_for_snapshot(snapshot_reservation(tables), self.open_count())?;
        let mut file = tempfile::NamedTempFile::new_in(journal.path())?;
        self.write_unlogged(&mut file, member, term)?;
        file.as_file().sync_all()?;
        file.persist_noclobber(journal.path().join(FILE))?;
        std::fs::File::open(journal.path())?.sync_all()
    }

    pub(super) fn load_unlogged(
        &self,
        journal: &Journal,
        member: u64,
        pool: &Arc<tokio::sync::Semaphore>,
    ) -> io::Result<()> {
        let path = journal.path().join(FILE);
        let file = match std::fs::File::open(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            other => other?,
        };
        std::fs::remove_file(path)?;
        std::fs::File::open(journal.path())?.sync_all()?;
        if let Err(error) = self.read_unlogged(file, member, pool) {
            eprintln!("discarding unlogged contents: {error}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod copy_tests;
