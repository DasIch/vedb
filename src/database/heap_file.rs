//! Reuse a local page only when it exactly matches committed redo. The journal and
//! optional restore seed remain the only durable sources for live heap pages.
use crate::core::{
    Page, SIZE,
    buffer::{Backing, Pages},
};
use std::{
    fs::File,
    io,
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::Path,
};

struct HeapFile(File);

impl Drop for HeapFile {
    fn drop(&mut self) {
        if let Err(error) = self.0.unlock() {
            eprintln!("heap unlock failed: {error}");
        }
    }
}

pub(super) fn open(path: &Path) -> io::Result<Pages> {
    let budget = crate::config::HeapBudget::configured()?;
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path.join("heap.v1"))?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(io::Error::other("expected private heap file"));
    }
    // A streaming result can outlive the database and still evict frames.
    file.try_lock()?;
    Ok(Pages::buffered(
        budget.capacity as usize / SIZE,
        budget.dirty as usize / SIZE,
        Box::new(HeapFile(file)),
    ))
}

fn offset(id: usize) -> Result<u64, &'static str> {
    (id as u64)
        .checked_mul(SIZE as u64)
        .ok_or("heap offset overflow")
}

impl Backing for HeapFile {
    fn sync(&self) -> Result<(), &'static str> {
        self.0.sync_all().map_err(|_| "heap sync failed")
    }

    fn matches(&self, id: usize, image: &Page) -> Result<bool, &'static str> {
        let mut existing = [0; SIZE];
        match self.0.read_exact_at(&mut existing, offset(id)?) {
            // Compare every byte, including the LSN, before skipping repair.
            Ok(()) => Ok(&existing == image),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
            Err(_) => Err("heap verification failed"),
        }
    }

    fn read(&self, id: usize, page: &mut Page) -> Result<(), &'static str> {
        self.0
            .read_exact_at(page, offset(id)?)
            .map_err(|_| "heap read failed")
    }

    fn write(&self, id: usize, page: &Page) -> Result<(), &'static str> {
        self.0
            .write_all_at(page, offset(id)?)
            .map_err(|_| "heap write failed")
    }
}

#[test]
fn buffered_offsets_and_truncated_reads() {
    let file = HeapFile(tempfile::tempfile().unwrap());
    file.write(1, &[7; SIZE]).unwrap();
    file.write(0, &[3; SIZE]).unwrap();
    let mut page = [0; SIZE];
    for (id, value) in [(1, 7), (0, 3)] {
        file.read(id, &mut page).unwrap();
        assert_eq!(page, [value; SIZE]);
    }
    file.0.set_len(SIZE as u64 + 1).unwrap();
    assert_eq!(file.read(1, &mut page), Err("heap read failed"));
}

#[test]
fn torn_heap_replays_committed_rename_and_discards_aborted_catalog_changes() {
    use super::Database;
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    for query in [
        "create table t(v int)",
        "begin",
        "insert into t values(42)",
        "alter table t rename to u",
        "commit",
        "begin",
        "drop table u",
        "create table u(x int)",
        "insert into u values(99)",
        "rollback",
    ] {
        db.execute(query).unwrap();
    }
    drop(db);
    std::fs::write(dir.path().join("heap.v1"), [0xff; 117]).unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    assert_eq!(db.execute("select v from u").unwrap().collect_rows(), [42]);
    assert_eq!(db.execute("select * from t").err().unwrap().code, "42P01");
}
