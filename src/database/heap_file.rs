//! Reuse a local page only when it exactly matches the committed image
//! from a verified checkpoint, restore seed or journal entry.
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

mod mode;

struct DataFiles {
    heap: File,
    index: File,
}

impl Drop for DataFiles {
    fn drop(&mut self) {
        for file in [&self.index, &self.heap] {
            if let Err(error) = file.unlock() {
                eprintln!("data file unlock failed: {error}");
            }
        }
    }
}

fn locked(path: &Path) -> io::Result<File> {
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(
            rustix::fs::OFlags::NOFOLLOW
                .union(rustix::fs::OFlags::NONBLOCK)
                .bits() as i32,
        )
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(io::Error::other("expected private data file"));
    }
    // A streaming result can outlive the database and still evict frames.
    file.try_lock()?;
    Ok(file)
}

pub(super) fn open(path: &Path) -> io::Result<Pages> {
    let budget = crate::config::HeapBudget::configured()?;
    let files = DataFiles {
        heap: locked(&path.join("heap.v1"))?,
        index: locked(&path.join("index.v1"))?,
    };
    let setting = std::env::var_os("VEDB_DATA_IO").unwrap_or_else(|| "buffered".into());
    mode::configure(&files.heap, &files.index, &setting.to_string_lossy())?;
    Ok(Pages::buffered(
        budget.capacity as usize / SIZE,
        budget.dirty as usize / SIZE,
        Box::new(files),
    ))
}

fn offset(id: usize) -> Result<u64, &'static str> {
    (id as u64)
        .checked_mul(SIZE as u64)
        .ok_or("data offset overflow")
}

#[repr(align(4096))]
struct Aligned(Page);

// A short transfer may leave an unaligned suffix. Only retry if the
// kernel reports an interruption before any bytes were transferred.
fn transfer(mut operation: impl FnMut() -> io::Result<usize>) -> Result<usize, io::ErrorKind> {
    loop {
        match operation().map_err(|error| error.kind()) {
            Err(io::ErrorKind::Interrupted) => continue,
            result => return result,
        }
    }
}

impl Aligned {
    fn read(&mut self, file: &File, id: usize) -> Result<bool, &'static str> {
        let start = offset(id)?;
        transfer(|| file.read_at(&mut self.0, start))
            .map(|n| n == SIZE)
            .map_err(|_| "data page read failed")
    }

    fn write(&self, file: &File, id: usize) -> Result<(), &'static str> {
        let start = offset(id)?;
        match transfer(|| file.write_at(&self.0, start)) {
            Ok(SIZE) => Ok(()),
            _ => Err("data page write failed"),
        }
    }
}

impl DataFiles {
    // Repack the checkpoint's sorted leaf stream into zero-padded local
    // pages. This cache may lag or be torn. It never authorizes log deletion.
    fn sync_index(&self, index: &[u8]) -> Result<(), &'static str> {
        let mut existing = Aligned([0; SIZE]);
        for (id, chunk) in index.chunks(SIZE).enumerate() {
            let mut image = Aligned([0; SIZE]);
            image.0[..chunk.len()].copy_from_slice(chunk);
            if !existing.read(&self.index, id)? || existing.0 != image.0 {
                #[cfg(test)]
                tests::crash_during_repair(&self.index, id, &image, &mut existing);
                image.write(&self.index, id)?;
            }
        }
        let length = offset(index.len().div_ceil(SIZE))?;
        if self
            .index
            .metadata()
            .map_err(|_| "index stat failed")?
            .len()
            > length
        {
            self.index
                .set_len(length)
                .map_err(|_| "index truncate failed")?;
        }
        self.index.sync_all().map_err(|_| "index sync failed")
    }
}

impl Backing for DataFiles {
    fn sync(&self, index: &[u8]) -> Result<(), &'static str> {
        self.heap.sync_all().map_err(|_| "heap sync failed")?;
        self.sync_index(index)
    }

    fn matches(&self, id: usize, image: &Page) -> Result<bool, &'static str> {
        let mut existing = Aligned([0; SIZE]);
        Ok(existing.read(&self.heap, id)? && &existing.0 == image)
    }

    fn read(&self, id: usize, page: &mut Page) -> Result<(), &'static str> {
        let mut image = Aligned([0; SIZE]);
        if !image.read(&self.heap, id)? {
            return Err("heap read failed");
        }
        *page = image.0;
        Ok(())
    }

    fn write(&self, id: usize, page: &Page) -> Result<(), &'static str> {
        Aligned(*page).write(&self.heap, id)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[cfg(feature = "data-io-bench")]
mod volume;
