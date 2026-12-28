//! Rebuild a fresh anonymous scratch file on every open. The journal and
//! optional restore seed remain the only durable sources for live heap pages.
use crate::core::{
    Page, SIZE,
    buffer::{Backing, Pages},
};
use std::{fs::File, io, os::unix::fs::FileExt, path::Path};

pub(super) fn open(path: &Path) -> io::Result<Pages> {
    let budget = crate::config::HeapBudget::configured()?;
    Ok(Pages::buffered(
        budget.capacity as usize / SIZE,
        budget.dirty as usize / SIZE,
        Box::new(tempfile::tempfile_in(path)?),
    ))
}

fn offset(id: usize) -> Result<u64, &'static str> {
    (id as u64)
        .checked_mul(SIZE as u64)
        .ok_or("heap offset overflow")
}

impl Backing for File {
    fn read(&self, id: usize, page: &mut Page) -> Result<(), &'static str> {
        self.read_exact_at(page, offset(id)?)
            .map_err(|_| "heap read failed")
    }

    fn write(&self, id: usize, page: &Page) -> Result<(), &'static str> {
        self.write_all_at(page, offset(id)?)
            .map_err(|_| "heap write failed")
    }
}

#[test]
fn buffered_offsets_and_truncated_reads() {
    let file = tempfile::tempfile().unwrap();
    file.write(1, &[7; SIZE]).unwrap();
    file.write(0, &[3; SIZE]).unwrap();
    let mut page = [0; SIZE];
    for (id, value) in [(1, 7), (0, 3)] {
        file.read(id, &mut page).unwrap();
        assert_eq!(page, [value; SIZE]);
    }
    file.set_len(SIZE as u64 + 1).unwrap();
    assert_eq!(file.read(1, &mut page), Err("heap read failed"));
}
