use super::*;
use crate::core::{Core, SIZE, Session};
use hegel::{TestCase, generators as gs};
use std::sync::Mutex;

#[derive(Default)]
struct Disk {
    bytes: BTreeMap<usize, Page>,
    short: Option<usize>,
    writes: Vec<u64>,
}

impl Backing for Arc<Mutex<Disk>> {
    fn read(&self, id: usize, page: &mut Page) -> Result<(), InvalidRedo> {
        *page = self.lock().unwrap().bytes[&id];
        Ok(())
    }

    fn write(&self, id: usize, page: &Page) -> Result<(), InvalidRedo> {
        let mut disk = self.lock().unwrap();
        disk.writes
            .push(u64::from_le_bytes(page[..8].try_into().unwrap()));
        let len = disk.short.take().unwrap_or(SIZE);
        disk.bytes.entry(id).or_insert([0; SIZE])[..len].copy_from_slice(&page[..len]);
        if len < SIZE {
            return Err("short write");
        }
        Ok(())
    }
}

fn cache(capacity: usize, dirty: usize) -> (Pages, Arc<Mutex<Disk>>) {
    let disk = Arc::<Mutex<Disk>>::default();
    (
        Pages::buffered(capacity, dirty, Box::new(disk.clone())),
        disk,
    )
}

#[hegel::test]
fn pin_pressure_and_writeback_retries(tc: TestCase) {
    let capacity = tc.draw(gs::integers::<usize>().min_value(1).max_value(5));
    let dirty = tc.draw(gs::integers::<usize>().min_value(1).max_value(capacity));
    let cut = tc.draw(gs::integers::<usize>().max_value(SIZE - 1));
    let (mut pages, disk) = cache(capacity, dirty);
    let db = DatabaseId::default();
    let mut pins = Vec::new();
    for id in 0..dirty {
        pages.install(db, id, [id as u8 + 1; SIZE]).unwrap();
        pins.push(pages.pin(db, id, false).unwrap());
    }
    assert!(pages.install(db, 0, [0; SIZE]).is_err());
    assert!(pages.install(db, dirty, [9; SIZE]).is_err());
    assert!(disk.lock().unwrap().writes.is_empty());
    assert!(pages.stats().contains(&format!("pins={dirty} ")));
    drop(pins);
    disk.lock().unwrap().short = Some(cut);
    assert_eq!(pages.install(db, dirty, [9; SIZE]), Err("short write"));
    assert_eq!(pages.len(), dirty);
    assert_eq!(pages.pool.dirty, dirty);
    assert_eq!(*pages.pin(db, 0, false).unwrap(), [1; SIZE]);
    for id in dirty..4 * capacity {
        pages.install(db, id, [id as u8 + 1; SIZE]).unwrap();
        assert!(pages.pool.dirty <= dirty);
        assert!(pages.pool.frames.len() <= capacity);
    }
    for id in (0..4 * capacity).rev() {
        assert_eq!(*pages.pin(db, id, true).unwrap(), [id as u8 + 1; SIZE]);
    }
    assert_eq!(pages.pool.peak, capacity);
    assert_eq!(pages.pool.peak_dirty, dirty);
}

#[test]
fn scan_recycles_cold_frames_and_rejects_bad_reads() {
    let db = DatabaseId::default();
    let (mut pages, disk) = cache(2, 1);
    for id in 0..10 {
        pages.install(db, id, [id as u8; SIZE]).unwrap();
    }
    pages.pin(db, 9, false).unwrap();
    for id in 0..9 {
        pages.pin(db, id, true).unwrap();
        assert!(pages.pool.frames.contains_key(&9));
    }
    disk.lock().unwrap().bytes.get_mut(&1).unwrap()[42] ^= 1;
    assert_eq!(
        pages.pin(db, 1, true).unwrap_err(),
        "heap page checksum mismatch"
    );
    assert!(!pages.pool.frames.contains_key(&1));
    assert!(pages.pin(DatabaseId(1), 9, true).is_err());
}

#[test]
fn only_applied_images_are_flushed_even_after_short_write() {
    let (pages, disk) = cache(1, 1);
    let mut core = Core::with_pages(pages);
    let session = Session::default();
    let create = core.decide(&session, "create table t(v int)", 1);
    core.apply_committed(1, &create.proposal.unwrap()).unwrap();
    let discarded = core.decide(&session, "insert into t values(99)", 2);
    assert!(discarded.proposal.is_some());
    let other = core
        .decide(&session, "create table u(v int)", 2)
        .proposal
        .unwrap();
    disk.lock().unwrap().short = Some(57);
    assert_eq!(core.apply_committed(2, &other), Err("short write"));
    assert_eq!(core.applied, 1);
    assert_eq!(disk.lock().unwrap().writes, [1]);
    core.apply_committed(2, &other).unwrap();
    assert_eq!(disk.lock().unwrap().writes, [1, 1]);
    let read = core.decide(&session, "select * from t", 3);
    assert!(read.reply.unwrap().collect_rows().is_empty());
    let image = core.checkpoint(65536).unwrap();
    let restored = Core::restore_into(2, &image, cache(1, 1).0).unwrap();
    assert_eq!(restored.checkpoint(65536).unwrap(), image);
    assert!(
        restored
            .decide(&session, "show vedb_heap", 3)
            .reply
            .unwrap()
            .text
            .unwrap()
            .contains("peak=1 ")
    );
}
