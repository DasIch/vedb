use super::*;
use crate::core::{Core, SIZE, Session};
use hegel::{TestCase, generators as gs};
use std::sync::Mutex;

#[derive(Default)]
struct Disk {
    bytes: BTreeMap<usize, Page>,
    short: Option<usize>,
    writes: Vec<u64>,
    fail_sync: bool,
}

impl Backing for Arc<Mutex<Disk>> {
    fn sync(&self, _: &[u8]) -> Result<(), &'static str> {
        if self.lock().unwrap().fail_sync {
            return Err("sync failed");
        }
        Ok(())
    }
    fn matches(&self, id: usize, image: &Page) -> Result<bool, InvalidRedo> {
        Ok(self.lock().unwrap().bytes.get(&id) == Some(image))
    }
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

impl Core {
    pub(crate) fn with_simulated_heap(capacity: usize, dirty: usize) -> Self {
        let core = Self::with_pages(cache(capacity, dirty).0);
        core.sync_heap(SyncPoint::EndOfRecovery).unwrap();
        core
    }

    pub(crate) fn cache_reads_at_capacity(&self) -> u64 {
        let heap = self.heap.lock().unwrap();
        let pool = &heap.pages.pool;
        eprintln!("{}", heap.pages.stats());
        let limits = heap.pages.limits.as_ref().unwrap();
        assert_eq!(pool.peak, limits.capacity);
        assert_eq!(pool.peak_dirty, limits.dirty);
        assert!(pool.evictions > 0);
        pool.reads
    }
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
        pages.install(db, id, [id as u8 + 1; SIZE]).unwrap();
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
            .result
            .text
            .unwrap()
            .contains("peak=1 ")
    );
}

#[test]
fn writeback_requires_the_committed_lsn_and_a_covering_image() {
    let (mut pages, disk) = cache(1, 1);
    let db = DatabaseId::default();
    pages.install(db, 0, [1; SIZE]).unwrap();
    let position = pages.directory[0].lsn;
    pages.directory[0].first_image = position + 1;
    assert_eq!(
        pages.sync(position, SyncPoint::EndOfRecovery, &Default::default()),
        Err("missing first-dirty image")
    );
    pages.directory[0].first_image = position;
    pages.directory[0].lsn += 1;
    assert_eq!(
        pages.sync(position, SyncPoint::EndOfRecovery, &Default::default()),
        Err("uncommitted heap page")
    );
    assert!(disk.lock().unwrap().writes.is_empty());
}

#[test]
fn first_dirty_survives_eviction_until_the_covering_sync() {
    let (mut pages, disk) = cache(1, 1);
    let db = DatabaseId::default();
    let page = |position: u64| {
        let mut bytes = [0; SIZE];
        bytes[..8].copy_from_slice(&position.to_le_bytes());
        bytes
    };
    pages.install(db, 0, page(1)).unwrap();
    pages.install(db, 1, page(2)).unwrap();
    pages.install(db, 0, page(3)).unwrap();
    assert_eq!(pages.directory[0].first_image, 1);
    assert_eq!(pages.pool.first_images, 2);
    disk.lock().unwrap().fail_sync = true;
    assert_eq!(
        pages.sync(3, SyncPoint::EndOfRecovery, &Default::default()),
        Err("sync failed")
    );
    assert_eq!(pages.pool.synced_through, 0);
    disk.lock().unwrap().fail_sync = false;
    pages
        .sync(3, SyncPoint::EndOfRecovery, &Default::default())
        .unwrap();
    assert_eq!(pages.pool.synced_through, 3);
    assert!(pages.install(db, 0, page(3)).is_err());
    pages.install(db, 0, page(4)).unwrap();
    assert_eq!(pages.directory[0].first_image, 4);
    assert_eq!(pages.pool.first_images, 3);
    disk.lock().unwrap().bytes.insert(1, page(99));
    assert_eq!(
        pages.pin(db, 1, true).unwrap_err(),
        "heap page LSN mismatch"
    );
}

#[hegel::test]
fn torn_page_and_second_crash_during_repair(tc: TestCase) {
    let cut = tc.draw(gs::integers::<usize>().max_value(SIZE - 1));
    let second_cut = tc.draw(gs::integers::<usize>().max_value(SIZE - 1));
    let mut clean = Core::default();
    let mut writer = Session::default();
    let mut other = Session::default();
    let apply = |core: &mut Core, session: &mut Session, sql: &str| {
        let index = core.applied + 1;
        let decision = core.decide(session, sql, index);
        decision.reply.unwrap();
        *session = decision.session;
        if let Some(data) = &decision.proposal {
            core.apply_committed(index, data).unwrap();
        }
        decision.proposal
    };
    apply(&mut clean, &mut writer, "create table t(v int)");
    apply(&mut clean, &mut writer, "begin");
    apply(&mut clean, &mut writer, "insert into t values(10)");
    let base = clean.checkpoint(8192).unwrap();
    let suffix = [
        apply(&mut clean, &mut other, "insert into t values(20)").unwrap(),
        apply(&mut clean, &mut writer, "insert into t values(30)").unwrap(),
    ];
    let (pages, disk) = cache(1, 1);
    let replay = |pages| {
        let mut core = Core::restore_into(2, &base, pages).unwrap();
        for data in &suffix {
            core.apply_committed(core.applied + 1, data).unwrap();
        }
        assert_eq!(core.heap.lock().unwrap().pages.directory[0].first_image, 3);
        core
    };
    let first = replay(pages);
    disk.lock().unwrap().short = Some(cut);
    assert!(first.sync_heap(SyncPoint::EndOfRecovery).is_err());
    drop(first);

    let reopen = || Pages::buffered(1, 1, Box::new(disk.clone()));
    // Tear the repair itself, either at seed writeback or on the suffix
    // if the first write happened to leave the complete seed intact.
    disk.lock().unwrap().short = Some(second_cut);
    if let Ok(mut second) = Core::restore_into(2, &base, reopen()) {
        for data in &suffix {
            second.apply_committed(second.applied + 1, data).unwrap();
        }
        assert!(second.sync_heap(SyncPoint::EndOfRecovery).is_err());
    }
    assert!(disk.lock().unwrap().short.is_none());
    let mut repaired = replay(reopen());
    repaired.sync_heap(SyncPoint::EndOfRecovery).unwrap();
    assert_eq!(
        repaired.checkpoint(8192).unwrap(),
        clean.checkpoint(8192).unwrap()
    );
    assert_eq!(repaired.unfinished(), [2]);
    let read = |core: &Core| {
        core.decide(&other, "select * from t", core.applied + 1)
            .reply
            .unwrap()
            .collect_rows()
    };
    assert_eq!(read(&repaired), [20]);
    // The healthy leader may still commit a writer after follower recovery.
    repaired
        .apply_committed(5, &crate::core::outcome(2, true))
        .unwrap();
    assert_eq!(read(&repaired), [10, 20, 30]);
}

#[test]
fn primary_scan_tail_is_cold_only_for_multi_page_reads() {
    for rows in [1, 2] {
        let mut core = Core::with_simulated_heap(1, 1);
        let session = Session::default();
        let mut write = |sql: &str| {
            let index = core.applied + 1;
            let decision = core.decide(&session, sql, index);
            decision.reply.unwrap();
            core.apply_committed(index, &decision.proposal.unwrap())
                .unwrap();
        };
        write("create table t(k int primary key, v text)");
        for k in 0..rows {
            write(&format!("insert into t values({k},'{}')", "x".repeat(2200)));
        }
        // Evict the hot write frame before binding the forced scan.
        write("create table other(k int)");
        let result = core
            .decide(&session, "select k from t where k+0=0", core.applied + 1)
            .reply
            .unwrap();
        {
            let heap = core.heap.lock().unwrap();
            let pool = &heap.pages.pool;
            assert_eq!(pool.frames.len(), 1);
            assert_eq!(pool.frames.values().next().unwrap().hot, rows == 1);
        }
        assert_eq!(result.collect_rows(), [0]);
    }
}
