//! Run this single-test binary alone. Count allocator calls in the embedded
//! SQL path, including parsing, planning, projection and completion.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

struct Counter;

#[global_allocator]
static COUNTER: Counter = Counter;
static CALLS: AtomicUsize = AtomicUsize::new(0);

// SAFETY: All allocations belong to System. The counter needs no memory
// allocation and cannot panic on overflow.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        // SAFETY: Forward the valid layout unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The pointer and layout came from System via alloc.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[test]
#[ignore = "run separately on a quiet host"]
fn warm_point() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = vedb::Database::open(dir.path()).unwrap();
    db.execute("create table t(k int primary key,v int)")
        .unwrap();
    for k in 0..256 {
        db.execute(&format!("insert into t values({k},{k})"))
            .unwrap();
    }
    for (sql, expected) in [
        ("select v from t where k=255", Some(255)),
        ("select v from t where k=256", None),
        ("select v from t where k+0=255", Some(255)),
        ("select v from t where k+0=256", None),
    ] {
        let mut run = || {
            let mut set = db.execute(sql).unwrap();
            assert_eq!(set.is_point(), !sql.contains('+'));
            let mut rows = [vec![]];
            let mut found = None;
            for _ in 0..512 {
                match set.pull_rows(&mut rows).unwrap() {
                    Some(0) => {
                        assert_eq!(found, expected);
                        return;
                    }
                    Some(1) => {
                        let [vedb::sql::Scalar::Integer(k)] = rows[0].as_slice() else {
                            panic!()
                        };
                        assert!(found.replace(*k).is_none());
                    }
                    None => (),
                    _ => unreachable!(),
                }
            }
            panic!("query did not finish: {sql}");
        };
        for _ in 0..32 {
            run();
        }
        let mut samples = [0; 1000];
        let before = CALLS.load(Relaxed);
        for duration in &mut samples {
            let start = Instant::now();
            run();
            *duration = start.elapsed().as_nanos();
        }
        let calls = CALLS.load(Relaxed) - before;
        samples.sort_unstable();
        println!(
            "{sql} p50={}ns p99={}ns allocs={:.1}",
            samples[499],
            samples[989],
            calls as f64 / samples.len() as f64
        );
    }
}
