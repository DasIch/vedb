//! Single-threaded, standalone measurement for tests/join_search.py.
//! Keep allocator instrumentation out of both the server and the timing run.
#[path = "../../src/core/join/search.rs"]
mod search;

#[cfg(heap)]
mod heap {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    #[global_allocator]
    static ALLOCATOR: Meter = Meter;
    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);

    struct Meter;

    // SAFETY: All allocations belong to System. Accounting uses only
    // non-allocating, non-panicking atomic operations.
    unsafe impl GlobalAlloc for Meter {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            // SAFETY: Forward the caller's valid layout unchanged.
            let ptr = unsafe { System.alloc(layout) };
            if !ptr.is_null() {
                let previous = LIVE.fetch_add(layout.size(), Relaxed);
                PEAK.fetch_max(previous.wrapping_add(layout.size()), Relaxed);
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            LIVE.fetch_sub(layout.size(), Relaxed);
            // SAFETY: The pointer and layout came from System via alloc.
            unsafe { System.dealloc(ptr, layout) };
        }
    }

    pub fn measure(run: impl FnOnce()) -> usize {
        let baseline = LIVE.load(Relaxed);
        PEAK.store(baseline, Relaxed);
        run();
        assert_eq!(LIVE.load(Relaxed), baseline);
        PEAK.load(Relaxed) - baseline
    }
}

#[cfg(not(heap))]
fn measure(run: impl Fn()) -> u128 {
    let mut samples = [0; 101];
    for ns in &mut samples {
        let start = std::time::Instant::now();
        run();
        *ns = start.elapsed().as_nanos();
    }
    samples.sort_unstable();
    samples[samples.len() / 2]
}

fn main() {
    #[cfg(heap)]
    use heap::measure;
    // Check overlapping and released allocations before accepting a peak.
    #[cfg(heap)]
    assert_eq!(
        measure(|| {
            let first = std::hint::black_box(vec![1u8; 1024]);
            drop(std::hint::black_box(vec![2u8; 2048]));
            drop(first);
            drop(std::hint::black_box(vec![3u8; 256]));
        }),
        3072
    );
    let mut args = std::env::args().skip(1);
    let budget = args.next().unwrap().parse().unwrap();
    let mut numbers = || {
        args.next()
            .unwrap()
            .split(',')
            .map(|s| s.parse::<u64>().unwrap())
            .collect::<Vec<_>>()
    };
    let scan_cost = numbers();
    let n = scan_cost.len();
    assert!((2..=8).contains(&n));
    let mut adjacent = vec![1; n];
    adjacent[0] = (1 << n) - 2;
    let graph = search::Graph {
        adjacent,
        scan_cost,
        rows: numbers(),
        ordered: args.next().map(|s| s.parse().unwrap()),
        sort_cost: args.next().map_or(0, |s| s.parse().unwrap()),
    };
    let (plan, attempts) = graph.plan(budget);
    let value = measure(|| {
        std::hint::black_box(std::hint::black_box(&graph).plan(budget));
    });
    println!("{value} {attempts} {:?}", plan.unwrap().order);
}
