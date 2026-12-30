//! Run the same release test executable once per fresh, isolated PVC.
//! See deploy/kubernetes/data-io.md for controls and interpretation.
use crate::Database;
use std::{env, fs, os::unix::fs::MetadataExt, path::Path, time::Instant};

fn cgroup(name: &str) -> String {
    fs::read_to_string(Path::new("/sys/fs/cgroup").join(name))
        .unwrap()
        .trim()
        .to_owned()
}

fn peak(sample: &mut [u64; 3]) {
    let stats = cgroup("memory.stat");
    for (i, key) in ["anon ", "file "].iter().enumerate() {
        let bytes = stats.lines().find_map(|s| s.strip_prefix(key)).unwrap();
        sample[i] = sample[i].max(bytes.parse().unwrap());
    }
    sample[2] = sample[2].max(cgroup("memory.current").parse().unwrap());
}

fn latency(mut times: Vec<u128>) -> serde_json::Value {
    times.sort_unstable();
    let percentile = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
    serde_json::json!({
        "count": times.len(), "p50_ns": percentile(50usize),
        "p99_ns": percentile(99), "max_ns": times.last().unwrap()
    })
}

#[test]
#[ignore = "requires an isolated cgroup and dedicated volume"]
fn matched_volume() {
    let mode = env::var("VEDB_DATA_IO").unwrap();
    assert!(matches!(mode.as_str(), "buffered" | "direct"));
    let volume = env::var("VEDB_TEST_VOLUME").unwrap();
    let class = env::var("VEDB_TEST_STORAGE_CLASS").unwrap();
    assert_eq!(cgroup("memory.max"), "1073741824");
    assert_eq!(cgroup("memory.swap.max"), "0");
    assert_eq!(env::var("VEDB_CHECKPOINT_ENTRIES").unwrap(), "1024");
    let dir = tempfile::tempdir_in(volume).unwrap();
    let mut db = Database::open(dir.path()).unwrap();
    db.execute("create table t(k int, v text)").unwrap();
    let payload = "x".repeat(256);
    let insert = |n| format!("insert into t values ({n},'{payload}')");
    for n in 0..2048 {
        db.execute(&insert(n)).unwrap();
    }
    let file = dir.path().join("checkpoint.v1");
    let inode = || fs::metadata(&file).unwrap().ino();
    let mut previous = inode();
    let mut memory = [0; 3];
    let mut commits = Vec::new();
    let mut stalls = Vec::new();
    let start = Instant::now();
    for n in 2048..34816 {
        let sql = insert(n);
        let before = Instant::now();
        db.execute(&sql).unwrap();
        let elapsed = before.elapsed().as_nanos();
        commits.push(elapsed);
        let next = inode();
        if previous != next {
            stalls.push(elapsed);
            previous = next;
        }
        if n % 128 == 0 {
            peak(&mut memory);
        }
    }
    let seconds = start.elapsed().as_secs_f64();
    assert!(stalls.len() >= 32);
    drop(db);
    let mut db = Database::open(dir.path()).unwrap();
    for predicate in ["k=34815", "k+0=34815"] {
        assert_eq!(
            db.execute(&format!("select k from t where {predicate}"))
                .unwrap()
                .collect_rows(),
            [34815]
        );
    }
    println!(
        "{}",
        serde_json::json!({
            "debug_assertions":cfg!(debug_assertions), "mode":mode, "storage_class":class, "memory_limit":cgroup("memory.max"),
            "peak_anon":memory[0], "peak_file":memory[1], "peak_total":memory[2],
            "seconds": seconds, "commits_per_second":commits.len() as f64 / seconds,
            "commits":latency(commits), "checkpoint_commits":latency(stalls),
        })
    );
}
