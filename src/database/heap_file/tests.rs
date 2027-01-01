use super::*;
use std::time::{Duration, Instant};

fn wait_for_phase(
    child: &mut std::process::Child,
    timeout: Duration,
) -> io::Result<std::process::ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        let failure = match child.try_wait() {
            Ok(Some(status)) => return Ok(status),
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            Ok(None) => io::Error::from(io::ErrorKind::TimedOut),
            Err(error) => error,
        };
        let killed = child.kill();
        child.wait()?;
        killed?;
        return Err(failure);
    }
}

#[test]
fn stalled_repair_is_killed_and_reaped() {
    use std::os::unix::process::ExitStatusExt;
    let mut child = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();
    let error = wait_for_phase(&mut child, Duration::from_millis(20)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(
        child.try_wait().unwrap().unwrap().signal(),
        Some(libc::SIGKILL)
    );
}

fn files() -> DataFiles {
    DataFiles {
        heap: tempfile::tempfile().unwrap(),
        index: tempfile::tempfile().unwrap(),
    }
}
#[test]
fn buffered_offsets_and_truncated_reads() {
    let file = files();
    file.write(1, &[7; SIZE]).unwrap();
    file.write(0, &[3; SIZE]).unwrap();
    let mut page = [0; SIZE];
    for (id, value) in [(1, 7), (0, 3)] {
        file.read(id, &mut page).unwrap();
        assert_eq!(page, [value; SIZE]);
    }
    file.heap.set_len(SIZE as u64 + 1).unwrap();
    assert_eq!(file.read(1, &mut page), Err("heap read failed"));
}

#[test]
fn torn_heap_replays_committed_rename_and_discards_aborted_catalog_changes() {
    use crate::Database;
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

#[test]
fn configured_mode_or_explicit_fallback() {
    let f = files();
    let configure = |setting| mode::configure(&f.heap, &f.index, setting);
    assert!(configure("unknown").is_err());
    configure("buffered").unwrap();
    #[cfg(not(target_os = "linux"))]
    assert_eq!(
        configure("direct").unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    configure("auto").unwrap();
}

#[test]
fn unchanged_leaf_pages_are_reused_and_stale_tail_is_removed() {
    let f = files();
    let mut image = vec![12; SIZE + 7];
    f.sync_index(&image).unwrap();
    let read = || {
        let mut bytes = vec![0; f.index.metadata().unwrap().len() as usize];
        f.index.read_exact_at(&mut bytes, 0).unwrap();
        bytes
    };
    let mut expected = image.clone();
    expected.resize(2 * SIZE, 0);
    assert_eq!(read(), expected);
    f.index.set_modified(std::time::UNIX_EPOCH).unwrap();
    f.sync_index(&image).unwrap();
    assert_eq!(
        f.index.metadata().unwrap().modified().unwrap(),
        std::time::UNIX_EPOCH
    );
    image.truncate(SIZE);
    f.sync_index(&image).unwrap();
    assert_eq!(read(), image);
}

#[cfg(target_os = "linux")]
fn verify_flags(path: &Path) {
    use std::fs;
    let direct = std::env::var("VEDB_DATA_IO").unwrap() == "direct";
    let mut seen = std::collections::BTreeSet::new();
    for fd in fs::read_dir("/proc/self/fd").unwrap().flatten() {
        let Ok(file) = fs::read_link(fd.path()) else {
            continue;
        };
        if file.parent() != Some(path) {
            continue;
        }
        let name = file.file_name().unwrap().to_string_lossy();
        let data = matches!(&*name, "heap.v1" | "index.v1");
        if data || name.ends_with(".wal") {
            let info =
                fs::read_to_string(Path::new("/proc/self/fdinfo").join(fd.file_name())).unwrap();
            let flags = info.lines().find_map(|s| s.strip_prefix("flags:")).unwrap();
            assert_eq!(
                i32::from_str_radix(flags.trim(), 8).unwrap() & libc::O_DIRECT != 0,
                data && direct
            );
            seen.insert(name.into_owned());
        }
    }
    for name in ["heap.v1", "index.v1", "0000000000000000.wal"] {
        assert!(seen.contains(name), "{seen:?}");
    }
}

#[test]
fn secondary_repair_survives_another_crash() {
    use crate::{Database, core::secondary_fixture};
    use std::{env, fs, process::Command};
    if let Some(path) = env::var_os("VEDB_TEST_REPAIR_PATH") {
        let path = Path::new(&path);
        let mut db = Database::open(path).unwrap();
        #[cfg(target_os = "linux")]
        verify_flags(path);
        if env::var_os("VEDB_TEST_CREATE_INDEX").is_some() {
            secondary_fixture::setup(|q| {
                db.execute(q).unwrap();
            });
            db.execute(&secondary_fixture::relocate()).unwrap();
        }
        secondary_fixture::check(|q| db.dispatch(q).unwrap(), true);
        return;
    }
    let exe = env::current_exe().unwrap();
    for mode_name in ["buffered", "direct"] {
        let dir = tempfile::tempdir().unwrap();
        if mode_name == "direct" {
            let f = files();
            if let Err(error) = mode::configure(&f.heap, &f.index, mode_name) {
                assert_eq!(error.kind(), io::ErrorKind::Unsupported);
                assert!(env::var_os("VEDB_REQUIRE_DIRECT").is_none(), "{error}");
                eprintln!("direct case unavailable: {error}");
                continue;
            }
        }
        let run = |phase: &str| {
            let mut child = Command::new(&exe);
            child
                .args(["--exact", std::thread::current().name().unwrap()])
                .env("VEDB_TEST_REPAIR_PATH", dir.path().canonicalize().unwrap())
                .env("VEDB_ACTIVATE_INDEX_READER", &exe)
                .env("VEDB_DATA_IO", mode_name)
                .env("VEDB_CHECKPOINT_ENTRIES", "0");
            match phase {
                "create" => {
                    child.env("VEDB_TEST_CREATE_INDEX", "1");
                }
                "crash" => {
                    child.env("VEDB_TEST_CRASH_REPAIR", "1");
                }
                _ => (),
            }
            let mut child = child.spawn().unwrap();
            let status = wait_for_phase(&mut child, Duration::from_secs(30))
                .unwrap_or_else(|error| panic!("{mode_name} {phase}: {error}"));
            assert_eq!(
                status.code(),
                Some(if phase == "crash" { 77 } else { 0 }),
                "{mode_name} {phase}: {status}"
            );
        };
        run("create");
        run("clean");
        let index = dir.path().join("index.v1");
        let heap = dir.path().join("heap.v1");
        let clean = fs::read(&index).unwrap();
        let rows = fs::read(&heap).unwrap();
        assert_eq!(&clean[..4], b"VSI1");
        assert_eq!(clean.len(), SIZE);
        let mut torn = clean.clone();
        torn[101..].fill(0xff);
        fs::write(&index, torn).unwrap();
        fs::write(&heap, &rows[..117]).unwrap();
        run("crash");
        let interrupted = fs::read(&index).unwrap();
        assert_eq!(&interrupted[..512], &clean[..512]);
        assert_ne!(interrupted, clean);
        run("recover");
        assert_eq!(fs::read(index).unwrap(), clean);
        assert_eq!(fs::read(heap).unwrap(), rows);
    }
}

// Model a device persisting just the first sector of a repair before
// power loss. Submit a whole aligned page even for the torn image.
pub(super) fn crash_during_repair(file: &File, id: usize, image: &Aligned, old: &mut Aligned) {
    if std::env::var_os("VEDB_TEST_CRASH_REPAIR").is_some() {
        old.0[..512].copy_from_slice(&image.0[..512]);
        old.write(file, id).unwrap();
        std::process::exit(77);
    }
}

#[test]
fn shared_index_file_is_never_opened_for_writes() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("keep");
    std::fs::write(&target, b"private").unwrap();
    std::fs::hard_link(&target, dir.path().join("index.v1")).unwrap();
    assert!(open(dir.path()).is_err());
    assert_eq!(std::fs::read(target).unwrap(), b"private");
}

#[test]
fn retry_only_interrupted_transfers() {
    for result in [Ok(117), Ok(SIZE), Err(io::ErrorKind::PermissionDenied)] {
        let mut responses = [Err(io::ErrorKind::Interrupted), result].into_iter();
        let actual = transfer(|| {
            responses
                .next()
                .expect("unexpected retry")
                .map_err(io::Error::from)
        });
        assert_eq!(actual, result);
        assert!(responses.next().is_none());
    }
}

#[test]
fn data_files_reject_links_and_unlock_even_with_inherited_descriptors() {
    use rustix::fs::{OFlags, fcntl_getfl};
    let dir = tempfile::tempdir().unwrap();
    let heap = dir.path().join("heap");
    let index = dir.path().join("index");
    let files = DataFiles {
        heap: locked(&heap).unwrap(),
        index: locked(&index).unwrap(),
    };
    let link = dir.path().join("alias");
    std::os::unix::fs::symlink(&heap, &link).unwrap();
    let inherited = [
        files.heap.try_clone().unwrap(),
        files.index.try_clone().unwrap(),
    ];
    for file in &inherited {
        assert!(fcntl_getfl(file).unwrap().contains(OFlags::NONBLOCK));
    }
    drop(files);
    assert!(locked(&link).is_err());
    drop(locked(&heap).unwrap());
    drop(locked(&index).unwrap());
    drop(inherited);
}

#[test]
fn exact_replay_and_transfer_failures() {
    let f = files();
    f.write(0, &[1; SIZE]).unwrap();
    assert!(f.matches(0, &[1; SIZE]).unwrap());
    assert!(!f.matches(0, &[2; SIZE]).unwrap());
    assert!(!f.matches(1, &[0; SIZE]).unwrap());
    let dir = tempfile::tempdir().unwrap();
    let directory = File::open(dir.path()).unwrap();
    let mut image = Aligned([0; SIZE]);
    assert!(image.read(&directory, 0).is_err());
    assert!(image.write(&directory, 0).is_err());
}

#[test]
fn unsupported_storage_rejects_strict_but_allows_auto() {
    let unsupported = File::open("/dev/null").unwrap();
    let f = files();
    assert_eq!(
        mode::configure(&f.heap, &unsupported, "direct")
            .unwrap_err()
            .kind(),
        io::ErrorKind::Unsupported
    );
    mode::configure(&f.heap, &unsupported, "auto").unwrap();
    #[cfg(target_os = "linux")]
    assert!(
        !rustix::fs::fcntl_getfl(&f.heap)
            .unwrap()
            .contains(rustix::fs::OFlags::DIRECT)
    );
}

#[cfg(target_os = "linux")]
#[test]
fn auto_uses_direct_on_capable_filesystems() {
    use rustix::fs::{AtFlags, OFlags, StatxFlags, fcntl_getfl, fcntl_setfl, statx};
    let f = files();
    let probe = tempfile::tempfile().unwrap();
    let Ok(info) = statx(&probe, "", AtFlags::EMPTY_PATH, StatxFlags::DIOALIGN) else {
        return;
    };
    if info.stx_mask & StatxFlags::DIOALIGN.bits() == 0
        || !SIZE.is_multiple_of(info.stx_dio_mem_align as usize)
        || !SIZE.is_multiple_of(info.stx_dio_offset_align as usize)
        || fcntl_setfl(&probe, fcntl_getfl(&probe).unwrap().union(OFlags::DIRECT)).is_err()
    {
        return;
    }
    for mode_name in ["buffered", "auto", "direct"] {
        mode::configure(&f.heap, &f.index, mode_name).unwrap();
        for file in [&f.heap, &f.index] {
            assert_eq!(
                fcntl_getfl(file).unwrap().contains(OFlags::DIRECT),
                mode_name != "buffered"
            );
        }
    }
}
