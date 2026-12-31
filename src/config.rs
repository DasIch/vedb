use std::io;
use std::sync::{Arc, OnceLock};
use tokio::sync::Semaphore;

const DEFAULT_SPILL: usize = 64 << 20;
static FOREGROUND: OnceLock<Arc<Semaphore>> = OnceLock::new();
/// Reserve clean-restart images and SQL workspaces from the same pool.
pub fn configure_foreground() -> io::Result<()> {
    let bytes = foreground_bytes()?;
    if bytes > Semaphore::MAX_PERMITS {
        return Err(io::Error::other("foreground budget too large"));
    }
    FOREGROUND
        .set(Arc::new(Semaphore::new(bytes)))
        .map_err(|_| io::Error::other("foreground pool already initialized"))
}

pub fn foreground_pool() -> Arc<Semaphore> {
    FOREGROUND
        .get()
        .cloned()
        .unwrap_or_else(|| Arc::new(Semaphore::new(64 << 20)))
}

static SPILL: OnceLock<Arc<Semaphore>> = OnceLock::new();

/// Install the shared temporary file budget before opening either listener.
pub fn configure_spill() -> io::Result<()> {
    let bytes = byte_setting("VEDB_SPILL_BYTES", DEFAULT_SPILL as u64)?;
    if bytes > Semaphore::MAX_PERMITS as u64 {
        return Err(io::Error::other("VEDB_SPILL_BYTES too large"));
    }
    SPILL
        .set(Arc::new(Semaphore::new(bytes as usize)))
        .map_err(|_| io::Error::other("spill pool already initialized"))
}

pub(crate) fn spill_pool() -> Arc<Semaphore> {
    // Simulations and library callers can execute SQL without server startup.
    SPILL
        .get_or_init(|| Arc::new(Semaphore::new(DEFAULT_SPILL)))
        .clone()
}

pub(crate) const DEFAULT_ENGINE: u64 = 512 << 20;
pub(crate) const DEFAULT_CHECKPOINT: u64 = 64 << 20;

/// Read the shared SQL listener budget in bytes.
pub fn foreground_bytes() -> io::Result<usize> {
    let mut bytes = byte_setting("VEDB_FOREGROUND_BYTES", 64 << 20)?;
    if std::env::var_os("VEDB_NODE_BYTES").is_some() {
        let node = byte_setting("VEDB_NODE_BYTES", 0)?;
        let progress = byte_setting("VEDB_RECOVERY_BYTES", 0)?;
        let headroom = byte_setting("VEDB_HEADROOM_BYTES", 0)?;
        if progress == 0 || headroom == 0 {
            return Err(io::Error::other(
                "VEDB_NODE_BYTES requires positive VEDB_RECOVERY_BYTES and VEDB_HEADROOM_BYTES",
            ));
        }
        // Journal admission already subtracts the heap cache from the
        // engine threshold. The cache may itself exceed that threshold.
        let engine = byte_setting("VEDB_ENGINE_BYTES", DEFAULT_ENGINE)?;
        let heap = HeapBudget::configured()?.capacity;
        let checkpoint = byte_setting("VEDB_CHECKPOINT_BYTES", DEFAULT_CHECKPOINT)?;
        let available = [engine.max(heap), checkpoint, progress, headroom]
            .into_iter()
            .try_fold(node, u64::checked_sub)
            .filter(|&n| n != 0)
            .ok_or_else(|| io::Error::other("no SQL memory left in VEDB_NODE_BYTES"))?;
        bytes = bytes.min(available);
    }
    usize::try_from(bytes).map_err(|_| io::Error::other("VEDB_FOREGROUND_BYTES too large"))
}

pub(crate) fn byte_setting(name: &str, default: u64) -> io::Result<u64> {
    let Some(value) = std::env::var_os(name) else {
        return Ok(default);
    };
    value.to_str().and_then(parse_bytes).ok_or_else(|| {
        io::Error::other(format!(
            "invalid {name}, expected a byte count or a size such as 64MiB"
        ))
    })
}

pub(crate) fn restore_bytes() -> io::Result<u64> {
    byte_setting("VEDB_RESTORE_BYTES", 64 * 1024 * 1024)
}

pub(crate) struct HeapBudget {
    pub capacity: u64,
    pub dirty: u64,
}

impl HeapBudget {
    pub fn configured() -> io::Result<Self> {
        let capacity = byte_setting("VEDB_HEAP_BYTES", 8 << 20)?;
        let page = crate::core::SIZE as u64;
        let dirty = byte_setting("VEDB_DIRTY_BYTES", (capacity / page / 2).max(1) * page)?;
        if capacity > isize::MAX as u64
            || !capacity.is_multiple_of(page)
            || dirty == 0
            || !dirty.is_multiple_of(page)
            || dirty > capacity
        {
            return Err(io::Error::other(
                "expected page multiples with 4096 <= VEDB_DIRTY_BYTES <= VEDB_HEAP_BYTES",
            ));
        }
        Ok(Self { capacity, dirty })
    }
}

fn parse_bytes(value: &str) -> Option<u64> {
    let value = value.trim();
    let end = value.bytes().take_while(u8::is_ascii_digit).count();
    let count = value[..end].parse::<u64>().ok()?;
    let scale = match value[end..].trim_start() {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        "TiB" => 1 << 40,
        "kB" => 1_000,
        "MB" => 1_000_000,
        "GB" => 1_000_000_000,
        "TB" => 1_000_000_000_000,
        _ => return None,
    };
    count.checked_mul(scale)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spill_budget_accepts_the_exact_semaphore_limit() {
        // Each process installs a single pool. Isolate the boundary cases
        // from SQL tests that may have already reserved temporary files.
        let max = Semaphore::MAX_PERMITS;
        if let Ok(expected) = std::env::var("VEDB_TEST_SPILL") {
            if expected == "error" {
                assert!(configure_spill().is_err());
                assert!(SPILL.get().is_none());
            } else {
                configure_spill().unwrap();
                assert_eq!(
                    spill_pool().available_permits(),
                    expected.parse::<usize>().unwrap()
                );
            }
            return;
        }
        for bytes in [0, max - 1, max, max + 1] {
            let expected = if bytes > max {
                "error".to_owned()
            } else {
                bytes.to_string()
            };
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "config::tests::spill_budget_accepts_the_exact_semaphore_limit",
                ])
                .env("VEDB_SPILL_BYTES", bytes.to_string())
                .env("VEDB_TEST_SPILL", expected)
                .status()
                .unwrap();
            assert!(status.success(), "limit {bytes}");
        }
    }

    #[test]
    fn startup_cannot_replace_live_spill_credits() {
        let active = spill_pool();
        assert!(configure_spill().is_err());
        assert!(Arc::ptr_eq(&active, &spill_pool()));
    }

    #[test]
    fn node_budget_protects_progress_and_caps_both_listeners() {
        // Use a fresh process for each startup environment. Other tests
        // open databases concurrently and must retain their own limits.
        if let Ok(expected) = std::env::var("VEDB_TEST_FOREGROUND") {
            match expected.as_str() {
                "error" => assert!(foreground_bytes().is_err()),
                "too large" => {
                    assert!(configure_foreground().is_err());
                    assert!(FOREGROUND.get().is_none());
                }
                _ => {
                    let bytes = expected.parse::<usize>().unwrap();
                    assert_eq!(foreground_bytes().unwrap(), bytes);
                    configure_foreground().unwrap();
                    let pool = foreground_pool();
                    assert_eq!(pool.available_permits(), bytes);
                    assert!(configure_foreground().is_err());
                    assert!(Arc::ptr_eq(&pool, &foreground_pool()));
                }
            }
            return;
        }
        let check = |settings: &[(&str, &str)], expected: &str| {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "config::tests::node_budget_protects_progress_and_caps_both_listeners",
                ])
                .env_remove("VEDB_NODE_BYTES")
                .env_remove("VEDB_FOREGROUND_BYTES")
                .env_remove("VEDB_ENGINE_BYTES")
                .env_remove("VEDB_CHECKPOINT_BYTES")
                .env_remove("VEDB_HEAP_BYTES")
                .env_remove("VEDB_DIRTY_BYTES")
                .env("VEDB_RECOVERY_BYTES", "10MiB")
                .env("VEDB_HEADROOM_BYTES", "14MiB")
                .env("VEDB_TEST_FOREGROUND", expected)
                .envs(settings.iter().copied())
                .status()
                .unwrap();
            assert!(status.success(), "{settings:?}");
        };
        check(&[], "67108864");
        let max = Semaphore::MAX_PERMITS;
        check(
            &[("VEDB_FOREGROUND_BYTES", &max.to_string())],
            &max.to_string(),
        );
        check(
            &[("VEDB_FOREGROUND_BYTES", &(max + 1).to_string())],
            "too large",
        );
        check(&[("VEDB_NODE_BYTES", "608MiB")], "8388608");
        check(
            &[
                ("VEDB_NODE_BYTES", "1GiB"),
                ("VEDB_FOREGROUND_BYTES", "5MiB"),
            ],
            "5242880",
        );
        check(&[("VEDB_NODE_BYTES", "600MiB")], "error");
        check(
            &[("VEDB_NODE_BYTES", "1GiB"), ("VEDB_HEADROOM_BYTES", "0")],
            "error",
        );
        check(
            &[("VEDB_NODE_BYTES", "1GiB"), ("VEDB_RECOVERY_BYTES", "0")],
            "error",
        );
        check(
            &[
                ("VEDB_NODE_BYTES", "100MiB"),
                ("VEDB_ENGINE_BYTES", "1MiB"),
                ("VEDB_HEAP_BYTES", "10MiB"),
                ("VEDB_CHECKPOINT_BYTES", "64MiB"),
            ],
            "2097152",
        );
        check(
            &[
                ("VEDB_NODE_BYTES", "1GiB"),
                ("VEDB_CHECKPOINT_BYTES", "18446744073709551615"),
            ],
            "error",
        );
    }

    #[test]
    fn byte_counts_and_units() {
        for (input, bytes) in [
            ("67108864", 67_108_864),
            ("0B", 0),
            ("1KiB", 1024),
            ("64MiB", 67_108_864),
            (" 2 GiB ", 2_147_483_648),
            ("1TiB", 1_099_511_627_776),
            ("1kB", 1000),
            ("64MB", 64_000_000),
            ("2GB", 2_000_000_000),
            ("1TB", 1_000_000_000_000),
            ("18446744073709551615", u64::MAX),
        ] {
            assert_eq!(parse_bytes(input), Some(bytes), "{input}");
        }
    }

    #[test]
    fn reject_invalid_or_overflowing_sizes() {
        for input in [
            "",
            "MiB",
            "-1",
            "1.5GiB",
            "64Mb",
            "1MiBB",
            "18446744073709551616",
            "16777216TiB",
        ] {
            assert_eq!(parse_bytes(input), None, "{input}");
        }
    }
}
