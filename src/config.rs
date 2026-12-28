use std::io;

/// Read the shared SQL listener budget in bytes.
pub fn foreground_bytes() -> io::Result<usize> {
    let bytes = byte_setting("VEDB_FOREGROUND_BYTES", 64 * 1024 * 1024)?;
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
