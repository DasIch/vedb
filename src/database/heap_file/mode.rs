//! Set both file descriptions before any page I/O. Never switch modes on
//! an in-flight error. In particular EIO must reach the recovery boundary.
use super::*;

pub(super) fn configure(heap: &File, index: &File, setting: &str) -> io::Result<()> {
    match setting {
        "buffered" => return Ok(()),
        "direct" | "auto" => (),
        _ => {
            return Err(io::Error::other(
                "expected VEDB_DATA_IO=auto, buffered or direct",
            ));
        }
    }
    if enable(heap, index)? {
        eprintln!("VEDB_DATA_IO active=direct");
        Ok(())
    } else if setting == "auto" {
        eprintln!("VEDB_DATA_IO active=buffered (direct I/O unavailable for 4096-byte pages)");
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "direct data I/O unavailable for 4096-byte pages",
        ))
    }
}

#[cfg(not(target_os = "linux"))]
fn enable(_: &File, _: &File) -> io::Result<bool> {
    Ok(false)
}

#[cfg(any(target_os = "linux", test))]
fn compatible(memory: u32, offset: u32) -> bool {
    [memory, offset]
        .into_iter()
        .all(|n| n != 0 && SIZE.is_multiple_of(n as usize))
}

#[cfg(target_os = "linux")]
fn enable(heap: &File, index: &File) -> io::Result<bool> {
    use rustix::fs::{AtFlags, OFlags, StatxFlags, fcntl_getfl, fcntl_setfl, statx};
    use rustix::io::Errno;
    for file in [heap, index] {
        let info = match statx(file, "", AtFlags::EMPTY_PATH, StatxFlags::DIOALIGN) {
            Ok(info) => info,
            Err(Errno::NOSYS | Errno::INVAL | Errno::OPNOTSUPP | Errno::PERM) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        if info.stx_mask & StatxFlags::DIOALIGN.bits() == 0
            || !compatible(info.stx_dio_mem_align, info.stx_dio_offset_align)
        {
            return Ok(false);
        }
    }
    let original = fcntl_getfl(heap)?;
    for file in [heap, index] {
        match fcntl_setfl(file, fcntl_getfl(file)? | OFlags::DIRECT) {
            Ok(()) => (),
            Err(Errno::INVAL | Errno::OPNOTSUPP) => {
                fcntl_setfl(heap, original)?;
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(true)
}

#[test]
fn page_alignment() {
    assert!(compatible(4096, 4096));
    assert!(compatible(512, 1024));
    for n in [0, 3072, 8192] {
        assert!(!compatible(n, 512));
        assert!(!compatible(4096, n));
    }
}
