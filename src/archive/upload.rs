use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
#[derive(Default)]
pub(crate) struct Cursor {
    pub(crate) verified: u64,
    // Bit n records a successful readback at verified + 1 + n.
    complete: u16,
    next: u32,
}

impl Cursor {
    // Completions are supplied by the shell. A failed PUT or readback leaves
    // the same entry pending, even if the store actually accepted the PUT.
    pub(crate) fn step(
        &mut self,
        archive: &Archive,
        store: &MemStorage,
        mut request: impl FnMut(u64, Option<&[u8]>, u64) -> io::Result<Option<Vec<u8>>>,
    ) -> io::Result<bool> {
        let offset = self.next_offset();
        let index = self.verified + 1 + u64::from(offset);
        let Some(entry) = committed(store, index)? else {
            self.next = 0;
            return Ok(false);
        };
        let bytes = archive.seal(&entry)?;
        // Allow small S3 error documents, but bound readback by the expected entry.
        let limit = (bytes.len() as u64).max(4096);
        request(index, Some(&bytes), 4096)?;
        if request(index, None, limit)?.as_deref() != Some(&bytes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("missing or conflicting archive segment {index}"),
            ));
        }
        self.record_readback(offset);
        Ok(true)
    }

    fn next_offset(&mut self) -> u32 {
        // Scan ahead after a failed request, then retry from the first gap.
        let offset = self.next + (self.complete >> self.next).trailing_ones();
        let offset = if offset == u16::BITS { 0 } else { offset };
        self.next = (offset + 1) % u16::BITS;
        offset
    }

    fn record_readback(&mut self, offset: u32) {
        self.complete |= 1 << offset;
        while self.complete & 1 != 0 {
            self.complete >>= 1;
            self.verified += 1;
            self.next = 0;
        }
    }
}

#[test]
fn every_window_of_upload_outcomes_recovers() {
    // Enumerate the first 16 completions, then let all retries succeed.
    // Model individual positions independently of the sliding bitmap.
    for failures in 0..=u16::MAX {
        let mut cursor = Cursor::default();
        let mut seen = [false; 48];
        for attempt in 0..48 {
            let offset = cursor.next_offset();
            let slot = cursor.verified as usize + offset as usize;
            assert!(!seen[slot]);
            if attempt >= 16 || failures & (1 << attempt) == 0 {
                seen[slot] = true;
                cursor.record_readback(offset);
            }
            let prefix = seen.iter().take_while(|&&done| done).count();
            assert_eq!(cursor.verified as usize, prefix, "failures={failures:#x}");
        }
        assert!(cursor.verified >= 32, "failures={failures:#x}");
    }
}

pub(crate) struct Uploader {
    _stop: mpsc::Sender<()>,
    pub(crate) verified: Arc<AtomicU64>,
    pub(crate) source: crate::core::ArchiveSource,
}

pub(crate) fn start(
    store: &MemStorage,
    cluster: Option<u64>,
    seed: Option<Vec<u8>>,
    installed_base: Option<u64>,
) -> io::Result<Option<Uploader>> {
    if std::env::var_os("VEDB_ARCHIVE_BUCKET").is_none() {
        return Ok(None);
    }
    let role = Role::Upload {
        seed: seed
            .as_ref()
            .filter(|_| installed_base.is_none())
            .map(|_| store.first_index().map(|i| i - 1))
            .transpose()
            .map_err(io::Error::other)?,
    };
    let archive = Archive::config(cluster, role)?;
    let source = crate::core::ArchiveSource {
        cluster: archive.cluster,
        history: archive.history,
    };
    let verified = Arc::new(AtomicU64::new(u64::MAX));
    Ok(Some(Uploader {
        source,
        _stop: spawn(
            archive,
            store.clone(),
            seed,
            coverage::configured_base()?.or(installed_base),
            verified.clone(),
        )?,
        verified,
    }))
}

pub(super) fn spawn(
    archive: Archive,
    store: MemStorage,
    seed: Option<Vec<u8>>,
    retained: Option<u64>,
    frontier: Arc<AtomicU64>,
) -> io::Result<mpsc::Sender<()>> {
    let origin = store.first_index().map_err(io::Error::other)? - 1;
    let verified = retained.unwrap_or(origin).max(origin);
    let (stop, rx) = mpsc::channel();
    thread::Builder::new()
        .name("archive".into())
        .spawn(move || {
            let initialize = || match (retained, &seed) {
                (Some(index), _) => {
                    coverage::verify_local(&archive, &store, origin, seed.as_deref(), index)
                }
                (None, Some(image)) => base::publish_base(&archive, origin, image),
                (None, None) => Ok(()),
            };
            while let Err(error) = initialize() {
                eprintln!("archive base blocked at {verified}: {error}");
                if rx.recv_timeout(Duration::from_secs(2)) != Err(mpsc::RecvTimeoutError::Timeout) {
                    return;
                }
            }
            drop(seed);
            let mut cursor = Cursor {
                verified,
                ..Default::default()
            };
            loop {
                frontier.store(cursor.verified, Ordering::Release);
                let delay = match cursor.step(&archive, &store, |i, put, limit| {
                    archive.bounded_request(i, put, limit)
                }) {
                    Ok(true) => Duration::ZERO,
                    Ok(false) => Duration::from_millis(100),
                    Err(err) => {
                        eprintln!("archive blocked at {}: {err}", cursor.verified + 1);
                        Duration::from_secs(2)
                    }
                };
                if rx.recv_timeout(delay) != Err(mpsc::RecvTimeoutError::Timeout) {
                    break;
                }
            }
        })?;
    Ok(stop)
}

// The CI harness provisions a fresh AWS Emulator bucket for this test.
#[test]
#[ignore = "requires tests/archive.sh"]
fn competing_uploaders_cannot_replace_a_segment() {
    let archive = || Archive::for_test(7);
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let entries = [1, 2].map(|index| Entry {
        index,
        term: 1,
        ..Default::default()
    });
    store.wl().append(&entries).unwrap();
    store.wl().mut_hard_state().commit = 1;
    let _worker = spawn(archive(), store, None, None, Arc::default()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while archive().request(1, None).unwrap().is_none() {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(50));
    }
    let mut cursor = Cursor::default();
    let conflicting = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let mut other = entries[0].clone();
    other.term += 1;
    conflicting.wl().append(&[other]).unwrap();
    conflicting.wl().mut_hard_state().commit = 1;
    let error = cursor
        .step(&archive(), &conflicting, |i, p, limit| {
            archive().bounded_request(i, p, limit)
        })
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("conflicting"));
    assert_eq!(cursor.verified, 0);
    assert_eq!(
        archive().request(1, None).unwrap().unwrap(),
        archive().seal(&entries[0]).unwrap()
    );
    assert!(archive().request(2, None).unwrap().is_none());
}

#[test]
#[ignore = "requires tests/archive.sh"]
fn oversized_conflict_preserves_object_and_frontier() {
    let archive = Archive::for_test(9);
    let store = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
    let mut entry = Entry {
        index: 1,
        term: 1,
        ..Default::default()
    };
    store.wl().append(std::slice::from_ref(&entry)).unwrap();
    store.wl().mut_hard_state().commit = 1;
    entry.data = vec![1; 8192].into();
    let existing = archive.seal(&entry).unwrap();
    assert!(archive.request(1, Some(&existing)).unwrap().is_some());

    let mut cursor = Cursor::default();
    let error = cursor
        .step(&archive, &store, |i, p, limit| {
            archive.bounded_request(i, p, limit)
        })
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(cursor.verified, 0);
    assert_eq!(archive.request(1, None).unwrap().unwrap(), existing);
}
