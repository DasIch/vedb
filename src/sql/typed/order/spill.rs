//! Private sorted runs live only as long as their portal. Each permit
//! covers the entire file, including framing, before we create it.
use super::*;
use std::fs::File;
use std::io::{Read, Seek, Write};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const MAX_RUNS: usize = 32;
const MAX_RECORD: usize = 16 * 1024;

struct Run {
    file: File,
    _credit: OwnedSemaphorePermit,
    remaining: usize,
    head: Option<Row>,
}

pub(in super::super) struct Runs {
    pub(in super::super) cancel: Option<tokio::sync::watch::Receiver<bool>>,
    pool: Arc<Semaphore>,
    runs: Vec<Run>,
    head_bytes: usize,
    scratch: Vec<u8>,
    #[cfg(test)]
    fail_scratch: bool,
}

fn io_error(_: std::io::Error) -> Diagnostic {
    error("58030", "query temporary file I/O failed")
}

impl Default for Runs {
    fn default() -> Self {
        Self {
            cancel: None,
            pool: crate::config::spill_pool(),
            runs: vec![],
            head_bytes: 0,
            scratch: vec![],
            #[cfg(test)]
            fail_scratch: false,
        }
    }
}

impl Runs {
    #[cfg(test)]
    pub(in super::super) fn isolate_disk(&mut self, runs: usize) -> Arc<Semaphore> {
        self.pool = Arc::new(Semaphore::new(runs * MAX_BYTES));
        self.pool.clone()
    }

    fn check_cancel(&self) -> Result<(), Diagnostic> {
        if self.cancel.as_ref().is_some_and(|signal| *signal.borrow()) {
            return Err(error("57014", "canceling statement due to user request"));
        }
        Ok(())
    }

    pub(in super::super) fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    pub(super) fn write(
        &mut self,
        rows: &mut Vec<Row>,
        keys: &[SortKey],
        limit: usize,
    ) -> Result<(), Diagnostic> {
        rows.sort_unstable_by(|a, b| compare(keys, a, b));
        rows.truncate(limit);
        self.write_sorted(rows.drain(..).map(Ok))
    }

    pub(in super::super) fn write_sorted(
        &mut self,
        rows: impl ExactSizeIterator<Item = Result<Row, Diagnostic>>,
    ) -> Result<(), Diagnostic> {
        self.check_cancel()?;
        if self.runs.len() == MAX_RUNS {
            return Err(error("54000", "spill exceeds merge capacity"));
        }
        let credit = self
            .pool
            .clone()
            .try_acquire_many_owned(MAX_BYTES as u32)
            .map_err(|_| error("53100", "query temporary disk credits exhausted"))?;
        self.runs.try_reserve(1).map_err(allocation_error)?;
        self.scratch.clear();
        let capacity = MAX_RECORD;
        #[cfg(test)]
        let capacity = if self.fail_scratch {
            usize::MAX
        } else {
            capacity
        };
        self.scratch
            .try_reserve_exact(capacity)
            .map_err(allocation_error)?;
        let mut file = tempfile::tempfile().map_err(io_error)?;
        let mut remaining = MAX_BYTES;
        let count = rows.len();
        // Keep one head per run. Reserve for the widest row of each
        // run, even when it is not the first one.
        let mut widest = 0;
        for row in rows {
            self.check_cancel()?;
            let row = row?;
            let record = &mut self.scratch;
            widest = widest.max(row_bytes(&row));
            if self.head_bytes + widest > PAYLOAD {
                return Err(error("54000", "spill exceeds merge capacity"));
            }
            encode(row, record)?;
            remaining = remaining
                .checked_sub(record.len())
                .ok_or_else(|| error("54000", "spill exceeds run size"))?;
            file.write_all(record).map_err(io_error)?;
        }
        file.rewind().map_err(io_error)?;
        self.head_bytes += widest;
        self.runs.push(Run {
            file,
            _credit: credit,
            remaining: count,
            head: None,
        });
        Ok(())
    }

    pub(in super::super) fn merge(
        &mut self,
        keys: &[SortKey],
        output: &mut [Row],
    ) -> Result<usize, Diagnostic> {
        for (i, dest) in output.iter_mut().enumerate() {
            self.check_cancel()?;
            for run in &mut self.runs {
                if run.head.is_none() && run.remaining > 0 {
                    run.head = Some(read(&mut run.file, &mut self.scratch)?);
                    run.remaining -= 1;
                }
            }
            let Some(run) = self
                .runs
                .iter_mut()
                .filter(|run| run.head.is_some())
                .min_by(|a, b| compare(keys, a.head.as_ref().unwrap(), b.head.as_ref().unwrap()))
            else {
                return Ok(i);
            };
            *dest = run.head.take().unwrap();
        }
        Ok(output.len())
    }
}

// This transient format retains unprojected columns and exact scalar
// types without relying on the output descriptor or session text settings.
fn encode(row: Row, record: &mut Vec<u8>) -> Result<(), Diagnostic> {
    record.clear();
    record.extend([0; 8]);
    record.extend((row.len() as u16).to_le_bytes());
    for value in row {
        let (tag, data) = match value {
            Scalar::Null => (0, vec![]),
            Scalar::Bool(b) => (1, vec![b as u8]),
            Scalar::Integer(n) => (2, n.to_le_bytes().to_vec()),
            Scalar::Numeric(n) => (3, n.text().into_bytes()),
            Scalar::Timestamp(_) => (4, value.binary(Type::Timestamp)),
            Scalar::Timestamptz(_) => (5, value.binary(Type::Timestamptz)),
            Scalar::Text(s) => (6, s.into_bytes()),
            Scalar::Bytea(v) => (7, v),
            Scalar::Lsn(_) | Scalar::Xid8(_) => {
                return Err(error("0A000", "catalog value cannot be spilled"));
            }
            Scalar::Registered(..) => return Err(error("0A000", "catalog values cannot spill")),
        };
        if record.len() + 3 + data.len() > MAX_RECORD {
            return Err(error("54000", "spill row too wide"));
        }
        record.push(tag);
        record.extend((data.len() as u16).to_le_bytes());
        record.extend(data);
    }
    let len = (record.len() - 8) as u32;
    let checksum = crc32fast::hash(&record[8..]);
    record[..4].copy_from_slice(&len.to_le_bytes());
    record[4..8].copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

fn read(file: &mut File, scratch: &mut Vec<u8>) -> Result<Row, Diagnostic> {
    let invalid = || error("58030", "invalid query temporary record");
    let mut header = [0; 8];
    file.read_exact(&mut header).map_err(io_error)?;
    let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
    if len > MAX_RECORD - 8 {
        return Err(invalid());
    }
    scratch.resize(len, 0);
    file.read_exact(scratch).map_err(io_error)?;
    if crc32fast::hash(scratch).to_le_bytes() != header[4..] {
        return Err(invalid());
    }
    let [lo, hi, mut_data @ ..] = scratch.as_slice() else {
        return Err(invalid());
    };
    let count = u16::from_le_bytes([*lo, *hi]) as usize;
    if count > PAYLOAD / size_of::<Scalar>() {
        return Err(invalid());
    }
    let mut data = mut_data;
    let mut row = Vec::new();
    row.try_reserve_exact(count).map_err(allocation_error)?;
    for _ in 0..count {
        let [tag, lo, hi, rest @ ..] = data else {
            return Err(invalid());
        };
        let (field, tail) = rest
            .split_at_checked(u16::from_le_bytes([*lo, *hi]) as usize)
            .ok_or_else(invalid)?;
        data = tail;
        row.push(match tag {
            0 if field.is_empty() => Scalar::Null,
            1 if matches!(field, [0 | 1]) => Scalar::Bool(field[0] != 0),
            2 => Scalar::Integer(i64::from_le_bytes(field.try_into().map_err(|_| invalid())?)),
            3 => Scalar::decode_numeric(field).ok_or_else(invalid)?,
            4 => Scalar::decode_timestamp(Type::Timestamp, field).ok_or_else(invalid)?,
            5 => Scalar::decode_timestamp(Type::Timestamptz, field).ok_or_else(invalid)?,
            6 | 7 => {
                let mut bytes = Vec::new();
                bytes
                    .try_reserve_exact(field.len())
                    .map_err(allocation_error)?;
                bytes.extend_from_slice(field);
                if *tag == 6 {
                    Scalar::Text(String::from_utf8(bytes).map_err(|_| invalid())?)
                } else {
                    Scalar::Bytea(bytes)
                }
            }
            _ => return Err(invalid()),
        });
    }
    if !data.is_empty() {
        return Err(invalid());
    }
    Ok(row)
}

#[test]
fn cancel_during_spill_returns_disk_credits() {
    let keys = [SortKey {
        fold_ascii: false,
        slot: 0,
        descending: false,
        nulls_first: false,
    }];
    let pool = Arc::new(Semaphore::new(MAX_BYTES));
    for fail_admission in [false, true] {
        let mut op = Ordered::new(&keys, &[], usize::MAX);
        let Sort::Reading { runs, .. } = &mut op.sort else {
            unreachable!()
        };
        runs.pool = pool.clone();
        let mut input = vec![vec![]; 24];
        let feed = |dest: &mut [Row]| {
            for row in dest.iter_mut() {
                *row = vec![Scalar::Text("x".repeat(3500))];
            }
            Ok(Some(dest.len()))
        };
        assert_eq!(op.pull(&keys, &mut input, feed).unwrap(), None);
        assert_eq!(pool.available_permits(), 0);
        if fail_admission {
            assert_eq!(op.pull(&keys, &mut input, feed).unwrap_err().code, "53100");
        }
        // Cancellation drops the executing portal and its unfinished sort.
        drop(op);
        assert_eq!(pool.available_permits(), MAX_BYTES);
    }
}

#[test]
fn round_trip_and_detect_damaged_record() {
    let row = vec![
        Scalar::Null,
        Scalar::Bool(true),
        Scalar::Integer(i64::MIN),
        Scalar::decode_numeric(b"3.140").unwrap(),
        Scalar::decode_timestamp(Type::Timestamp, &[0; 8]).unwrap(),
        Scalar::decode_timestamp(Type::Timestamptz, &[0; 8]).unwrap(),
        Scalar::Text("hello 世界".into()),
        Scalar::Bytea(vec![0, 255]),
    ];
    let mut file = tempfile::tempfile().unwrap();
    let mut buf = vec![];
    encode(row.clone(), &mut buf).unwrap();
    file.write_all(&buf).unwrap();
    buf[9] ^= 1;
    file.write_all(&buf).unwrap();
    file.rewind().unwrap();
    assert_eq!(read(&mut file, &mut buf).unwrap(), row);
    assert_eq!(read(&mut file, &mut buf).unwrap_err().code, "58030");
}

#[test]
fn cancel_after_first_record_discards_only_unfinished_run() {
    let (sender, signal) = tokio::sync::watch::channel(false);
    let pool = Arc::new(Semaphore::new(2 * MAX_BYTES));
    let mut runs = Runs {
        pool: pool.clone(),
        cancel: Some(signal),
        ..Runs::default()
    };
    runs.write_sorted([Ok(vec![Scalar::Integer(1)])].into_iter())
        .unwrap();
    let rows = (0..3).map(|i| {
        assert_eq!(pool.available_permits(), 0);
        if i == 1 {
            sender.send_replace(true);
        }
        assert!(i < 2, "read past the cancellation boundary");
        Ok(vec![Scalar::Integer(i.into())])
    });
    assert_eq!(runs.write_sorted(rows).unwrap_err().code, "57014");
    assert_eq!(runs.runs.len(), 1);
    assert_eq!(pool.available_permits(), MAX_BYTES);
    assert_eq!(runs.merge(&[], &mut [vec![]]).unwrap_err().code, "57014");
    drop(runs);
    assert_eq!(pool.available_permits(), 2 * MAX_BYTES);
}

#[test]
fn disk_pressure_rejects_before_consuming_rows_and_recovers() {
    let mut holder = Runs::default();
    let pool = holder.isolate_disk(1);
    let mut contender = Runs {
        pool: pool.clone(),
        ..Runs::default()
    };
    let row = || [Ok(vec![Scalar::Integer(1)])].into_iter();
    holder.write_sorted(row()).unwrap();
    let blocked = row().inspect(|_| panic!("consumed input without disk credits"));
    assert_eq!(contender.write_sorted(blocked).unwrap_err().code, "53100");
    assert_eq!(pool.available_permits(), 0);
    drop(holder);
    contender.write_sorted(row()).unwrap();
    assert_eq!(pool.available_permits(), 0);
    drop(contender);
    assert_eq!(pool.available_permits(), MAX_BYTES);
}

#[test]
fn spill_accounts_for_widest_row_of_every_run() {
    let mut runs = Runs::default();
    let disk = runs.isolate_disk(6);
    // Five 15 KiB heads fit the 80 KiB payload. Each first row is
    // small, so charging only the initial merge heads would admit six.
    let rows = || {
        [
            Ok(vec![Scalar::Text("a".into())]),
            Ok(vec![Scalar::Text("z".repeat(15 * 1024))]),
        ]
        .into_iter()
    };
    for _ in 0..5 {
        runs.write_sorted(rows()).unwrap();
    }
    assert_eq!(runs.write_sorted(rows()).unwrap_err().code, "54000");
    assert_eq!(disk.available_permits(), MAX_BYTES);
    drop(runs);
    assert_eq!(disk.available_permits(), 6 * MAX_BYTES);
}

#[test]
fn sort_allocation_failure_returns_disk_before_retry() {
    let mut runs = Runs::default();
    let pool = runs.isolate_disk(1);
    let rows = || vec![vec![Scalar::Integer(1)]];
    runs.fail_scratch = true;
    let err = runs.write(&mut rows(), &[], 1).unwrap_err();
    assert_eq!(err.code, "53200");
    assert!(runs.is_empty());
    assert_eq!(pool.available_permits(), MAX_BYTES);
    runs.fail_scratch = false;
    runs.write(&mut rows(), &[], 1).unwrap();
    assert_eq!(pool.available_permits(), 0);
    drop(runs);
    assert_eq!(pool.available_permits(), MAX_BYTES);
}
