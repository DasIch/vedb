//! Scalar GROUP BY with a bounded, sorted directory. The small fixed limit
//! bounds insertion work and lets us drain from the end after EOF.
use super::*;

const LIMIT: usize = 128;
const KEY_BYTES: usize = 32 * 1024;

#[derive(PartialEq)]
enum Output {
    Key,
    Count(Option<usize>),
}

struct Group {
    key: Scalar,
    counts: [i64; MAX_OUTPUT],
}

impl Group {
    fn spill_row(self, width: usize) -> Result<Row, Diagnostic> {
        let mut row = Vec::new();
        row.try_reserve_exact(1 + width)
            .map_err(order::allocation_error)?;
        // An undersized reservation would let push or extend allocate
        // infallibly after the checked reservation had succeeded.
        let reserved = row.capacity();
        row.push(self.key);
        row.extend(self.counts.into_iter().take(width).map(Scalar::Integer));
        debug_assert_eq!(row.capacity(), reserved);
        Ok(row)
    }
}

pub(super) struct Groups {
    key: usize,
    output: Vec<Output>,
    entries: Vec<Group>,
    sealed: Vec<Group>,
    remaining: usize,
    runs: order::Runs,
    pending: Option<Group>,
}

impl Plan {
    pub(crate) fn set_spill_cancel(&mut self, signal: &tokio::sync::watch::Receiver<bool>) {
        if let Some(groups) = &mut self.groups {
            groups.runs.cancel = Some(signal.clone());
        }
    }
}

impl Groups {
    pub(super) fn new(key: usize) -> Box<Self> {
        Box::new(Self {
            key,
            output: vec![],
            entries: vec![],
            sealed: vec![],
            remaining: KEY_BYTES,
            runs: order::Runs::default(),
            pending: None,
        })
    }

    pub(super) fn bind(
        &mut self,
        item: Option<(Target, Option<String>)>,
        sql: &str,
        fields: &[Field],
    ) -> Result<Field, Diagnostic> {
        let Some((target, alias)) = item else {
            return Err(error("0A000", "wildcard in grouped projection"));
        };
        let (output, mut field) = match target {
            Target::Value(Expr::Column(q, s)) => {
                let start = q.as_ref().unwrap_or(&s).clone();
                if slot(sql, fields, q, s)? != self.key {
                    return Err(diagnostic(
                        sql,
                        &start,
                        "42803",
                        "column must appear in GROUP BY",
                    ));
                }
                (
                    Output::Key,
                    Field {
                        name: fields[self.key].name.rsplit('.').next().unwrap().into(),
                        ty: fields[self.key].ty,
                    },
                )
            }
            Target::Value(_) => return Err(error("0A000", "unsupported grouped expression")),
            Target::Count(s) => (
                Output::Count(s.map(|(q, s)| slot(sql, fields, q, s)).transpose()?),
                Field {
                    name: "count".into(),
                    ty: Type::Int8,
                },
            ),
        };
        if let Some(name) = alias {
            field.name = name;
        }
        self.output.push(output);
        Ok(field)
    }

    pub(super) fn same_output(&self, a: usize, b: usize) -> bool {
        self.output[a] == self.output[b]
    }

    pub(super) fn key_output(&self, slot: usize) -> Result<usize, Diagnostic> {
        if self.key != slot {
            return Err(error("42803", "column must appear in GROUP BY"));
        }
        self.output
            .iter()
            .position(|o| matches!(o, Output::Key))
            .ok_or_else(|| error("0A000", "project the grouping key before sorting by it"))
    }

    pub(super) fn add(&mut self, row: &[Scalar]) -> Result<(), Diagnostic> {
        let key = &row[self.key];
        let index = match self.entries.binary_search_by(|g| g.key.cmp(key)) {
            Ok(i) => i,
            Err(i) => {
                let charge = bytes(key);
                if charge > KEY_BYTES {
                    return Err(error("54000", "group key exceeds memory limit"));
                }
                let i = if self.entries.len() == LIMIT || charge > self.remaining {
                    // Heap scans can still hold a page pin here. A scan
                    // step visits at most 128 rows on one 4 KiB page,
                    // so at most one directory fills before we yield.
                    if !self.sealed.is_empty() {
                        return Err(error("54000", "group spill buffer exhausted"));
                    }
                    self.sealed = std::mem::take(&mut self.entries);
                    self.remaining = KEY_BYTES;
                    0
                } else {
                    i
                };
                self.entries
                    .try_reserve(1)
                    .map_err(order::allocation_error)?;
                self.remaining -= charge;
                self.entries.insert(
                    i,
                    Group {
                        key: key.clone(),
                        counts: [0; MAX_OUTPUT],
                    },
                );
                i
            }
        };
        let group = &mut self.entries[index];
        for (output, count) in self.output.iter().zip(&mut group.counts) {
            if let Output::Count(column) = output
                && column.is_none_or(|i| row[i] != Scalar::Null)
            {
                *count = count
                    .checked_add(1)
                    .ok_or_else(|| error("22003", "count overflow"))?;
            }
        }
        Ok(())
    }

    pub(super) fn flush(&mut self) -> Result<(), Diagnostic> {
        if self.sealed.is_empty() {
            return Ok(());
        }
        let width = self.output.len();
        // Move each sorted entry directly to the file, avoiding a second
        // materialized directory. Each key occurs at most once in a run.
        let groups = std::mem::take(&mut self.sealed);
        self.runs
            .write_sorted(groups.into_iter().map(|g| g.spill_row(width)))
    }

    fn next_group(&mut self) -> Result<Option<Group>, Diagnostic> {
        if self.runs.is_empty() {
            return Ok(self.entries.pop());
        }
        if !self.entries.is_empty() {
            self.sealed = std::mem::take(&mut self.entries);
            self.flush()?;
        }
        // The directory uses Scalar::cmp, which places NULL first.
        let keys = [SortKey {
            slot: 0,
            descending: false,
            nulls_first: true,
        }];
        let mut row = [vec![]];
        while self.runs.merge(&keys, &mut row)? != 0 {
            let mut fields = row[0].drain(..);
            let key = fields.next().unwrap();
            let mut group = Group {
                key,
                counts: [0; MAX_OUTPUT],
            };
            for (dest, value) in group.counts.iter_mut().zip(fields) {
                let Scalar::Integer(n) = value else {
                    unreachable!()
                };
                *dest = n;
            }
            if let Some(pending) = &mut self.pending
                && pending.key == group.key
            {
                for (dest, n) in pending.counts.iter_mut().zip(group.counts) {
                    *dest = dest
                        .checked_add(n)
                        .ok_or_else(|| error("22003", "count overflow"))?;
                }
            } else if let Some(complete) = self.pending.replace(group) {
                return Ok(Some(complete));
            }
        }
        Ok(self.pending.take())
    }

    pub(super) fn drain(
        &mut self,
        buffer: &mut [Row],
        budget: usize,
        zone: chrono_tz::Tz,
    ) -> Result<usize, Diagnostic> {
        self.flush()?;
        let mut n = 0;
        for out in buffer.iter_mut().take(128) {
            let Some(group) = self.next_group()? else {
                break;
            };
            let mut remaining = budget;
            out.clear();
            for (output, count) in self.output.iter().zip(group.counts) {
                out.push(match output {
                    Output::Key => {
                        charge_projection(&mut remaining, &group.key)?;
                        in_zone(group.key.clone(), zone)
                    }
                    Output::Count(_) => Scalar::Integer(count),
                });
            }
            n += 1;
        }
        Ok(n)
    }
}

#[test]
fn canceled_group_merge_releases_all_runs() {
    let mut groups = Groups::new(0);
    groups.output.push(Output::Count(None));
    let disk = groups.runs.isolate_disk(2);
    let capacity = disk.available_permits();
    let (cancel, signal) = tokio::sync::watch::channel(false);
    groups.runs.cancel = Some(signal);
    for key in 0..=LIMIT {
        groups.add(&[Scalar::Integer(key as i64)]).unwrap();
    }
    groups.flush().unwrap();
    assert_eq!(disk.available_permits(), capacity / 2);
    // Duplicate the first key across runs and suspend after its merged count.
    groups.add(&[Scalar::Integer(0)]).unwrap();
    let first = groups.next_group().unwrap().unwrap();
    assert_eq!(first.key, Scalar::Integer(0));
    assert_eq!(first.counts[0], 2);
    assert_eq!(disk.available_permits(), 0);
    cancel.send_replace(true);
    assert_eq!(groups.next_group().err().unwrap().code, "57014");
    drop(groups);
    assert_eq!(disk.available_permits(), capacity);
}

#[test]
fn failed_group_spill_allocation_discards_the_partial_run() {
    let mut groups = Groups::new(0);
    groups.output.push(Output::Count(None));
    let disk = groups.runs.isolate_disk(2);
    let capacity = disk.available_permits();
    for key in 0..=LIMIT {
        groups.add(&[Scalar::Integer(key as i64)]).unwrap();
    }
    groups.flush().unwrap();
    assert_eq!(disk.available_permits(), capacity / 2);

    // Force TryReserveError after writing one record, without exhausting
    // process memory or affecting allocations on other test threads.
    let rows = (0..3).map(|key| {
        assert_eq!(disk.available_permits(), 0);
        let width = match key {
            0 => 1,
            1 => usize::MAX - 1,
            _ => panic!("read past failed allocation"),
        };
        Group {
            key: Scalar::Integer(key.into()),
            counts: [1; MAX_OUTPUT],
        }
        .spill_row(width)
    });
    assert_eq!(groups.runs.write_sorted(rows).unwrap_err().code, "53200");
    assert_eq!(disk.available_permits(), capacity / 2);

    // Reuse the released permit for the final directory. The incomplete
    // run must neither contribute a duplicate key nor corrupt the merge.
    for key in 0..=LIMIT {
        let group = groups.next_group().unwrap().unwrap();
        assert_eq!(group.key, Scalar::Integer(key as i64));
        assert_eq!(group.counts[0], 1);
    }
    assert!(groups.next_group().unwrap().is_none());
    drop(groups);
    assert_eq!(disk.available_permits(), capacity);
}
