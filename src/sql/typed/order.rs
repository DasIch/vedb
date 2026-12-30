//! Ordering properties refer to zero-based slots in the corresponding row.
use super::*;
use std::cmp::Ordering;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SortKey {
    pub fold_ascii: bool,
    pub slot: usize,
    pub descending: bool,
    pub nulls_first: bool,
}

pub(super) struct OrderBy {
    pub name: Span,
    pub qualifier: Option<Span>,
    pub descending: bool,
    pub nulls_first: bool,
}

impl OrderBy {
    pub(super) fn bind(
        self,
        sql: &str,
        fields: &[Field],
        output: &[Field],
        projection: &[Bound],
        groups: Option<&group::Groups>,
    ) -> Result<SortKey, Diagnostic> {
        let name = sql[self.name.clone()].to_ascii_lowercase();
        let mut matches = output
            .iter()
            .enumerate()
            .filter(|(_, field)| self.qualifier.is_none() && field.name == name);
        let slot = if let Some((i, _)) = matches.next() {
            // Repeated names are ambiguous only for different expressions.
            if matches.any(|(j, _)| match groups {
                Some(g) => !g.same_output(i, j),
                None => projection[i] != projection[j],
            }) {
                return Err(diagnostic(
                    sql,
                    &self.name,
                    "42702",
                    "ambiguous ORDER BY column",
                ));
            }
            if groups.is_some() {
                i
            } else {
                let Bound::Slot(index) = projection[i] else {
                    return Err(diagnostic(
                        sql,
                        &self.name,
                        "0A000",
                        "only column sort keys supported",
                    ));
                };
                index
            }
        } else {
            let i = slot(sql, fields, self.qualifier, self.name)?;
            if let Some(groups) = groups {
                groups.key_output(i)?
            } else {
                i
            }
        };
        Ok(SortKey {
            fold_ascii: false,
            slot,
            descending: self.descending,
            nulls_first: self.nulls_first,
        })
    }
}

fn compare(keys: &[SortKey], a: &Row, b: &Row) -> Ordering {
    for key in keys {
        let (a, b) = (&a[key.slot], &b[key.slot]);
        let order = match (a, b) {
            (Scalar::Null, Scalar::Null) => continue,
            (Scalar::Null, _) => {
                if key.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (_, Scalar::Null) => {
                if key.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Scalar::Text(x), Scalar::Text(y)) if key.fold_ascii => {
                let order = x
                    .bytes()
                    .map(|b| b.to_ascii_lowercase())
                    .cmp(y.bytes().map(|b| b.to_ascii_lowercase()));
                if key.descending {
                    order.reverse()
                } else {
                    order
                }
            }
            _ if key.descending => b.cmp(a),
            _ => a.cmp(b),
        };
        if !order.is_eq() {
            return order;
        }
    }
    Ordering::Equal
}

const MAX_ROWS: usize = 1024;
const MAX_BYTES: usize = 128 * 1024;

mod spill;
pub(super) use spill::Runs;

// Leave space for the row directory, run metadata and one codec buffer.
const PAYLOAD: usize = 80 * 1024;

pub(super) fn allocation_error(_: std::collections::TryReserveError) -> Diagnostic {
    error("53200", "could not allocate query workspace")
}

fn row_bytes(row: &Row) -> usize {
    row.capacity() * size_of::<Scalar>()
        + row
            .iter()
            .map(|x| match x {
                Scalar::Text(s) => s.capacity(),
                Scalar::Bytea(v) => v.capacity(),
                Scalar::Numeric(n) => n.text().len() + 16,
                _ => 0,
            })
            .sum::<usize>()
}

enum Sort {
    Streaming,
    Reading {
        rows: Vec<Row>,
        free: usize,
        runs: Runs,
    },
    Merge(Runs),
    Sorted(std::vec::IntoIter<Row>),
}

pub(crate) struct Ordered {
    remaining: usize,
    sort: Sort,
}

impl Ordered {
    pub(crate) fn fits_fixed(rows: usize, width: usize) -> bool {
        rows <= MAX_ROWS && rows.saturating_mul(width) <= PAYLOAD / size_of::<Scalar>()
    }

    pub(crate) fn set_spill_cancel(&mut self, signal: &tokio::sync::watch::Receiver<bool>) {
        if let Sort::Reading { runs, .. } | Sort::Merge(runs) = &mut self.sort {
            runs.cancel = Some(signal.clone());
        }
    }

    pub(crate) fn sort_bytes(&self) -> u32 {
        if self.remaining == 0 || matches!(self.sort, Sort::Streaming) {
            0
        } else {
            MAX_BYTES as u32
        }
    }

    pub(crate) fn new(required: &[SortKey], provided: &[SortKey], limit: usize) -> Self {
        Self {
            remaining: limit,
            sort: if provided.starts_with(required) {
                Sort::Streaming
            } else {
                Sort::Reading {
                    rows: vec![],
                    free: PAYLOAD,
                    runs: Runs::default(),
                }
            },
        }
    }

    /// Take one child step. An ordered child need never produce row LIMIT + 1.
    /// An unordered one must reach EOF before we can emit even the first row.
    pub(crate) fn pull(
        &mut self,
        keys: &[SortKey],
        buffer: &mut [Row],
        input: impl FnOnce(&mut [Row]) -> Result<Option<usize>, Diagnostic>,
    ) -> Result<Option<usize>, Diagnostic> {
        let count = buffer.len().min(self.remaining).min(128);
        if count == 0 {
            return Ok(Some(0));
        }
        let n = match &mut self.sort {
            Sort::Streaming => {
                let Some(n) = input(&mut buffer[..count])? else {
                    return Ok(None);
                };
                n
            }
            Sort::Reading { rows, free, runs } => {
                let batch = buffer.len().min(128);
                let Some(n) = input(&mut buffer[..batch])? else {
                    return Ok(None);
                };
                if n != 0 {
                    for row in &mut buffer[..n] {
                        let bytes = row_bytes(row);
                        if bytes > PAYLOAD {
                            return Err(error("54000", "ORDER BY row exceeds sort budget"));
                        }
                        if rows.len() == MAX_ROWS || bytes > *free {
                            runs.write(rows, keys, self.remaining)?;
                            *free = PAYLOAD;
                        }
                        *free -= bytes;
                        if rows.is_empty() {
                            rows.try_reserve_exact(MAX_ROWS).map_err(allocation_error)?;
                        }
                        rows.push(std::mem::take(row));
                    }
                    return Ok(None);
                }
                if !runs.is_empty() {
                    runs.write(rows, keys, self.remaining)?;
                    self.sort = Sort::Merge(std::mem::take(runs));
                    return Ok(None);
                }
                rows.sort_unstable_by(|a, b| compare(keys, a, b));
                rows.truncate(self.remaining);
                self.sort = Sort::Sorted(std::mem::take(rows).into_iter());
                return Ok(None);
            }
            Sort::Merge(runs) => runs.merge(keys, &mut buffer[..count])?,
            Sort::Sorted(rows) => {
                let n = count.min(rows.len());
                for dest in &mut buffer[..n] {
                    *dest = rows.next().unwrap();
                }
                n
            }
        };
        self.remaining -= n;
        Ok(Some(n))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[test]
    fn fixed_sort_checks_row_and_payload_limits_independently() {
        let slots = PAYLOAD / size_of::<Scalar>();
        assert!(Ordered::fits_fixed(1, slots));
        assert!(!Ordered::fits_fixed(1, slots + 1));
        assert!(Ordered::fits_fixed(MAX_ROWS, 1));
        assert!(!Ordered::fits_fixed(MAX_ROWS + 1, 1));
        assert!(!Ordered::fits_fixed(2, usize::MAX));
    }

    #[test]
    fn matching_prefix_pulls_exactly_the_limit() {
        let key = SortKey {
            fold_ascii: false,
            slot: 0,
            descending: false,
            nulls_first: false,
        };
        let child = [key, SortKey { slot: 1, ..key }];
        let mut op = Ordered::new(&[key], &child, 3);
        assert_eq!(op.sort_bytes(), 0);
        let mut rows = vec![vec![]; 16];
        let mut pulls = 0;
        for expected in [1, 1, 1, 0, 0] {
            let count = op
                .pull(&[key], &mut rows, |out| {
                    assert_eq!(out.len(), 3 - pulls);
                    pulls += 1;
                    out[0] = vec![Scalar::Integer(pulls as i64), Scalar::Null];
                    Ok(Some(1))
                })
                .unwrap();
            assert_eq!(count, Some(expected));
        }
        assert_eq!(pulls, 3);
        for other in [
            SortKey {
                descending: true,
                ..key
            },
            SortKey {
                nulls_first: true,
                ..key
            },
        ] {
            assert_ne!(Ordered::new(&[key], &[other], 3).sort_bytes(), 0);
        }
    }

    #[test]
    fn exact_row_cap_then_spill() {
        let keys = [SortKey {
            fold_ascii: false,
            slot: 0,
            descending: false,
            nulls_first: true,
        }];
        for count in [MAX_ROWS, MAX_ROWS + 1] {
            let mut op = Ordered::new(&keys, &[], 1);
            let mut remaining = count;
            let mut buffer = vec![vec![]; 128];
            let mut result = Ok(None);
            for _ in 0..12 {
                result = op.pull(&keys, &mut buffer, |out| {
                    let n = remaining.min(out.len());
                    for dest in &mut out[..n] {
                        remaining -= 1;
                        *dest = vec![Scalar::Bytea(vec![remaining as u8])];
                    }
                    Ok(Some(n))
                });
                if !matches!(result, Ok(None)) {
                    break;
                }
            }
            assert_eq!(result.unwrap(), Some(1));
            assert_eq!(buffer[0], [Scalar::Bytea(vec![0])]);
            assert_eq!(matches!(op.sort, Sort::Merge(_)), count > MAX_ROWS);
        }
    }

    #[hegel::test]
    fn nullable_order_matches_partition_then_sort(tc: TestCase) {
        let descending = tc.draw(gs::booleans());
        let nulls_first = tc.draw(gs::booleans());
        let values = tc.draw(gs::vecs(gs::integers::<i8>()).max_size(64));
        let limit = usize::from(tc.draw(gs::integers::<u8>())) % 65;
        let mut numbers = vec![];
        let mut nulls = vec![];
        let mut source = vec![];
        for v in values {
            let x = if v % 4 == 0 {
                nulls.push(Scalar::Null);
                Scalar::Null
            } else {
                numbers.push(v);
                Scalar::Integer(v.into())
            };
            source.push(vec![x]);
        }
        numbers.sort();
        if descending {
            numbers.reverse();
        }
        let mut expected: Vec<_> = numbers
            .into_iter()
            .map(|n| Scalar::Integer(n.into()))
            .collect();
        if nulls_first {
            nulls.append(&mut expected);
            expected = nulls;
        } else {
            expected.extend(nulls);
        }
        expected.truncate(limit);
        let key = SortKey {
            fold_ascii: false,
            slot: 0,
            descending,
            nulls_first,
        };
        let mut op = Ordered::new(&[key], &[], limit);
        let mut buffer = vec![vec![]; 3];
        let mut actual = vec![];
        for _ in 0..50 {
            match op
                .pull(&[key], &mut buffer, |out| {
                    let n = source.len().min(out.len());
                    for row in &mut out[..n] {
                        *row = source.pop().unwrap();
                    }
                    Ok(Some(n))
                })
                .unwrap()
            {
                None => (),
                Some(0) => {
                    assert_eq!(actual, expected);
                    return;
                }
                Some(n) => actual.extend(buffer[..n].iter().map(|row| row[0].clone())),
            }
        }
        panic!("no EOF");
    }
}
