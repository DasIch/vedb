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

pub(super) struct Groups {
    key: usize,
    output: Vec<Output>,
    entries: Vec<Group>,
    remaining: usize,
}

impl Groups {
    pub(super) fn new(key: usize) -> Box<Self> {
        Box::new(Self {
            key,
            output: vec![],
            entries: vec![],
            remaining: KEY_BYTES,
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
                if self.entries.len() == LIMIT || charge > self.remaining {
                    return Err(error("54000", "group memory limit exceeded"));
                }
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

    pub(super) fn drain(
        &mut self,
        buffer: &mut [Row],
        budget: usize,
        zone: chrono_tz::Tz,
    ) -> Result<usize, Diagnostic> {
        let mut n = 0;
        for out in buffer.iter_mut().take(128) {
            let Some(group) = self.entries.pop() else {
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
