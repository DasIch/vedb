use super::{Query, Statement, parse};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    AccessShare,
    RowShare,
    RowExclusive,
    ShareUpdateExclusive,
    Share,
    ShareRowExclusive,
    Exclusive,
    AccessExclusive,
}

impl Mode {
    pub(super) fn parse(words: &[&str]) -> Option<Self> {
        use Mode::*;
        Some(match words {
            [] | ["in", "access", "exclusive", "mode"] => AccessExclusive,
            ["in", "access", "share", "mode"] => AccessShare,
            ["in", "row", "share", "mode"] => RowShare,
            ["in", "row", "exclusive", "mode"] => RowExclusive,
            ["in", "share", "update", "exclusive", "mode"] => ShareUpdateExclusive,
            ["in", "share", "mode"] => Share,
            ["in", "share", "row", "exclusive", "mode"] => ShareRowExclusive,
            ["in", "exclusive", "mode"] => Exclusive,
            _ => return None,
        })
    }

    pub fn conflicts(self, other: Self) -> bool {
        use Mode::*;
        match (self, other) {
            (AccessExclusive, _) | (_, AccessExclusive) => true,
            (AccessShare, _) | (_, AccessShare) => false,
            (Exclusive, _) | (_, Exclusive) => true,
            (RowShare, _) | (_, RowShare) => false,
            (ShareRowExclusive, _) | (_, ShareRowExclusive) => true,
            (Share, Share) => false,
            (Share, _) | (_, Share) => true,
            (ShareUpdateExclusive, ShareUpdateExclusive) => true,
            _ => false,
        }
    }
}

pub enum Action {
    Join(Vec<String>),
    Rewrite(String, Query),
    Update(String, Query),
    Copy {
        target: String,
        source: String,
        probe: Query,
    },
    KeyShare(String, Query),
    Acquire(String, Mode, bool),
    Reserve(Option<String>, String),
    Blockers(u32),
}

impl Query {
    /// Admission precedes snapshot selection. Catalog validation still runs
    /// through the ordinary statement gate after any wait.
    pub fn lock_action(&self, explicit_transaction: bool) -> Option<Action> {
        use Statement::*;
        // Retain qualifiers for private destination checks. Reservations
        // still serialize competing creators by basename.
        let key = |span: super::Span| {
            let (schema, name) = crate::sql::relation_parts(&self.sql[span]);
            match schema {
                Some(s) => format!("{s}.{name}").to_ascii_lowercase(),
                None => name.to_ascii_lowercase(),
            }
        };
        let (table, mode, nowait) = match parse(&self.sql).ok()?.statement {
            Create(t, ..) if key(t.clone()).starts_with("pg_temp.") => return None,
            // Reserve a new spelling separately. Another session looking
            // up an uncommitted CREATE or rename target sees undefined_table.
            Schema(s) => return Some(Action::Reserve(None, format!(".{}", key(s)))),
            Partition(child, parent, ..) => {
                return Some(Action::Reserve(
                    Some(key(parent)),
                    super::relation_parts(&self.sql[child])
                        .1
                        .to_ascii_lowercase(),
                ));
            }
            Create(t, ..) | Range(t, ..) | Unlogged(t, ..) => {
                return Some(Action::Reserve(
                    None,
                    super::relation_parts(&self.sql[t]).1.to_ascii_lowercase(),
                ));
            }
            Access(a) => (
                a.table,
                if matches!(a.operation, super::Operation::Owner) {
                    Mode::AccessExclusive
                } else {
                    // Serialize ACL versions through transaction end while still
                    // allowing a revoke between a portal's Bind and Execute.
                    Mode::ShareUpdateExclusive
                },
                false,
            ),
            Alter(t, super::Alter::Type(..)) => {
                return Some(Action::Rewrite(
                    key(t),
                    Self {
                        probe: true,
                        ..self.clone()
                    },
                ));
            }
            Alter(t, _) | Drop(t) | Collation(t, _) => (t, Mode::AccessExclusive, false),
            Rename(t, new) => {
                return Some(Action::Reserve(
                    Some(key(t)),
                    self.sql[new].to_ascii_lowercase(),
                ));
            }
            Join(join) => {
                return Some(Action::Join(join.tables.into_iter().map(key).collect()));
            }
            Scan(Some(t), select) if select.key_share => {
                return Some(Action::KeyShare(
                    key(t),
                    Self {
                        probe: true,
                        ..self.clone()
                    },
                ));
            }
            Scan(Some(t), _) => (t, Mode::AccessShare, false),
            CopyFromTemp(t, _, s) => {
                return Some(Action::Copy {
                    target: key(t),
                    source: key(s),
                    probe: Self {
                        probe: true,
                        ..self.clone()
                    },
                });
            }
            Update(t, ..) => {
                return Some(Action::Update(
                    key(t),
                    Self {
                        probe: true,
                        ..self.clone()
                    },
                ));
            }
            Insert(t, ..) => (t, Mode::RowExclusive, false),
            Lock(t, m, n) if explicit_transaction => (t, m, n),
            Blockers(pid) => return Some(Action::Blockers(pid)),
            _ => return None,
        };
        Some(Action::Acquire(key(table), mode, nowait))
    }

    /// Keep a private source private across waits for the destination.
    pub fn with_private_source(mut self) -> Self {
        self.private_source = true;
        self
    }

    pub fn with_lock_grant(mut self) -> Self {
        self.granted = true;
        self
    }
}

pub(super) fn timeout(value: &str) -> Option<u32> {
    let value = value
        .strip_prefix('\'')
        .and_then(|v| v.strip_suffix('\''))
        .unwrap_or(value)
        .trim();
    if value == "default" {
        return Some(0);
    }
    let split = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let multiplier = match value[split..].trim_start() {
        "" | "ms" => 1,
        "s" => 1000,
        "min" => 60000,
        "h" => 3600000,
        "d" => 86400000,
        _ => return None,
    };
    value[..split]
        .parse::<u32>()
        .ok()?
        .checked_mul(multiplier)
        .filter(|n| *n <= i32::MAX as u32)
}

pub(crate) fn display(ms: u32) -> String {
    if ms == 0 {
        return "0".into();
    }
    for (unit, suffix) in [(86400000, "d"), (3600000, "h"), (60000, "min"), (1000, "s")] {
        if ms.is_multiple_of(unit) {
            return format!("{}{suffix}", ms / unit);
        }
    }
    format!("{ms}ms")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn units_and_range() {
        for unit in ["1d", "1h", "1min", "1s", "1ms", "0"] {
            assert_eq!(display(timeout(unit).unwrap()), unit);
        }
        for value in ["2147483648", "-1", "25d", "1year", ""] {
            assert_eq!(timeout(value), None);
        }
        assert_eq!(timeout("default"), Some(0));
    }
    #[test]
    fn symmetric_modes() {
        let modes = [
            "access share",
            "row share",
            "row exclusive",
            "share update exclusive",
            "share",
            "share row exclusive",
            "exclusive",
            "access exclusive",
        ]
        .map(|m| {
            let query = Query::from(&format!("LOCK TABLE a IN {m} MODE"));
            let Some(Action::Acquire(_, mode, false)) = query.lock_action(true) else {
                panic!()
            };
            mode
        });
        for left in modes {
            for right in modes {
                assert_eq!(left.conflicts(right), right.conflicts(left));
            }
        }
        assert!(parse("LOCK TABLE a IN made_up MODE").is_err());
    }
}
