use crate::sql::{Mode, Query, Statement, parse};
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
        let key = |span: crate::sql::Span| {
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
                    crate::sql::relation_parts(&self.sql[child])
                        .1
                        .to_ascii_lowercase(),
                ));
            }
            Create(t, ..) | Range(t, ..) | Unlogged(t, ..) => {
                return Some(Action::Reserve(
                    None,
                    crate::sql::relation_parts(&self.sql[t])
                        .1
                        .to_ascii_lowercase(),
                ));
            }
            Access(a) => (
                a.table,
                if matches!(a.operation, crate::sql::Operation::Owner) {
                    Mode::AccessExclusive
                } else {
                    // Serialize ACL versions through transaction end while still
                    // allowing a revoke between a portal's Bind and Execute.
                    Mode::ShareUpdateExclusive
                },
                false,
            ),
            Alter(t, crate::sql::Alter::Type(..)) => {
                return Some(Action::Rewrite(key(t), self.probe()));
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
                return Some(Action::KeyShare(key(t), self.probe()));
            }
            Scan(Some(t), _) => (t, Mode::AccessShare, false),
            CopyFromTemp(t, _, s) => {
                return Some(Action::Copy {
                    target: key(t),
                    source: key(s),
                    probe: self.probe(),
                });
            }
            Update(t, ..) => {
                return Some(Action::Update(key(t), self.probe()));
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
        self.context.private_source = true;
        self
    }

    pub fn with_lock_grant(mut self) -> Self {
        self.context.granted = true;
        self
    }
}
