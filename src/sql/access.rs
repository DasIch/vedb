use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rights(u8);

impl Rights {
    pub const NONE: Self = Self(0);
    pub const SELECT: Self = Self(1);
    pub const INSERT: Self = Self(2);
    // ALL includes the additional privileges that authorize strong LOCK modes.
    pub const LOCK: Self = Self(4);
    pub const ALL: Self = Self(7);

    pub fn includes(self, right: Self) -> bool {
        self.0 & right.0 == right.0
    }

    pub fn union(self, rights: Self) -> Self {
        Self(self.0 | rights.0)
    }

    pub fn without(self, rights: Self) -> Self {
        Self(self.0 & !rights.0)
    }

    pub fn bits(self) -> u8 {
        self.0
    }

    pub fn decode(bits: u8) -> Option<Self> {
        matches!(bits, 1..=3 | 7).then_some(Self(bits))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Owner,
    Grant(Rights),
    Revoke(Rights),
}

pub(crate) struct Access {
    pub table: Span,
    pub operation: Operation,
    // None denotes the PUBLIC pseudo-role.
    pub role: Option<String>,
}

pub(super) fn parse(sql: &str, tokens: &[&str], spans: &[Span]) -> Option<Statement> {
    let (table, operation) = match tokens {
        ["alter", "table", _, "owner", "to", _] => (2, Operation::Owner),
        [verb @ ("grant" | "revoke"), tail @ ..] => {
            let on = tail.iter().position(|t| *t == "on")?;
            let rights = match &tail[..on] {
                ["select"] => Rights::SELECT,
                ["insert"] => Rights::INSERT,
                ["select", ",", "insert"] | ["insert", ",", "select"] => {
                    Rights::SELECT.union(Rights::INSERT)
                }
                ["all"] | ["all", "privileges"] => Rights::ALL,
                _ => return None,
            };
            let rest = &tail[on + 1..];
            let [_, prep, _] = rest.strip_prefix(&["table"]).unwrap_or(rest) else {
                return None;
            };
            let op = match (*verb, *prep) {
                ("grant", "to") => Operation::Grant(rights),
                ("revoke", "from") => Operation::Revoke(rights),
                _ => return None,
            };
            (tokens.len() - 3, op)
        }
        _ => return None,
    };
    let table = spans[table].clone();
    if sql[table.clone()].len() > 63
        || !sql.as_bytes()[table.start].is_ascii_alphabetic()
        || !sql[table.clone()].is_ascii()
    {
        return None;
    }
    let raw = &sql[spans.last()?.clone()];
    // Never redirect a special role specification to a login of that name.
    let spelling = *tokens.last()?;
    if matches!(
        spelling,
        "current_user" | "session_user" | "current_role" | "user"
    ) || (spelling == "public" && matches!(operation, Operation::Owner))
    {
        return None;
    }
    let role = if spelling == "public" {
        None
    } else {
        let name = if raw.starts_with('"') {
            raw[1..raw.len() - 1].replace("\"\"", "\"")
        } else if raw.starts_with(|c: char| c.is_alphabetic() || c == '_') {
            raw.to_ascii_lowercase()
        } else {
            return None;
        };
        if name.len() > 63 {
            return None;
        }
        Some(name)
    };
    Some(Statement::Access(Access {
        table,
        operation,
        role,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn supported_role_spellings_and_statement_shapes() {
        for (sql, name) in [
            ("grant insert, select on t to Reader", "reader"),
            ("revoke all privileges on table t from \"Reader\"", "Reader"),
            ("alter table t owner to \"A\"\"B\"", "A\"B"),
        ] {
            let (query, kind, _) = Query::prepare(sql, None).unwrap();
            assert!(kind == Kind::Ddl);
            assert_eq!(query.target_role().as_deref(), Some(name));
        }
        for sql in [
            "grant insert on t from app",
            "revoke insert on t to app",
            "grant update on t to app",
            "grant select on t to a,b",
            "grant select on t to 7",
            "grant all on 5 to app",
            "grant all on t to app with grant option",
            "alter table t owner",
            "alter table t owner to public",
            "grant all on t to current_user",
        ] {
            assert!(Query::prepare(sql, None).is_err());
        }
    }
}
