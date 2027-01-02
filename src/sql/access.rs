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
    // Keep the entire relation span for lock admission and name resolution.
    let relation = |parts: &[&str], start: usize| match parts {
        [name] if typed::identifier(name) => Some(spans[start].clone()),
        [schema, ".", name] if typed::identifier(schema) && typed::identifier(name) => {
            let qualified = &spans[start..];
            Some(qualified[0].start..qualified[2].end)
        }
        _ => None,
    };
    let (table, operation) = match tokens {
        ["alter", "table", parts @ .., "owner", "to", _] => (relation(parts, 2)?, Operation::Owner),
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
            let [parts @ .., prep, _] = rest.strip_prefix(&["table"]).unwrap_or(rest) else {
                return None;
            };
            let op = match (*verb, *prep) {
                ("grant", "to") => Operation::Grant(rights),
                ("revoke", "from") => Operation::Revoke(rights),
                _ => return None,
            };
            (relation(parts, tokens.len() - parts.len() - 2)?, op)
        }
        _ => return None,
    };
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
    fn qualified_access_uses_the_same_relation_for_locking_and_binding() {
        for sql in [
            "ALTER TABLE Stock.item OWNER TO app",
            "GRANT SELECT ON TABLE stock /* . */ . Item TO app",
            "GRANT INSERT ON stock.item TO app",
            "REVOKE INSERT ON stock.item FROM app",
        ] {
            let Statement::Access(access) = parse_with_types(sql, &[]).unwrap().statement else {
                panic!("expected access statement");
            };
            assert_eq!(
                access.table.end,
                sql.to_ascii_lowercase().find("item").unwrap() + "item".len()
            );
            let lower = sql.to_ascii_lowercase();
            assert_eq!(
                relation_parts(&lower[access.table]),
                (Some("stock"), "item")
            );
            let (query, _, _) = Query::prepare(sql, None).unwrap();
            assert!(
                matches!(query.lock_action(false), Some(Action::Acquire(name, _, _)) if name == "stock.item")
            );
        }
    }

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
            "alter table 5.t owner to app",
            "alter table s.7 owner to app",
            "grant select on s . 8 to app",
            "grant select on a.b.c to app",
            "grant select on table to app",
            "alter table t owner to public",
            "grant all on t to current_user",
        ] {
            assert!(Query::prepare(sql, None).is_err());
        }
    }
}
