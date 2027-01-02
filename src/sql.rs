use std::ops::Range;
pub(crate) mod locking;
pub use crate::execution::Action;
mod parameters;
pub(crate) mod settings;
pub use crate::execution::{Kind, Query, ResultSet};
pub use locking::Mode;
pub(crate) use parameters::{Parameters, Phase};
pub use typed::SortKey;
#[derive(Debug)]
pub struct Diagnostic {
    pub code: &'static str,
    pub message: &'static str,
    pub position: usize,
}

pub(crate) type Span = Range<usize>;
pub(crate) const DEFAULT_SEARCH_PATH: &str = "$user,public";

mod syntax;
pub(crate) use syntax::{
    Alter, CollationEdit, Constraint, Isolation, OnCommit, Savepoint, SearchPath, Statement, Syntax,
};

pub(crate) fn int4(sql: &str, span: Span) -> Result<i32, Diagnostic> {
    let literal = &sql[span.clone()];
    let value = match literal.strip_prefix('-') {
        Some(digits) => digits
            .trim_start()
            .parse::<i64>()
            .ok()
            .and_then(|n| n.checked_neg())
            .and_then(|n| n.try_into().ok()),
        None => literal.parse().ok(),
    };
    value.ok_or_else(|| {
        diagnostic(
            sql,
            &span,
            "0A000",
            "integer literals larger than int4 are unsupported",
        )
    })
}

pub(crate) fn diagnostic(
    sql: &str,
    span: &Span,
    code: &'static str,
    message: &'static str,
) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: sql[..span.start].chars().count() + 1,
    }
}

mod access;
mod expression;
pub(crate) use access::{Access, Operation, Rights};
pub(crate) mod scan;
mod sequence;
pub(crate) use sequence::Sequence;
pub mod simple;
mod temporal;
pub(crate) use expression::Value;

#[derive(Clone, Copy)]
pub enum View {
    Activity,
    Locks,
}

impl View {
    pub(crate) fn fields(self) -> Vec<Field> {
        use Type::*;
        let source = match self {
            Self::Activity => "pg_stat_activity",
            Self::Locks => "pg_locks",
        };
        let columns: &[(&str, Type)] = match self {
            Self::Activity => &[
                ("datid", Oid),
                ("datname", Name),
                ("pid", Int4),
                ("leader_pid", Int4),
                ("usesysid", Oid),
                ("usename", Name),
                ("application_name", Text),
                ("client_addr", Inet),
                ("client_hostname", Text),
                ("client_port", Int4),
                ("backend_start", Timestamptz),
                ("xact_start", Timestamptz),
                ("query_start", Timestamptz),
                ("state_change", Timestamptz),
                ("wait_event_type", Text),
                ("wait_event", Text),
                ("state", Text),
                ("backend_xid", Xid),
                ("backend_xmin", Xid),
                ("query_id", Int8),
                ("query", Text),
                ("backend_type", Text),
            ],
            Self::Locks => &[
                ("locktype", Text),
                ("database", Oid),
                ("relation", Oid),
                ("page", Int4),
                ("tuple", Int2),
                ("virtualxid", Text),
                ("transactionid", Xid),
                ("classid", Oid),
                ("objid", Oid),
                ("objsubid", Int2),
                ("virtualtransaction", Text),
                ("pid", Int4),
                ("mode", Text),
                ("granted", Bool),
                ("fastpath", Bool),
                ("waitstart", Timestamptz),
                ("vedb_relation", Text),
            ],
        };
        columns
            .iter()
            .map(|&(name, ty)| Field {
                name: format!("{source}.{name}"),
                ty,
            })
            .collect()
    }
}

// Input is a parsed relation span. Preserve the identifier tokens and
// discard whitespace and comments, including dots inside comments.
pub(crate) fn relation_parts(text: &str) -> (Option<&str>, &str) {
    if !text.contains('.') {
        return (None, text);
    }
    let tokens = scan::tokens(text).expect("parsed relation");
    (Some(&text[tokens[0].clone()]), &text[tokens[2].clone()])
}

pub(crate) fn parse(sql: &str) -> Result<Syntax, Diagnostic> {
    parse_with_types(sql, &[])
}

pub(crate) fn parse_with_types(sql: &str, declared: &[Option<Type>]) -> Result<Syntax, Diagnostic> {
    let lower = sql.to_ascii_lowercase();
    let mut spans = scan::tokens(sql)?;
    let mut boundary = sql.len();
    if let Some(end) = spans.iter().position(|r| &sql[r.clone()] == ";") {
        if let Some(next) = spans.get(end + 1) {
            return Err(diagnostic(
                sql,
                next,
                "0A000",
                "multiple statements unsupported",
            ));
        }
        boundary = spans.pop().unwrap().start;
    }
    let tokens: Vec<_> = spans.iter().map(|r| &lower[r.clone()]).collect();
    let span = spans
        .first()
        .map_or(0..0, |first| first.start..spans.last().unwrap().end);
    let at = |i: usize| spans[i].clone();
    let name = |s: &str| s.len() <= 63 && s.is_ascii() && s.as_bytes()[0].is_ascii_alphabetic();
    let unsupported = |r: &Span| diagnostic(sql, r, "0A000", "unsupported SQL statement");
    let missing_value = || {
        diagnostic(
            sql,
            &(boundary..boundary),
            "42601",
            "unexpected end of statement",
        )
    };
    let savepoint = || {
        let i = tokens.len() - 1;
        let token = tokens[i];
        if token.starts_with('"') {
            let raw = &sql[at(i)];
            let name = raw[1..raw.len() - 1].replace("\"\"", "\"");
            if name.len() <= 63 {
                return Ok(name);
            }
        } else if typed::identifier(token)
            || (token.starts_with('_') && token.len() <= 63 && token.is_ascii())
        {
            return Ok(token.to_owned());
        }
        Err(unsupported(&span))
    };
    let statement = match tokens.as_slice() {
        ["lock", "table", table, tail @ ..] if name(table) => {
            let mode = tail.strip_suffix(&["nowait"]).unwrap_or(tail);
            Statement::Lock(
                at(2),
                Mode::parse(mode).ok_or_else(|| unsupported(&span))?,
                tail.len() != mode.len(),
            )
        }
        ["select", "vedb_blocking_pids", "(", pid, ")"] => {
            Statement::Blockers(pid.parse().map_err(|_| unsupported(&span))?)
        }
        ["create", "schema", s] if typed::identifier(s) => Statement::Schema(at(2)),
        ["set", "search_path", "=" | "to", "''"]
        | ["set", "session", "search_path", "=" | "to", "''"] => {
            Statement::SearchPath(SearchPath::Set(String::new()))
        }
        ["set", "search_path", "=" | "to", path @ ..]
        | ["set", "session", "search_path", "=" | "to", path @ ..] => {
            if path.len() % 2 == 0
                || !path.iter().enumerate().all(|(i, name)| {
                    if i % 2 == 0 {
                        typed::identifier(name)
                    } else {
                        *name == ","
                    }
                })
            {
                return Err(diagnostic(sql, &span, "42601", "invalid search path"));
            }
            Statement::SearchPath(SearchPath::Set(if path == ["default"] {
                DEFAULT_SEARCH_PATH.into()
            } else {
                path.concat()
            }))
        }
        ["reset", "search_path"] => Statement::SearchPath(SearchPath::Reset),
        // Keep the text argument distinct from SQL tokens. In particular,
        // an empty path must never resolve an unqualified public relation.
        [
            "select",
            "pg_catalog",
            ".",
            "set_config",
            "(",
            "'search_path'",
            ",",
            value,
            ",",
            tail @ ..,
        ] if scan::is_text(value) => {
            match tail {
                ["false", ")"] => (),
                [] | ["false"] => return Err(missing_value()),
                [")"] => return Err(diagnostic(sql, &at(9), "42601", "missing argument")),
                _ => return Err(unsupported(&span)),
            }
            let path = scan::text(&sql[at(7)]);
            if !path.is_empty() && !typed::identifier(&path) {
                return Err(unsupported(&span));
            }
            Statement::SearchPath(SearchPath::SetConfig(path))
        }
        ["show", "transaction", "isolation", "level"] | ["show", "transaction_isolation"] => {
            Statement::ShowIsolation
        }
        ["show", "timezone"] | ["show", "time", "zone"] => Statement::ShowZone,
        ["reset", "timezone"] => Statement::Zone(None, false),
        ["set", "time", "zone", value]
        | ["set", "timezone", "=" | "to", value]
        | ["set", "session" | "local", "time", "zone", value]
        | ["set", "session" | "local", "timezone", "=" | "to", value] => {
            let value = if *value == "default" {
                "utc".to_owned()
            } else if value.starts_with('\'') {
                scan::text(value)
            } else {
                value.to_string()
            };
            let zone = temporal::zone(&value)
                .ok_or_else(|| diagnostic(sql, &span, "22023", "invalid value for TimeZone"))?;
            Statement::Zone(Some(zone), tokens[1] == "local")
        }
        ["show", "lock_timeout"] => Statement::ShowTimeout,
        ["reset", "lock_timeout"] => Statement::ResetTimeout,
        ["set", "lock_timeout", "=" | "to", "-", _] => {
            return Err(diagnostic(
                sql,
                &span,
                "22023",
                "invalid value for lock_timeout",
            ));
        }
        ["set", "lock_timeout", "=" | "to", value]
        | [
            "set",
            "local" | "session",
            "lock_timeout",
            "=" | "to",
            value,
        ] => {
            let ms = locking::timeout(value)
                .ok_or_else(|| diagnostic(sql, &span, "22023", "invalid value for lock_timeout"))?;
            Statement::Timeout(ms, tokens[1] == "local")
        }
        ["show", "vedb_heap"] => Statement::HeapStats,
        ["show", "vedb_last_commit"] => Statement::LastCommit,
        [] => Statement::Empty,
        ["show", key] if let Some(key) = settings::Key::find(key) => Statement::ShowParameter(key),
        ["reset", key] if let Some(key) = settings::Key::find(key) => {
            Statement::SetParameter(key.reset())
        }
        ["set", key, "=" | "to", tail @ ..] | ["set", "session", key, "=" | "to", tail @ ..]
            if let Some(key) = settings::Key::find(key) =>
        {
            let value = match tail {
                [] => return Err(missing_value()),
                [")"] => {
                    return Err(diagnostic(
                        sql,
                        &at(tokens.len() - 1),
                        "42601",
                        "missing setting value",
                    ));
                }
                [value] => *value,
                ["+" | "-", ..] | [_, ",", ..] => return Err(unsupported(&span)),
                _ => {
                    return Err(diagnostic(
                        sql,
                        &at(tokens.len() - tail.len() + 1),
                        "42601",
                        "unexpected token after setting",
                    ));
                }
            };
            let original = &sql[at(tokens.len() - 1)];
            Statement::SetParameter(
                key.change(value, original)
                    .ok_or_else(|| unsupported(&span))?,
            )
        }
        ["show", "wal_level"] => Statement::Setting("wal_level", "replica"),
        ["show", "server_encoding"] => Statement::Setting("server_encoding", "UTF8"),
        ["show", "vedb_applied_index"] => Statement::AppliedIndex,
        ["begin", "transaction" | "work", modes @ ..]
        | ["start", "transaction", modes @ ..]
        | ["begin", modes @ ..] => match modes {
            [] | ["isolation", "level", "read", "committed"] => {
                Statement::Begin(Isolation::ReadCommitted)
            }
            ["isolation", "level", "read", "uncommitted"] => {
                Statement::Begin(Isolation::ReadUncommitted)
            }
            ["isolation", "level", "repeatable", "read"] => {
                Statement::Begin(Isolation::RepeatableRead)
            }
            _ => return Err(unsupported(&span)),
        },
        ["prepare", "transaction", ..] => {
            return Err(diagnostic(
                sql,
                &span,
                "0A000",
                "prepared transactions are not supported",
            ));
        }
        ["savepoint", _] => Statement::Savepoint(Savepoint::Create(savepoint()?)),
        ["release", _] | ["release", "savepoint", _] => {
            Statement::Savepoint(Savepoint::Release(savepoint()?))
        }
        ["rollback", "to", _]
        | ["rollback", "to", "savepoint", _]
        | ["rollback", "transaction" | "work", "to", _]
        | ["rollback", "transaction" | "work", "to", "savepoint", _] => {
            Statement::Savepoint(Savepoint::Rollback(savepoint()?))
        }
        ["commit"] | ["commit", "transaction" | "work"] => Statement::Commit,
        ["rollback"] | ["rollback", "transaction" | "work"] => Statement::Rollback,
        ["select", function @ ("nextval" | "currval"), "(", name, ")"]
            if name.starts_with('\'') =>
        {
            let name = scan::text(name);
            if !typed::identifier(&name) {
                return Err(unsupported(&span));
            }
            Statement::Sequence(name, *function == "nextval")
        }
        ["explain", "analyze", "select", ..]
        | ["update", ..]
        | ["delete", ..]
        | [
            "create",
            "table" | "sequence" | "unlogged" | "temp" | "temporary",
            ..,
        ]
        | ["insert", "into", ..] => typed::parse(sql, &tokens, &spans, boundary, declared)?,
        [
            "alter",
            "table",
            t,
            op @ ("upgrade" | "validate" | "revert"),
            "collation",
        ] if name(t) => Statement::Collation(
            at(2),
            match *op {
                "upgrade" => CollationEdit::Upgrade,
                "validate" => CollationEdit::Validate,
                _ => CollationEdit::Revert,
            },
        ),
        ["alter", "table", t, "rename", "to", new] if name(t) && name(new) => {
            Statement::Rename(at(2), at(5))
        }
        ["alter", "table", schema, ".", t, "rename", "to", new]
            if name(schema) && name(t) && name(new) =>
        {
            Statement::Rename(at(2).start..at(4).end, at(7))
        }
        ["alter", "table", t, tail @ ..]
            if typed::identifier(t)
                && matches!(tail, ["add" | "alter", ..] | [".", _, "add" | "alter", ..]) =>
        {
            let (table, tail) = match tail {
                [".", name, tail @ ..] if typed::identifier(name) => (at(2).start..at(4).end, tail),
                _ => (at(2), tail),
            };
            let op = match tail {
                [
                    "add",
                    "column",
                    c,
                    "integer" | "int" | "int4",
                    "default",
                    value @ ..,
                ]
                | ["add", c, "integer" | "int" | "int4", "default", value @ ..]
                    if typed::identifier(c)
                        && matches!(value, [_] | ["-", _])
                        && value.last().unwrap().bytes().all(|b| b.is_ascii_digit()) =>
                {
                    let start = at(tokens.len() - value.len()).start;
                    Alter::Add(c.to_string(), int4(sql, start..span.end)?)
                }
                ["alter", "column", c, "type", ty] | ["alter", c, "type", ty]
                    if typed::identifier(c) =>
                {
                    Alter::Type(
                        c.to_string(),
                        match *ty {
                            "smallint" | "int2" => Type::Int2,
                            "int" | "integer" | "int4" => Type::Int4,
                            "bigint" | "int8" => Type::Int8,
                            _ => return Err(unsupported(&span)),
                        },
                    )
                }
                _ => return Err(unsupported(&span)),
            };
            Statement::Alter(table, op)
        }
        ["grant" | "revoke" | "alter", ..] => {
            access::parse(sql, &tokens, &spans).ok_or_else(|| unsupported(&span))?
        }
        ["create" | "drop", "database", t] if typed::identifier(t) => {
            Statement::Database(at(2), tokens[0] == "create")
        }
        ["drop", "table", s, ".", t] if typed::identifier(s) && typed::identifier(t) => {
            Statement::Drop(at(2).start..at(4).end)
        }
        ["drop", "table", t] if name(t) => Statement::Drop(at(2)),
        ["select", "$1"] => Statement::Parameter(at(1), false),
        ["select", "$1", ":", ":", "int" | "integer" | "int4"] if at(2).end == at(3).start => {
            Statement::Parameter(at(1), true)
        }
        ["select", _, ".", name, ..] | ["select", name, ..]
            if typed::Source::session_name(name) =>
        {
            typed::parse(sql, &tokens, &spans, boundary, declared)?
        }
        ["select", ..]
            if tokens.iter().enumerate().any(|(i, t)| {
                numeric::literal(t)
                    || (t.starts_with('"') && tokens.get(i + 1) == Some(&"("))
                    || matches!(
                        *t,
                        "array"
                            | "bool_and"
                            | "unnest"
                            | "array_agg"
                            | "json_build_object"
                            | "round"
                            | "abs"
                            | "generate_series"
                            | "pg_type_is_visible"
                            | "current_schemas"
                            | "format_type"
                            | "pg_get_indexdef"
                            | "pg_get_constraintdef"
                            | "pg_get_serial_sequence"
                            | "to_regtype"
                            | "to_regclass"
                            | "pg_current_xact_id"
                            | "pg_current_wal_lsn"
                            | "pg_last_wal_receive_lsn"
                            | "pg_table_is_visible"
                            | "pg_get_expr"
                            | "array_upper"
                            | "array_lower"
                    )
                    || matches!(
                        *t,
                        "from"
                            | "for"
                            | "null"
                            | "true"
                            | "false"
                            | "where"
                            | "order"
                            | "limit"
                            | "cast"
                            | "timestamp"
                            | "timestamptz"
                            | ":"
                            | ","
                            | "is"
                            | "and"
                            | "or"
                            | "not"
                            | "="
                            | "<"
                            | ">"
                    )
            }) =>
        {
            typed::parse(sql, &tokens, &spans, boundary, declared)?
        }
        ["select", ..] => Statement::Scalar(expression::parse(sql, &spans[1..], boundary)?),
        _ => return Err(unsupported(&span)),
    };
    Ok(Syntax { span, statement })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn constant(sql: &str) -> Result<impl Iterator<Item = i32>, Diagnostic> {
        let value = match parse(sql)?.statement {
            Statement::Empty => None,
            Statement::Scalar(expr) => match expr.evaluate(sql, false)?.0 {
                Value::Int(n) => Some(n),
                _ => panic!(),
            },
            _ => panic!(),
        };
        Ok(value.into_iter())
    }

    #[test]
    fn insert_spans_slice_original_sql() {
        let sql = "  InSeRt INTO T (Col) VALUES (- 2147483648); ";
        let syntax = parse(sql).unwrap();
        assert_eq!(
            &sql[syntax.span],
            "InSeRt INTO T (Col) VALUES (- 2147483648)"
        );
        let Statement::Insert(table, columns, values) = syntax.statement else {
            panic!()
        };
        assert_eq!(&sql[table], "T");
        assert_eq!(&sql[columns[0].clone()], "Col");
        assert!(matches!(
            values.as_slice(),
            [typed::Expr::Literal(Scalar::Integer(-2147483648), _)]
        ));
    }

    #[test]
    fn diagnostic_counts_characters_before_span() {
        let sql = "π abc";
        assert_eq!(
            diagnostic(sql, &(3..6), "42703", "unknown column").position,
            3
        );
    }

    #[test]
    fn constants() {
        for (sql, expected) in [
            ("SELECT 1", 1),
            (" sElEcT\t0042 ;\n", 42),
            ("select 2147483647", i32::MAX),
        ] {
            assert!(constant(sql).unwrap().eq([expected]));
        }
        assert!(constant(" ; ").unwrap().next().is_none());
    }

    #[test]
    fn rejects_whole_query_before_returning_rows() {
        for (sql, position) in [
            ("select1", 1),
            ("SELECT 1+)", 10),
            ("SELECT 1; SELECT 2", 11),
            ("SELECT 1;;", 10),
            ("SELECT π", 8),
            ("SELECT", 7),
        ] {
            assert_eq!(constant(sql).err().unwrap().position, position);
        }
    }
}

mod numeric;
mod types;
pub use types::{Field, Row, Scalar, Type};
pub(crate) mod typed;

#[test]
fn discovery_preserves_scalar_and_catalog_syntax() {
    assert!(matches!(
        parse("select 1 + 2").unwrap().statement,
        Statement::Scalar(_)
    ));
    assert!(matches!(
        parse("select to_regclass('pg_class')").unwrap().statement,
        Statement::Metadata(_)
    ));
    assert_eq!(
        Query::prepare_typed("select pg_get_expr($1,$2)", &[194, 26])
            .unwrap()
            .0
            .catalog_types(),
        Some(vec![194, 26])
    );
    assert_eq!(
        Query::prepare_typed("select pg_get_expr($1,$2)", &[25, 26])
            .err()
            .unwrap()
            .code,
        "42883"
    );
}
