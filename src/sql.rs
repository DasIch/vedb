use std::ops::Range;
pub(crate) mod locking;
pub use locking::{Action, Mode};
mod query;
mod result;
pub(crate) use query::{Candidates, Phase};
pub use query::{Kind, Query};
pub use result::ResultSet;
pub use typed::SortKey;
#[derive(Debug)]
pub struct Diagnostic {
    pub code: &'static str,
    pub message: &'static str,
    pub position: usize,
}

pub(crate) type Span = Range<usize>;

pub(crate) struct Syntax {
    pub span: Span,
    pub statement: Statement,
}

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
mod scan;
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
                ("pid", Int4),
                ("usename", Text),
                ("state", Text),
                ("wait_event_type", Text),
                ("wait_event", Text),
                ("query", Text),
            ],
            Self::Locks => &[
                ("locktype", Text),
                ("vedb_relation", Text),
                ("pid", Int4),
                ("mode", Text),
                ("granted", Bool),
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Constraint {
    Primary,
    Unique,
    Ascii,
}

#[derive(Clone, Copy)]
pub(crate) enum CollationEdit {
    Upgrade,
    Validate,
    Revert,
}

pub(crate) enum Savepoint {
    Create(String),
    Release(String),
    Rollback(String),
}

pub(crate) enum Alter {
    Add(String, i32),
    Type(String, Type),
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum OnCommit {
    #[default]
    Preserve,
    Delete,
    Drop,
}

pub(crate) enum Statement {
    Unlogged(Span, Vec<Field>, Option<Constraint>),
    Temporary(Span, Vec<Field>, Option<Constraint>, OnCommit),
    CopyFromTemp(Span, Vec<Span>, Span),
    Alter(Span, Alter),
    Savepoint(Savepoint),
    Metadata(Box<typed::Metadata>),
    View(View, typed::Select),
    Database(Span, bool),
    Schema(Span),
    SearchPath(Option<String>),
    Access(Access),
    Lock(Span, Mode, bool),
    Blockers(u32),
    Timeout(u32, bool),
    Zone(Option<chrono_tz::Tz>, bool),
    ShowZone,
    ResetTimeout,
    ShowTimeout,
    HeapStats,
    AppliedIndex,
    LastCommit,
    Begin(bool),
    Commit,
    Rollback,
    Partition(Span, Span, i64, i64),
    Range(Span, Vec<Field>, Option<Constraint>),
    Create(Span, Vec<Field>, Option<Sequence>, Option<Constraint>),
    Sequence(String, bool),
    Rename(Span, Span),
    Collation(Span, CollationEdit),
    Drop(Span),
    Update(Span, typed::Update),
    Insert(Span, Vec<Span>, Vec<typed::Expr>),
    Join(Box<typed::Join>),
    Scan(Option<Span>, typed::Select),
    Empty,
    Parameter(Span, bool),
    Scalar(expression::Expression),
    Setting(&'static str, &'static str),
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
            Statement::SearchPath(Some(if path == ["default"] {
                "public".into()
            } else {
                path.concat()
            }))
        }
        ["reset", "search_path"] => Statement::SearchPath(None),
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
        ["show", "standard_conforming_strings"] => {
            Statement::Setting("standard_conforming_strings", "on")
        }
        ["show", "client_encoding"] => Statement::Setting("client_encoding", "UTF8"),
        ["show", "server_encoding"] => Statement::Setting("server_encoding", "UTF8"),
        ["show", "vedb_applied_index"] => Statement::AppliedIndex,
        ["begin", "transaction" | "work", modes @ ..]
        | ["start", "transaction", modes @ ..]
        | ["begin", modes @ ..] => match modes {
            [] | ["isolation", "level", "read", "committed" | "uncommitted"] => {
                Statement::Begin(false)
            }
            ["isolation", "level", "repeatable", "read"] => Statement::Begin(true),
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
        ["savepoint", s] if typed::identifier(s) => {
            Statement::Savepoint(Savepoint::Create(s.to_string()))
        }
        ["release", s] | ["release", "savepoint", s] if typed::identifier(s) => {
            Statement::Savepoint(Savepoint::Release(s.to_string()))
        }
        ["rollback", "to", s]
        | ["rollback", "to", "savepoint", s]
        | ["rollback", "transaction" | "work", "to", s]
        | ["rollback", "transaction" | "work", "to", "savepoint", s]
            if typed::identifier(s) =>
        {
            Statement::Savepoint(Savepoint::Rollback(s.to_string()))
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
        | ["insert", "into", ..] => typed::parse(sql, &tokens, &spans, boundary)?,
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
        ["select", ..]
            if tokens.iter().enumerate().any(|(i, t)| {
                numeric::literal(t)
                    || (t.starts_with('"') && tokens.get(i + 1) == Some(&"("))
                    || matches!(*t, "round" | "abs" | "generate_series")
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
            typed::parse(sql, &tokens, &spans, boundary)?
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
