use std::{ops::Range, sync::Arc};

/// Dispatch the same SQL through the ordinary admission and quorum gates.
/// Parameters travel as typed values, never as interpolated SQL.
#[derive(Clone)]
pub struct Query {
    pub(crate) sql: Arc<str>,
    pub(crate) phase: Phase,
}

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    Simple,
    Describe,
    Execute(Option<i32>),
}

impl<T: AsRef<str> + ?Sized> From<&T> for Query {
    fn from(sql: &T) -> Self {
        Self {
            sql: sql.as_ref().into(),
            phase: Phase::Simple,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Read,
    Insert,
    Begin,
    End,
    Empty,
}

impl Query {
    /// Check the admitted parameter signature before catalog resolution.
    pub fn prepare(sql: &str, oid: Option<u32>) -> Result<(Self, Kind, bool), Diagnostic> {
        let syntax = parse(sql)?;
        let error = |message| diagnostic(sql, &syntax.span, "0A000", message);
        if !matches!(oid, None | Some(0 | 23)) {
            return Err(error("only int4 parameters are supported"));
        }
        let cast = matches!(syntax.statement, Statement::Parameter(_, true));
        let (kind, slot) = match syntax.statement {
            Statement::Begin => (Kind::Begin, None),
            Statement::Commit | Statement::Rollback => (Kind::End, None),
            Statement::Scan(..)
            | Statement::HeapStats
            | Statement::LastCommit
            | Statement::AppliedIndex => (Kind::Read, None),
            Statement::Parameter(v, _) => (Kind::Read, Some(v)),
            Statement::Scalar(_) | Statement::Setting(..) => (Kind::Read, None),
            Statement::Empty => (Kind::Empty, None),
            Statement::Insert(_, _, v) => (Kind::Insert, Some(v)),
            // DDL cannot be rolled back if a later pipelined command fails.
            Statement::Create(..) => return Err(error("extended DDL requires transactional DDL")),
        };
        let parameter = slot.is_some_and(|r| sql[r].starts_with('$'));
        if parameter && kind == Kind::Read && oid != Some(23) && !cast {
            return Err(error("specify int4 for SELECT parameters"));
        }
        if !parameter && oid == Some(0) {
            return Err(diagnostic(
                sql,
                &syntax.span,
                "42P18",
                "could not determine parameter type",
            ));
        }
        Ok((
            Self {
                sql: sql.into(),
                phase: Phase::Describe,
            },
            kind,
            parameter || oid.is_some(),
        ))
    }

    pub fn bind(&self, value: Option<i32>) -> Self {
        Self {
            sql: self.sql.clone(),
            phase: Phase::Execute(value),
        }
    }

    pub(crate) fn value(&self, span: Span) -> Result<i32, Diagnostic> {
        if self.sql[span.clone()].starts_with('$') {
            match self.phase {
                Phase::Describe => Ok(0), // Type check only. No execution or proposal.
                Phase::Execute(Some(value)) => Ok(value),
                _ => Err(diagnostic(&self.sql, &span, "42P02", "missing parameter")),
            }
        } else {
            int4(&self.sql, span)
        }
    }
}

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

mod expression;
mod scan;
pub(crate) use expression::Value;

pub(crate) enum Statement {
    HeapStats,
    AppliedIndex,
    LastCommit,
    Begin,
    Commit,
    Rollback,
    Create(Span, Span),
    Insert(Span, Option<Span>, Span),
    Scan(Span, Span),
    Empty,
    Parameter(Span, bool),
    Scalar(expression::Expression),
    Setting(&'static str, &'static str),
}

pub struct ResultSet {
    pub column: Option<String>,
    pub text: Option<String>,
    pub(crate) rows: crate::core::Rows,
    pub tag: String,
    pub(crate) returned: usize,
}

impl ResultSet {
    pub(crate) fn empty() -> Self {
        Self {
            column: None,
            text: None,
            rows: crate::core::Rows::Empty,
            returned: 0,
            tag: String::new(),
        }
    }
    pub fn is_scan(&self) -> bool {
        matches!(self.rows, crate::core::Rows::Scan(_))
    }

    /// Fill a nonempty reusable buffer. Zero indicates completion, at which
    /// point the SELECT tag includes the total number of rows returned.
    pub fn pull(&mut self, buffer: &mut [i32]) -> std::io::Result<usize> {
        loop {
            if let Some(n) = self.pull_step(buffer)? {
                return Ok(n);
            }
        }
    }

    /// Inspect at most one page. None means the page had no visible rows
    /// and the caller should yield before trying again.
    pub fn pull_step(&mut self, buffer: &mut [i32]) -> std::io::Result<Option<usize>> {
        use crate::core::Rows;
        assert!(!buffer.is_empty());
        Ok(Some(match &mut self.rows {
            Rows::Empty => 0,
            Rows::Scalar(value) => {
                buffer[0] = *value;
                self.rows = Rows::Empty;
                1
            }
            Rows::Scan(scan) => {
                let Some(n) = scan.pull_page(buffer).map_err(std::io::Error::other)? else {
                    return Ok(None);
                };
                self.returned += n;
                if n == 0 {
                    self.tag = format!("SELECT {}", self.returned);
                    self.rows = Rows::Empty;
                }
                n
            }
        }))
    }

    #[cfg(test)]
    pub(crate) fn collect_rows(mut self) -> Vec<i32> {
        let mut rows = Vec::new();
        let mut batch = [0; 16];
        loop {
            let n = self.pull(&mut batch).unwrap();
            if n == 0 {
                return rows;
            }
            rows.extend_from_slice(&batch[..n]);
        }
    }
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
            [] | ["isolation", "level", "read", "committed"] => Statement::Begin,
            _ => return Err(unsupported(&span)),
        },
        ["commit"] | ["commit", "transaction" | "work"] => Statement::Commit,
        ["rollback"] | ["rollback", "transaction" | "work"] => Statement::Rollback,
        [
            "create",
            "table",
            t,
            "(",
            c,
            "int" | "integer" | "int4",
            ")",
        ] if name(t) && name(c) => Statement::Create(at(2), at(4)),
        ["select", c, "from", t] if name(t) && (name(c) || *c == "*") => {
            Statement::Scan(at(3), at(1))
        }
        ["insert", "into", t, rest @ ..] if name(t) => {
            let (col, rest) = match rest {
                ["(", c, ")", tail @ ..] if name(c) => (Some(at(4)), tail),
                _ => (None, rest),
            };
            let start = tokens.len() - rest.len() + 2;
            let digits = |n: &str| n.as_bytes()[0].is_ascii_digit();
            let literal = match rest {
                [
                    "values",
                    "(",
                    "$1",
                    ":",
                    ":",
                    "int" | "integer" | "int4",
                    ")",
                ] if at(start + 1).end == at(start + 2).start => at(start),
                ["values", "(", n, ")"] if digits(n) || *n == "$1" => at(start),
                ["values", "(", "-", n, ")"] if digits(n) => at(start).start..at(start + 1).end,
                _ => return Err(unsupported(&span)),
            };
            Statement::Insert(at(2), col, literal)
        }
        ["select", "$1"] => Statement::Parameter(at(1), false),
        ["select", "$1", ":", ":", "int" | "integer" | "int4"] if at(2).end == at(3).start => {
            Statement::Parameter(at(1), true)
        }
        ["select", "null" | "true" | "false", ..] => return Err(unsupported(&at(1))),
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
        let Statement::Insert(table, Some(column), literal) = syntax.statement else {
            panic!()
        };
        assert_eq!(&sql[table], "T");
        assert_eq!(&sql[column], "Col");
        assert_eq!(&sql[literal.clone()], "- 2147483648");
        assert_eq!(int4(sql, literal).unwrap(), i32::MIN);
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
            ("select 2147483648", 8),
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
