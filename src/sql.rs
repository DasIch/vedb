use std::ops::Range;

#[derive(Debug)]
pub struct Diagnostic {
    pub code: &'static str,
    pub message: &'static str,
    pub position: usize,
}

struct Select {
    literal: Range<usize>,
}

// Token boundaries are byte offsets. Only ASCII tokens are admitted.
fn scan(sql: &str) -> impl Iterator<Item = Range<usize>> + '_ {
    let mut offset = 0;
    std::iter::from_fn(move || {
        let rest = sql[offset..].trim_start_matches([' ', '\t', '\r', '\n', '\x0c', '\x0b']);
        let first = rest.chars().next()?;
        let start = sql.len() - rest.len();
        let len = if first.is_ascii_alphabetic() {
            rest.find(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '$'))
                .unwrap_or(rest.len())
        } else if first.is_ascii_digit() {
            rest.find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len())
        } else {
            first.len_utf8()
        };
        offset = start + len;
        Some(start..offset)
    })
}

fn parse(sql: &str) -> Result<Option<Select>, Diagnostic> {
    let mut tokens = scan(sql);
    let unsupported = |span: Range<usize>| Diagnostic {
        code: "0A000",
        message: "unsupported SQL statement",
        position: sql[..span.start].chars().count() + 1,
    };
    let Some(keyword) = tokens.next() else {
        return Ok(None);
    };
    if &sql[keyword.clone()] == ";" && tokens.next().is_none() {
        return Ok(None);
    }
    if !sql[keyword.clone()].eq_ignore_ascii_case("select") {
        return Err(unsupported(keyword));
    }
    let literal = tokens.next().ok_or(Diagnostic {
        code: "42601",
        message: "syntax error at end of input",
        position: sql.len() + 1,
    })?;
    if !sql.as_bytes()[literal.start].is_ascii_digit() {
        return Err(unsupported(literal));
    }
    if let Some(end) = tokens.next() {
        if &sql[end.clone()] != ";" {
            return Err(unsupported(end));
        }
        if let Some(extra) = tokens.next() {
            return Err(unsupported(extra));
        }
    }
    Ok(Some(Select { literal }))
}

fn constant(sql: &str) -> Result<impl Iterator<Item = i32>, Diagnostic> {
    let statement = parse(sql)?;
    let value = statement
        .map(|select| {
            let span = select.literal;
            sql[span.clone()].parse::<i32>().map_err(|_| Diagnostic {
                code: "0A000",
                message: "integer literals larger than int4 are unsupported",
                position: span.start + 1,
            })
        })
        .transpose()?;
    Ok(value.into_iter())
}

pub(crate) enum Statement {
    AppliedIndex,
    Begin,
    Commit,
    Rollback,
    Create(String, String),
    Insert(String, Option<String>, i32),
    Scan(String, String),
    Constant(Option<i32>),
}

pub struct ResultSet {
    pub column: Option<String>,
    pub text: Option<String>,
    pub rows: Vec<i32>,
    pub tag: String,
}

pub(crate) fn statement(sql: &str) -> Result<Statement, Diagnostic> {
    let lower = sql.to_ascii_lowercase();
    let mut tokens: Vec<_> = scan(&lower).take(13).map(|r| &lower[r]).collect();
    if tokens.last() == Some(&";") {
        tokens.pop();
    }
    let name = |s: &str| s.len() <= 63 && s.as_bytes()[0].is_ascii_alphabetic();
    let unsupported = Diagnostic {
        code: "0A000",
        message: "unsupported SQL statement",
        position: 1,
    };
    match tokens.as_slice() {
        ["show", "vedb_applied_index"] => Ok(Statement::AppliedIndex),
        ["begin", "transaction" | "work", modes @ ..]
        | ["start", "transaction", modes @ ..]
        | ["begin", modes @ ..] => match modes {
            [] | ["isolation", "level", "read", "committed"] => Ok(Statement::Begin),
            _ => Err(unsupported),
        },
        ["commit"] | ["commit", "transaction" | "work"] => Ok(Statement::Commit),
        ["rollback"] | ["rollback", "transaction" | "work"] => Ok(Statement::Rollback),
        [
            "create",
            "table",
            t,
            "(",
            c,
            "int" | "integer" | "int4",
            ")",
        ] if name(t) && name(c) => Ok(Statement::Create(t.to_string(), c.to_string())),
        ["select", c, "from", t] if name(t) && (name(c) || *c == "*") => {
            Ok(Statement::Scan(t.to_string(), c.to_string()))
        }
        ["insert", "into", t, rest @ ..] if name(t) => {
            let (col, rest) = match rest {
                ["(", c, ")", tail @ ..] if name(c) => (Some(c.to_string()), tail),
                _ => (None, rest),
            };
            let literal = match rest {
                ["values", "(", n, ")"] => n.to_string(),
                ["values", "(", "-", n, ")"] => format!("-{n}"),
                _ => return Err(unsupported),
            };
            Ok(Statement::Insert(
                t.to_string(),
                col,
                literal.parse().map_err(|_| unsupported)?,
            ))
        }
        _ => Ok(Statement::Constant(constant(sql)?.next())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            ("SELECT 1+2", 9),
            ("SELECT 1; SELECT 2", 11),
            ("SELECT π", 8),
            ("SELECT", 7),
        ] {
            assert_eq!(constant(sql).err().unwrap().position, position);
        }
    }
}
