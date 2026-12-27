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
        message: "only SELECT of one nonnegative int4 literal is supported",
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

pub fn execute(sql: &str) -> Result<impl Iterator<Item = i32>, Diagnostic> {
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
            assert!(execute(sql).unwrap().eq([expected]));
        }
        assert!(execute(" ; ").unwrap().next().is_none());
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
            assert_eq!(execute(sql).err().unwrap().position, position);
        }
    }
}
