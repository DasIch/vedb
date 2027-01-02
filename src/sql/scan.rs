//! UTF-8 byte spans for PostgreSQL's standard_conforming_strings=on setting.
//! Quoted tokens and comments consume any semicolons they contain.
use super::{Diagnostic, Span, diagnostic};

fn initial(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_' || !c.is_ascii()
}

fn tag(text: &str) -> Option<&str> {
    let tail = text.strip_prefix('$')?;
    if tail.starts_with('$') {
        return Some("$$");
    }
    if !initial(tail.chars().next()?) {
        return None;
    }
    let n = tail.find(|c: char| !initial(c) && !c.is_ascii_digit())?;
    tail[n..].starts_with('$').then(|| &text[..n + 2])
}

fn quoted(text: &str, quote: u8) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut i = 1;
    while i < bytes.len() {
        if bytes[i] == quote {
            if bytes.get(i + 1) != Some(&quote) {
                return Some(i + 1);
            }
            i += 1;
        }
        i += 1;
    }
    None
}

fn comment(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 1;
    let mut i = 2;
    while i + 1 < bytes.len() {
        match &bytes[i..i + 2] {
            b"/*" => depth += 1,
            b"*/" => depth -= 1,
            _ => {
                i += 1;
                continue;
            }
        }
        i += 2;
        if depth == 0 {
            return Some(i);
        }
    }
    None
}

pub(crate) fn tokens(sql: &str) -> Result<Vec<Span>, Diagnostic> {
    let mut spans = Vec::new();
    let mut offset = 0;
    while offset < sql.len() {
        let rest = sql[offset..].trim_start_matches([' ', '\t', '\r', '\n', '\x0c', '\x0b']);
        let Some(first) = rest.chars().next() else {
            break;
        };
        let start = sql.len() - rest.len();
        let error = |message| diagnostic(sql, &(start..start), "42601", message);
        if rest.starts_with("--") {
            offset = start + rest.find(['\n', '\r']).unwrap_or(rest.len());
            continue;
        }
        if rest.starts_with("/*") {
            offset = start + comment(rest).ok_or_else(|| error("unterminated comment"))?;
            continue;
        }
        if spans.len() == 1024 {
            return Err(diagnostic(
                sql,
                &(start..start),
                "54000",
                "too many SQL tokens",
            ));
        }
        let len = if let Some(tag) = tag(rest) {
            let end = rest[tag.len()..]
                .find(tag)
                .ok_or_else(|| error("unterminated dollar-quoted string"))?;
            tag.len() * 2 + end
        } else if matches!(first, '"' | '\'') {
            let len = quoted(rest, first as u8).ok_or_else(|| error("unterminated quote"))?;
            if first == '"' && len == 2 {
                return Err(error("zero-length delimited identifier"));
            }
            len
        } else if first == '$' {
            1 + rest[1..].bytes().take_while(u8::is_ascii_digit).count()
        } else if initial(first) {
            rest.find(|c: char| !initial(c) && !c.is_ascii_digit() && c != '$')
                .unwrap_or(rest.len())
        } else if first.is_ascii_digit()
            || (first == '.' && rest.as_bytes().get(1).is_some_and(u8::is_ascii_digit))
        {
            let digits =
                |start: usize| rest[start..].bytes().take_while(u8::is_ascii_digit).count();
            let mut len = digits(0);
            if rest[len..].starts_with('.') && !rest[len..].starts_with("..") {
                len += 1 + digits(len + 1);
            }
            if rest[len..].starts_with(['e', 'E']) {
                len += 1;
                if rest[len..].starts_with(['+', '-']) {
                    len += 1;
                }
                if digits(len) == 0 {
                    return Err(error("invalid exponent"));
                }
                len += digits(len);
            }
            if rest[len..].chars().next().is_some_and(initial) {
                return Err(error("trailing junk after numeric literal"));
            }
            len
        } else {
            first.len_utf8()
        };
        offset = start + len;
        spans.push(start..offset);
    }
    Ok(spans)
}

// Input must be a complete scanner token. A parameter such as $1 is
// not a dollar-quoted literal.
pub(super) fn is_text(token: &str) -> bool {
    token.starts_with('\'') || tag(token).is_some()
}

pub(super) fn text(token: &str) -> String {
    if token.starts_with('\'') {
        token[1..token.len() - 1].replace("''", "'")
    } else {
        let n = tag(token).unwrap().len();
        token[n..token.len() - n].to_owned()
    }
}

#[test]
fn bound_driver_statement_tokens() {
    assert_eq!(tokens(&"x ".repeat(1024)).unwrap().len(), 1024);
    assert_eq!(tokens(&"x ".repeat(1025)).unwrap_err().code, "54000");
}
