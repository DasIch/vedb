//! Parse integer expressions into postfix order, then evaluate during binding.
//! Keep parsing independent of runtime failures such as division by zero.
use super::{Diagnostic, Span, diagnostic};

pub(crate) enum Value {
    Int(i32),
    Text(String),
}

pub(crate) struct Expression {
    operations: Vec<Operation>,
    alias: Option<Span>,
}
enum Operation {
    Number(Span),
    Column(Span),
    Text(Span),
    Negate,
    Binary(u8),
}

struct Parser<'a> {
    sql: &'a str,
    remaining: &'a [Span],
    end: usize,
    operations: Vec<Operation>,
}

impl Parser<'_> {
    fn peek(&self) -> &str {
        self.remaining
            .first()
            .map_or("", |span| &self.sql[span.clone()])
    }
    fn take(&mut self) -> Span {
        let (first, rest) = self.remaining.split_first().unwrap();
        self.remaining = rest;
        first.clone()
    }
    fn error(&self, code: &'static str, message: &'static str) -> Diagnostic {
        diagnostic(
            self.sql,
            self.remaining.first().unwrap_or(&(self.end..self.end)),
            code,
            message,
        )
    }
    fn syntax(&self) -> Diagnostic {
        self.error("42601", "syntax error")
    }

    fn integer(&mut self, min: u8, depth: usize) -> Result<(), Diagnostic> {
        if depth >= 32 {
            return Err(self.error("54001", "expression nested too deeply"));
        }
        match self.peek() {
            "(" => {
                self.take();
                self.integer(0, depth + 1)?;
                if self.peek() != ")" {
                    return Err(self.syntax());
                }
                self.take();
            }
            "+" | "-" => {
                let negative = self.peek() == "-";
                self.take();
                self.integer(3, depth + 1)?;
                if negative {
                    self.operations.push(Operation::Negate);
                }
            }
            n if n.as_bytes().first().is_some_and(u8::is_ascii_digit) => {
                let span = self.take();
                self.operations.push(Operation::Number(span));
            }
            s if s.starts_with('"') || s.starts_with(|c: char| !c.is_ascii()) => {
                let span = self.take();
                self.operations.push(Operation::Column(span));
            }
            _ => return Err(self.syntax()),
        }
        loop {
            let precedence = match self.peek() {
                "+" | "-" => 1,
                "*" | "/" | "%" => 2,
                _ => break,
            };
            if precedence < min {
                break;
            }
            let op = self.peek().as_bytes()[0];
            self.take();
            self.integer(precedence + 1, depth + 1)?;
            self.operations.push(Operation::Binary(op));
        }
        Ok(())
    }
}

pub(super) fn parse(sql: &str, spans: &[Span], end: usize) -> Result<Expression, Diagnostic> {
    let mut parser = Parser {
        sql,
        remaining: spans,
        end,
        operations: Vec::new(),
    };
    if parser.peek().starts_with('\'')
        || (parser.peek().starts_with('$')
            && parser.peek().ends_with('$')
            && parser.peek().len() > 1)
    {
        let text = parser.take();
        parser.operations.push(Operation::Text(text));
    } else {
        parser.integer(0, 0)?;
    }
    let explicit = parser.peek().eq_ignore_ascii_case("as");
    if explicit {
        parser.take();
    }
    let alias = if parser.peek().starts_with('"')
        || (explicit && parser.peek().starts_with(|c: char| c.is_ascii_alphabetic()))
    {
        Some(parser.take())
    } else if explicit {
        return Err(parser.syntax());
    } else {
        None
    };
    if !parser.remaining.is_empty() {
        return Err(parser.syntax());
    }
    Ok(Expression {
        operations: parser.operations,
        alias,
    })
}

fn arithmetic(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}
fn overflow() -> Diagnostic {
    arithmetic("22003", "integer out of range")
}

impl Expression {
    // Parentheses and aliases do not change a literal's integer width.
    // Keep arithmetic on its existing int4 path.
    pub(super) fn wide_literal(&self, sql: &str) -> bool {
        matches!(&self.operations[..], [Operation::Number(span)] | [Operation::Number(span), Operation::Negate] if sql[span.clone()].parse::<i32>().is_err())
    }

    pub(crate) fn evaluate(self, sql: &str, describe: bool) -> Result<(Value, String), Diagnostic> {
        let alias = match self.alias {
            Some(span) => {
                let raw = &sql[span];
                let mut name = if raw.starts_with('"') {
                    raw[1..raw.len() - 1].replace("\"\"", "\"")
                } else {
                    raw.to_ascii_lowercase()
                };
                name.truncate(name.floor_char_boundary(63));
                name
            }
            None => "?column?".into(),
        };
        let mut stack: Vec<i32> = Vec::new();
        let mut ops = self.operations.into_iter().peekable();
        while let Some(op) = ops.next() {
            let value = match op {
                Operation::Column(span) => {
                    return Err(diagnostic(sql, &span, "42703", "unknown column"));
                }
                Operation::Text(span) => {
                    return Ok((Value::Text(super::scan::text(&sql[span])), alias));
                }
                Operation::Number(span) => {
                    if matches!(ops.peek(), Some(Operation::Negate))
                        && sql[span.clone()].parse::<u32>() == Ok(1 << 31)
                    {
                        ops.next();
                        i32::MIN
                    } else {
                        super::int4(sql, span)?
                    }
                }
                // Parse/Describe resolves names and literal types. Runtime
                // arithmetic errors belong to execution of the bound query.
                Operation::Negate | Operation::Binary(_) if describe => continue,
                Operation::Negate => stack.pop().unwrap().checked_neg().ok_or_else(overflow)?,
                Operation::Binary(op) => {
                    let b = stack.pop().unwrap();
                    let a = stack.pop().unwrap();
                    match op {
                        b'+' => a.checked_add(b),
                        b'-' => a.checked_sub(b),
                        b'*' => a.checked_mul(b),
                        b'/' | b'%' if b == 0 => {
                            return Err(arithmetic("22012", "division by zero"));
                        }
                        b'/' => a.checked_div(b),
                        b'%' => Some(a.wrapping_rem(b)),
                        _ => unreachable!(),
                    }
                    .ok_or_else(overflow)?
                }
            };
            stack.push(value);
        }
        Ok((Value::Int(stack.pop().unwrap()), alias))
    }
}
