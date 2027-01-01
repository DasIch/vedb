use super::*;
mod metadata;
pub(crate) use metadata::{Metadata, Source};

struct Parser<'a> {
    declared: &'a [Option<Type>],
    sql: &'a str,
    words: &'a [&'a str],
    spans: &'a [Span],
    at: usize,
    end: usize,
}

impl Parser<'_> {
    fn peek(&self) -> &str {
        self.words.get(self.at).copied().unwrap_or("")
    }
    fn span(&self) -> Span {
        self.spans
            .get(self.at)
            .cloned()
            .unwrap_or(self.end..self.end)
    }
    fn take(&mut self, word: &str) -> bool {
        if self.peek() != word {
            return false;
        }
        self.at += 1;
        true
    }
    fn adjacent(&mut self, word: &str) -> bool {
        self.spans[self.at - 1].end == self.span().start && self.take(word)
    }
    fn syntax(&self) -> Diagnostic {
        diagnostic(self.sql, &self.span(), "42601", "syntax error")
    }
    fn require(&mut self, word: &str) -> Result<(), Diagnostic> {
        self.take(word).then_some(()).ok_or_else(|| self.syntax())
    }
    fn ident(&mut self) -> Result<Span, Diagnostic> {
        let span = self.span();
        if !identifier(self.peek()) {
            return Err(self.syntax());
        }
        self.at += 1;
        Ok(span)
    }
    fn relation(&mut self) -> Result<Span, Diagnostic> {
        let first = self.ident()?;
        if self.take(".") {
            Ok(first.start..self.ident()?.end)
        } else {
            Ok(first)
        }
    }
    fn number(&mut self) -> Result<i64, Diagnostic> {
        let negative = self.take("-");
        if !negative {
            self.take("+");
        }
        let n = self.peek().parse::<u64>().map_err(|_| self.syntax())?;
        self.at += 1;
        i64::try_from(if negative {
            -i128::from(n)
        } else {
            i128::from(n)
        })
        .map_err(|_| error("22003", "sequence value out of range"))
    }
    fn sequence(
        &mut self,
        ty: Type,
        identity: Option<(usize, bool)>,
    ) -> Result<Sequence, Diagnostic> {
        let (mut step, mut start, mut cache) = (None, None, None);
        let options = identity.is_none() || self.take("(");
        if options {
            while !matches!(self.peek(), "" | ")") {
                if step.is_none() && self.take("increment") {
                    self.take("by");
                    step = Some(self.number()?);
                } else if start.is_none() && self.take("start") {
                    self.take("with");
                    start = Some(self.number()?);
                } else if cache.is_none() && self.take("cache") {
                    cache = Some(self.number()?);
                } else if self.take("no") {
                    self.require("cycle")?;
                } else {
                    return Err(error("0A000", "unsupported sequence option"));
                }
            }
            if identity.is_some() {
                self.require(")")?;
            }
        }
        let step = step.unwrap_or(1);
        let seq = Sequence {
            start: start.unwrap_or(step.signum()),
            step,
            cache: cache.unwrap_or(1),
            identity,
        };
        seq.limit(ty)?;
        Ok(seq)
    }
    fn ty(&mut self) -> Result<Type, Diagnostic> {
        let ty = Type::parse(self.peek())
            .ok_or_else(|| diagnostic(self.sql, &self.span(), "42704", "unknown type"))?;
        self.at += 1;
        if ty == Type::Timestamp && matches!(self.peek(), "with" | "without") {
            let with = self.take("with");
            if !with {
                self.require("without")?;
            }
            self.require("time")?;
            self.require("zone")?;
            return Ok(if with { Type::Timestamptz } else { ty });
        }
        Ok(ty)
    }
    fn schema_prefix(&self) -> bool {
        self.words.get(self.at + 1) == Some(&".")
            && (identifier(self.peek()) || self.peek().starts_with('"'))
    }
    fn cast(&mut self, inner: Expr) -> Result<Expr, Diagnostic> {
        if self.schema_prefix() && !self.catalog_prefix() {
            let schema = self.span();
            self.at += 2;
            if self.peek().starts_with('"') {
                self.at += 1;
            } else {
                self.ident()?;
            }
            // Only pg_catalog supplies types. Resolve the schema against
            // the statement's catalog snapshot before reporting a miss.
            return Ok(Expr::NonCatalogCast(Box::new(inner), schema));
        }
        Ok(Expr::Cast(Box::new(inner), self.cast_type()?))
    }
    fn catalog_prefix(&self) -> bool {
        self.words.get(self.at + 1) == Some(&".")
            && (self.peek() == "pg_catalog" || &self.sql[self.span()] == r#""pg_catalog""#)
    }
    fn cast_type(&mut self) -> Result<Type, Diagnostic> {
        let start = self.span().start;
        if self.catalog_prefix() {
            self.at += 2;
        } else if !self.peek().starts_with('"') {
            return self.ty();
        }
        let name = self.span();
        let word = if self.peek().starts_with('"') {
            self.at += 1;
            &self.sql[name.start + 1..name.end - 1]
        } else {
            self.ident()?;
            self.words[self.at - 1]
        };
        // SQL aliases such as integer are grammar shortcuts. Qualified
        // or quoted names must match the actual catalog entry (int4).
        Type::parse(word)
            .filter(|ty| ty.name() == word)
            .ok_or_else(|| diagnostic(self.sql, &(start..name.end), "42704", "unknown type"))
    }
    fn function_call(&self, at: usize) -> bool {
        self.words.get(at + 1) == Some(&"(")
            && (matches!(self.words[at], "abs" | "round" | "generate_series")
                || Source::session_name(self.words[at])
                || self.words[at].starts_with('"'))
    }
    fn expr(&mut self, min: u8, depth: u8) -> Result<Expr, Diagnostic> {
        if depth >= 32 {
            return Err(error("54001", "expression nested too deeply"));
        }
        let span = self.span();
        // Preserve the qualifier for error positions, but use the function
        // token alone for overload lookup and the default column label.
        let schema = if self.schema_prefix() && self.function_call(self.at + 2) {
            self.at += 2;
            Some(span.clone())
        } else {
            None
        };
        let mut lhs = if self.take("(") {
            let inner = self.expr(0, depth + 1)?;
            self.require(")")?;
            inner
        } else if self.take("cast") {
            self.require("(")?;
            let inner = self.expr(0, depth + 1)?;
            self.require("as")?;
            let cast = self.cast(inner)?;
            self.require(")")?;
            cast
        } else if self.function_call(self.at) {
            let name = self.span();
            self.at += 2;
            let args = if self.peek() == ")" {
                Vec::new()
            } else {
                self.list(|p| p.expr(0, depth + 1))?
            };
            self.require(")")?;
            Expr::Call(name, schema, args)
        } else if matches!(self.peek(), "timestamp" | "timestamptz")
            && self
                .words
                .get(self.at + 1)
                .is_some_and(|s| matches!(*s, "with" | "without") || s.starts_with(['\'', '$']))
        {
            let ty = self.ty()?;
            if !self.peek().starts_with('\'')
                && !(self.peek().starts_with('$')
                    && self.peek().ends_with('$')
                    && self.peek().len() > 1)
            {
                return Err(self.syntax());
            }
            let text = scan::text(&self.sql[self.span()]);
            self.at += 1;
            Expr::Cast(Box::new(Expr::Literal(Scalar::Text(text), None)), ty)
        } else if self.take("not") {
            Expr::Not(Box::new(self.expr(3, depth + 1)?))
        } else if self.take("null") {
            Expr::Literal(Scalar::Null, None)
        } else if self.take("true") {
            Expr::Literal(Scalar::Bool(true), Some(Type::Bool))
        } else if self.take("false") {
            Expr::Literal(Scalar::Bool(false), Some(Type::Bool))
        } else if self.take("$1") {
            Expr::Parameter(span)
        } else if self.peek().starts_with('\'')
            || (self.peek().starts_with('$') && self.peek().ends_with('$') && self.peek().len() > 1)
        {
            self.at += 1;
            Expr::String(span)
        } else if matches!(self.peek(), "+" | "-")
            && (self.words.get(self.at + 2) == Some(&":")
                || !self
                    .words
                    .get(self.at + 1)
                    .is_some_and(|s| s.starts_with(|c: char| c.is_ascii_digit() || c == '.')))
        {
            let negative = self.peek() == "-";
            self.at += 1;
            Expr::Sign(Box::new(self.expr(8, depth + 1)?), negative)
        } else if self
            .peek()
            .starts_with(|c: char| c.is_ascii_digit() || c == '.')
            || matches!(self.peek(), "+" | "-")
        {
            let negative = self.take("-");
            if !negative {
                self.take("+");
            }
            let literal_span = self.span();
            let token = self.words[self.at];
            self.at += 1;
            let signed = if negative {
                format!("-{token}")
            } else {
                token.into()
            };
            if let Ok(n) = signed.parse::<i64>() {
                Expr::Literal(
                    Scalar::Integer(n),
                    Some(if i32::try_from(n).is_ok() {
                        Type::Int4
                    } else {
                        Type::Int8
                    }),
                )
            } else {
                Expr::Literal(
                    Scalar::Numeric(
                        numeric::Numeric::parse(&signed)
                            .map_err(|e| diagnostic(self.sql, &literal_span, e.code, e.message))?,
                    ),
                    Some(Type::Numeric),
                )
            }
        } else {
            let name = self.ident()?;
            if self.take(".") {
                Expr::Column(Some(name), self.ident()?)
            } else {
                Expr::Column(None, name)
            }
        };
        let mut compared = false;
        loop {
            if self.take(":") {
                if self.spans[self.at - 1].end != self.span().start {
                    return Err(self.syntax());
                }
                self.require(":")?;
                lhs = self.cast(lhs)?;
                continue;
            }
            if min <= 4 && self.take("is") {
                let not = self.take("not");
                let target = if self.take("null") {
                    Scalar::Null
                } else if self.take("unknown") {
                    lhs = Expr::Boolean(Box::new(lhs));
                    Scalar::Null
                } else if self.take("true") {
                    Scalar::Bool(true)
                } else if self.take("false") {
                    Scalar::Bool(false)
                } else {
                    return Err(self.syntax());
                };
                lhs = Expr::Is(Box::new(lhs), target, not);
                continue;
            }
            let prec = match self.peek() {
                "+" | "-" => 6,
                "*" | "/" | "%" => 7,
                "or" => 1,
                "and" => 2,
                "=" | "<" | ">" | "!" => 5,
                _ => break,
            };
            if prec < min {
                break;
            }
            if prec == 5 && compared {
                return Err(self.syntax());
            }
            compared = prec == 5;
            let op = if prec >= 6 {
                let op = self.peek().as_bytes()[0];
                self.at += 1;
                Op::Arithmetic(op)
            } else if self.take("or") {
                Op::Or
            } else if self.take("and") {
                Op::And
            } else if self.take("=") {
                Op::Eq
            } else if self.take("<") {
                if self.adjacent(">") {
                    Op::Ne
                } else if self.adjacent("=") {
                    Op::Le
                } else {
                    Op::Lt
                }
            } else if self.take(">") {
                if self.adjacent("=") { Op::Ge } else { Op::Gt }
            } else {
                self.require("!")?;
                if !self.adjacent("=") {
                    return Err(self.syntax());
                }
                Op::Ne
            };
            lhs = Expr::Binary(op, Box::new(lhs), Box::new(self.expr(prec + 1, depth + 1)?));
        }
        Ok(lhs)
    }
    fn list<T>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<T, Diagnostic>,
    ) -> Result<Vec<T>, Diagnostic> {
        let mut out = vec![];
        loop {
            out.push(item(self)?);
            if !self.take(",") {
                return Ok(out);
            }
        }
    }
    fn alias(&mut self) -> Result<Option<String>, Diagnostic> {
        let explicit = self.take("as");
        if !explicit {
            if matches!(
                self.peek(),
                "inner" | "join" | "on" | "where" | "left" | "right" | "full" | "cross" | "natural"
            ) || !identifier(self.peek())
            {
                return Ok(None);
            }
            // ORDER and GROUP introduce clauses. PostgreSQL diagnoses
            // the next token when the required BY is missing.
            if self.take("order") || self.take("group") {
                self.require("by")?;
                return Err(error("0A000", "unsupported SQL clause"));
            }
        }
        Ok(Some(self.sql[self.col_id()?].to_ascii_lowercase()))
    }

    fn col_id(&mut self) -> Result<Span, Diagnostic> {
        // PostgreSQL 18 ColId excludes reserved and type/function keywords.
        const RESERVED: &[&str] = &[
            "all",
            "analyse",
            "analyze",
            "and",
            "any",
            "array",
            "as",
            "asc",
            "asymmetric",
            "authorization",
            "binary",
            "both",
            "case",
            "cast",
            "check",
            "collate",
            "collation",
            "column",
            "concurrently",
            "constraint",
            "create",
            "cross",
            "current_catalog",
            "current_date",
            "current_role",
            "current_schema",
            "current_time",
            "current_timestamp",
            "current_user",
            "default",
            "deferrable",
            "desc",
            "distinct",
            "do",
            "else",
            "end",
            "except",
            "false",
            "fetch",
            "for",
            "foreign",
            "freeze",
            "from",
            "full",
            "grant",
            "group",
            "having",
            "ilike",
            "in",
            "initially",
            "inner",
            "intersect",
            "into",
            "is",
            "isnull",
            "join",
            "lateral",
            "leading",
            "left",
            "like",
            "limit",
            "localtime",
            "localtimestamp",
            "natural",
            "not",
            "notnull",
            "null",
            "offset",
            "on",
            "only",
            "or",
            "order",
            "outer",
            "overlaps",
            "placing",
            "primary",
            "references",
            "returning",
            "right",
            "select",
            "session_user",
            "similar",
            "some",
            "symmetric",
            "system_user",
            "table",
            "tablesample",
            "then",
            "to",
            "trailing",
            "true",
            "union",
            "unique",
            "user",
            "using",
            "variadic",
            "verbose",
            "when",
            "where",
            "window",
            "with",
        ];
        if RESERVED.binary_search(&self.peek()).is_ok() {
            return Err(self.syntax());
        }
        self.ident()
    }

    fn column_name(&mut self) -> Result<Column, Diagnostic> {
        let name = self.col_id()?;
        if self.take(".") {
            Ok((Some(name), self.ident()?))
        } else {
            Ok((None, name))
        }
    }

    fn group_by(&mut self) -> Result<Option<Column>, Diagnostic> {
        if !self.take("group") {
            return Ok(None);
        }
        self.require("by")?;
        self.column_name().map(Some)
    }

    fn order_limit(&mut self) -> Result<(Vec<OrderBy>, usize), Diagnostic> {
        let order = if self.take("order") {
            self.require("by")?;
            self.list(|p| {
                let (qualifier, name) = p.column_name()?;
                let descending = p.take("desc");
                if !descending {
                    p.take("asc");
                }
                let nulls_first = if !p.take("nulls") {
                    descending
                } else if p.take("first") {
                    true
                } else {
                    p.require("last")?;
                    false
                };
                if matches!(p.peek(), "asc" | "desc" | "nulls") {
                    return Err(p.syntax());
                }
                Ok(OrderBy {
                    qualifier,
                    name,
                    descending,
                    nulls_first,
                })
            })?
        } else {
            vec![]
        };
        let limit = if self.take("limit") && !self.take("all") && !self.take("null") {
            let negative = self.take("-");
            if !self
                .peek()
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_digit)
            {
                return Err(self.syntax());
            }
            let signed;
            let literal = if negative {
                signed = format!("-{}", self.peek());
                &signed
            } else {
                self.peek()
            };
            let count = literal
                .parse::<i64>()
                .map_err(|_| error("22003", "LIMIT out of range"))?;
            self.at += 1;
            if count < 0 {
                return Err(error("2201W", "LIMIT must not be negative"));
            }
            usize::try_from(count).unwrap_or(usize::MAX)
        } else {
            usize::MAX
        };
        Ok((order, limit))
    }

    fn source(&mut self) -> Result<(Option<View>, Span), Diagnostic> {
        if self.words.get(self.at + 1) == Some(&".") && self.peek() != "pg_catalog" {
            return Ok((None, self.relation()?));
        }
        let schema = if self.words.get(self.at + 1) == Some(&".") && self.peek() == "pg_catalog" {
            self.at += 2;
            Some(self.words[self.at - 2])
        } else {
            None
        };
        let view = match self.peek() {
            "pg_stat_activity" => Some(View::Activity),
            "pg_locks" => Some(View::Locks),
            _ if schema.is_some() => {
                return Err(diagnostic(
                    self.sql,
                    &self.span(),
                    "42P01",
                    "unknown system view",
                ));
            }
            _ => None,
        };
        Ok((view, self.ident()?))
    }

    fn select(&mut self) -> Result<Statement, Diagnostic> {
        let projection = self.list(|p| {
            if p.take("*") {
                return Ok(None);
            }
            let target = if p.peek() == "count" && p.words.get(p.at + 1) == Some(&"(") {
                p.at += 2;
                let column = if p.take("*") {
                    None
                } else {
                    if matches!(p.peek(), "null" | "true" | "false") {
                        return Err(error("0A000", "count requires a column or *"));
                    }
                    Some(p.column_name()?)
                };
                p.require(")")?;
                Target::Count(column)
            } else {
                Target::Value(p.expr(0, 0)?)
            };
            let alias = if p.take("as") {
                if p.peek().starts_with('"') {
                    let r = p.span();
                    p.at += 1;
                    let raw = &p.sql[r];
                    let mut name = raw[1..raw.len() - 1].replace("\"\"", "\"");
                    name.truncate(name.floor_char_boundary(63));
                    Some(name)
                } else {
                    Some(p.sql[p.ident()?].to_ascii_lowercase())
                }
            } else {
                None
            };
            Ok(Some((target, alias)))
        })?;
        let mut view = None;
        let analyze = self.words[0] == "explain";
        let table = if self.take("from") {
            let (source, table) = self.source()?;
            view = source;
            Some(table)
        } else {
            None
        };
        if let Some(left) = table.as_ref()
            && !matches!(
                self.peek(),
                "" | "where" | "group" | "order" | "limit" | "for"
            )
        {
            let a = self.alias()?.unwrap_or_else(|| {
                crate::sql::relation_parts(&self.sql[left.clone()])
                    .1
                    .to_ascii_lowercase()
            });
            let mut tables = vec![left.clone()];
            let mut aliases = vec![a];
            let mut keys = Vec::new();
            loop {
                self.take("inner");
                if !self.take("join") {
                    return Err(diagnostic(
                        self.sql,
                        &self.span(),
                        "0A000",
                        "unsupported SQL clause",
                    ));
                }
                let (right_view, right) = self.source()?;
                if view.is_some() || right_view.is_some() {
                    return Err(error("0A000", "system views require separate queries"));
                }
                let b = self.alias()?.unwrap_or_else(|| {
                    crate::sql::relation_parts(&self.sql[right.clone()])
                        .1
                        .to_ascii_lowercase()
                });
                self.require("on")?;
                let Expr::Binary(Op::Eq, x, y) = self.expr(0, 0)? else {
                    return Err(error("0A000", "expected inner equijoin"));
                };
                tables.push(right);
                aliases.push(b);
                keys.push([*x, *y]);
                if tables.len() > 8 {
                    return Err(error("54000", "too many join inputs"));
                }
                if !matches!(self.peek(), "inner" | "join") {
                    break;
                }
            }
            let filter = if self.take("where") {
                Some(self.expr(0, 0)?)
            } else {
                None
            };
            let group = self.group_by()?;
            if analyze && (group.is_some() || matches!(self.peek(), "order" | "limit")) {
                return Err(error(
                    "0A000",
                    "EXPLAIN ANALYZE does not support grouping, ordering or limits",
                ));
            }
            let (order, limit) = self.order_limit()?;
            return Ok(Statement::Join(Box::new(Join {
                tables,
                aliases,
                keys,
                select: Select {
                    key_share: false,
                    order,
                    limit,
                    projection,
                    filter,
                    group,
                },
                analyze,
            })));
        }
        if analyze {
            return Err(error("0A000", "only joins support EXPLAIN ANALYZE"));
        }
        let filter = if self.take("where") {
            Some(self.expr(0, 0)?)
        } else {
            None
        };
        let group = self.group_by()?;
        let (order, limit) = self.order_limit()?;
        let key_share = self.take("for");
        if key_share {
            self.require("key")?;
            self.require("share")?;
            if table.is_none() || view.is_some() || group.is_some() || limit != usize::MAX {
                return Err(error(
                    "0A000",
                    "KEY SHARE requires an unlimited ungrouped table scan",
                ));
            }
        }
        let select = Select {
            key_share,
            projection,
            filter,
            order,
            limit,
            group,
        };
        Ok(match view {
            Some(view) => Statement::View(view, select),
            None => Statement::Scan(table, select),
        })
    }
}

pub(crate) fn parse(
    sql: &str,
    words: &[&str],
    spans: &[Span],
    end: usize,
    declared: &[Option<Type>],
) -> Result<Statement, Diagnostic> {
    let mut p = Parser {
        declared,
        sql,
        words,
        spans,
        at: if words[0] == "explain" { 3 } else { 1 },
        end,
    };
    let stmt = match words[0] {
        "create" if p.take("sequence") => {
            let t = p.relation()?;
            let ty = if p.take("as") { p.ty()? } else { Type::Int8 };
            Statement::Create(
                t,
                vec![Field {
                    name: "v".into(),
                    ty,
                }],
                Some(p.sequence(ty, None)?),
                None,
            )
        }
        "create" => {
            if !p.take("unlogged") && !p.take("temp") {
                p.take("temporary");
            }
            p.require("table")?;
            let t = p.relation()?;
            if p.take("partition") {
                p.require("of")?;
                let parent = p.relation()?;
                for word in ["for", "values", "from", "("] {
                    p.require(word)?;
                }
                let low = p.number()?;
                for word in [")", "to", "("] {
                    p.require(word)?;
                }
                let high = p.number()?;
                p.require(")")?;
                Statement::Partition(t, parent, low, high)
            } else {
                p.require("(")?;
                let mut seq = None;
                let mut constraint = None;
                let mut col = 0;
                let fields = p.list(|p| {
                    if matches!(p.peek(), "true" | "false" | "null") {
                        return Err(p.syntax());
                    }
                    let name = sql[p.ident()?].to_ascii_lowercase();
                    let ty = p.ty()?;
                    if p.take("generated") {
                        if seq.is_some() {
                            return Err(error("0A000", "only one identity column supported"));
                        }
                        let always = p.take("always");
                        if !always {
                            p.require("by")?;
                            p.require("default")?;
                        }
                        p.require("as")?;
                        p.require("identity")?;
                        seq = Some(p.sequence(ty, Some((col, always)))?);
                    }
                    let kind = if p.take("collate") {
                        p.require("vedb_ascii")?;
                        p.require("unique")?;
                        Some(crate::sql::Constraint::Ascii)
                    } else if p.take("primary") {
                        p.require("key")?;
                        Some(crate::sql::Constraint::Primary)
                    } else if p.take("unique") {
                        Some(crate::sql::Constraint::Unique)
                    } else {
                        None
                    };
                    if let Some(kind) = kind {
                        if constraint.is_some() {
                            return Err(error("0A000", "only one indexed constraint supported"));
                        }
                        constraint = Some((col, kind));
                    }
                    col += 1;
                    Ok(Field { name, ty })
                })?;
                p.require(")")?;
                let first = fields
                    .iter()
                    .position(|f| matches!(f.ty, Type::Int2 | Type::Int4 | Type::Int8));
                if matches!(constraint, Some((_, crate::sql::Constraint::Ascii))) {
                    if fields.len() != 1 || fields[0].ty != Type::Text || seq.is_some() {
                        return Err(error("0A000", "vedb_ascii requires one text column"));
                    }
                } else if constraint.is_some_and(|(i, _)| Some(i) != first) {
                    return Err(error(
                        "0A000",
                        "constraint requires the first integer column",
                    ));
                }
                if p.take("partition") {
                    for word in ["by", "range", "("] {
                        p.require(word)?;
                    }
                    let key = p.ident()?;
                    p.require(")")?;
                    let key = fields
                        .iter()
                        .position(|f| f.name.eq_ignore_ascii_case(&sql[key.clone()]))
                        .ok_or_else(|| error("42703", "unknown partition key"))?;
                    if constraint.is_some_and(|(col, _)| col != key) {
                        return Err(error(
                            "0A000",
                            "unique constraint must include the partition key",
                        ));
                    }
                    if Some(key) != first || seq.is_some() {
                        return Err(error(
                            "0A000",
                            "range partitioning requires the first integer and no identity",
                        ));
                    }
                    Statement::Range(t, fields, constraint.map(|(_, k)| k))
                } else {
                    Statement::Create(t, fields, seq, constraint.map(|(_, kind)| kind))
                }
            }
        }
        "update" | "delete" => {
            let delete = words[0] == "delete";
            if delete {
                p.require("from")?;
            }
            let t = p.relation()?;
            let assignments = if delete {
                Vec::new()
            } else {
                p.require("set")?;
                p.list(|p| {
                    let col = p.ident()?;
                    p.require("=")?;
                    Ok((col, p.expr(0, 0)?))
                })?
            };
            let filter = if p.take("where") {
                Some(p.expr(0, 0)?)
            } else {
                None
            };
            Statement::Update(
                t,
                Update {
                    delete,
                    assignments,
                    filter,
                },
            )
        }
        "insert" => {
            p.require("into")?;
            let t = p.relation()?;
            let cols = if p.take("(") {
                let cols = p.list(|p| p.ident())?;
                p.require(")")?;
                cols
            } else {
                vec![]
            };
            if p.take("select") {
                p.require("*")?;
                p.require("from")?;
                Statement::CopyFromTemp(t, cols, p.relation()?)
            } else {
                let values = if p.take("default") {
                    p.require("values")?;
                    vec![]
                } else {
                    p.require("values")?;
                    p.require("(")?;
                    let values = p.list(|p| {
                        if p.take("default") {
                            Ok(Expr::Default)
                        } else {
                            p.expr(0, 0)
                        }
                    })?;
                    p.require(")")?;
                    values
                };
                Statement::Insert(t, cols, values)
            }
        }
        "select" if let Some(stmt) = p.metadata()? => stmt,
        _ => p.select()?,
    };
    let stmt = if matches!(words, ["create", "unlogged", ..]) {
        let Statement::Create(t, fields, None, constraint) = stmt else {
            return Err(error(
                "0A000",
                "expected plain unlogged table without identity",
            ));
        };
        if constraint == Some(Constraint::Ascii) {
            return Err(error("0A000", "unlogged collations unsupported"));
        }
        Statement::Unlogged(t, fields, constraint)
    } else if matches!(words, ["create", "temp" | "temporary", ..]) {
        let Statement::Create(t, fields, seq, constraint) = stmt else {
            return Err(error("0A000", "expected a plain temporary table"));
        };
        if seq.is_some() || constraint == Some(Constraint::Ascii) {
            return Err(error(
                "0A000",
                "temporary identity and collated keys unsupported",
            ));
        }
        let action = if p.take("on") {
            p.require("commit")?;
            if p.take("drop") {
                OnCommit::Drop
            } else {
                let delete = p.take("delete");
                if !delete {
                    p.require("preserve")?;
                }
                p.require("rows")?;
                if delete {
                    OnCommit::Delete
                } else {
                    OnCommit::Preserve
                }
            }
        } else {
            OnCommit::Preserve
        };
        Statement::Temporary(t, fields, constraint, action)
    } else {
        stmt
    };
    if !p.peek().is_empty() {
        return Err(diagnostic(
            sql,
            &p.span(),
            "0A000",
            "unsupported SQL clause",
        ));
    }
    Ok(stmt)
}
