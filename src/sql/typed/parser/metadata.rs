//! Discovery queries over supported user objects. The namespace join can
//! be evaluated per row because every admitted relation has one namespace.
use super::*;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Source {
    Class,
    Namespace,
    Types,
    Tables,
    Columns,
    Attribute,
}

impl Source {
    fn fields(self) -> &'static [(&'static str, Type)] {
        use Type::*;
        match self {
            Self::Class => &[
                ("oid", Oid),
                ("relname", Name),
                ("relnamespace", Oid),
                ("relkind", Char),
                ("reltype", Oid),
            ],
            Self::Namespace => &[("oid", Oid), ("nspname", Name)],
            Self::Types => &[
                ("oid", Oid),
                ("typname", Name),
                ("typarray", Oid),
                ("typdelim", Char),
                ("typrelid", Oid),
                ("typnamespace", Oid),
            ],
            Self::Tables => &[
                ("table_schema", Name),
                ("table_name", Name),
                ("table_type", Varchar),
            ],
            Self::Columns => &[
                ("table_schema", Name),
                ("table_name", Name),
                ("column_name", Name),
                ("ordinal_position", Int4),
                ("data_type", Varchar),
            ],
            Self::Attribute => &[
                ("attrelid", Oid),
                ("attname", Name),
                ("atttypid", Oid),
                ("attnum", Int2),
            ],
        }
    }

    fn from(words: &[&str]) -> Option<(Self, usize)> {
        if let ["information_schema", ".", name, ..] = words {
            return Some((
                match *name {
                    "tables" => Self::Tables,
                    "columns" => Self::Columns,
                    _ => return None,
                },
                3,
            ));
        }
        let offset = if words.starts_with(&["pg_catalog", "."]) {
            2
        } else {
            0
        };
        Some((
            match *words.get(offset)? {
                "pg_class" => Self::Class,
                "pg_namespace" => Self::Namespace,
                "pg_type" => Self::Types,
                "pg_attribute" => Self::Attribute,
                _ => return None,
            },
            offset + 1,
        ))
    }
}

// PostgreSQL parses quoted OIDs with base zero. For example, '040000'
// denotes 16384, while '016384' contains an invalid octal digit.
fn oid_literal(raw: &str) -> Result<Scalar, Diagnostic> {
    let raw = raw.trim_ascii();
    let negative = raw.starts_with('-');
    let digits = raw.strip_prefix(['+', '-']).unwrap_or(raw);
    let (radix, digits) = if let Some(hex) = digits
        .strip_prefix("0x")
        .or_else(|| digits.strip_prefix("0X"))
    {
        (16, hex)
    } else if digits.starts_with('0') {
        (8, digits)
    } else {
        (10, digits)
    };
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
        return Err(error("22P02", "invalid input syntax for type oid"));
    }
    let overflow = || error("22003", "oid out of range");
    let magnitude = u32::from_str_radix(digits, radix).map_err(|_| overflow())?;
    if negative && magnitude > 1 << 31 {
        return Err(overflow());
    }
    Ok(Scalar::Integer(i64::from(if negative {
        magnitude.wrapping_neg()
    } else {
        magnitude
    })))
}

fn literal(ty: Type, mut value: String) -> Result<Scalar, Diagnostic> {
    match ty {
        Type::Oid => oid_literal(&value),
        Type::Int2 | Type::Int4 => Scalar::Text(value).cast(ty, chrono_tz::UTC),
        Type::Name => {
            value.truncate(value.floor_char_boundary(63));
            Ok(Scalar::Text(value))
        }
        Type::Char => {
            value.truncate(value.floor_char_boundary(1));
            Ok(Scalar::Text(value))
        }
        Type::Varchar => Ok(Scalar::Text(value)),
        _ => Err(error("0A000", "unsupported catalog comparison")),
    }
}

enum Filter {
    Values(usize, Vec<Scalar>),
    TypeParameter,
}

pub(crate) struct Metadata {
    pub source: Source,
    pub fields: Vec<Field>,
    projection: Vec<usize>,
    filters: Vec<Filter>,
    pub joined: bool,
    pub order: Option<usize>,
}

impl Metadata {
    pub fn text_parameter(&self) -> bool {
        self.filters
            .iter()
            .any(|f| matches!(f, Filter::TypeParameter))
    }

    pub fn matches(&self, row: &Row, parameter: Option<&str>) -> bool {
        self.filters.iter().all(|f| match f {
            Filter::Values(slot, values) => values.contains(&row[*slot]),
            Filter::TypeParameter => parameter.is_some_and(|s| {
                let name = match s.split_once('.') {
                    Some((schema, name)) if schema.trim().eq_ignore_ascii_case("public") => name,
                    Some(_) => return false,
                    None => s,
                }
                .trim();
                row[1].text().eq_ignore_ascii_case(name)
            }),
        })
    }

    pub fn project(&self, row: &Row) -> Row {
        self.projection.iter().map(|&i| row[i].clone()).collect()
    }
}

impl Parser<'_> {
    fn catalog_operator(&mut self) -> Result<bool, Diagnostic> {
        if self.take("=") {
            return Ok(false);
        }
        if self.take("~") {
            return Ok(true);
        }
        self.require("operator")?;
        self.require("(")?;
        self.require("pg_catalog")?;
        self.require(".")?;
        let regex = self.take("~");
        if !regex {
            self.require("=")?;
        }
        self.require(")")?;
        Ok(regex)
    }

    fn catalog_literal(&mut self) -> Result<String, Diagnostic> {
        if !self.peek().starts_with('\'') {
            return Err(self.syntax());
        }
        let value = scan::text(&self.sql[self.span()]);
        self.at += 1;
        Ok(value)
    }

    fn catalog_alias(&mut self, name: &str) -> Result<String, Diagnostic> {
        if self.peek() == "order" {
            return Ok(name.to_owned());
        }
        Ok(self.alias()?.unwrap_or_else(|| name.to_owned()))
    }

    pub(super) fn metadata(&mut self) -> Result<Option<Statement>, Diagnostic> {
        let Some(from) = self.words.iter().position(|t| *t == "from") else {
            return Ok(None);
        };
        let Some((source, len)) = Source::from(&self.words[from + 1..]) else {
            return Ok(None);
        };
        let projection = self.list(|p| {
            let column = p.column_name()?;
            let regtype = p.take(":");
            if regtype {
                for part in [":", "regtype", ":", ":", "text"] {
                    p.require(part)?;
                }
            }
            let alias = if p.take("as") {
                Some(p.sql[p.ident()?].to_ascii_lowercase())
            } else {
                None
            };
            Ok((column, regtype, alias))
        })?;
        if projection.len() > MAX_OUTPUT {
            return Err(error("54000", "too many projected fields"));
        }
        if self.at != from {
            return Err(self.syntax());
        }
        self.require("from")?;
        self.at += len;
        let alias = self.catalog_alias(self.words[self.at - 1])?;
        let mut columns: Vec<_> = source
            .fields()
            .iter()
            .map(|&(n, t)| (alias.clone(), n, t))
            .collect();
        let joined = source == Source::Class && matches!(self.peek(), "left" | "inner" | "join");
        if joined {
            if !self.take("left") {
                self.take("inner");
            }
            self.require("join")?;
            let Some((Source::Namespace, n)) = Source::from(&self.words[self.at..]) else {
                return Err(error("0A000", "expected pg_namespace"));
            };
            self.at += n;
            let right = self.catalog_alias("pg_namespace")?;
            if alias == right {
                return Err(error("42712", "duplicate table name"));
            }
            columns.extend(
                Source::Namespace
                    .fields()
                    .iter()
                    .map(|&(n, t)| (right.clone(), n, t)),
            );
        }
        let sql = self.sql;
        let resolve = |(q, s): Column| {
            let mut matching = columns.iter().enumerate().filter(|(_, (a, n, _))| {
                q.as_ref()
                    .is_none_or(|q| sql[q.clone()].eq_ignore_ascii_case(a))
                    && sql[s.clone()].eq_ignore_ascii_case(n)
            });
            let Some((i, _)) = matching.next() else {
                return Err(diagnostic(sql, &s, "42703", "unknown catalog column"));
            };
            if matching.next().is_some() {
                return Err(diagnostic(sql, &s, "42702", "ambiguous column"));
            }
            Ok(i)
        };
        if joined {
            self.require("on")?;
            let l = resolve(self.column_name()?)?;
            let regex = self.catalog_operator()?;
            let r = resolve(self.column_name()?)?;
            if regex || !matches!((l, r), (2, 5) | (5, 2)) {
                return Err(error("0A000", "expected namespace equality"));
            }
        }
        let mut plan = Metadata {
            source,
            joined,
            fields: vec![],
            projection: vec![],
            filters: vec![],
            order: None,
        };
        for (column, regtype, alias) in projection {
            let i = resolve(column)?;
            let (_, name, ty) = columns[i];
            if regtype && (source != Source::Types || name != "oid") {
                return Err(error("0A000", "expected a type OID"));
            }
            plan.projection.push(if regtype { 1 } else { i });
            plan.fields.push(Field {
                name: alias.unwrap_or_else(|| if regtype { "oid".into() } else { name.into() }),
                ty: if regtype { Type::Text } else { ty },
            });
        }
        if self.take("where") {
            loop {
                let slot = resolve(self.column_name()?)?;
                let regex = self.catalog_operator()?;
                let ty = columns[slot].2;
                let numeric = matches!(ty, Type::Oid | Type::Int2 | Type::Int4);
                if numeric && (regex || self.peek() == "any") {
                    return Err(error("42883", "operator does not exist"));
                }
                let filter = if regex {
                    // Only anchored literal names have equality semantics.
                    let pattern = self.catalog_literal()?;
                    let exact = pattern
                        .strip_prefix("^(")
                        .and_then(|s| s.strip_suffix(")$"))
                        .filter(|s| identifier(s) && !s.contains('$'))
                        .ok_or_else(|| error("0A000", "expected an anchored literal identifier"))?;
                    if self.take("collate") {
                        self.require("pg_catalog")?;
                        self.require(".")?;
                        self.require("default")?;
                    }
                    Filter::Values(slot, vec![Scalar::Text(exact.into())])
                } else if self.take("any") {
                    self.require("(")?;
                    self.require("array")?;
                    self.require("[")?;
                    let values = self.list(|p| p.catalog_literal().map(Scalar::Text))?;
                    self.require("]")?;
                    self.require(")")?;
                    Filter::Values(slot, values)
                } else if source == Source::Types && slot == 0 && self.take("to_regtype") {
                    self.require("(")?;
                    self.require("$1")?;
                    self.require(")")?;
                    Filter::TypeParameter
                } else if numeric
                    && self
                        .peek()
                        .bytes()
                        .next()
                        .is_some_and(|b| b.is_ascii_digit())
                {
                    Filter::Values(slot, vec![Scalar::Integer(self.number()?)])
                } else {
                    Filter::Values(slot, vec![literal(ty, self.catalog_literal()?)?])
                };
                plan.filters.push(filter);
                if !self.take("and") {
                    break;
                }
            }
        }
        if self.take("order") {
            self.require("by")?;
            let column = self.column_name()?;
            // Unqualified ORDER BY names prefer the output list. Repeated
            // aliases are legal only when they denote the same expression.
            let mut output = None;
            if column.0.is_none() {
                for (field, &slot) in plan.fields.iter().zip(&plan.projection) {
                    if field.name.eq_ignore_ascii_case(&sql[column.1.clone()]) {
                        let key = (slot, field.ty);
                        if output.is_some_and(|previous| previous != key) {
                            return Err(diagnostic(
                                sql,
                                &column.1,
                                "42702",
                                "ambiguous ORDER BY column",
                            ));
                        }
                        output = Some(key);
                    }
                }
            }
            plan.order = Some(match output {
                Some((slot, _)) => slot,
                None => resolve(column)?,
            });
            self.take("asc");
        }
        Ok(Some(Statement::Metadata(Box::new(plan))))
    }
}
