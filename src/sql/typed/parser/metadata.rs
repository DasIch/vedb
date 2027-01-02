//! Discovery queries over supported user objects. The namespace join can
//! be evaluated per row because every admitted relation has one namespace.
use super::*;
mod builtin;
mod keys;
mod select;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Source {
    Class,
    Namespace,
    Session,
    Publication,
    Slots,
    Roles,
    Members,
    Databases,
    Types,
    Routines,
    Operators,
    Casts,
    Collations,
    Extensions,
    Enums,
    Ranges,
    Tables,
    Columns,
    Attribute,
    AttrDef,
    Description,
    Indexes,
    Constraints,
    Dependencies,
    Sequence,
    Sequences,
    Inherits,
    Partitioned,
    Methods,
    Opclasses,
    TableConstraints,
    KeyUsage,
}

impl Source {
    pub(crate) fn session_name(token: &str) -> bool {
        Self::Session
            .fields()
            .iter()
            .any(|(name, _)| *name == token)
    }

    fn fields(self) -> &'static [(&'static str, Type)] {
        use Type::*;
        match self {
            Self::Indexes
            | Self::Constraints
            | Self::Dependencies
            | Self::Sequence
            | Self::Sequences
            | Self::Inherits
            | Self::Partitioned
            | Self::Methods
            | Self::Opclasses
            | Self::TableConstraints
            | Self::KeyUsage => self.key_fields(),
            Self::Class => &[
                ("oid", Oid),
                ("relname", Name),
                ("relnamespace", Oid),
                ("relkind", Char),
                ("reltype", Oid),
                ("relreplident", Char),
                ("relowner", Oid),
                ("relpersistence", Char),
                ("relnatts", Int2),
                ("relispartition", Bool),
                ("relam", Oid),
                ("reloptions", TextArray),
                ("relpages", Int4),
                ("reltuples", Float4),
            ],
            Self::Session => &[
                ("version", Text),
                ("current_user", Name),
                ("current_database", Name),
                ("current_catalog", Name),
                ("pg_is_in_recovery", Bool),
                ("current_schema", Name),
                ("current_timestamp", Timestamptz),
                ("pg_current_wal_lsn", PgLsn),
                ("pg_current_xact_id", Xid8),
                ("pg_last_wal_receive_lsn", PgLsn),
                ("vedb_confirmed_flush_lsn", PgLsn),
            ],
            Self::Publication => &[
                ("oid", Oid),
                ("pubname", Name),
                ("pubowner", Oid),
                ("puballtables", Bool),
                ("pubinsert", Bool),
                ("pubupdate", Bool),
                ("pubdelete", Bool),
                ("pubtruncate", Bool),
                ("pubviaroot", Bool),
                ("pubgencols", Char),
            ],
            Self::Slots => &[
                ("slot_name", Name),
                ("plugin", Name),
                ("slot_type", Text),
                ("datoid", Oid),
                ("database", Name),
                ("temporary", Bool),
                ("active", Bool),
                ("active_pid", Int4),
                ("xmin", Xid),
                ("catalog_xmin", Xid),
                ("restart_lsn", PgLsn),
                ("confirmed_flush_lsn", PgLsn),
                ("wal_status", Text),
                ("safe_wal_size", Int8),
                ("two_phase", Bool),
                ("two_phase_at", PgLsn),
                ("inactive_since", Timestamptz),
                ("conflicting", Bool),
                ("invalidation_reason", Text),
                ("failover", Bool),
                ("synced", Bool),
            ],
            Self::Members => &[
                ("oid", Oid),
                ("roleid", Oid),
                ("member", Oid),
                ("grantor", Oid),
                ("admin_option", Bool),
                ("inherit_option", Bool),
                ("set_option", Bool),
            ],
            Self::Databases => &[
                ("oid", Oid),
                ("datname", Name),
                ("datallowconn", Bool),
                ("datistemplate", Bool),
                ("encoding", Int4),
            ],
            Self::Roles => &[
                ("oid", Oid),
                ("rolname", Name),
                ("rolsuper", Bool),
                ("rolinherit", Bool),
                ("rolcreaterole", Bool),
                ("rolcreatedb", Bool),
                ("rolcanlogin", Bool),
                ("rolreplication", Bool),
            ],
            Self::Namespace => &[("oid", Oid), ("nspname", Name)],
            Self::Types
            | Self::Routines
            | Self::Operators
            | Self::Casts
            | Self::Collations
            | Self::Extensions
            | Self::Enums
            | Self::Ranges => self.inventory_fields(),
            Self::Tables => &[
                ("table_schema", Name),
                ("table_name", Name),
                ("table_type", Varchar),
                ("table_catalog", Name),
            ],
            Self::Columns => &[
                ("table_schema", Name),
                ("table_name", Name),
                ("column_name", Name),
                ("ordinal_position", Int4),
                ("data_type", Varchar),
                ("column_default", Varchar),
                ("is_nullable", YesOrNo),
                ("is_identity", YesOrNo),
                ("identity_generation", Varchar),
                ("collation_name", Name),
                ("udt_name", Name),
                ("table_catalog", Name),
            ],
            Self::AttrDef => &[
                ("oid", Oid),
                ("adrelid", Oid),
                ("adnum", Int2),
                ("adbin", PgNodeTree),
            ],
            Self::Description => &[
                ("objoid", Oid),
                ("classoid", Oid),
                ("objsubid", Int4),
                ("description", Text),
            ],
            Self::Attribute => &[
                ("attrelid", Oid),
                ("attname", Name),
                ("atttypid", Oid),
                ("attnum", Int2),
                ("atttypmod", Int4),
                ("attnotnull", Bool),
                ("atthasdef", Bool),
                ("attidentity", Char),
                ("attgenerated", Char),
                ("attisdropped", Bool),
                ("attcollation", Oid),
                ("attlen", Int2),
                ("attndims", Int2),
            ],
        }
    }

    fn from(words: &[&str]) -> Option<(Self, usize)> {
        if let ["information_schema", ".", name, ..] = words {
            return Some((
                match *name {
                    "tables" => Self::Tables,
                    "key_column_usage" => Self::KeyUsage,
                    "table_constraints" => Self::TableConstraints,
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
                "pg_opclass" => Self::Opclasses,
                "pg_am" => Self::Methods,
                "pg_partitioned_table" => Self::Partitioned,
                "pg_inherits" => Self::Inherits,
                "pg_sequences" => Self::Sequences,
                "pg_sequence" => Self::Sequence,
                "pg_depend" => Self::Dependencies,
                "pg_constraint" => Self::Constraints,
                "pg_index" => Self::Indexes,
                "pg_publication" => Self::Publication,
                "pg_replication_slots" => Self::Slots,
                "pg_roles" => Self::Roles,
                "pg_auth_members" => Self::Members,
                "pg_database" => Self::Databases,
                "pg_namespace" => Self::Namespace,
                "pg_type" => Self::Types,
                "pg_proc" => Self::Routines,
                "pg_operator" => Self::Operators,
                "pg_cast" => Self::Casts,
                "pg_collation" => Self::Collations,
                "pg_extension" => Self::Extensions,
                "pg_enum" => Self::Enums,
                "pg_range" => Self::Ranges,
                "pg_attribute" => Self::Attribute,
                "pg_attrdef" => Self::AttrDef,
                "pg_description" => Self::Description,
                _ => return None,
            },
            offset + 1,
        ))
    }
}

// PostgreSQL parses quoted OIDs with base zero. For example, '040000'
// denotes 16384, while '016384' contains an invalid octal digit.
fn unsigned_digits(raw: &str) -> Option<(bool, u32, &str)> {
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
    (!digits.is_empty() && digits.chars().all(|c| c.is_digit(radix)))
        .then_some((negative, radix, digits))
}

fn oid_literal(raw: &str) -> Result<Scalar, Diagnostic> {
    let (negative, radix, digits) =
        unsigned_digits(raw).ok_or_else(|| error("22P02", "invalid input syntax for type oid"))?;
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
        Type::Text | Type::YesOrNo | Type::Varchar => Ok(Scalar::Text(value)),
        _ => Err(error("0A000", "unsupported catalog comparison")),
    }
}

enum Filter {
    Values(usize, Vec<Scalar>),
    Text(usize, usize),
}

#[derive(PartialEq)]
enum Regtype {
    Parameter,
    Literal(String),
}

pub(crate) struct Metadata {
    pub select: Option<select::Select>,
    regtype: Option<Regtype>,
    pub unqualified_text: bool,
    pub source: Source,
    pub fields: Vec<Field>,
    projection: Vec<usize>,
    filters: Vec<Filter>,
    pub joined: bool,
    pub order: Option<usize>,
}

impl Metadata {
    pub fn reads_session(&self, name: &str) -> bool {
        self.source == Source::Session
            && self
                .projection
                .iter()
                .any(|&i| Source::Session.fields()[i].0 == name)
    }

    fn session_field(i: usize) -> Self {
        Self {
            projection: vec![i],
            ..Self::scan(Source::Session)
        }
    }

    pub fn scan(source: Source) -> Self {
        Self {
            source,
            fields: vec![],
            projection: (0..source.fields().len() + usize::from(source == Source::Types)).collect(),
            filters: vec![],
            regtype: None,
            unqualified_text: false,
            joined: false,
            order: None,
            select: None,
        }
    }

    pub fn text_count(&self) -> usize {
        if let Some(select) = &self.select {
            return select.params.len();
        }
        self.filters
            .iter()
            .map(|f| match f {
                Filter::Text(_, i) => i + 1,
                Filter::Values(..) => 0,
            })
            .max()
            .unwrap_or(0)
            .max(usize::from(matches!(
                self.regtype,
                Some(Regtype::Parameter)
            )))
    }

    pub fn resolves_type(&self) -> bool {
        self.regtype.is_some()
    }

    pub fn type_name<'a>(&'a self, parameter: Option<&'a str>) -> Option<&'a str> {
        match self.regtype.as_ref()? {
            Regtype::Parameter => parameter,
            Regtype::Literal(name) => Some(name),
        }
    }

    pub fn matches(&self, row: &Row, params: &[Option<std::sync::Arc<str>>]) -> bool {
        self.filters.iter().all(|f| match f {
            Filter::Values(slot, values) => values.contains(&row[*slot]),
            Filter::Text(slot,i) => matches!(&row[*slot], Scalar::Text(s) if params.get(*i).and_then(Option::as_deref) == Some(s.as_str())),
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
        if select::applies(self.words) {
            let select = self.catalog_select(&[], 0)?;
            let fields = select.fields();
            return Ok(Some(Statement::Metadata(Box::new(Metadata {
                fields,
                select: Some(select),
                ..Metadata::scan(Source::Session)
            }))));
        }
        let Some(from) = self.words.iter().position(|t| *t == "from") else {
            let source = Source::Session;
            let first = self.at + if self.catalog_prefix() { 2 } else { 0 };
            if !self
                .words
                .get(first)
                .is_some_and(|s| Source::session_name(s))
            {
                return Ok(None);
            }
            let mut fields = vec![];
            let projection = self.list(|p| {
                let qualified = p.catalog_prefix();
                if qualified {
                    p.at += 2;
                }
                let Some((index, &(name, ty))) = source
                    .fields()
                    .iter()
                    .enumerate()
                    .find(|(_, (n, _))| *n == p.peek())
                else {
                    return Err(p.syntax());
                };
                p.at += 1;
                if qualified
                    && matches!(
                        name,
                        "current_user" | "current_catalog" | "current_timestamp"
                    )
                {
                    return Err(p.syntax());
                }
                if !matches!(
                    name,
                    "current_user" | "current_catalog" | "current_timestamp"
                ) && (name != "current_schema" || qualified || p.peek() == "(")
                {
                    p.require("(")?;
                    p.require(")")?;
                }
                if fields.len() == MAX_OUTPUT {
                    return Err(error("54000", "too many projected fields"));
                }
                fields.push(Field {
                    name: name.into(),
                    ty,
                });
                Ok(index)
            })?;
            return Ok(Some(Statement::Metadata(Box::new(Metadata {
                select: None,
                source,
                fields,
                projection,
                filters: vec![],
                regtype: None,
                unqualified_text: false,
                joined: false,
                order: None,
            }))));
        };
        let Some((source, len)) = Source::from(&self.words[from + 1..]) else {
            return Ok(None);
        };
        let star = matches!(source, Source::Slots | Source::Publication) && self.take("*");
        let mut unqualified_text = false;
        let projection = if star {
            vec![]
        } else {
            self.list(|p| {
                let column = p.column_name()?;
                let regtype = p.take(":");
                if regtype {
                    for part in [":", "regtype", ":", ":"] {
                        p.require(part)?;
                    }
                    if p.catalog_prefix() {
                        p.at += 2;
                    } else {
                        unqualified_text = true;
                    }
                    p.require("text")?;
                }
                let alias = if p.take("as") {
                    Some(p.sql[p.ident()?].to_ascii_lowercase())
                } else {
                    None
                };
                Ok((column, regtype, alias))
            })?
        };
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
            let namespace_oid = source.fields().len();
            if regex || (l, r) != (2, namespace_oid) && (r, l) != (2, namespace_oid) {
                return Err(error("0A000", "expected namespace equality"));
            }
        }
        let mut plan = Metadata {
            select: None,
            source,
            joined,
            fields: vec![],
            projection: vec![],
            filters: vec![],
            regtype: None,
            unqualified_text,
            order: None,
        };
        if star {
            for (i, (_, name, ty)) in columns.iter().enumerate() {
                plan.projection.push(i);
                plan.fields.push(Field {
                    name: (*name).into(),
                    ty: *ty,
                });
            }
        }
        for (column, regtype, alias) in projection {
            let i = resolve(column)?;
            let (_, name, ty) = columns[i];
            if regtype && (source != Source::Types || name != "oid") {
                return Err(error("0A000", "expected a type OID"));
            }
            // The rendered type name follows the physical pg_type fields.
            plan.projection
                .push(if regtype { columns.len() } else { i });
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
                    let name = if self.take("$1") {
                        Regtype::Parameter
                    } else {
                        Regtype::Literal(self.catalog_literal()?)
                    };
                    self.require(")")?;
                    if plan
                        .regtype
                        .as_ref()
                        .is_some_and(|existing| existing != &name)
                    {
                        return Err(error("0A000", "multiple type lookups"));
                    }
                    plan.regtype = Some(name);
                    if self.take("and") {
                        continue;
                    }
                    break;
                } else if matches!(ty, Type::Name | Type::YesOrNo | Type::Varchar | Type::Text)
                    && matches!(self.peek(), "$1" | "$2" | "$3")
                {
                    let i = usize::from(self.peek().as_bytes()[1] - b'1');
                    self.at += 1;
                    Filter::Text(slot, i)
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
        for i in 0..plan.text_count() {
            if !(i == 0 && matches!(plan.regtype, Some(Regtype::Parameter)))
                && !plan
                    .filters
                    .iter()
                    .any(|f| matches!(f, Filter::Text(_, index) if *index == i))
            {
                return Err(error("42P18", "could not determine parameter type"));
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
