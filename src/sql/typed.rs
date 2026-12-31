//! Name and type resolution for typed sources. The projection preserves
//! field order. An empty ordering key means no guaranteed output ordering.
use super::{types::error, *};

mod collation;
mod order;
use order::OrderBy;
pub(crate) use order::Ordered;
pub use order::SortKey;
mod group;
mod parser;
pub(crate) use parser::{Metadata, Source, parse};

pub(crate) fn identifier(name: &str) -> bool {
    name.len() <= 63
        && name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'_' | b'$'))
}

#[derive(PartialEq)]
pub(crate) enum Op {
    Arithmetic(u8),
    Round,
    And,
    Or,
    Eq,
    Ne,
    Le,
    Ge,
    Lt,
    Gt,
}
pub(crate) enum Expr {
    Default,
    Column(Option<Span>, Span),
    String(Span),
    Parameter(Span),
    Boolean(Box<Self>),
    Sign(Box<Self>, bool),
    Call(Span, Option<Span>, Vec<Self>),
    NonCatalogCast(Box<Self>, Span),
    Literal(Scalar, Option<Type>),
    Cast(Box<Self>, Type),
    Is(Box<Self>, Scalar, bool),
    Not(Box<Self>),
    Binary(Op, Box<Self>, Box<Self>),
}

pub(crate) struct Update {
    pub(crate) delete: bool,
    assignments: Vec<(Span, Expr)>,
    filter: Option<Expr>,
}

#[derive(Clone, Copy)]
pub(crate) struct BindContext<'a> {
    request: &'a Query,
    schema_exists: &'a dyn Fn(&str) -> bool,
}

impl<'a> BindContext<'a> {
    pub(crate) fn new(request: &'a Query, schema_exists: &'a dyn Fn(&str) -> bool) -> Self {
        Self {
            request,
            schema_exists,
        }
    }

    fn check_schema(self, span: &Span) -> Result<(), Diagnostic> {
        let sql = &self.request.sql;
        let name = catalog_name(&sql[span.clone()]);
        if (self.schema_exists)(&name) {
            Ok(())
        } else {
            Err(diagnostic(sql, span, "3F000", "unknown schema"))
        }
    }
}

impl Bound {
    fn reads(&self, col: usize) -> bool {
        match self {
            Self::Slot(i) => *i == col,
            Self::Binary(_, a, b) => a.reads(col) || b.reads(col),
            Self::AsciiKey(a)
            | Self::Negate(a, _)
            | Self::Abs(a, _)
            | Self::Cast(a, ..)
            | Self::Is(a, ..)
            | Self::Not(a) => a.reads(col),
            _ => false,
        }
    }
}

impl Plan {
    // UPDATE synthesizes identity projections for unassigned attributes.
    pub(crate) fn carries(&self, col: usize) -> bool {
        self.projection.get(col) == Some(&Bound::Slot(col))
    }
    pub(crate) fn reads_column(&self, col: usize) -> bool {
        // Grouped sort keys refer to aggregate output. Ordinary sort
        // keys refer to input slots, including unprojected columns.
        self.filter.as_ref().is_some_and(|e| e.reads(col))
            || match &self.groups {
                Some(groups) => groups.reads(col),
                None => {
                    self.order.iter().any(|key| key.slot == col)
                        || self.projection.iter().any(|e| e.reads(col))
                }
            }
    }
    pub(crate) fn reads_for_update(&self, col: usize, probe: bool) -> bool {
        self.filter.as_ref().is_some_and(|e| e.reads(col))
            || !probe
                && self
                    .projection
                    .iter()
                    .enumerate()
                    .any(|(i, e)| (i != col || !self.carries(col)) && e.reads(col))
    }
}

impl Update {
    pub(crate) fn rewrite() -> Self {
        Self {
            delete: false,
            assignments: vec![],
            filter: None,
        }
    }

    pub(crate) fn bind(
        self,
        context: BindContext<'_>,
        fields: &[Field],
        identity: Option<(usize, bool)>,
        key_column: Option<usize>,
    ) -> Result<(Plan, bool), Diagnostic> {
        let request = context.request;
        let mut projection: Vec<_> = (0..fields.len()).map(Bound::Slot).collect();
        let mut seen = vec![false; fields.len()];
        for (span, expr) in self.assignments {
            let i = slot(&request.sql, fields, None, span)?;
            if identity == Some((i, true)) {
                return Err(error("428C9", "cannot update an ALWAYS identity column"));
            }
            if seen[i] {
                return Err(error("42601", "multiple assignments to same column"));
            }
            seen[i] = true;
            let ty = fields[i].ty;
            projection[i] =
                expr.bind(context, fields)?
                    .coerce(ty, ty == Type::Text, request.zone)?;
        }
        let filter = self
            .filter
            .map(|e| {
                e.bind(context, fields)?
                    .coerce(Type::Bool, false, request.zone)
            })
            .transpose()?;
        Ok((
            Plan {
                partitions: None,
                text_hits: None,
                groups: None,
                zone: request.zone,
                projection_budget: 32 * 1024 + 2 * request.sql.len(),
                output: fields.to_vec(),
                order: vec![],
                limit: usize::MAX,
                projection,
                filter,
            },
            key_column.is_some_and(|i| seen[i]),
        ))
    }
}

type Column = (Option<Span>, Span);

enum Target {
    Value(Expr),
    Count(Option<Column>),
}

pub(crate) struct Select {
    pub(crate) key_share: bool,
    group: Option<Column>,
    projection: Vec<Option<(Target, Option<String>)>>,
    filter: Option<Expr>,
    order: Vec<OrderBy>,
    limit: usize,
}

#[cfg(any(test, feature = "scan-bench"))]
#[derive(Default)]
struct Tick(std::sync::atomic::AtomicI64);

#[cfg(any(test, feature = "scan-bench"))]
impl PartialEq for Tick {
    fn eq(&self, other: &Self) -> bool {
        // Separate volatile call sites are never interchangeable in ORDER BY.
        std::ptr::eq(self, other)
    }
}

#[test]
fn volatile_calls_are_distinct_and_advance_only_when_evaluated() {
    fn bind(sql: &str) -> Result<Plan, Diagnostic> {
        let Statement::Scan(None, select) = super::parse(sql)?.statement else {
            panic!("expected a constant select");
        };
        select.bind(BindContext::new(&Query::from(sql), &|_| false), &[])
    }

    let plan = bind(r#"select "vedb_tick"(), "vedb_tick"() where true"#).unwrap();
    assert!(!plan.can_batch());
    let first = &plan.projection[0];
    let second = &plan.projection[1];
    assert!(first.eq(first));
    assert!(first != second);
    assert_eq!(first.eval(&[]).unwrap(), Scalar::Integer(1));
    assert_eq!(first.eval(&[]).unwrap(), Scalar::Integer(2));
    assert_eq!(second.eval(&[]).unwrap(), Scalar::Integer(1));
    for sql in [r#"select "vedb_tick"(1)"#, r#"select "other"()"#] {
        assert_eq!(bind(sql).err().unwrap().code, "42883");
    }
}

#[derive(PartialEq)]
enum Bound {
    // One counter per bound call site. The scan benchmark compares it to
    // PostgreSQL nextval without involving the replicated sequence allocator.
    #[cfg(any(test, feature = "scan-bench"))]
    Tick(Tick),
    Literal(Scalar),
    Slot(usize),
    AsciiKey(Box<Self>),
    Negate(Box<Self>, Type),
    Abs(Box<Self>, Type),
    Cast(Box<Self>, Type, chrono_tz::Tz),
    Is(Box<Self>, Scalar, bool),
    Not(Box<Self>),
    Binary(Op, Box<Self>, Box<Self>),
}

fn slot(
    sql: &str,
    fields: &[Field],
    qualifier: Option<Span>,
    span: Span,
) -> Result<usize, Diagnostic> {
    let mut found = None;
    let mut known = qualifier.is_none();
    for (i, f) in fields.iter().enumerate() {
        let (source, name) = f.name.split_once('.').unwrap_or(("", &f.name));
        if let Some(q) = &qualifier
            && !source.eq_ignore_ascii_case(&sql[q.clone()])
        {
            continue;
        }
        known = true;
        if name.eq_ignore_ascii_case(&sql[span.clone()]) && found.replace(i).is_some() {
            return Err(diagnostic(sql, &span, "42702", "ambiguous column"));
        }
    }
    if let Some(q) = &qualifier
        && !known
    {
        return Err(diagnostic(sql, q, "42P01", "unknown table"));
    }
    found.ok_or_else(|| {
        diagnostic(
            sql,
            qualifier.as_ref().unwrap_or(&span),
            "42703",
            "unknown column",
        )
    })
}

pub(crate) struct Join {
    pub tables: Vec<Span>,
    aliases: Vec<String>,
    keys: Vec<[Expr; 2]>,
    select: Select,
    pub analyze: bool,
}

pub(crate) struct Edge {
    pub parent: usize,
    pub left: usize,
    pub right: usize,
}

impl Join {
    pub(crate) fn bind(
        self,
        context: BindContext<'_>,
        inputs: &[&[Field]],
    ) -> Result<(Vec<Edge>, Plan), Diagnostic> {
        let request = context.request;
        let mut fields = Vec::new();
        let mut offsets = Vec::new();
        let mut edges = Vec::new();
        let mut keys = self.keys.into_iter();
        for (i, (alias, source)) in self.aliases.iter().zip(inputs).enumerate() {
            if self.aliases[..i].contains(alias) {
                return Err(error("42712", "duplicate table name"));
            }
            let split = fields.len();
            offsets.push(split);
            fields.extend(source.iter().map(|f| Field {
                name: format!("{alias}.{}", f.name),
                ty: f.ty,
            }));
            if i == 0 {
                continue;
            }
            // Bind each ON clause before making later aliases visible.
            let key = |expr: Expr| match expr {
                Expr::Column(q, s) => slot(&request.sql, &fields, q, s),
                _ => Err(error("0A000", "expected join column")),
            };
            let [a, b] = keys.next().unwrap();
            let mut pair = [key(a)?, key(b)?];
            pair.sort_unstable();
            let [left, right] = pair;
            if left >= split || right < split {
                return Err(error("0A000", "join must compare both inputs"));
            }
            let (x, y) = (fields[left].ty, fields[right].ty);
            if x != y
                && !(x.numeric() && y.numeric())
                && !matches!(
                    (x, y),
                    (Type::Timestamp, Type::Timestamptz) | (Type::Timestamptz, Type::Timestamp)
                )
            {
                return Err(error("42883", "operator does not exist"));
            }

            let parent = offsets.partition_point(|&offset| offset <= left) - 1;
            edges.push(Edge {
                parent,
                left: left - offsets[parent],
                right: right - split,
            });
        }
        Ok((edges, self.select.bind(context, &fields)?))
    }
}

struct Term(Bound, Option<Type>);
impl Term {
    fn coerce(self, ty: Type, explicit: bool, zone: chrono_tz::Tz) -> Result<Bound, Diagnostic> {
        let Self(expr, from) = self;
        if from == Some(ty) {
            return Ok(expr);
        }
        if let Some(from) = from
            && !(from.numeric() && ty.numeric())
            && !matches!(
                (from, ty),
                (Type::Timestamp, Type::Timestamptz) | (Type::Timestamptz, Type::Timestamp)
            )
        {
            if !explicit {
                return Err(error("42804", "type mismatch"));
            }
            if !matches!(
                (from, ty),
                (Type::Text, _)
                    | (_, Type::Text)
                    | (Type::Int4, Type::Bool)
                    | (Type::Bool, Type::Int4)
            ) {
                return Err(error("42846", "cannot cast type"));
            }
        }
        Ok(match expr {
            // Resolve unknown literals now. A cast of a typed value is an
            // operation and may never execute under AND or OR.
            Bound::Literal(v) if from.is_none() => Bound::Literal(v.cast(ty, zone)?),
            v => Bound::Cast(Box::new(v), ty, zone),
        })
    }
}

fn catalog_name(token: &str) -> String {
    if token.starts_with('"') {
        token[1..token.len() - 1].to_owned()
    } else {
        token.to_ascii_lowercase()
    }
}

impl Expr {
    fn name(&self, sql: &str) -> String {
        match self {
            Self::Call(s, _, _) => catalog_name(&sql[s.clone()]),
            Self::Column(_, s) => sql[s.clone()].to_ascii_lowercase(),
            Self::Cast(child, ty) => {
                let mut expr = child.as_ref();
                while let Self::Cast(inner, _) = expr {
                    expr = inner;
                }
                if matches!(expr, Self::Column(_, _) | Self::Call(_, _, _)) {
                    expr.name(sql)
                } else {
                    ty.name().into()
                }
            }
            _ => "?column?".into(),
        }
    }

    fn bind(self, context: BindContext<'_>, fields: &[Field]) -> Result<Term, Diagnostic> {
        let request = context.request;
        let boolean = Some(Type::Bool);
        Ok(match self {
            Self::NonCatalogCast(child, schema) => {
                child.bind(context, fields)?;
                context.check_schema(&schema)?;
                return Err(diagnostic(&request.sql, &schema, "42704", "unknown type"));
            }
            Self::Call(name, schema, args) => {
                let function = catalog_name(&request.sql[name.clone()]);
                let mut args = args
                    .into_iter()
                    .map(|arg| arg.bind(context, fields))
                    .collect::<Result<Vec<_>, _>>()?;
                let start = schema.as_ref().map_or(name.start, |s| s.start);
                if let Some(schema) = schema
                    && catalog_name(&request.sql[schema.clone()]) != "pg_catalog"
                {
                    context.check_schema(&schema)?;
                    return Err(diagnostic(
                        &request.sql,
                        &schema,
                        "42883",
                        "function does not exist",
                    ));
                }
                let failure = |code, msg| diagnostic(&request.sql, &(start..name.end), code, msg);
                #[cfg(any(test, feature = "scan-bench"))]
                if function == "vedb_tick" && args.is_empty() {
                    return Ok(Term(Bound::Tick(Default::default()), Some(Type::Int8)));
                }
                if function == "round" {
                    // The two-argument overload accepts only an implicit
                    // conversion to int4 for its scale. A numeric or bigint
                    // scale would require an explicit narrowing cast.
                    if !matches!(args.len(), 1 | 2)
                        || args[0].1.is_some_and(|ty| !ty.numeric())
                        || args.get(1).is_some_and(|arg| {
                            !matches!(arg.1, None | Some(Type::Int2 | Type::Int4))
                        })
                    {
                        return Err(failure("42883", "function does not exist"));
                    }
                    if args.len() == 1 && args[0].1 != Some(Type::Numeric) {
                        return Err(failure("0A000", "floating point overload unsupported"));
                    }
                    let mut args = args.into_iter();
                    let value = args
                        .next()
                        .unwrap()
                        .coerce(Type::Numeric, false, request.zone)?;
                    let scale = match args.next() {
                        Some(term) => term.coerce(Type::Int4, false, request.zone)?,
                        None => Bound::Literal(Scalar::Integer(0)),
                    };
                    return Ok(Term(
                        Bound::Binary(Op::Round, Box::new(value), Box::new(scale)),
                        Some(Type::Numeric),
                    ));
                }
                // Each supported signature takes a single common argument type.
                // Discard narrowing conversions, then prefer exact matches.
                let signatures: &[Type] = match (function.as_str(), args.len()) {
                    ("abs", 1) => &[Type::Int2, Type::Int4, Type::Int8, Type::Numeric],
                    ("generate_series", 2 | 3) => &[Type::Int4, Type::Int8, Type::Numeric],
                    _ => return Err(failure("42883", "function does not exist")),
                };
                let mut best = Vec::new();
                let mut score = 0;
                for &candidate in signatures {
                    if args.iter().any(|arg| {
                        arg.1.is_some_and(|ty| {
                            !ty.numeric()
                                || (candidate != Type::Numeric
                                    && (ty == Type::Numeric || ty.size() > candidate.size()))
                        })
                    }) {
                        continue;
                    }
                    let exact = args.iter().filter(|arg| arg.1 == Some(candidate)).count();
                    if exact > score {
                        best.clear();
                        score = exact;
                    }
                    if exact == score {
                        best.push(candidate);
                    }
                }
                let ty = match best.as_slice() {
                    [] => return Err(failure("42883", "function does not exist")),
                    [ty] => *ty,
                    _ if function == "abs" => {
                        return Err(failure("0A000", "floating point overload unsupported"));
                    }
                    _ => return Err(failure("42725", "function is not unique")),
                };
                if function == "generate_series" {
                    return Err(failure("0A000", "set-returning functions unsupported"));
                }
                Term(
                    Bound::Abs(
                        Box::new(args.remove(0).coerce(ty, false, request.zone)?),
                        ty,
                    ),
                    Some(ty),
                )
            }
            Self::Sign(child, negative) => {
                let term = child.bind(context, fields)?;
                let Some(ty) = term.1.filter(|ty| ty.numeric()) else {
                    return Err(error("42883", "operator does not exist"));
                };
                if negative {
                    Term(Bound::Negate(Box::new(term.0), ty), Some(ty))
                } else {
                    term
                }
            }
            Self::Boolean(child) => Term(
                child
                    .bind(context, fields)?
                    .coerce(Type::Bool, false, request.zone)?,
                boolean,
            ),
            Self::Default => return Err(error("42601", "unexpected DEFAULT")),
            Self::Column(qualifier, span) => {
                let i = slot(&request.sql, fields, qualifier, span)?;
                Term(Bound::Slot(i), Some(fields[i].ty))
            }
            Self::Parameter(s) if request.infer_insert => {
                return Err(diagnostic(
                    &request.sql,
                    &s,
                    "0A000",
                    "specify int4 for this parameter",
                ));
            }
            Self::Parameter(s) => Term(Bound::Literal(request.parameter(s)?), Some(Type::Int4)),
            Self::Cast(child, Type::Int4) if matches!(*child, Self::Parameter(_)) => {
                let Self::Parameter(s) = *child else {
                    unreachable!()
                };
                Term(Bound::Literal(request.parameter(s)?), Some(Type::Int4))
            }
            Self::String(span) => Term(
                Bound::Literal(Scalar::Text(scan::text(&request.sql[span]))),
                None,
            ),
            Self::Cast(child, Type::Numeric) if matches!(*child, Self::String(_)) => {
                let Self::String(span) = *child else {
                    unreachable!()
                };
                let n = numeric::Numeric::parse(&scan::text(&request.sql[span.clone()]))
                    .map_err(|e| diagnostic(&request.sql, &span, e.code, e.message))?;
                Term(Bound::Literal(Scalar::Numeric(n)), Some(Type::Numeric))
            }
            Self::Literal(v, ty) => Term(Bound::Literal(v), ty),
            Self::Cast(expr, ty) => Term(
                expr.bind(context, fields)?.coerce(ty, true, request.zone)?,
                Some(ty),
            ),
            Self::Not(expr) => Term(
                Bound::Not(Box::new(expr.bind(context, fields)?.coerce(
                    Type::Bool,
                    false,
                    request.zone,
                )?)),
                boolean,
            ),
            Self::Is(expr, v, not) => {
                let child = expr.bind(context, fields)?;
                let inner = if v == Scalar::Null {
                    child.0
                } else {
                    child.coerce(Type::Bool, false, request.zone)?
                };
                Term(Bound::Is(Box::new(inner), v, not), boolean)
            }
            Self::Binary(op, l, r) => {
                let a = l.bind(context, fields)?;
                let b = r.bind(context, fields)?;
                let ty = if matches!(op, Op::And | Op::Or) {
                    Type::Bool
                } else if let (Some(x), Some(y)) = (a.1, b.1)
                    && x != y
                {
                    if !(x.numeric() && y.numeric()) {
                        return Err(error("42883", "operator does not exist"));
                    }
                    if x == Type::Numeric || y == Type::Numeric {
                        Type::Numeric
                    } else if x.size() > y.size() {
                        x
                    } else {
                        y
                    }
                } else {
                    a.1.or(b.1).unwrap_or(Type::Text)
                };
                let arithmetic = matches!(op, Op::Arithmetic(_));
                if arithmetic && !ty.numeric() {
                    return Err(error("42883", "operator does not exist"));
                }
                let result = if arithmetic { Some(ty) } else { boolean };
                let expr = Bound::Binary(
                    op,
                    Box::new(a.coerce(ty, false, request.zone)?),
                    Box::new(b.coerce(ty, false, request.zone)?),
                );
                Term(
                    if arithmetic && ty.integer() {
                        Bound::Cast(Box::new(expr), ty, request.zone)
                    } else {
                        expr
                    },
                    result,
                )
            }
        })
    }
}

impl Bound {
    // Moving a filter ahead of earlier aggregate updates must not change
    // which error is observed first. Keep casts and arithmetic scalar.
    fn batch_safe(&self) -> bool {
        match self {
            Self::Slot(_) | Self::Literal(_) => true,
            Self::Is(child, ..) | Self::Not(child) => child.batch_safe(),
            Self::Binary(
                Op::And | Op::Or | Op::Eq | Op::Ne | Op::Lt | Op::Le | Op::Gt | Op::Ge,
                a,
                b,
            ) => a.batch_safe() && b.batch_safe(),
            _ => false,
        }
    }

    // Fold constants before opening a scan, even for empty tables. Dead
    // AND/OR arms are skipped in the same order as during row evaluation.
    fn fold(&mut self) -> Result<bool, Diagnostic> {
        let constant = match self {
            Self::Literal(_) => return Ok(true),
            #[cfg(any(test, feature = "scan-bench"))]
            Self::Tick(_) => return Ok(false),
            Self::Slot(_) => return Ok(false),
            Self::AsciiKey(child) => child.fold()?,
            Self::Abs(child, _)
            | Self::Negate(child, _)
            | Self::Cast(child, ..)
            | Self::Is(child, ..)
            | Self::Not(child) => child.fold()?,
            Self::Binary(op, left, right) => {
                let mut known = true;
                let mut decisive = None;
                for child in [left, right] {
                    known &= child.fold()?;
                    if let Self::Literal(Scalar::Bool(value)) = **child
                        && matches!((&*op, value), (Op::And, false) | (Op::Or, true))
                    {
                        decisive = Some(value);
                        break;
                    }
                }
                if let Some(value) = decisive {
                    *self = Self::Literal(Scalar::Bool(value));
                    return Ok(true);
                }
                known
            }
        };
        if constant {
            *self = Self::Literal(self.eval(&[])?);
        }
        Ok(constant)
    }

    fn eval(&self, row: &[Scalar]) -> Result<Scalar, Diagnostic> {
        use Scalar::{Bool, Null};
        Ok(match self {
            #[cfg(any(test, feature = "scan-bench"))]
            Self::Tick(count) => {
                Scalar::Integer(count.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1)
            }
            Self::Slot(i) => row[*i].clone(),
            Self::AsciiKey(child) => {
                let mut value = child.eval(row)?;
                if let Scalar::Text(s) = &mut value {
                    s.make_ascii_lowercase();
                }
                value
            }
            Self::Abs(child, ty) => match child.eval(row)? {
                Scalar::Numeric(n) => Scalar::Numeric(n.abs()),
                Scalar::Integer(n) => Scalar::Integer(
                    n.checked_abs()
                        .ok_or_else(|| error("22003", "integer out of range"))?,
                )
                .cast(*ty, chrono_tz::Tz::UTC)?,
                _ => Null,
            },
            Self::Negate(child, ty) => match child.eval(row)? {
                Scalar::Numeric(n) => Scalar::Numeric(n.negate()),
                Scalar::Integer(n) => Scalar::Integer(
                    n.checked_neg()
                        .ok_or_else(|| error("22003", "integer out of range"))?,
                )
                .cast(*ty, chrono_tz::Tz::UTC)?,
                _ => Null,
            },
            Self::Literal(v) => v.clone(),
            Self::Cast(child, ty, zone) => child.eval(row)?.cast(*ty, *zone)?,
            Self::Is(child, target, not) => Bool((child.eval(row)? == *target) != *not),
            Self::Not(child) => match child.eval(row)? {
                Bool(v) => Bool(!v),
                _ => Null,
            },
            Self::Binary(op, l, r) => {
                let a = l.eval(row)?;
                if matches!((op, &a), (Op::And, Bool(false)) | (Op::Or, Bool(true))) {
                    return Ok(a);
                }
                let b = r.eval(row)?;
                match op {
                    Op::And if b == Bool(false) => b,
                    Op::Or if b == Bool(true) => b,
                    _ if a == Null || b == Null => Null,
                    Op::And | Op::Or => b,
                    Op::Eq => Bool(a == b),
                    Op::Ne => Bool(a != b),
                    Op::Lt => Bool(a < b),
                    Op::Gt => Bool(a > b),
                    Op::Le => Bool(a <= b),
                    Op::Ge => Bool(a >= b),
                    Op::Round => match (a, b) {
                        (Scalar::Numeric(n), Scalar::Integer(s)) => {
                            Scalar::Numeric(n.round(s as i32)?)
                        }
                        _ => unreachable!(),
                    },
                    Op::Arithmetic(op) => match (a, b) {
                        (Scalar::Numeric(x), Scalar::Numeric(y)) => {
                            Scalar::Numeric(x.arithmetic(*op, &y)?)
                        }
                        (Scalar::Integer(x), Scalar::Integer(y)) => Scalar::Integer(
                            match *op {
                                b'+' => x.checked_add(y),
                                b'-' => x.checked_sub(y),
                                b'*' => x.checked_mul(y),
                                b'/' | b'%' if y == 0 => {
                                    return Err(error("22012", "division by zero"));
                                }
                                b'/' => x.checked_div(y),
                                b'%' => Some(x.wrapping_rem(y)),
                                _ => unreachable!(),
                            }
                            .ok_or_else(|| error("22003", "integer out of range"))?,
                        ),
                        _ => unreachable!(),
                    },
                }
            }
        })
    }
}

const MAX_OUTPUT: usize = 32;

pub(crate) fn bytes(key: &Scalar) -> usize {
    match key {
        Scalar::Numeric(n) => n.text().len(),
        Scalar::Text(s) => s.len(),
        Scalar::Bytea(b) => b.len(),
        _ => 0,
    }
}

fn in_zone(value: Scalar, zone: chrono_tz::Tz) -> Scalar {
    match value {
        Scalar::Timestamptz(t) => Scalar::Timestamptz(t.with_timezone(&zone)),
        v => v,
    }
}

fn charge_projection(remaining: &mut usize, value: &Scalar) -> Result<(), Diagnostic> {
    *remaining = remaining
        .checked_sub(bytes(value))
        .ok_or_else(|| error("54000", "projected row exceeds inline budget"))?;
    Ok(())
}

pub(crate) struct Plan {
    pub(crate) partitions: Option<(usize, Vec<std::ops::RangeInclusive<i64>>)>,
    pub(crate) text_hits: Option<Vec<(usize, usize)>>,
    groups: Option<Box<group::Groups>>,
    zone: chrono_tz::Tz,
    projection_budget: usize,
    pub output: Vec<Field>,
    projection: Vec<Bound>,
    filter: Option<Bound>,
    pub order: Vec<SortKey>,
    pub limit: usize,
}

impl Select {
    pub(crate) fn bind(
        self,
        context: BindContext<'_>,
        fields: &[Field],
    ) -> Result<Plan, Diagnostic> {
        let request = context.request;
        let mut projection = vec![];
        let mut output = vec![];
        let mut groups = self
            .group
            .map(|(q, s)| slot(&request.sql, fields, q, s).map(group::Groups::new))
            .transpose()?;
        for item in self.projection {
            if let Some(groups) = &mut groups {
                output.push(groups.bind(item, &request.sql, fields)?);
            } else if let Some((target, alias)) = item {
                let Target::Value(expr) = target else {
                    return Err(error("0A000", "count requires GROUP BY"));
                };
                // Before typed literals, a lone TRUE, FALSE or NULL in a
                // legacy single-column projection named the stored field.
                if let [field] = fields
                    && field.ty == Type::Int4
                    && matches!(
                        (&expr, field.name.rsplit('.').next().unwrap()),
                        (Expr::Literal(Scalar::Bool(true), _), "true")
                            | (Expr::Literal(Scalar::Bool(false), _), "false")
                            | (Expr::Literal(Scalar::Null, _), "null")
                    )
                {
                    output.push(Field {
                        name: alias
                            .unwrap_or_else(|| field.name.rsplit('.').next().unwrap().into()),
                        ty: field.ty,
                    });
                    projection.push(Bound::Slot(0));
                } else {
                    let name = alias.unwrap_or_else(|| expr.name(&request.sql));
                    let term = expr.bind(context, fields)?;
                    let ty = term.1.unwrap_or(Type::Text);
                    output.push(Field { name, ty });
                    projection.push(term.coerce(ty, false, request.zone)?);
                }
            } else {
                if fields.is_empty() {
                    return Err(error("42601", "no relation for wildcard"));
                }
                output.extend(fields.iter().map(|f| Field {
                    name: f.name.rsplit('.').next().unwrap().into(),
                    ty: f.ty,
                }));
                projection.extend((0..fields.len()).map(Bound::Slot));
            }
            if output.len() > MAX_OUTPUT {
                return Err(error("54000", "too many projected fields"));
            }
        }
        let mut filter = self
            .filter
            .map(|e| {
                e.bind(context, fields)?
                    .coerce(Type::Bool, false, request.zone)
            })
            .transpose()?;
        let order = self
            .order
            .into_iter()
            .map(|key| {
                key.bind(
                    &request.sql,
                    fields,
                    &output,
                    &projection,
                    groups.as_deref(),
                )
            })
            .collect::<Result<_, _>>()?;
        if !matches!(request.phase, Phase::Describe) {
            for expr in projection.iter_mut().chain(&mut filter) {
                expr.fold()?;
            }
        }
        Ok(Plan {
            partitions: None,
            text_hits: None,
            order,
            limit: self.limit,
            groups,
            zone: request.zone,
            projection_budget: 32 * 1024 + 2 * request.sql.len(),
            output,
            projection,
            filter,
        })
    }
}

impl Plan {
    // Coerce only the comparison operands. Mixed temporal keys use the
    // session zone frozen at Bind, including on each restart of the inner.
    pub(crate) fn matches_key(&self, left: &Scalar, right: &Scalar) -> Result<bool, Diagnostic> {
        use Scalar::*;
        Ok(match (left, right) {
            (Integer(_), Numeric(_)) => left.clone().cast(Type::Numeric, self.zone)? == *right,
            (Numeric(_), Integer(_)) => *left == right.clone().cast(Type::Numeric, self.zone)?,
            (Timestamp(_), Timestamptz(_)) => {
                left.clone().cast(Type::Timestamptz, self.zone)? == *right
            }
            (Timestamptz(_), Timestamp(_)) => {
                *left == right.clone().cast(Type::Timestamptz, self.zone)?
            }
            (Null, _) | (_, Null) => false,
            _ => left == right,
        })
    }

    pub(crate) fn parameter(value: Scalar, cast: bool) -> Self {
        Self {
            partitions: None,
            text_hits: None,
            groups: None,
            zone: Default::default(),
            projection_budget: 0,
            output: vec![Field {
                name: if cast { "int4" } else { "?column?" }.into(),
                ty: Type::Int4,
            }],
            projection: vec![Bound::Literal(value)],
            filter: None,
            order: vec![],
            limit: usize::MAX,
        }
    }

    pub(crate) fn point_key(&self, column: usize) -> Option<i64> {
        if self.groups.is_some() || !self.order.is_empty() || self.limit != usize::MAX {
            return None;
        }
        let range = self.integer_range(column)?;
        (range.start() == range.end()).then_some(*range.start())
    }

    // Restrict pruning to a complete, infallible comparison. Skipping
    // rows in just one arm of a boolean expression can suppress errors.
    pub(crate) fn integer_range(&self, column: usize) -> Option<std::ops::RangeInclusive<i64>> {
        let Bound::Binary(op, left, right) = self.filter.as_ref()? else {
            return None;
        };
        let (i, n, literal_first) = match (&**left, &**right) {
            (Bound::Slot(i), Bound::Literal(Scalar::Integer(n))) => (i, *n, false),
            (Bound::Literal(Scalar::Integer(n)), Bound::Slot(i)) => (i, *n, true),
            _ => return None,
        };
        if *i != column {
            return None;
        }
        Some(match (op, literal_first) {
            (Op::Eq, _) => n..=n,
            (Op::Ge, false) | (Op::Le, true) => n..=i64::MAX,
            (Op::Gt, false) | (Op::Lt, true) => n.checked_add(1)?..=i64::MAX,
            (Op::Le, false) | (Op::Ge, true) => i64::MIN..=n,
            (Op::Lt, false) | (Op::Gt, true) => i64::MIN..=n.checked_sub(1)?,
            _ => return None,
        })
    }

    pub(crate) fn matches(&self, row: &[Scalar]) -> Result<bool, Diagnostic> {
        if let Some((column, ranges)) = &self.partitions
            && !matches!(&row[*column], Scalar::Integer(n) if ranges.iter().any(|r|r.contains(n)))
        {
            return Ok(false);
        }
        Ok(match &self.filter {
            None => true,
            Some(filter) => filter.eval(row)? == Scalar::Bool(true),
        })
    }

    pub(crate) fn can_order_input(&self) -> bool {
        !self.order.is_empty()
            && self.limit != 0
            && self.groups.is_none()
            && self.filter.is_none()
            && self.partitions.is_none()
    }

    pub(crate) fn ordering(&self) -> Vec<SortKey> {
        if self.groups.is_some() {
            return self.order.clone();
        }
        self.order
            .iter()
            .map_while(|key| {
                let slot = self
                    .projection
                    .iter()
                    .position(|term| matches!(term, Bound::Slot(i) if *i == key.slot))?;
                Some(SortKey { slot, ..*key })
            })
            .collect()
    }

    // Keep ordered projection after the sort. Expressions that can fail or
    // observe evaluation order stay on the interleaved scalar path.
    pub(crate) fn can_batch(&self) -> bool {
        self.limit != 0
            && self.filter.as_ref().is_none_or(Bound::batch_safe)
            && (self.groups.is_some()
                || (self.order.is_empty()
                    && self.filter.is_some()
                    && self.projection.iter().all(Bound::batch_safe)))
    }

    pub(crate) fn consume_batch(&mut self, rows: &mut [Row]) -> Result<usize, Diagnostic> {
        debug_assert!(self.can_batch());
        let mut selected = [0u8; 128];
        let mut count = 0;
        for (i, row) in rows.iter().enumerate() {
            if self.matches(row)? {
                selected[count] = i as u8;
                count += 1;
            }
        }
        let mut written = 0;
        for &i in &selected[..count] {
            let input = &rows[usize::from(i)];
            if let Some(groups) = &mut self.groups {
                groups.add(input)?;
            } else {
                // Selection is increasing, so output cannot overwrite unread input.
                rows[written] = self.project_matching(input)?;
                written += 1;
            }
        }
        for row in &mut rows[written..] {
            *row = Row::new();
        }
        Ok(written)
    }

    pub(crate) fn consume(&mut self, row: Row) -> Result<Option<Row>, Diagnostic> {
        if self.groups.is_none() && !self.order.is_empty() {
            return Ok(self.matches(&row)?.then_some(row));
        }
        self.project(&row)
    }

    pub(crate) fn finish_sort(&self, buffer: &mut [Row]) -> Result<(), Diagnostic> {
        if self.groups.is_none() && !self.order.is_empty() {
            for row in buffer {
                *row = self.project_matching(row)?;
            }
        }
        Ok(())
    }

    pub(crate) fn group_bytes(&self) -> u32 {
        // Two 128-entry directories with 32 KiB of key data each,
        // 80 KiB of merge heads, record scratch and run bookkeeping.
        if self.groups.is_some() && self.limit != 0 {
            320 * 1024
        } else {
            0
        }
    }

    pub(crate) fn flush_groups(&mut self) -> Result<(), Diagnostic> {
        if let Some(groups) = &mut self.groups {
            groups.flush()?;
        }
        Ok(())
    }

    pub(crate) fn drain_groups(&mut self, buffer: &mut [Row]) -> Result<usize, Diagnostic> {
        match &mut self.groups {
            Some(groups) => groups.drain(buffer, self.projection_budget, self.zone),
            None => Ok(0),
        }
    }

    pub(crate) fn project(&mut self, row: &[Scalar]) -> Result<Option<Row>, Diagnostic> {
        if self.limit == 0 || !self.matches(row)? {
            return Ok(None);
        }
        if let Some(groups) = &mut self.groups {
            groups.add(row)?;
            return Ok(None);
        }
        self.project_matching(row).map(Some)
    }

    fn project_matching(&self, row: &[Scalar]) -> Result<Row, Diagnostic> {
        // A projection may repeat one wide value many times. Stop before
        // retaining an unbounded multiple of the page or SQL text.
        let mut remaining = self.projection_budget;
        let mut out = Row::with_capacity(self.projection.len());
        for term in &self.projection {
            let value = term.eval(row)?;
            charge_projection(&mut remaining, &value)?;
            out.push(in_zone(value, self.zone));
        }
        Ok(out)
    }
}

pub(crate) fn insert(
    context: BindContext<'_>,
    fields: &[Field],
    cols: Vec<Span>,
    exprs: Vec<Expr>,
    defaults: &[i64],
    identity: Option<(usize, bool)>,
) -> Result<(Row, bool), Diagnostic> {
    let request = context.request;
    if exprs.len() > fields.len() || !cols.is_empty() && cols.len() != exprs.len() {
        return Err(error("42601", "INSERT column count mismatch"));
    }
    let mut generate = identity.is_some();
    let mut row = vec![Scalar::Null; fields.len()];
    for (field, &value) in row.iter_mut().rev().zip(defaults.iter().rev()) {
        *field = Scalar::Integer(value);
    }
    let mut seen = vec![false; fields.len()];
    for (pos, expr) in exprs.into_iter().enumerate() {
        let i = if cols.is_empty() {
            pos
        } else {
            slot(&request.sql, fields, None, cols[pos].clone())?
        };
        if seen[i] {
            return Err(error("42701", "duplicate column"));
        }
        seen[i] = true;
        if matches!(expr, Expr::Default) {
            continue;
        }
        if let Some((col, always)) = identity
            && col == i
        {
            if always {
                return Err(error(
                    "428C9",
                    "cannot insert into an ALWAYS identity column",
                ));
            }
            generate = false;
        }
        let ty = fields[i].ty;
        if ty == Type::Int4
            && let Expr::Parameter(s) = expr
        {
            row[i] = request.parameter(s)?;
            continue;
        }
        let term = expr.bind(context, &[])?;
        row[i] = term.coerce(ty, ty == Type::Text, request.zone)?.eval(&[])?;
    }
    if let Some((col, _)) = identity
        && !generate
        && row[col] == Scalar::Null
        && !matches!(request.phase, Phase::Describe)
    {
        return Err(error("23502", "null value in identity column"));
    }
    Ok((row, generate))
}

#[test]
fn update_projection_accepts_exact_inline_budget() {
    let sql = "update t set v=v";
    let Statement::Update(_, update) = super::parse(sql).unwrap().statement else {
        panic!("expected update");
    };
    let fields = [Field {
        name: "v".into(),
        ty: Type::Text,
    }];
    let (mut plan, _) = update
        .bind(
            BindContext::new(&Query::from(sql), &|_| false),
            &fields,
            None,
            None,
        )
        .unwrap();
    let budget = 32_768 + sql.len() * 2;
    let row = |size| vec![Scalar::Text("x".repeat(size))];
    assert_eq!(plan.project(&row(budget)).unwrap(), Some(row(budget)));
    assert_eq!(plan.project(&row(budget + 1)).unwrap_err().code, "54000");
}
