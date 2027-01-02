mod keys;
use super::*;
use Scalar::{Bool, Integer, Null, Text};
use std::{cell::Cell, collections::BTreeMap, sync::Arc};

struct Context<'a> {
    scan: &'a dyn Fn(Metadata) -> ResultOf<Vec<Row>>,
    params: Row,
    path: Vec<&'a str>,
    remaining: Cell<usize>,
}
fn exhausted() -> Diagnostic {
    error("54000", "catalog query exceeds snapshot budget")
}
impl Context<'_> {
    fn charge(&self, n: usize) -> ResultOf<()> {
        self.remaining
            .set(self.remaining.get().checked_sub(n).ok_or_else(exhausted)?);
        Ok(())
    }
    fn retain(&self, row: &[Scalar]) -> ResultOf<()> {
        self.charge(
            32 + row
                .iter()
                .map(|v| {
                    std::mem::size_of::<Scalar>()
                        + if let Text(s) | Scalar::Registered(_, s) = v {
                            s.len()
                        } else {
                            0
                        }
                })
                .sum::<usize>(),
        )
    }
}

pub(super) fn cast(v: Scalar, ty: Type) -> ResultOf<Scalar> {
    if v == Null {
        return Ok(Null);
    }
    match ty {
        Type::Regtype | Type::Regproc => alias(v, ty, None),
        Type::Int4 | Type::Int8 | Type::Oid if matches!(v, Scalar::Registered(..)) => {
            let Scalar::Registered(id, _) = v else {
                unreachable!()
            };
            Ok(Integer(if ty == Type::Int4 {
                i64::from(id as i32)
            } else {
                i64::from(id)
            }))
        }
        Type::Oid => oid_literal(&v.text()),
        Type::Xid8 => {
            let Text(raw) = v else {
                return Err(error("42846", "unsupported xid8 cast"));
            };
            let (negative, radix, digits) =
                unsigned_digits(&raw).ok_or_else(|| error("22P02", "invalid xid8"))?;
            let n = u64::from_str_radix(digits, radix)
                .map_err(|_| error("22003", "xid8 out of range"))?;
            Ok(Scalar::Xid8(if negative { n.wrapping_neg() } else { n }))
        }
        Type::Name | Type::YesOrNo | Type::Varchar | Type::Char => literal(ty, v.text()),
        _ if expression::element(ty).is_ok() => {
            let values = elements(&v, ty)?;
            Ok(pack(&values, ty))
        }
        Type::Text | Type::Bool | Type::Int2 | Type::Int4 | Type::Int8 => {
            v.cast(ty, chrono_tz::UTC)
        }
        _ => Err(error("0A000", "unsupported catalog cast")),
    }
}
fn pack(values: &[Scalar], ty: Type) -> Scalar {
    if matches!(ty, Type::Int2Vector | Type::OidVector) {
        return Text(
            values
                .iter()
                .map(Scalar::text)
                .collect::<Vec<_>>()
                .join(" "),
        );
    }
    let parts = values
        .iter()
        .map(|v| {
            let s = v.text();
            if v != &Null
                && (s.is_empty()
                    || s.eq_ignore_ascii_case("null")
                    || s.contains([',', '{', '}', '"', '\\'])
                    || s.contains(char::is_whitespace))
            {
                format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
            } else {
                s
            }
        })
        .collect::<Vec<_>>();
    Text(format!("{{{}}}", parts.join(",")))
}
impl Scalar {
    pub(crate) fn array_binary(&self, ty: Type) -> Option<Vec<u8>> {
        let element = expression::element(ty).ok()?;
        let values = elements(self, ty).ok()?;
        let vector = matches!(ty, Type::Int2Vector | Type::OidVector);
        let nonempty = vector || !values.is_empty();
        let mut bytes = Vec::new();
        bytes.extend(i32::from(nonempty).to_be_bytes());
        bytes.extend(i32::from(values.contains(&Null)).to_be_bytes());
        bytes.extend((element as u32).to_be_bytes());
        if nonempty {
            bytes.extend((values.len() as i32).to_be_bytes());
            bytes.extend(i32::from(!vector).to_be_bytes());
        }
        for item in values {
            if item == Null {
                bytes.extend((-1i32).to_be_bytes());
                continue;
            }
            let encoded = item.binary(element);
            bytes.extend((encoded.len() as i32).to_be_bytes());
            bytes.extend(encoded);
        }
        Some(bytes)
    }
}

fn elements(v: &Scalar, ty: Type) -> ResultOf<Row> {
    if *v == Null {
        return Ok(vec![]);
    }
    let elem = expression::element(ty)?;
    let bad = || error("22P02", "malformed array literal");
    let s = v.text();
    if matches!(ty, Type::Int2Vector | Type::OidVector) {
        return s
            .split_ascii_whitespace()
            .map(|item| cast(Text(item.into()), elem))
            .collect();
    }
    let raw = s
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(bad)?;
    let mut out = vec![];
    if raw.is_empty() {
        return Ok(out);
    }
    let mut item = String::new();
    let (mut quote, mut escaped, mut quoted) = (false, false, false);
    for c in raw.chars().chain([',']) {
        if escaped {
            item.push(c);
            escaped = false;
            continue;
        }
        match c {
            '\\' => escaped = true,
            '"' => {
                quote = !quote;
                quoted = true;
            }
            ',' if !quote => {
                if !quoted && item.is_empty() {
                    return Err(bad());
                }
                let text = std::mem::take(&mut item);
                out.push(if !quoted && text.eq_ignore_ascii_case("null") {
                    Null
                } else {
                    cast(Text(text), elem)?
                });
                quoted = false;
                if out.len() > 256 {
                    return Err(exhausted());
                }
            }
            _ => item.push(c),
        }
    }
    // The sentinel comma flushes a complete item. A dangling escape or
    // unclosed quote instead consumes that comma as part of the item.
    if !item.is_empty() {
        return Err(bad());
    }
    Ok(out)
}

impl Metadata {
    fn lookup_type(key: Scalar) -> Self {
        let mut scan = Self::scan(Source::Types);
        let slot = usize::from(matches!(key, Text(_)));
        scan.filters.push(Filter::Values(slot, vec![key]));
        scan
    }

    pub fn execute_catalog(
        &self,
        budget: usize,
        params: &[Option<Arc<str>>],
        path: Vec<&str>,
        scan: impl Fn(Metadata) -> ResultOf<Vec<Row>>,
    ) -> ResultOf<Vec<Row>> {
        let mut ctx = Context {
            params: vec![],
            path,
            scan: &scan,
            remaining: Cell::new(budget),
        };
        if let Some(select) = &self.select {
            ctx.params = select
                .params
                .iter()
                .zip(params)
                .map(|(&ty, v)| {
                    let value = v.as_ref().map_or(Null, |s| Text(s.to_string()));
                    if matches!(ty, Type::Regtype | Type::Regclass) {
                        alias(value, ty, Some(&ctx))
                    } else {
                        cast(value, ty)
                    }
                })
                .collect::<ResultOf<Row>>()?;
            select.validate_constants(&ctx)?;
            return select.rows(&ctx, &[]);
        }
        // The direct prepared driver lookup shares the scalar resolver, including
        // numeric OIDs, schema precedence, typmods and array display names.
        let Some(name) = self.type_name(params.first().and_then(Option::as_deref)) else {
            return Ok(vec![]);
        };
        let Scalar::Registered(id, display) = to_regtype(Text(name.into()), &ctx)? else {
            return Ok(vec![]);
        };
        let matches = |r: &&Row| r[0] == Integer(i64::from(id));
        let mut row = if let Some(row) = Source::Types.inventory().iter().find(matches) {
            row.clone()
        } else if let Some(row) = scan(Self::lookup_type(Integer(i64::from(id))))?
            .iter()
            .find(matches)
        {
            row.clone()
        } else {
            return Ok(vec![]);
        };
        if !self.matches(&row, params) {
            return Ok(vec![]);
        }
        *row.last_mut().unwrap() = Text(display);
        let projected = self.project(&row);
        ctx.retain(&projected)?;
        Ok(vec![projected])
    }
}

fn push_key(predicate: &Value, base: usize, ctx: &Context, scan: &mut Metadata) {
    let Node::Call(op, args) = &predicate.kind else {
        return;
    };
    if op == "and" {
        for arg in args {
            push_key(arg, base, ctx, scan);
        }
    } else if op == "=" {
        for (column, other) in [(&args[0], &args[1]), (&args[1], &args[0])] {
            if let Node::Column(i) = column.kind
                && (base..=base + 1).contains(&i)
            {
                let key = match &other.kind {
                    Node::Literal(value) => value,
                    Node::Parameter(i) => match ctx.params.get(*i) {
                        Some(x) => x,
                        None => continue,
                    },
                    _ => continue,
                };
                scan.filters.push(Filter::Values(i - base, vec![oid(key)]));
            }
        }
    }
}

// Constant regclass inputs are resolved before filtering or short-circuiting.
impl Value {
    fn validate_constants(&self, ctx: &Context) -> ResultOf<()> {
        match &self.kind {
            Node::Cast(inner)
                if self.field.ty == Type::Regclass
                    && matches!(inner.kind, Node::Literal(Text(_))) =>
            {
                self.eval(ctx, &[], &[])?;
            }
            Node::Cast(inner) => inner.validate_constants(ctx)?,
            Node::Call(_, args) => {
                for arg in args {
                    arg.validate_constants(ctx)?;
                }
            }
            Node::Aggregate(_, arg, order) => {
                arg.validate_constants(ctx)?;
                for key in order {
                    key.validate_constants(ctx)?;
                }
            }
            Node::Subquery(_, query) => query.validate_constants(ctx)?,
            _ => {}
        }
        Ok(())
    }
}
impl Select {
    fn validate_constants(&self, ctx: &Context) -> ResultOf<()> {
        for value in self
            .projection
            .iter()
            .chain(&self.filter)
            .chain(&self.group)
            .chain(&self.order)
        {
            value.validate_constants(ctx)?;
        }
        for join in &self.joins {
            if let Some(on) = &join.on {
                on.validate_constants(ctx)?;
            }
            match &join.input {
                Input::Derived(branches) => {
                    for q in branches {
                        q.validate_constants(ctx)?;
                    }
                }
                Input::Series(first, last) => {
                    first.validate_constants(ctx)?;
                    last.validate_constants(ctx)?;
                }
                Input::Table(_) => {}
            }
        }
        Ok(())
    }
    fn rows(&self, ctx: &Context, outer: &[Scalar]) -> ResultOf<Vec<Row>> {
        let mut inputs = vec![];
        let mut base = outer.len();
        for join in &self.joins {
            let (fixed, dynamic) = match &join.input {
                Input::Table(source) => {
                    let mut scan = Metadata::scan(*source);
                    // Avoid materializing unrelated composite descriptors for
                    // point lookups. The normal filter still checks each row.
                    if matches!(*source, Source::Types | Source::Class | Source::Attribute)
                        && self.joins.len() == 1
                        && let Some(predicate) = &self.filter
                    {
                        push_key(predicate, outer.len(), ctx, &mut scan);
                    }
                    (source.inventory(), (ctx.scan)(scan)?)
                }
                Input::Derived(branches) => {
                    let mut rows = vec![];
                    for q in branches {
                        rows.extend(q.rows(ctx, &[])?);
                    }
                    (&[][..], rows)
                }
                Input::Series(first, last) => {
                    let mut series = vec![];
                    if let (Integer(first), Integer(last)) =
                        (first.eval(ctx, &[], &[])?, last.eval(ctx, &[], &[])?)
                    {
                        for i in first..=last {
                            ctx.charge(32)?;
                            series.push(vec![Integer(i)]);
                        }
                    }
                    (&[][..], series)
                }
            };
            for row in &dynamic {
                ctx.retain(row)?;
            }
            let mut predicates = vec![];
            if let Some(filter) = &self.filter {
                filter.push_filters(base..base + join.width, &mut predicates);
            }
            base += join.width;
            inputs.push(Rows {
                predicates,
                join,
                fixed,
                dynamic,
            });
        }
        let mut groups = BTreeMap::<Row, Vec<Row>>::new();
        let aggregate = self
            .projection
            .iter()
            .chain(&self.order)
            .any(Value::aggregate);
        if aggregate && self.group.is_empty() {
            groups.insert(vec![], vec![]);
        }
        let mut result = vec![];
        visit(&inputs, ctx, &mut outer.to_vec(), &mut |row| {
            if !passes(&self.filter, ctx, row)? {
                return Ok(());
            }
            if aggregate || !self.group.is_empty() {
                ctx.retain(row)?;
                groups
                    .entry(keys(&self.group, ctx, row)?)
                    .or_default()
                    .push(row.to_vec());
            } else {
                self.project(ctx, row, &[], &mut result)?;
            }
            Ok(())
        })?;
        for group in groups.into_values() {
            self.project(
                ctx,
                group.first().map_or(outer, Vec::as_slice),
                &group,
                &mut result,
            )?;
        }
        // Window keys precede the final sort keys until numbering is complete.
        for (index, value) in self.projection.iter().enumerate() {
            if matches!(&value.kind, Node::Call(op,_) if op=="row_number") {
                result.sort_by(|a, b| compare_keys(&a.0[..2], &b.0[..2]));
                let mut last = None;
                let mut n = 0;
                for (keys, row) in &mut result {
                    let partition = keys.remove(0);
                    keys.remove(0);
                    if last.as_ref() != Some(&partition) {
                        n = 0;
                        last = Some(partition);
                    }
                    n += 1;
                    row[index] = Integer(n);
                    for (key, order) in keys.iter_mut().zip(&self.order) {
                        if matches!(order.kind,Node::Output(i) if i==index) {
                            *key = Integer(n);
                        }
                    }
                }
            }
        }
        result.sort_by(|a, b| {
            for ((x, y), desc) in a.0.iter().zip(&b.0).zip(&self.descending) {
                let cmp = (x == &Null, x).cmp(&(y == &Null, y));
                if !cmp.is_eq() {
                    return if *desc { cmp.reverse() } else { cmp };
                }
            }
            std::cmp::Ordering::Equal
        });
        if self.distinct {
            result.dedup_by(|a, b| a.0[0] == b.0[0]);
        }
        Ok(result
            .into_iter()
            .take(self.limit)
            .map(|(_, r)| r)
            .collect())
    }

    fn project(
        &self,
        ctx: &Context,
        row: &[Scalar],
        group: &[Row],
        out: &mut Vec<(Row, Row)>,
    ) -> ResultOf<()> {
        let mut columns = vec![];
        let mut window = vec![];
        let mut width = None;
        for v in &self.projection {
            let expanded = if let Node::Call(op, args) = &v.kind
                && op == "row_number"
            {
                window = keys(args, ctx, row)?;
                (false, vec![Null])
            } else if let Node::Call(op, args) = &v.kind
                && matches!(
                    op.as_str(),
                    "unnest" | "generate_subscripts" | "ordinal" | "expand"
                )
            {
                let ty = args[0].field.ty;
                let mut items = elements(&args[0].eval(ctx, row, group)?, ty)?;
                if op == "expand" {
                    for (n, item) in items.iter_mut().enumerate() {
                        *item = Text(format!("({},{})", item.text(), n + 1));
                    }
                } else if op == "ordinal" {
                    for (n, item) in items.iter_mut().enumerate() {
                        *item = Integer(n as i64 + 1);
                    }
                } else if op == "generate_subscripts" {
                    let start = i64::from(!matches!(ty, Type::Int2Vector | Type::OidVector));
                    if args[1].eval(ctx, row, group)? != Integer(1) {
                        items.clear()
                    }
                    for (n, item) in items.iter_mut().enumerate() {
                        *item = Integer(start + n as i64)
                    }
                }
                width = Some(width.unwrap_or(0).max(items.len()));
                (true, items)
            } else {
                (false, vec![v.eval(ctx, row, group)?])
            };
            columns.push(expanded);
        }
        for n in 0..width.unwrap_or(1) {
            let projected = columns
                .iter()
                .map(|(many, vs)| vs.get(if *many { n } else { 0 }).cloned().unwrap_or(Null))
                .collect::<Row>();
            let mut order = window.clone();
            order.extend(
                self.order
                    .iter()
                    .map(|v| match v.kind {
                        Node::Output(i) => Ok(projected[i].clone()),
                        _ => v.eval(ctx, row, group),
                    })
                    .collect::<ResultOf<Row>>()?,
            );
            ctx.retain(&projected)?;
            ctx.retain(&order)?;
            out.push((order, projected));
        }
        Ok(())
    }
}
// PostgreSQL defaults to NULLS LAST for ascending keys.
fn compare_keys(left: &[Scalar], right: &[Scalar]) -> std::cmp::Ordering {
    left.iter()
        .map(|s| (s == &Null, s))
        .cmp(right.iter().map(|s| (s == &Null, s)))
}
fn keys(values: &[Value], ctx: &Context, row: &[Scalar]) -> ResultOf<Row> {
    values.iter().map(|v| v.eval(ctx, row, &[])).collect()
}
fn passes(test: &Option<Value>, ctx: &Context, row: &[Scalar]) -> ResultOf<bool> {
    match test {
        None => Ok(true),
        Some(v) => match v.eval(ctx, row, &[])? {
            Bool(b) => Ok(b),
            Null => Ok(false),
            _ => Err(error("42804", "expected boolean")),
        },
    }
}
impl Value {
    fn eval(&self, ctx: &Context, row: &[Scalar], group: &[Row]) -> ResultOf<Scalar> {
        ctx.charge(1)?;
        match &self.kind {
            Node::Output(_) => Err(error("42803", "invalid output reference")),
            Node::Literal(v) => Ok(v.clone()),
            Node::Session(i) => (ctx.scan)(Metadata::session_field(*i))?
                .into_iter()
                .next()
                .and_then(|r| r.into_iter().next())
                .ok_or_else(exhausted),
            Node::Column(i) => row
                .get(*i)
                .cloned()
                .ok_or_else(|| error("42803", "ungrouped column")),
            Node::Parameter(i) => ctx
                .params
                .get(*i)
                .cloned()
                .ok_or_else(|| error("42P02", "missing parameter")),
            Node::Cast(v) => {
                let item = v.eval(ctx, row, group)?;
                if matches!(
                    self.field.ty,
                    Type::Regtype | Type::Regproc | Type::Regclass
                ) {
                    alias(item, self.field.ty, Some(ctx))
                } else {
                    cast(item, self.field.ty)
                }
            }
            Node::Subquery(op, q) => {
                let mut rows = q.rows(ctx, row)?;
                match op.as_str() {
                    "exists" => Ok(Bool(!rows.is_empty())),
                    "array" => Ok(pack(
                        &rows.into_iter().map(|mut r| r.remove(0)).collect::<Row>(),
                        self.field.ty,
                    )),
                    _ if rows.len() > 1 => Err(error("21000", "multiple rows in scalar subquery")),
                    _ => Ok(rows.pop().map_or(Null, |mut r| r.remove(0))),
                }
            }
            Node::CountAll => Ok(Integer(group.len() as i64)),
            Node::Aggregate(op, arg, order) => {
                let mut pairs = vec![];
                for row in group {
                    let key = keys(order, ctx, row)?;
                    let value = arg.eval(ctx, row, &[])?;
                    ctx.retain(&key)?;
                    ctx.retain(std::slice::from_ref(&value))?;
                    pairs.push((key, value));
                }
                pairs.sort_by(|a, b| compare_keys(&a.0, &b.0));
                let vals = pairs.into_iter().map(|(_, v)| v).collect::<Row>();
                if op == "array_agg" {
                    return Ok(if vals.is_empty() {
                        Null
                    } else {
                        pack(&vals, self.field.ty)
                    });
                }
                // Boolean ordering makes min the conjunction of all non-NULL inputs.
                Ok(vals
                    .into_iter()
                    .filter(|v| v != &Null)
                    .min()
                    .unwrap_or(Null))
            }
            Node::Call(op, args) => {
                if op == "case" {
                    let (test, branches) = if args.len().is_multiple_of(2) {
                        (args[0].eval(ctx, row, group)?, &args[1..])
                    } else {
                        (Bool(true), args.as_slice())
                    };
                    for pair in branches.as_chunks::<2>().0 {
                        if test != Null && pair[0].eval(ctx, row, group)? == test {
                            return pair[1].eval(ctx, row, group);
                        }
                    }
                    return branches.last().unwrap().eval(ctx, row, group);
                }
                // Skip correlated subqueries once the preceding predicate
                // has decided the result, preserving SQL three-valued logic.
                let mut values = Vec::with_capacity(args.len());
                for arg in args {
                    let v = arg.eval(ctx, row, group)?;
                    if (op == "and" && v == Bool(false)) || (op == "or" && v == Bool(true)) {
                        return Ok(v);
                    }
                    values.push(v);
                }
                evaluate(op, &values, args, self.field.ty, ctx)
            }
        }
    }
}
fn evaluate(op: &str, v: &[Scalar], args: &[Value], ty: Type, ctx: &Context) -> ResultOf<Scalar> {
    let invalid = || error("42883", "invalid catalog expression");
    Ok(match op {
        "array" => pack(v, ty),
        "nullif" => {
            if v[0] == v[1] {
                Null
            } else {
                v[0].clone()
            }
        }
        "json_build_object" => {
            if !v.len().is_multiple_of(2) {
                return Err(error("22023", "expected key/value pairs"));
            }
            let mut pairs = vec![];
            for (i, pair) in v.as_chunks::<2>().0.iter().enumerate() {
                if pair[0] == Null {
                    return Err(error("22004", "null JSON key"));
                }
                let ty = args[2 * i + 1].field.ty;
                let item = match &pair[1] {
                    s if s != &Null && expression::element(ty).is_ok() => {
                        let values = elements(s, ty)?
                            .into_iter()
                            .map(|x| match x {
                                Null => serde_json::Value::Null,
                                Integer(n) => n.into(),
                                Bool(b) => b.into(),
                                s => s.text().into(),
                            })
                            .collect();
                        serde_json::Value::Array(values).to_string()
                    }
                    Null => "null".into(),
                    Bool(b) => b.to_string(),
                    Integer(i) => i.to_string(),
                    s => serde_json::Value::String(s.text()).to_string(),
                };
                pairs.push(format!(
                    "{} : {item}",
                    serde_json::Value::String(pair[0].text())
                ));
            }
            Text(format!("{{{}}}", pairs.join(", ")))
        }
        "istrue" => Bool(v[0] == Bool(true)),
        "isnull" => Bool(v[0] == Null),
        "notnull" => Bool(v[0] != Null),
        "and" if v.contains(&Bool(false)) => Bool(false),
        "or" if v.contains(&Bool(true)) => Bool(true),
        "in" | "notin" if v[0] != Null && v[1..].iter().any(|item| oid(item) == oid(&v[0])) => {
            Bool(op == "in")
        }
        "format_type" if v[0] != Null => format_type(ctx, oid(&v[0]), &v[1])?,
        "array_position" => elements(&v[0], args[0].field.ty)?
            .iter()
            .position(|x| oid(x) == oid(&v[1]))
            .map_or(Null, |i| {
                Integer(
                    i as i64
                        + i64::from(!matches!(
                            args[0].field.ty,
                            Type::Int2Vector | Type::OidVector
                        )),
                )
            }),
        "any" if v[1] != Null => {
            let items = elements(&v[1], args[1].field.ty)?;
            // No comparisons means false even for a NULL left operand.
            if items.is_empty() {
                Bool(false)
            } else if v[0] == Null {
                Null
            } else if items.iter().any(|item| oid(item) == oid(&v[0])) {
                Bool(true)
            } else if items.contains(&Null) {
                Null
            } else {
                Bool(false)
            }
        }
        _ if v.contains(&Null) => Null,
        "record_x" | "record_n" => {
            let record = v[0].text();
            let (item, n) = record
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .and_then(|s| s.split_once(','))
                .ok_or_else(invalid)?;
            cast(Text(if op == "record_x" { item } else { n }.into()), ty)?
        }
        "pg_has_role" | "has_database_privilege" => privilege(ctx, op, v)?,
        "in" | "notin" => Bool(op == "notin"),
        "pg_get_expr" => {
            let id = oid(&v[1]);
            if id == Integer(0) || Source::Class.inventory().iter().any(|r| r[0] == id) {
                v[0].clone()
            } else {
                let mut scan = Metadata::scan(Source::Class);
                scan.filters.push(Filter::Values(0, vec![id]));
                if (ctx.scan)(scan)?.is_empty() {
                    Null
                } else {
                    v[0].clone()
                }
            }
        }
        "pg_get_constraintdef" => keys::constraint(ctx, oid(&v[0]))?,
        "pg_get_indexdef" => keys::index(ctx, oid(&v[0]), v.get(1))?,
        "pg_get_serial_sequence" => keys::serial(ctx, &v[0], &v[1])?,
        "to_regclass" => match regclass(v[0].clone(), ctx) {
            Err(e) if matches!(e.code, "42P01" | "3F000") => Null,
            x => x?,
        },
        "to_regtype" => to_regtype(v[0].clone(), ctx)?,
        "pg_type_is_visible" => {
            let id = oid(&v[0]);
            if let Some(r) = Source::Types.inventory().iter().find(|r| r[0] == id) {
                if r[5] == Integer(13699) {
                    Bool(info_visible(ctx, &r[1])?)
                } else {
                    Bool(!shadowed(ctx, &r[1])?)
                }
            } else {
                type_display(ctx, &id)?.map_or(Null, |s| Bool(!s.contains('.')))
            }
        }
        "current_schemas" => {
            let mut path = vec![];
            if v[0] == Bool(true) && !ctx.path.contains(&"pg_catalog") {
                path.push(Text("pg_catalog".into()))
            }
            for &schema in &ctx.path {
                let name = Text(schema.into());
                if !path.contains(&name) {
                    path.push(name);
                }
            }
            pack(&path, Type::NameArray)
        }
        "array_lower" | "array_upper" | "subscript" => {
            let array = args[0].field.ty;
            let items = elements(&v[0], array)?;
            let vector = matches!(array, Type::Int2Vector | Type::OidVector);
            let lower = i64::from(!vector);
            let Integer(i) = v[1] else {
                return Err(invalid());
            };
            if op == "subscript" {
                i.checked_sub(lower)
                    .and_then(|n| items.get(n as usize))
                    .cloned()
                    .unwrap_or(Null)
            } else if i != 1 || (!vector && items.is_empty()) {
                Null
            } else if op == "array_lower" {
                Integer(lower)
            } else {
                Integer(lower + items.len() as i64 - 1)
            }
        }
        "and" => Bool(true),
        "or" => Bool(false),
        "not" => Bool(v[0] == Bool(false)),
        "=" => Bool(oid(&v[0]) == oid(&v[1])),
        "!=" => Bool(oid(&v[0]) != oid(&v[1])),
        "<=" => Bool(oid(&v[0]) <= oid(&v[1])),
        ">=" => Bool(oid(&v[0]) >= oid(&v[1])),
        ">" => Bool(oid(&v[0]) > oid(&v[1])),
        "<" => Bool(oid(&v[0]) < oid(&v[1])),
        "+" | "-" => {
            let [Integer(a), Integer(b)] = v else {
                return Err(invalid());
            };
            Integer(
                if op == "+" {
                    a.checked_add(*b)
                } else {
                    a.checked_sub(*b)
                }
                .ok_or_else(exhausted)?,
            )
            .cast(Type::Int4, chrono_tz::UTC)?
        }
        "||" => Text(v[0].text() + &v[1].text()),
        "~" | "!~" => {
            let pattern = v[1].text();
            let prefix = pattern
                .strip_prefix('^')
                .filter(|p| p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
                .ok_or_else(|| error("0A000", "expected literal prefix pattern"))?;
            Bool(v[0].text().starts_with(prefix) == (op == "~"))
        }
        "&" => {
            let [Integer(a), Integer(b)] = v else {
                return Err(invalid());
            };
            Integer(a & b)
        }
        "btrim" => {
            let chars = v[1].text();
            Text(v[0].text().trim_matches(|ch| chars.contains(ch)).to_owned())
        }
        "like" | "notlike" => Bool(
            like(
                &v[0].text(),
                &v[1].text(),
                &v.get(2).map_or_else(|| "\\".into(), Scalar::text),
                ctx,
            )? == (op == "like"),
        ),
        "pg_table_is_visible" => {
            let mut result = Null;
            let mut scan = Metadata::scan(Source::Class);
            scan.filters.push(Filter::Values(0, vec![oid(&v[0])]));
            let dynamic = (ctx.scan)(scan)?;
            for r in Source::Class.inventory().iter().chain(&dynamic) {
                if r[0] == oid(&v[0]) {
                    result = Bool(relation_visible(ctx, r)?);
                    break;
                }
            }
            result
        }
        _ => return Err(invalid()),
    })
}

fn like(s: &str, pattern: &str, escape: &str, ctx: &Context) -> ResultOf<bool> {
    let invalid = || error("22025", "invalid escape string");
    if escape.chars().count() > 1 {
        return Err(invalid());
    }
    let chars = s.chars().collect::<Vec<_>>();
    let mut matched = vec![false; chars.len() + 1];
    matched[0] = true;
    let mut tokens = pattern.chars();
    while let Some(c) = tokens.next() {
        ctx.charge(matched.len())?;
        let escaped = escape.starts_with(c);
        let c = if escaped {
            tokens.next().ok_or_else(invalid)?
        } else {
            c
        };
        if !escaped && c == '%' {
            for i in 1..matched.len() {
                matched[i] |= matched[i - 1];
            }
        } else {
            for i in (1..matched.len()).rev() {
                matched[i] = matched[i - 1] && ((!escaped && c == '_') || chars[i - 1] == c);
            }
            matched[0] = false;
        }
    }
    Ok(matched[chars.len()])
}

// Use the same non-secret login snapshot as pg_roles. Name lookups fail
// for unknown objects. Membership compares OIDs even for absent roles.
fn privilege(ctx: &Context, op: &str, values: &[Scalar]) -> ResultOf<Scalar> {
    let (user, object, privilege) = match values {
        [object, privilege] => (
            (ctx.scan)(Metadata::session_field(1))?
                .into_iter()
                .next()
                .and_then(|row| row.into_iter().next())
                .ok_or_else(exhausted)?,
            object,
            privilege,
        ),
        [user, object, privilege] => (user.clone(), object, privilege),
        _ => unreachable!(),
    };
    if user == Null {
        return Ok(Null);
    }
    let roles = (ctx.scan)(Metadata::scan(Source::Roles))?;
    let lookup = |rows: &[Row], key: &Scalar, code| {
        ctx.charge(rows.len())?;
        let column = usize::from(!matches!(key, Integer(_)));
        match rows.iter().position(|row| row.get(column) == Some(key)) {
            None if column == 1 => Err(error(code, "unknown catalog name")),
            index => Ok(index),
        }
    };
    let role_oid = |key: &Scalar| {
        if let Integer(oid) = key {
            return Ok(Integer(*oid));
        }
        let row = lookup(&roles, key, "42704")?.ok_or_else(exhausted)?;
        Ok(roles[row][0].clone())
    };
    let user_oid = role_oid(&user)?;
    let mode = privilege.text().to_ascii_lowercase();
    if op == "pg_has_role" {
        let target = role_oid(object)?;
        if matches!(mode.as_str(), "member" | "usage" | "set") {
            return Ok(Bool(user_oid == target));
        }
    } else {
        let databases = (ctx.scan)(Metadata::scan(Source::Databases))?;
        if lookup(&databases, object, "3D000")?.is_none() {
            return Ok(Null);
        }
        if matches!(mode.as_str(), "connect" | "temp" | "temporary" | "create") {
            return Ok(Bool(true));
        }
    }
    Err(error("22023", "unrecognized privilege type"))
}
// Stream bootstrap rows through the joins. Only a group or the final
// projection can retain them, and is charged against the snapshot budget.
impl Value {
    // Apply safe single-source conjuncts before visiting later joins. This
    // keeps an attribute scan for one table independent of unrelated joins.
    fn push_filters<'a>(&'a self, slots: std::ops::Range<usize>, out: &mut Vec<&'a Value>) {
        if let Node::Call(op, args) = &self.kind {
            if op == "and" {
                for arg in args {
                    arg.push_filters(slots.clone(), out);
                }
            } else if matches!(op.as_str(), "=" | "like" | "in")
                && matches!(args[0].kind,Node::Column(i) if slots.contains(&i))
                && args[1..]
                    .iter()
                    .all(|v| matches!(v.kind, Node::Literal(_) | Node::Parameter(_)))
            {
                out.push(self);
            }
        }
    }
}

struct Rows<'a> {
    predicates: Vec<&'a Value>,
    join: &'a Join,
    fixed: &'static [Row],
    dynamic: Vec<Row>,
}
impl Rows<'_> {
    fn matches(&self, ctx: &Context, row: &Row) -> ResultOf<bool> {
        for predicate in &self.predicates {
            if predicate.eval(ctx, row, &[])? != Bool(true) {
                return Ok(false);
            }
        }
        Ok(true)
    }
    // Immutable tables are sorted by leading OID, which can repeat. Following
    // these links must not spend the expression budget on a Cartesian product.
    fn candidates(&self, left: &[Scalar]) -> &[Row] {
        fn leading_key(on: &Value, left: &[Scalar]) -> Option<Scalar> {
            let Node::Call(op, args) = &on.kind else {
                return None;
            };
            if op == "and" {
                return args.iter().find_map(|v| leading_key(v, left));
            }
            if op == "="
                && let (Node::Column(a), Node::Column(b)) = (&args[0].kind, &args[1].kind)
                && *a.max(b) == left.len()
            {
                return left.get(*a.min(b)).map(oid);
            }
            None
        }
        if let Some(key) = self.join.on.as_ref().and_then(|v| leading_key(v, left)) {
            let start = self.fixed.partition_point(|row| row[0] < key);
            let end = self.fixed.partition_point(|row| row[0] <= key);
            return &self.fixed[start..end];
        }
        self.fixed
    }
}

fn visit(
    inputs: &[Rows],
    ctx: &Context,
    row: &mut Row,
    emit: &mut dyn FnMut(&[Scalar]) -> ResultOf<()>,
) -> ResultOf<()> {
    let Some((source, rest)) = inputs.split_first() else {
        return emit(row);
    };
    let base = row.len();
    let mut matched = false;
    for right in source.candidates(row).iter().chain(&source.dynamic) {
        ctx.charge(1)?;
        row.extend_from_slice(&right[..source.join.width]);
        if passes(&source.join.on, ctx, row)? {
            matched = true;
            if source.matches(ctx, row)? {
                visit(rest, ctx, row, emit)?;
            }
        }
        row.truncate(base);
    }
    if !matched && source.join.left {
        row.resize(base + source.join.width, Null);
        visit(rest, ctx, row, emit)?;
        row.truncate(base);
    }
    Ok(())
}

fn oid(value: &Scalar) -> Scalar {
    match value {
        Scalar::Registered(id, _) => Integer(i64::from(*id)),
        _ => value.clone(),
    }
}

// A dynamic composite keeps its qualified display name whenever a
// different schema supplied the first visible relation of that name.
fn shadowed(ctx: &Context, name: &Scalar) -> ResultOf<bool> {
    if !ctx.path.contains(&"pg_catalog") {
        return Ok(false);
    }
    Ok((ctx.scan)(Metadata::lookup_type(name.clone()))?
        .iter()
        .any(|r| r[1] == *name && !r.last().unwrap().text().contains('.')))
}

// Rank every matching class in the same ACL-filtered namespace order.
// Heap bindings alone omit generated indexes and identity sequences.
fn relation_visible(ctx: &Context, row: &Row) -> ResultOf<bool> {
    let mut scan = Metadata::scan(Source::Class);
    scan.filters.push(Filter::Values(1, vec![row[1].clone()]));
    let candidates = (ctx.scan)(scan)?;
    let namespaces = (ctx.scan)(Metadata::scan(Source::Namespace))?;
    let temp = (!ctx.path.contains(&"pg_temp_1")).then_some("pg_temp_1");
    let catalog = (!ctx.path.contains(&"pg_catalog")).then_some("pg_catalog");
    for schema in temp
        .into_iter()
        .chain(catalog)
        .chain(ctx.path.iter().copied())
    {
        if let Some(ns) = namespaces.iter().find(|ns| ns[1].text() == schema)
            && let Some(candidate) = Source::Class
                .inventory()
                .iter()
                .chain(&candidates)
                .find(|r| r[1] == row[1] && r[2] == ns[0])
        {
            return Ok(candidate[0] == row[0]);
        }
    }
    Ok(false)
}

fn regclass(value: Scalar, ctx: &Context) -> ResultOf<Scalar> {
    let raw = oid(&value).text();
    let (text, _) =
        alias_name(&raw, Type::Regclass).map_err(|_| error("42P01", "unknown relation"))?;
    let number = text.parse::<u32>().ok();
    if number == Some(0) || text == "-" {
        return Ok(Scalar::Registered(0, "-".into()));
    }
    let (schema, name) = text
        .split_once('.')
        .map_or((None, text.as_str()), |(s, n)| (Some(s), n));
    let schemas = (ctx.scan)(Metadata::scan(Source::Namespace))?;
    let mut scan = Metadata::scan(Source::Class);
    scan.filters.push(if let Some(n) = number {
        Filter::Values(0, vec![Integer(n.into())])
    } else {
        Filter::Values(1, vec![Text(name.into())])
    });
    let dynamic = (ctx.scan)(scan)?;
    for row in Source::Class.inventory().iter().chain(&dynamic) {
        let Integer(id) = row[0] else { unreachable!() };
        if number.map_or_else(|| row[1].text() != name, |n| id != i64::from(n)) {
            continue;
        }
        let Some(ns) = schemas.iter().find(|r| r[0] == row[2]) else {
            continue;
        };
        let namespace = ns[1].text();
        let visible = relation_visible(ctx, row)?;
        if number.is_none()
            && !schema.map_or(visible, |s| {
                s == namespace || (s == "pg_temp" && namespace == "pg_temp_1")
            })
        {
            continue;
        }
        let bare = keys::identifier(&row[1]);
        let namespace = keys::identifier(&ns[1]);
        return Ok(Scalar::Registered(
            id as u32,
            if visible {
                bare
            } else {
                format!("{namespace}.{bare}")
            },
        ));
    }
    number
        .map(|n| Scalar::Registered(n, n.to_string()))
        .ok_or_else(|| error("42P01", "unknown relation"))
}

fn to_regtype(value: Scalar, ctx: &Context) -> ResultOf<Scalar> {
    match alias(value, Type::Regtype, Some(ctx)) {
        Err(e) if e.code == "42704" => Ok(Null),
        x => x,
    }
}

fn info_visible(ctx: &Context, name: &Scalar) -> ResultOf<bool> {
    let Some(index) = ctx.path.iter().position(|s| *s == "information_schema") else {
        return Ok(false);
    };
    if index == 0 {
        return Ok(true);
    }
    let schemas = (ctx.scan)(Metadata::scan(Source::Namespace))?;
    let composites = (ctx.scan)(Metadata::lookup_type(name.clone()))?;
    Ok(!schemas.iter().any(|ns| {
        ctx.path[..index].contains(&ns[1].text().as_str())
            && composites.iter().any(|row| row[5] == ns[0])
    }))
}

fn type_display(ctx: &Context, id: &Scalar) -> ResultOf<Option<String>> {
    if let Some(row) = Source::Types.inventory().iter().find(|r| r[0] == *id) {
        let display = row.last().unwrap();
        if row[1].text().starts_with('_')
            && let Some(element) = type_display(ctx, &row[13])?
        {
            return Ok(Some(format!("{element}[]")));
        }
        if row[5] == Integer(13699) && info_visible(ctx, &row[1])? {
            return Ok(Some(row[1].text()));
        }
        if row[1] == *display && shadowed(ctx, &row[1])? {
            return Ok(Some(format!("pg_catalog.{}", display.text())));
        }
        return Ok(Some(display.text()));
    }
    Ok((ctx.scan)(Metadata::lookup_type(id.clone()))?
        .iter()
        .find(|r| r[0] == *id)
        .and_then(|r| r.last())
        .map(Scalar::text))
}

// Scan identifiers before normalizing separators. Quoted type names
// bypass SQL aliases. All dimensions share the same array identity.
fn alias_name(raw: &str, ty: Type) -> ResultOf<(String, bool)> {
    let mut tokens = scan::tokens(raw)?
        .into_iter()
        .map(|span| &raw[span])
        .collect::<Vec<_>>();
    let mut array = false;
    if ty == Type::Regtype {
        while tokens.last() == Some(&"]") {
            tokens.pop();
            if tokens.last().is_some_and(|s| s.parse::<u32>().is_ok()) {
                tokens.pop();
            }
            if tokens.pop() != Some("[") {
                return Err(error("42601", "invalid array dimension"));
            }
            array = true;
        }
        if tokens
            .last()
            .is_some_and(|s| s.eq_ignore_ascii_case("array"))
        {
            tokens.pop();
            if tokens.is_empty() {
                return Err(error("42601", "ARRAY requires an element type"));
            }
            array = true;
        }
    }
    let mut text = String::new();
    let mut quoted_name = false;
    let mut previous_word = false;
    for token in tokens {
        let quoted = token.starts_with('"');
        let word = quoted || token.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_');
        if previous_word && word {
            text.push(' ');
        }
        previous_word = word;
        if quoted {
            let name = &token[1..token.len() - 1];
            // PostgreSQL array typnames prefix their element with an underscore.
            if !(identifier(name)
                || (ty == Type::Regtype && name.strip_prefix('_').is_some_and(identifier)))
            {
                return Err(if ty == Type::Regtype {
                    error("42704", "unknown type")
                } else {
                    error("42883", "unknown function")
                });
            }
            text.push_str(name);
            quoted_name = true;
        } else {
            text.push_str(&token.to_ascii_lowercase());
        }
    }
    if array {
        text.push_str("[]");
    }
    if ty == Type::Regtype {
        text = Metadata::type_spelling(&text)?;
    }
    Ok((text, quoted_name))
}

fn alias(value: Scalar, ty: Type, ctx: Option<&Context>) -> ResultOf<Scalar> {
    use Scalar::Registered;
    if value == Null {
        return Ok(Null);
    }
    if ty == Type::Regclass {
        return regclass(
            value,
            ctx.ok_or_else(|| error("42P01", "unknown relation"))?,
        );
    }
    let (text, quoted_name) = alias_name(&oid(&value).text(), ty)?;
    let number = if text == "-" {
        Some(0)
    } else {
        text.parse::<u32>().ok()
    };
    if number == Some(0) {
        return Ok(Registered(0, "-".into()));
    }
    let row_name = |row: &Row| {
        let Integer(id) = row[0] else { unreachable!() };
        let name = row.last().unwrap().text();
        Registered(id as u32, name)
    };
    if ty == Type::Regproc {
        let bare = text.strip_prefix("pg_catalog.").unwrap_or(&text);
        if let Some(r) = Source::Routines
            .inventory()
            .iter()
            .find(|r| number.map_or_else(|| r[1].text() == bare, |n| r[0] == Integer(i64::from(n))))
        {
            if number.is_none() && r.last() == Some(&Bool(true)) {
                return Err(error("42725", "ambiguous function name"));
            }
            let Integer(id) = r[0] else { unreachable!() };
            return Ok(Registered(id as u32, r[r.len() - 2].text()));
        }
    } else {
        // Quoted names use pg_type.typname, never SQL aliases like integer.
        let builtin = if quoted_name && !text.contains('.') {
            Metadata::builtin_type(&format!("pg_catalog.{text}"))
        } else {
            Metadata::builtin_type(&text)
        };
        if let Some(ctx) = ctx
            && (text.starts_with("information_schema.")
                || (!text.contains('.') && ctx.path.contains(&"information_schema")))
            && let Some(r) = Metadata::builtin_type(&format!(
                "information_schema.{}",
                text.rsplit('.').next().unwrap()
            ))
            && (text.contains('.') || info_visible(ctx, &r[1])?)
        {
            let Integer(n) = r[0] else { unreachable!() };
            return Ok(Registered(n as u32, type_display(ctx, &r[0])?.unwrap()));
        }
        if let Some(r) = builtin {
            if let Some(ctx) = ctx
                && shadowed(ctx, &r[1])?
            {
                let name = r[1].text();
                let array = text
                    .strip_suffix("[]")
                    .is_some_and(|elem| name.strip_prefix('_') == Some(elem));
                if text != name && !array {
                    let Integer(n) = r[0] else { unreachable!() };
                    return Ok(Registered(n as u32, type_display(ctx, &r[0])?.unwrap()));
                }
            } else {
                return Ok(row_name(r));
            }
        }
        if let Some(ctx) = ctx {
            if let Some(n) = number {
                if let Some(display) = type_display(ctx, &Integer(i64::from(n)))? {
                    return Ok(Registered(n, display));
                }
            } else {
                let schemas = (ctx.scan)(Metadata::scan(Source::Namespace))?;
                let bare = text.rsplit('.').next().unwrap();
                let key = bare
                    .strip_suffix("[]")
                    .map_or_else(|| bare.to_owned(), |elem| format!("_{elem}"));
                for row in (ctx.scan)(Metadata::lookup_type(Text(key)))? {
                    let display = row.last().unwrap().text();
                    let schema = schemas
                        .iter()
                        .find(|r| r[0] == row[5])
                        .map(|r| r[1].text())
                        .unwrap_or_default();
                    if display == text
                        || (!display.contains('.')
                            && (format!("{schema}.{display}") == text || row[1].text() == text))
                        || format!("{schema}.{}", row[1].text()) == text
                    {
                        return Ok(row_name(&row));
                    }
                }
            }
        }
    }
    if let Some(n) = number {
        return Ok(Registered(n, n.to_string()));
    }
    Err(if ty == Type::Regtype {
        error("42704", "unknown type")
    } else {
        error("42883", "unknown function")
    })
}

fn format_type(ctx: &Context, id: Scalar, modifier: &Scalar) -> ResultOf<Scalar> {
    if id == Integer(0) {
        return Ok(Text("-".into()));
    }
    let Some(name) = type_display(ctx, &id)? else {
        return Ok(Text("???".into()));
    };
    let Integer(n) = *modifier else {
        return Ok(Text(name));
    };
    let base = name.strip_suffix("[]").unwrap_or(&name);
    let suffix = &name[base.len()..];
    let display = match base {
        "character varying" if n >= 4 => format!("{base}({})", n - 4),
        "numeric" if n >= 4 => {
            let precision = (n - 4) >> 16;
            let scale = (((n - 4) & 2047) ^ 1024) - 1024;
            format!("numeric({precision},{scale})")
        }
        _ if base.starts_with("timestamp ") && n >= 0 => {
            base.replacen("timestamp", &format!("timestamp({n})"), 1)
        }
        _ => return Ok(Text(name)),
    };
    Ok(Text(display + suffix))
}

#[test]
fn discovery_to_regclass_propagates_catalog_budget_failures() {
    let ctx = Context {
        scan: &|_| Err(exhausted()),
        params: vec![],
        path: vec![],
        remaining: Cell::new(1024),
    };
    let err = evaluate(
        "to_regclass",
        &[Text("sample".into())],
        &[],
        Type::Regclass,
        &ctx,
    )
    .unwrap_err();
    assert_eq!(err.code, "54000");
}
