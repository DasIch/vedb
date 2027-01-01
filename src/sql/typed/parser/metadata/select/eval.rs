use super::*;
use Scalar::{Bool, Integer, Null, Text};
use std::{cell::Cell, collections::BTreeMap, sync::Arc};

struct Context<'a> {
    scan: &'a dyn Fn(Source) -> ResultOf<Vec<Row>>,
    visible: &'a dyn Fn(&str, i64) -> bool,
    params: Row,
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
                .map(|v| std::mem::size_of::<Scalar>() + if let Text(s) = v { s.len() } else { 0 })
                .sum::<usize>(),
        )
    }
}

pub(super) fn cast(v: Scalar, ty: Type) -> ResultOf<Scalar> {
    if v == Null {
        return Ok(Null);
    }
    match ty {
        Type::Regtype => Ok(Text(
            match v.text().as_str() {
                "int4" | "integer" | "pg_catalog.int4" => "integer",
                "int2" | "smallint" => "smallint",
                "int8" | "bigint" => "bigint",
                "text" => "text",
                "oid" => "oid",
                "boolean" | "bool" => "boolean",
                _ => return Err(error("42704", "unknown type")),
            }
            .into(),
        )),
        Type::Oid => oid_literal(&v.text()),
        Type::Name | Type::Varchar | Type::Char => literal(ty, v.text()),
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

impl Select {
    pub fn execute(
        &self,
        params: &[Option<Arc<str>>],
        scan: impl Fn(Source) -> ResultOf<Vec<Row>>,
        visible: impl Fn(&str, i64) -> bool,
    ) -> ResultOf<Vec<Row>> {
        let params = self
            .params
            .iter()
            .zip(params)
            .map(|(&ty, v)| cast(v.as_ref().map_or(Null, |s| Text(s.to_string())), ty))
            .collect::<ResultOf<Row>>()?;
        self.rows(
            &Context {
                params,
                scan: &scan,
                visible: &visible,
                remaining: Cell::new(96 * 1024),
            },
            &[],
        )
    }

    fn rows(&self, ctx: &Context, outer: &[Scalar]) -> ResultOf<Vec<Row>> {
        let mut rows = vec![outer.to_vec()];
        for join in &self.joins {
            let right = match &join.input {
                Input::Table(source) => (ctx.scan)(*source)?,
                Input::Derived(q) => q.rows(ctx, &[])?,
            };
            for row in &right {
                ctx.retain(row)?;
            }
            let mut next = vec![];
            for mut row in rows {
                let base = row.len();
                let mut matched = false;
                for r in &right {
                    ctx.charge(1)?;
                    row.extend_from_slice(r);
                    if passes(&join.on, ctx, &row)? {
                        ctx.retain(&row)?;
                        next.push(row.clone());
                        matched = true;
                    }
                    row.truncate(base);
                }
                if !matched && join.left {
                    row.resize(base + join.width, Null);
                    ctx.retain(&row)?;
                    next.push(row);
                }
            }
            rows = next;
        }
        let mut groups = BTreeMap::<Row, Vec<Row>>::new();
        let aggregate = self.projection.iter().any(Value::aggregate);
        if aggregate && self.group.is_empty() {
            groups.insert(vec![], vec![]);
        }
        let mut result = vec![];
        for row in rows {
            if !passes(&self.filter, ctx, &row)? {
                continue;
            }
            if aggregate || !self.group.is_empty() {
                groups
                    .entry(keys(&self.group, ctx, &row)?)
                    .or_default()
                    .push(row);
            } else {
                self.project(ctx, &row, &[], &mut result)?;
            }
        }
        for group in groups.into_values() {
            self.project(
                ctx,
                group.first().map_or(outer, Vec::as_slice),
                &group,
                &mut result,
            )?;
        }
        result.sort_by(|a, b| compare_keys(&a.0, &b.0));
        Ok(result.into_iter().map(|(_, r)| r).collect())
    }

    fn project(
        &self,
        ctx: &Context,
        row: &[Scalar],
        group: &[Row],
        out: &mut Vec<(Row, Row)>,
    ) -> ResultOf<()> {
        let order = keys(&self.order, ctx, row)?;
        let mut columns = vec![];
        let mut width = None;
        for v in &self.projection {
            let expanded = if let Node::Call(op, args) = &v.kind
                && matches!(op.as_str(), "unnest" | "generate_subscripts")
            {
                let ty = args[0].field.ty;
                let mut items = elements(&args[0].eval(ctx, row, group)?, ty)?;
                if op == "generate_subscripts" {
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
            ctx.retain(&projected)?;
            ctx.retain(&order)?;
            out.push((order.clone(), projected));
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
            Node::Literal(v) => Ok(v.clone()),
            Node::Session(i) => (ctx.scan)(Source::Session)?
                .into_iter()
                .next()
                .and_then(|r| r.get(*i).cloned())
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
            Node::Cast(v) => cast(v.eval(ctx, row, group)?, self.field.ty),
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
                    let condition = args[0].eval(ctx, row, group)?;
                    return args[if condition == Bool(true) { 1 } else { 2 }].eval(ctx, row, group);
                }
                let values = args
                    .iter()
                    .map(|v| v.eval(ctx, row, group))
                    .collect::<ResultOf<Row>>()?;
                evaluate(op, &values, args, self.field.ty, ctx)
            }
        }
    }
}
fn evaluate(op: &str, v: &[Scalar], args: &[Value], ty: Type, ctx: &Context) -> ResultOf<Scalar> {
    let invalid = || error("42883", "invalid catalog expression");
    Ok(match op {
        "array" => pack(v, ty),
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
        "in" if v[0] != Null && v[1..].contains(&v[0]) => Bool(true),
        "array_position" => elements(&v[0], args[0].field.ty)?
            .iter()
            .position(|x| x == &v[1])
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
            } else if items.contains(&v[0]) {
                Bool(true)
            } else if items.contains(&Null) {
                Null
            } else {
                Bool(false)
            }
        }
        _ if v.contains(&Null) => Null,
        "pg_has_role" | "has_database_privilege" => privilege(ctx, op, v)?,
        "in" => Bool(false),
        "and" => Bool(true),
        "or" => Bool(false),
        "not" => Bool(v[0] == Bool(false)),
        "=" => Bool(v[0] == v[1]),
        "!=" => Bool(v[0] != v[1]),
        ">" => Bool(v[0] > v[1]),
        "<" => Bool(v[0] < v[1]),
        "+" => {
            let [Integer(a), Integer(b)] = v else {
                return Err(invalid());
            };
            Integer(a.checked_add(*b).ok_or_else(exhausted)?).cast(Type::Int4, chrono_tz::UTC)?
        }
        "||" => Text(v[0].text() + &v[1].text()),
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
            for r in (ctx.scan)(Source::Class)? {
                if r[0] == v[0]
                    && let Integer(oid) = r[0]
                {
                    result = Bool((ctx.visible)(&r[1].text(), oid));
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
            (ctx.scan)(Source::Session)?
                .into_iter()
                .next()
                .and_then(|row| row.get(1).cloned())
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
    let roles = (ctx.scan)(Source::Roles)?;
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
        let databases = (ctx.scan)(Source::Databases)?;
        if lookup(&databases, object, "3D000")?.is_none() {
            return Ok(Null);
        }
        if matches!(mode.as_str(), "connect" | "temp" | "temporary" | "create") {
            return Ok(Bool(true));
        }
    }
    Err(error("22023", "unrecognized privilege type"))
}
