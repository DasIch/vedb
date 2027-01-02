//! Bind catalog sources before their target lists. Outer slots prefix local
//! slots in a correlated query. A derived table gets a fresh scope.
use super::*;
mod eval;
mod expression;

pub(super) fn applies(words: &[&str]) -> bool {
    let catalog = words
        .iter()
        .enumerate()
        .any(|(i, w)| matches!(*w, "from" | "join") && Source::from(&words[i + 1..]).is_some());
    if catalog
        && (words.iter().any(|w| {
            matches!(
                *w,
                "pg_index"
                    | "pg_constraint"
                    | "pg_depend"
                    | "pg_sequence"
                    | "pg_sequences"
                    | "pg_inherits"
                    | "pg_partitioned_table"
                    | "pg_am"
                    | "pg_opclass"
                    | "table_constraints"
                    | "key_column_usage"
                    | "pg_proc"
                    | "pg_extension"
                    | "pg_enum"
                    | "pg_range"
                    | "pg_operator"
                    | "pg_cast"
                    | "pg_collation"
            )
        }) || (words.contains(&"pg_type") && !words.contains(&"to_regtype")))
    {
        return true;
    }
    if words.contains(&"operator") {
        return false;
    }
    let nested = words.iter().filter(|w| **w == "select").count() > 1;
    let functions = words.iter().any(|w| {
        matches!(
            *w,
            "array"
                | "json_build_object"
                | "bool_and"
                | "array_agg"
                | "unnest"
                | "pg_has_role"
                | "has_database_privilege"
                | "array_position"
                | "generate_subscripts"
                | "format_type"
                | "pg_type_is_visible"
                | "current_schemas"
                | "array_upper"
                | "array_lower"
                | "regproc"
                | "regclass"
                | "to_regclass"
                | "pg_get_expr"
                | "pg_get_constraintdef"
                | "pg_get_indexdef"
                | "pg_get_serial_sequence"
                | "pg_current_xact_id"
                | "pg_current_wal_lsn"
                | "pg_last_wal_receive_lsn"
                | "pg_table_is_visible"
        )
    });
    (!words.contains(&"from") && (words.contains(&"regtype") || words.contains(&"to_regtype")))
        || (catalog
            && (nested
                || (words.contains(&":") && !words.contains(&"regtype"))
                || words.iter().any(|w| {
                    matches!(
                        *w,
                        "join"
                            | "current_user"
                            | "current_database"
                            | "case"
                            | "like"
                            | "exists"
                            | "pg_table_is_visible"
                            | "cast"
                            | "varchar"
                            | "is"
                            | "in"
                    )
                })
                || words
                    .iter()
                    .any(|w| w.starts_with('$') && !matches!(*w, "$1" | "$2" | "$3"))))
        || (functions && (catalog || !words.contains(&"from") || nested))
        || words.windows(2).any(|p| p == ["from", "("])
}

type ResultOf<T> = Result<T, Diagnostic>;
pub(super) struct Slot {
    alias: String,
    field: Field,
    level: usize,
}
enum Input {
    Table(Source),
    Series(Value, Value),
    Derived(Vec<Select>),
}
struct Join {
    input: Input,
    width: usize,
    left: bool,
    on: Option<Value>,
}
struct Value {
    field: Field,
    kind: Node,
}
enum Node {
    Column(usize),
    Output(usize),
    Session(usize),
    Literal(Scalar),
    Parameter(usize),
    Cast(Box<Value>),
    Call(String, Vec<Value>),
    Subquery(String, Box<Select>),
    CountAll,
    Aggregate(String, Box<Value>, Vec<Value>),
}

pub(crate) struct Select {
    joins: Vec<Join>,
    filter: Option<Value>,
    group: Vec<Value>,
    order: Vec<Value>,
    projection: Vec<Value>,
    distinct: bool,
    limit: usize,
    descending: Vec<bool>,
    pub params: Vec<Type>,
}

impl Select {
    // Enumerating all catalog columns needs room for both the window
    // ordering and the parent projection over the derived table.
    pub(crate) fn windowed_attributes(&self) -> bool {
        self.joins.iter().any(|join| match &join.input {
            Input::Table(Source::Attribute) => self
                .projection
                .iter()
                .any(|v| matches!(&v.kind,Node::Call(op,_) if op=="row_number")),
            Input::Derived(branches) => branches.iter().any(Self::windowed_attributes),
            _ => false,
        })
    }
}

impl Value {
    fn grouped(&self, group: &[Value], local: &std::ops::Range<usize>, nested: bool) -> bool {
        match &self.kind {
            Node::Column(i) => {
                !local.contains(i)
                    || group
                        .iter()
                        .any(|key| matches!(key.kind,Node::Column(j) if *i==j))
            }
            Node::Cast(a) => a.grouped(group, local, nested),
            Node::Call(_, args) => args.iter().all(|arg| arg.grouped(group, local, nested)),
            Node::Subquery(_, sub) => sub
                .projection
                .iter()
                .chain(&sub.filter)
                .chain(&sub.group)
                .chain(&sub.order)
                .chain(sub.joins.iter().filter_map(|j| j.on.as_ref()))
                .all(|expr| expr.grouped(group, local, true)),
            Node::Aggregate(_, arg, order) if nested => {
                arg.grouped(group, local, true)
                    && order.iter().all(|expr| expr.grouped(group, local, true))
            }
            _ => true,
        }
    }
    fn aggregate(&self) -> bool {
        match &self.kind {
            Node::CountAll | Node::Aggregate(..) => true,
            Node::Cast(a) => a.aggregate(),
            Node::Call(_, args) => args.iter().any(Self::aggregate),
            _ => false,
        }
    }
}
impl Select {
    pub fn fields(&self) -> Vec<Field> {
        self.projection.iter().map(|v| v.field.clone()).collect()
    }
}

fn depth_check(depth: usize) -> ResultOf<()> {
    if depth > 16 {
        return Err(error("54000", "catalog expression too deep"));
    }
    Ok(())
}

impl<'a> Parser<'a> {
    fn catalog_name(&mut self) -> ResultOf<std::borrow::Cow<'a, str>> {
        let word = *self.words.get(self.at).ok_or_else(|| self.syntax())?;
        if word.starts_with('"') {
            let raw = &self.sql[self.span()];
            self.require(word)?;
            return Ok(raw[1..raw.len() - 1].replace("\"\"", "\"").into());
        }
        self.ident()?;
        Ok(word.into())
    }

    pub(super) fn catalog_select(&mut self, outer: &[Slot], depth: usize) -> ResultOf<Select> {
        let mut params = vec![];
        let mut query = self.bind_select(outer, depth, &mut params)?;

        if query.projection.iter().any(|v| v.field.ty == Type::Record) {
            return Err(error("0A000", "select a field of the expanded record"));
        }
        query.params = params
            .into_iter()
            .map(|t| t.unwrap_or(Type::Text))
            .collect();
        Ok(query)
    }

    fn bind_select(
        &mut self,
        outer: &[Slot],
        depth: usize,
        params: &mut Vec<Option<Type>>,
    ) -> ResultOf<Select> {
        depth_check(depth)?;
        let distinct = if self.take("distinct") {
            self.require("on")?;
            self.require("(")?;
            let name = self.catalog_name()?.into_owned();
            self.require(")")?;
            Some(name)
        } else {
            None
        };
        let start = self.at;
        let mut nesting = 0;
        let mut end = self.words.len();
        for (index, &word) in self.words.iter().enumerate().skip(start) {
            match word {
                "(" => nesting += 1,
                ")" | "from" | "where" | "group" | "order" | "union" if nesting == 0 => {
                    end = index;
                    break;
                }
                ")" => nesting -= 1,
                _ => {}
            }
        }
        self.at = end;
        let mut slots: Vec<_> = outer
            .iter()
            .map(|s| Slot {
                alias: s.alias.clone(),
                field: s.field.clone(),
                level: s.level,
            })
            .collect();
        let mut joins = vec![];
        if self.take("from") {
            loop {
                if joins.len() >= 16 {
                    return Err(error("54000", "too many catalog joins"));
                }
                let comma = !joins.is_empty() && self.take(",");
                let left = !comma && !joins.is_empty() && self.take("left");
                if !joins.is_empty() && !comma {
                    if left {
                        self.take("outer");
                    } else {
                        self.take("inner");
                    }
                    self.require("join")?;
                }
                let (input, mut fields, default) = if self.take("generate_series") {
                    self.require("(")?;
                    let first = self.catalog_expr(&[], depth, params, 0)?;
                    self.require(",")?;
                    let last = self.catalog_expr(&[], depth, params, 0)?;
                    self.require(")")?;
                    if first.field.ty != Type::Int4 || last.field.ty != Type::Int4 {
                        return Err(error("42883", "expected integer series bounds"));
                    }
                    (
                        Input::Series(first, last),
                        vec![Field {
                            name: "generate_series".into(),
                            ty: Type::Int4,
                        }],
                        "generate_series",
                    )
                } else if self.take("(") {
                    self.require("select")?;
                    let sub = self.bind_select(&[], depth + 1, params)?;
                    let fields = sub.fields();
                    let mut branches = vec![sub];
                    while self.take("union") {
                        self.require("all")?;
                        self.require("select")?;
                        let next = self.bind_select(&[], depth + 1, params)?;
                        if next.projection.len() != fields.len() {
                            return Err(error(
                                "42601",
                                "UNION branches must have the same number of columns",
                            ));
                        }
                        if next
                            .projection
                            .iter()
                            .zip(&fields)
                            .any(|(v, f)| v.field.ty != f.ty)
                        {
                            return Err(error("42804", "incompatible UNION columns"));
                        }
                        branches.push(next);
                    }
                    // Unparenthesized ORDER BY and LIMIT apply to the entire set.
                    if branches.len() > 1
                        && branches
                            .iter()
                            .any(|q| !q.order.is_empty() || q.limit != usize::MAX)
                    {
                        return Err(error(
                            "0A000",
                            "ordering or limiting a UNION is unsupported",
                        ));
                    }
                    self.require(")")?;
                    (Input::Derived(branches), fields, "")
                } else {
                    let (source, n) = Source::from(&self.words[self.at..])
                        .ok_or_else(|| error("0A000", "unsupported catalog source"))?;
                    self.at += n;
                    let fields = source
                        .fields()
                        .iter()
                        .map(|&(name, ty)| Field {
                            name: name.into(),
                            ty,
                        })
                        .collect();
                    (Input::Table(source), fields, self.words[self.at - 1])
                };
                let alias = if matches!(self.peek(), "order" | "group") {
                    default.to_owned()
                } else {
                    self.catalog_alias(default)?
                };
                if slots[outer.len()..].iter().any(|s| s.alias == alias) {
                    return Err(error("42712", "duplicate table name"));
                }
                if matches!(input, Input::Series(..)) && self.take("(") {
                    fields[0].name = self.catalog_name()?.into_owned();
                    self.require(")")?;
                }
                let width = fields.len();
                slots.extend(fields.into_iter().map(|field| Slot {
                    alias: alias.clone(),
                    field,
                    level: depth,
                }));
                let on = if joins.is_empty() || comma {
                    None
                } else if self.take("using") {
                    self.require("(")?;
                    let key = self.catalog_name()?;
                    self.require(")")?;
                    let split = slots.len() - width;
                    let mut keys = vec![];
                    for range in [outer.len()..split, split..slots.len()] {
                        let mut matches = range.filter(|&i| slots[i].field.name == key);
                        let i = matches
                            .next()
                            .ok_or_else(|| error("42703", "unknown USING column"))?;
                        if matches.next().is_some() {
                            return Err(error("42702", "ambiguous USING column"));
                        }
                        keys.push(Value {
                            field: slots[i].field.clone(),
                            kind: Node::Column(i),
                        });
                    }
                    if keys[0].field.ty != keys[1].field.ty {
                        return Err(error("42883", "incompatible USING columns"));
                    }
                    Some(expression::call("=", Type::Bool, keys))
                } else {
                    self.require("on")?;
                    Some(self.catalog_expr(&slots, depth, params, 0)?.boolean()?)
                };
                joins.push(Join {
                    input,
                    width,
                    left,
                    on,
                });
                if !matches!(self.peek(), "," | "join" | "inner" | "left") {
                    break;
                }
            }
        }
        let after = self.at;
        self.at = start;
        let projection = if self.take("*") {
            // USING would need a merged key. Catalog inventory rows can also
            // have a different layout from PostgreSQL's complete descriptor.
            if !matches!(
                joins.as_slice(),
                [Join {
                    input: Input::Derived(_),
                    ..
                }]
            ) {
                return Err(error(
                    "0A000",
                    "catalog star requires a single derived table",
                ));
            }
            slots
                .iter()
                .enumerate()
                .skip(outer.len())
                .map(|(i, slot)| Value {
                    field: slot.field.clone(),
                    kind: Node::Column(i),
                })
                .collect()
        } else {
            self.list(|p| {
                let mut v = p.catalog_expr(&slots, depth, params, 0)?;
                if p.take("as") {
                    v.field.name = p.catalog_name()?.into_owned();
                }
                Ok(v)
            })?
        };
        if self.at != end {
            return Err(self.syntax());
        }
        let windows = projection
            .iter()
            .filter(|v| matches!(&v.kind, Node::Call(op,_) if op=="row_number"))
            .count();
        if windows > 1 || (windows == 1 && projection.iter().any(|v| matches!(&v.kind, Node::Call(op,_) if matches!(op.as_str(),"unnest"|"generate_subscripts"|"ordinal"|"expand")))) {
            return Err(error("0A000","multiple windows or window with set-returning function"));
        }
        if projection.len() > MAX_OUTPUT {
            return Err(error("54000", "too many projected fields"));
        }
        self.at = after;
        let filter = if self.take("where") {
            Some(self.catalog_expr(&slots, depth, params, 0)?)
        } else {
            None
        };
        let group = if self.take("group") {
            self.require("by")?;
            self.list(|p| {
                let start = p.at;
                let output_name = if (p.peek().starts_with('"') || identifier(p.peek()))
                    && matches!(
                        p.words.get(p.at + 1).copied(),
                        None | Some("," | ")" | "order" | "limit" | "union")
                    ) {
                    Some(p.catalog_name()?)
                } else {
                    None
                };
                let target = if let Some(name) = output_name
                    && !slots.iter().any(|s| s.field.name == name)
                    && let mut matches = projection.iter().filter(|v| v.field.name == name)
                    && let Some(v) = matches.next()
                {
                    for other in matches {
                        let same = match (&v.kind, &other.kind) {
                            (Node::Column(a), Node::Column(b)) => a == b,
                            (Node::Literal(a), Node::Literal(b)) => {
                                a == b && v.field.ty == other.field.ty
                            }
                            (Node::CountAll, Node::CountAll) => true,
                            _ => false,
                        };
                        if !same {
                            return Err(error("42702", "ambiguous GROUP BY column"));
                        }
                    }
                    v
                } else {
                    p.at = start;
                    let expr = p.catalog_expr(&slots, depth, params, 0)?;
                    let Node::Literal(literal) = &expr.kind else {
                        return Ok(expr);
                    };
                    if expr.field.name != "?column?" {
                        return Ok(expr);
                    }
                    let Scalar::Integer(n) = literal else {
                        return Err(error("42601", "non-integer constant in GROUP BY"));
                    };
                    usize::try_from(*n)
                        .ok()
                        .and_then(|n| n.checked_sub(1))
                        .and_then(|i| projection.get(i))
                        .ok_or_else(|| error("42P10", "GROUP BY position outside select list"))?
                };
                if target.aggregate() {
                    return Err(error(
                        "42803",
                        "aggregate functions are not allowed in GROUP BY",
                    ));
                }
                Ok(Value {
                    field: target.field.clone(),
                    kind: match &target.kind {
                        Node::Column(i) => Node::Column(*i),
                        Node::Literal(v) => Node::Literal(v.clone()),
                        _ => return Err(error("0A000", "unsupported GROUP BY expression")),
                    },
                })
            })?
        } else {
            vec![]
        };
        let mut descending = vec![];
        let order = if self.take("order") {
            self.require("by")?;
            self.list(|p| {
                // A standalone sort name resolves against output labels first.
                let start = p.at;
                let output = |i: usize, v: &Value| Value {
                    field: v.field.clone(),
                    kind: match v.kind {
                        Node::Column(j) => Node::Column(j),
                        _ => Node::Output(i),
                    },
                };
                let mut key = None;
                if matches!(
                    p.words.get(start + 1).copied(),
                    None | Some("," | ")" | "desc" | "asc" | "limit" | "union")
                ) && (p.peek().starts_with('"') || identifier(p.peek()))
                {
                    let name = p.catalog_name()?;
                    let mut found = projection
                        .iter()
                        .enumerate()
                        .filter(|(_, v)| v.field.name == name);
                    if let Some((i, v)) = found.next() {
                        if found.next().is_some() {
                            return Err(error("42702", "ambiguous ORDER BY column"));
                        }
                        key = Some(output(i, v));
                    } else {
                        p.at = start;
                    }
                }
                let key = if let Some(k) = key {
                    k
                } else {
                    let expr = p.catalog_expr(&slots, depth, params, 0)?;
                    // Cast literals can fold into constants. Only bare constants
                    // (including parenthesized ordinals) select output positions.
                    if let Node::Literal(literal) = &expr.kind
                        && expr.field.name == "?column?"
                    {
                        let Scalar::Integer(n) = literal else {
                            return Err(error("42601", "non-integer constant in ORDER BY"));
                        };
                        let invalid = || error("42P10", "ORDER BY position outside select list");
                        let i = usize::try_from(*n)
                            .ok()
                            .and_then(|n| n.checked_sub(1))
                            .ok_or_else(invalid)?;
                        output(i, projection.get(i).ok_or_else(invalid)?)
                    } else {
                        expr
                    }
                };
                descending.push(!p.take("asc") && p.take("desc"));
                Ok(key)
            })?
        } else {
            vec![]
        };
        let limit = if self.take("limit") {
            usize::try_from(self.number()?).map_err(|_| error("2201W", "negative LIMIT"))?
        } else {
            usize::MAX
        };
        // Validate at bind time even if a catalog scan will produce no rows.
        if filter
            .iter()
            .chain(&group)
            .chain(joins.iter().filter_map(|j| j.on.as_ref()))
            .any(Value::aggregate)
        {
            return Err(error(
                "42803",
                "aggregate functions are not allowed in this clause",
            ));
        }
        if let Some(predicate) = &filter
            && predicate.field.ty != Type::Bool
            && !matches!(predicate.kind, Node::Literal(Scalar::Null))
        {
            return Err(diagnostic(
                self.sql,
                &self.spans[after + 1],
                "42804",
                "WHERE must be boolean",
            ));
        }
        if projection.iter().chain(&order).any(Value::aggregate) || !group.is_empty() {
            for v in projection.iter().chain(&order) {
                if !v.grouped(&group, &(outer.len()..slots.len()), false) {
                    return Err(diagnostic(
                        self.sql,
                        &self.spans[start],
                        "42803",
                        "ungrouped column",
                    ));
                }
            }
        }
        if let Some(key) = &distinct
            && !order
                .first()
                .is_some_and(|v| matches!(v.kind, Node::Column(_)) && v.field.name == *key)
        {
            return Err(error(
                "42P10",
                "DISTINCT ON must match first ORDER BY column",
            ));
        }
        Ok(Select {
            distinct: distinct.is_some(),
            limit,
            descending,
            joins,
            filter,
            group,
            order,
            projection,
            params: vec![],
        })
    }
    fn catalog_by(
        &mut self,
        word: &str,
        slots: &[Slot],
        depth: usize,
        params: &mut Vec<Option<Type>>,
    ) -> ResultOf<Vec<Value>> {
        if !self.take(word) {
            return Ok(vec![]);
        }
        self.require("by")?;
        self.list(|p| {
            let key = p.catalog_expr(slots, depth, params, 0)?;
            if word == "order" {
                p.take("asc");
            }
            Ok(key)
        })
    }
}
