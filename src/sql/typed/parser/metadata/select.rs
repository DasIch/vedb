//! Bind catalog sources before their target lists. Outer slots prefix local
//! slots in a correlated query. A derived table gets a fresh scope.
use super::*;
mod eval;
mod expression;

pub(super) fn applies(words: &[&str]) -> bool {
    if words.contains(&"operator") {
        return false;
    }
    let catalog = words
        .iter()
        .enumerate()
        .any(|(i, w)| matches!(*w, "from" | "join") && Source::from(&words[i + 1..]).is_some());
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
        )
    });
    (!words.contains(&"from") && words.contains(&"regtype"))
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
    Derived(Box<Select>),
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
    Session(usize),
    Literal(Scalar),
    Parameter(usize),
    Cast(Box<Value>),
    Call(String, Vec<Value>),
    Subquery(String, Box<Select>),
    Aggregate(String, Box<Value>, Vec<Value>),
}

pub(crate) struct Select {
    joins: Vec<Join>,
    filter: Option<Value>,
    group: Vec<Value>,
    order: Vec<Value>,
    projection: Vec<Value>,
    pub params: Vec<Type>,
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
            Node::Aggregate(..) => true,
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

        query.params = params;
        Ok(query)
    }

    fn bind_select(
        &mut self,
        outer: &[Slot],
        depth: usize,
        params: &mut Vec<Type>,
    ) -> ResultOf<Select> {
        depth_check(depth)?;
        let start = self.at;
        let mut nesting = 0;
        let mut end = self.words.len();
        for (index, &word) in self.words.iter().enumerate().skip(start) {
            match word {
                "(" => nesting += 1,
                ")" | "from" | "where" | "group" | "order" if nesting == 0 => {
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
                let left = !joins.is_empty() && self.take("left");
                if !joins.is_empty() {
                    if left {
                        self.take("outer");
                    } else {
                        self.take("inner");
                    }
                    self.require("join")?;
                }
                let (input, fields, default) = if self.take("(") {
                    self.require("select")?;
                    let sub = self.bind_select(&[], depth + 1, params)?;
                    self.require(")")?;
                    let fields = sub.fields();
                    (Input::Derived(Box::new(sub)), fields, "")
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
                let width = fields.len();
                slots.extend(fields.into_iter().map(|field| Slot {
                    alias: alias.clone(),
                    field,
                    level: depth,
                }));
                let on = if joins.is_empty() {
                    None
                } else {
                    self.require("on")?;
                    Some(self.catalog_expr(&slots, depth, params, 0)?)
                };
                joins.push(Join {
                    input,
                    width,
                    left,
                    on,
                });
                if !matches!(self.peek(), "join" | "inner" | "left") {
                    break;
                }
            }
        }
        let after = self.at;
        self.at = start;
        let projection = self.list(|p| {
            let mut v = p.catalog_expr(&slots, depth, params, 0)?;
            if p.take("as") {
                v.field.name = p.catalog_name()?.into_owned();
            }
            Ok(v)
        })?;
        if self.at != end {
            return Err(self.syntax());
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
        let group = self.catalog_by("group", &slots, depth, params)?;
        let order = self.catalog_by("order", &slots, depth, params)?;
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
        if projection.iter().any(Value::aggregate) || !group.is_empty() {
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
        Ok(Select {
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
        params: &mut Vec<Type>,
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
