use super::*;

pub(super) fn element(ty: Type) -> ResultOf<Type> {
    use Type::*;
    Ok(match ty {
        Int2Vector | Int2Array => Int2,
        OidVector | OidArray => Oid,
        Int4Array => Int4,
        TextArray => Text,
        NameArray => Name,
        VarcharArray => Varchar,
        BoolArray => Bool,
        _ => return Err(error("42804", "expected an array")),
    })
}
fn array(ty: Type) -> ResultOf<Type> {
    use Type::*;
    Ok(match ty {
        Int2 => Int2Array,
        Oid => OidArray,
        Int4 => Int4Array,
        Text => TextArray,
        Name => NameArray,
        Varchar => VarcharArray,
        Bool => BoolArray,
        _ => return Err(error("0A000", "unsupported array element")),
    })
}

fn infer(slot: &mut Option<Type>, ty: Type) -> ResultOf<()> {
    if slot.is_some_and(|earlier| earlier != ty) {
        return Err(error("42P08", "inconsistent types deduced for parameter"));
    }
    *slot = Some(ty);
    Ok(())
}

fn numeric(ty: Type) -> bool {
    ty.integer()
        || matches!(
            ty,
            Type::Oid | Type::Regproc | Type::Regclass | Type::Regtype | Type::Float4
        )
}

// Both xid8 and pg_lsn comparisons require matching types.
fn comparable(left: Type, right: Type) -> bool {
    if matches!(left, Type::Xid8 | Type::PgLsn) || matches!(right, Type::Xid8 | Type::PgLsn) {
        left == right
    } else {
        (left == Type::Bool) == (right == Type::Bool) && numeric(left) == numeric(right)
    }
}

impl Value {
    pub(super) fn boolean(mut self) -> ResultOf<Self> {
        if let Node::Literal(v @ (Scalar::Text(_) | Scalar::Null)) = &mut self.kind {
            *v = eval::cast(v.clone(), Type::Bool)?;
            self.field.ty = Type::Bool;
        }
        if self.field.ty != Type::Bool {
            return Err(error("42804", "expected boolean"));
        }
        Ok(self)
    }
}

fn comparison_literal(arg: &mut Value, target: Type) -> ResultOf<()> {
    if let Node::Literal(v @ (Scalar::Text(_) | Scalar::Null)) = &mut arg.kind {
        *v = eval::cast(v.clone(), target)?;
        arg.field.ty = target;
    }
    if arg.field.ty != target && !(arg.field.ty.integer() && target.integer()) {
        return Err(error("42883", "incompatible comparison operands"));
    }
    Ok(())
}

fn value(name: &str, ty: Type, kind: Node) -> Value {
    Value {
        field: Field {
            name: name.into(),
            ty,
        },
        kind,
    }
}
pub(super) fn call(op: &str, ty: Type, args: Vec<Value>) -> Value {
    value("?column?", ty, Node::Call(op.into(), args))
}

impl Parser<'_> {
    pub(super) fn catalog_expr(
        &mut self,
        slots: &[Slot],
        depth: usize,
        params: &mut Vec<Option<Type>>,
        min: u8,
    ) -> ResultOf<Value> {
        depth_check(depth)?;
        let mut left = self.catalog_atom(slots, depth + 1, params)?;
        loop {
            if self.take("[") {
                let index = self.catalog_expr(slots, depth + 1, params, 0)?;
                self.require("]")?;
                if !index.field.ty.integer() {
                    return Err(error("42804", "array subscript must be an integer"));
                }
                let ty = element(left.field.ty)?;
                left = call("subscript", ty, vec![left, index]);
                continue;
            }
            if self.take(":") {
                if !self.adjacent(":") {
                    return Err(self.syntax());
                }
                left = self.catalog_cast(left, params, self.at - 2)?;
                continue;
            }
            let remaining = &self.words[self.at..];
            let (prec, op, len) = match remaining {
                ["or", ..] => (1, "or", 1),
                ["and", ..] => (2, "and", 1),
                ["is", "not", "null", ..] => (3, "notnull", 3),
                ["is", "true", ..] => (3, "istrue", 2),
                ["is", "null", ..] => (3, "isnull", 2),
                ["not", "like", ..] => (3, "notlike", 2),
                ["like", ..] => (3, "like", 1),
                ["!", "~", ..] => (3, "!~", 2),
                ["~", ..] => (3, "~", 1),
                ["&", ..] => (4, "&", 1),
                ["!", "=", ..] | ["<", ">", ..] => (3, "!=", 2),
                ["=", "any", ..] => (3, "any", 2),
                ["not", "in", ..] => (3, "notin", 2),
                ["<", "=", ..] => (3, "<=", 2),
                [">", "=", ..] => (3, ">=", 2),
                ["in", ..] => (3, "in", 1),
                ["=", ..] => (3, "=", 1),
                ["<", ..] => (3, "<", 1),
                [">", ..] => (3, ">", 1),
                ["|", "|", ..] => (4, "||", 2),
                ["+", ..] => (5, "+", 1),
                ["-", ..] => (5, "-", 1),
                _ => break,
            };
            if prec < min {
                break;
            }
            let operator = self.span();
            for word in &remaining[..len] {
                self.require(word)?;
            }
            let mut args = vec![left];
            if op == "istrue" && args[0].field.ty != Type::Bool {
                return Err(error("42804", "expected boolean"));
            }
            if matches!(op, "in" | "notin") {
                self.require("(")?;
                args.extend(self.list(|p| p.catalog_expr(slots, depth + 1, params, 0))?);
                self.require(")")?;
            } else if !matches!(op, "isnull" | "notnull" | "istrue") {
                args.push(self.catalog_expr(slots, depth + 1, params, prec + 1)?);
                if matches!(op, "like" | "notlike") && self.take("escape") {
                    args.push(self.catalog_expr(slots, depth + 1, params, prec + 1)?);
                }
            }
            if matches!(op, "~" | "!~")
                && !args
                    .iter()
                    .all(|arg| matches!(arg.field.ty, Type::Name | Type::Text | Type::Varchar))
            {
                return Err(error("42883", "regular expression requires text"));
            }
            if args.iter().any(|a| a.field.ty == Type::Xid8)
                && (matches!(op, "+" | "-" | "like" | "notlike")
                    || (op == "||"
                        && !args.iter().any(|a| {
                            matches!(a.field.ty, Type::Text | Type::Varchar | Type::Name)
                        })))
            {
                return Err(diagnostic(
                    self.sql,
                    &operator,
                    "42883",
                    "unsupported xid8 operator",
                ));
            }
            if op == "any" {
                let target = element(args[1].field.ty)?;
                if !comparable(args[0].field.ty, target) {
                    return Err(error("42883", "incompatible array comparison"));
                }
            }
            if matches!(
                op,
                "=" | "!=" | "<" | ">" | "<=" | ">=" | "in" | "notin" | "and" | "or"
            ) {
                let ty = if matches!(op, "and" | "or") {
                    Type::Bool
                } else {
                    args.iter()
                        .find(|a| {
                            !matches!(a.kind,Node::Literal(Scalar::Text(_) | Scalar::Null))
                                && !matches!(a.kind,Node::Parameter(i) if self.declared.get(i).copied().flatten().is_none())
                        })
                        .map_or(Type::Text, |a| a.field.ty)
                };
                // PostgreSQL resolves unknown comparison operands against
                // the OID operators, not the alias input routines.
                let ty = if matches!(ty, Type::Regclass | Type::Regtype | Type::Regproc) {
                    Type::Oid
                } else {
                    ty
                };
                for arg in &mut args {
                    if let Node::Parameter(i) = arg.kind
                        && self.declared.get(i).copied().flatten().is_none()
                    {
                        infer(&mut params[i], ty)?;
                        arg.field.ty = ty;
                    }
                    if let Node::Literal(v @ (Scalar::Text(_) | Scalar::Null)) = &mut arg.kind {
                        *v = eval::cast(v.clone(), ty)?;
                        arg.field.ty = ty;
                    }
                    if !matches!(op, "and" | "or") && !comparable(arg.field.ty, ty) {
                        return Err(diagnostic(
                            self.sql,
                            &operator,
                            "42883",
                            "incompatible comparison operands",
                        ));
                    }
                    if matches!(op, "and" | "or") && arg.field.ty != Type::Bool {
                        return Err(error("42804", "expected boolean"));
                    }
                }
            }
            left = call(
                op,
                match op {
                    "||" => Type::Text,
                    "+" | "-" => Type::Int4,
                    "&" if args.iter().all(|v| v.field.ty == Type::Int2) => Type::Int2,
                    "&" => return Err(error("42883", "expected smallint operands")),
                    _ => Type::Bool,
                },
                args,
            );
        }
        Ok(left)
    }

    fn catalog_cast(
        &mut self,
        v: Value,
        params: &mut [Option<Type>],
        at: usize,
    ) -> ResultOf<Value> {
        if self.catalog_prefix() {
            self.at += 2;
        }
        let mut ty = match self.peek() {
            "varchar" => Type::Varchar,
            "name" => Type::Name,
            "oid" => Type::Oid,
            "xid8" => Type::Xid8,
            "regtype" => Type::Regtype,
            "regclass" => Type::Regclass,
            "regproc" => Type::Regproc,
            "int2vector" => Type::Int2Vector,
            "oidvector" => Type::OidVector,
            word => Type::parse(word)
                .ok_or_else(|| diagnostic(self.sql, &self.span(), "42704", "unknown type"))?,
        };
        self.at += 1;
        if self.take("[") {
            self.require("]")?;
            ty = array(ty)?;
        }
        if v.field.ty == Type::PgLsn
            && !matches!(ty, Type::Text | Type::Name | Type::YesOrNo | Type::Varchar)
        {
            return Err(diagnostic(
                self.sql,
                &self.spans[at],
                "42846",
                "cannot cast type pg_lsn",
            ));
        }
        let registered = |t| matches!(t, Type::Regclass | Type::Regtype | Type::Regproc);
        let strings = |t| matches!(t, Type::Text | Type::YesOrNo | Type::Varchar | Type::Name);
        if ty == Type::Xid8 && v.field.ty == Type::Xid8 {
            return Ok(v);
        }
        if (ty == Type::Xid8 && !strings(v.field.ty)) || (v.field.ty == Type::Xid8 && !strings(ty))
        {
            return Err(diagnostic(
                self.sql,
                &self.spans[at],
                "42846",
                "unsupported xid8 cast",
            ));
        }
        if (registered(ty)
            && !(strings(v.field.ty)
                || v.field.ty.integer()
                || matches!(v.field.ty, Type::Oid)
                || ty == v.field.ty))
            || (registered(v.field.ty)
                && !(strings(ty)
                    || matches!(ty, Type::Int4 | Type::Int8 | Type::Oid)
                    || ty == v.field.ty))
        {
            return Err(error("42846", "unsupported OID alias cast"));
        }
        if let Node::Parameter(i) = v.kind
            && self.declared.get(i).copied().flatten().is_none()
        {
            infer(&mut params[i], ty)?;
        }
        if registered(ty) {
            let name = if v.field.name == "?column?" {
                ty.name().into()
            } else {
                v.field.name.clone()
            };
            return Ok(value(&name, ty, Node::Cast(Box::new(v))));
        }
        if let Node::Literal(Scalar::Text(s)) = &v.kind {
            let literal = eval::cast(Scalar::Text(s.clone()), ty).map_err(|e| {
                let literal = self.spans[..self.at]
                    .iter()
                    .rev()
                    .find(|r| self.sql[(*r).clone()].starts_with('\''));
                if let Some(span) = literal {
                    diagnostic(self.sql, span, e.code, e.message)
                } else {
                    e
                }
            })?;
            if !matches!(literal, Scalar::Text(_)) {
                return Ok(value(ty.name(), ty, Node::Literal(literal)));
            }
            return Ok(value(ty.name(), ty, Node::Cast(Box::new(v))));
        }
        let name = if v.field.name == "?column?"
            || matches!(&v.kind,Node::Cast(inner) if inner.field.name=="?column?")
        {
            ty.name()
        } else {
            &v.field.name
        };
        let name = name.to_owned();
        Ok(value(&name, ty, Node::Cast(Box::new(v))))
    }

    fn catalog_atom(
        &mut self,
        slots: &[Slot],
        depth: usize,
        params: &mut Vec<Option<Type>>,
    ) -> ResultOf<Value> {
        if self.peek() == "from" {
            return Err(self.syntax());
        }
        let span = self.span();
        if self.take("not") {
            return Ok(call(
                "not",
                Type::Bool,
                vec![self.catalog_expr(slots, depth, params, 3)?.boolean()?],
            ));
        }
        if self.take("case") {
            let mut args = vec![];
            let searched = self.peek() == "when";
            if !searched {
                args.push(self.catalog_expr(slots, depth, params, 0)?);
            }
            let mut ty = None;
            loop {
                self.require("when")?;
                let mut test = self.catalog_expr(slots, depth, params, 0)?;
                if !searched {
                    comparison_literal(&mut test, args[0].field.ty)?;
                }
                if searched && test.field.ty != Type::Bool {
                    return Err(error("42804", "CASE condition must be boolean"));
                }
                args.push(test);
                self.require("then")?;
                let result = self.catalog_expr(slots, depth, params, 0)?;
                args.push(result);
                if self.peek() != "when" {
                    break;
                }
            }
            args.push(if self.take("else") {
                self.catalog_expr(slots, depth, params, 0)?
            } else {
                value("?column?", Type::Text, Node::Literal(Scalar::Null))
            });
            self.require("end")?;
            for result in args[usize::from(!searched)..args.len() - 1]
                .iter()
                .rev()
                .step_by(2)
                .chain(args.last())
            {
                if !matches!(result.kind, Node::Literal(Scalar::Null))
                    && ty
                        .replace(result.field.ty)
                        .is_some_and(|t| t != result.field.ty)
                {
                    return Err(error("42804", "incompatible CASE branches"));
                }
            }
            return Ok(value(
                "case",
                ty.unwrap_or(Type::Text),
                Node::Call("case".into(), args),
            ));
        }
        if self.take("row_number") {
            self.require("(")?;
            self.require(")")?;
            self.require("over")?;
            self.require("(")?;
            self.require("partition")?;
            self.require("by")?;
            let partition = self.catalog_expr(slots, depth, params, 0)?;
            self.require("order")?;
            self.require("by")?;
            let order = self.catalog_expr(slots, depth, params, 0)?;
            self.require(")")?;
            return Ok(value(
                "row_number",
                Type::Int8,
                Node::Call("row_number".into(), vec![partition, order]),
            ));
        }
        if self.words[self.at..].starts_with(&["information_schema", ".", "_pg_expandarray"]) {
            self.at += 3;
            self.require("(")?;
            let array = self.catalog_expr(slots, depth, params, 0)?;
            self.require(")")?;
            if array.field.ty != Type::Int2Vector {
                return Err(error("42883", "expected smallint vector"));
            }
            return Ok(value(
                "_pg_expandarray",
                Type::Record,
                Node::Call("expand".into(), vec![array]),
            ));
        }
        if self.take("trim") {
            self.require("(")?;
            self.require("both")?;
            let chars = self.catalog_expr(slots, depth, params, 0)?;
            self.require("from")?;
            let arg = self.catalog_expr(slots, depth, params, 0)?;
            self.require(")")?;
            if ![arg.field.ty, chars.field.ty]
                .iter()
                .all(|ty| matches!(ty, Type::Text | Type::Varchar | Type::Name | Type::YesOrNo))
            {
                return Err(error("42883", "TRIM requires text operands"));
            }
            return Ok(value(
                "btrim",
                Type::Text,
                Node::Call("btrim".into(), vec![arg, chars]),
            ));
        }
        if self.take("cast") {
            let at = self.at - 1;
            self.require("(")?;
            let v = self.catalog_expr(slots, depth, params, 0)?;
            self.require("as")?;
            let v = self.catalog_cast(v, params, at)?;
            self.require(")")?;
            return Ok(v);
        }
        if self.take("(") || self.take("exists") || self.take("array") {
            let op = self.words[self.at - 1];
            if op == "array" && self.take("[") {
                let args = if self.take("]") {
                    vec![]
                } else {
                    let a = self.list(|p| p.catalog_expr(slots, depth, params, 0))?;
                    self.require("]")?;
                    a
                };
                let mut args = args;
                let elem = args
                    .iter()
                    .find(|a| !matches!(a.kind, Node::Literal(Scalar::Text(_) | Scalar::Null)))
                    .map_or(Type::Text, |a| a.field.ty);
                for a in &mut args {
                    if let Node::Literal(v) = &mut a.kind {
                        if (a.field.ty == Type::Xid8 || elem == Type::Xid8)
                            && !matches!(v, Scalar::Text(_) | Scalar::Null)
                            && a.field.ty != elem
                        {
                            return Err(error("42804", "incompatible array elements"));
                        }
                        *v = eval::cast(v.clone(), elem).map_err(|e| {
                            let pos = self.spans[..self.at]
                                .iter()
                                .rev()
                                .find(|r| self.sql[(*r).clone()].starts_with('\''))
                                .unwrap_or(&span);
                            diagnostic(self.sql, pos, e.code, e.message)
                        })?;
                        a.field.ty = elem;
                    } else if a.field.ty != elem {
                        return Err(error("42804", "incompatible array elements"));
                    }
                }
                let ty = array(elem)?;
                return Ok(value("array", ty, Node::Call(op.into(), args)));
            }
            if op != "(" {
                self.require("(")?;
            }
            let out = if self.take("select") {
                let sub = self.bind_select(slots, depth, params)?;
                if op != "exists" && sub.projection.len() != 1 {
                    return Err(self.syntax());
                }
                let f = &sub.projection[0].field;
                let (name, ty) = match op {
                    "exists" => ("exists", Type::Bool),
                    "array" => ("array", array(f.ty)?),
                    _ => (f.name.as_str(), f.ty),
                };
                let name = name.to_owned();
                value(&name, ty, Node::Subquery(op.into(), Box::new(sub)))
            } else if op == "(" {
                self.catalog_expr(slots, depth, params, 0)?
            } else {
                return Err(self.syntax());
            };
            self.require(")")?;
            if out.field.ty == Type::Record && self.take(".") {
                if self.take("n") {
                    if matches!(&out.kind,Node::Call(op,_) if op=="expand")
                        && let Node::Call(_, args) = out.kind
                    {
                        return Ok(value("n", Type::Int4, Node::Call("ordinal".into(), args)));
                    }
                    return Ok(value(
                        "n",
                        Type::Int4,
                        Node::Call("record_n".into(), vec![out]),
                    ));
                }
                self.require("x")?;
                if matches!(&out.kind,Node::Call(op,_) if op=="expand")
                    && let Node::Call(_, args) = out.kind
                {
                    return Ok(value("x", Type::Int2, Node::Call("unnest".into(), args)));
                }
                return Ok(value(
                    "x",
                    Type::Int2,
                    Node::Call("record_x".into(), vec![out]),
                ));
            }
            return Ok(out);
        }
        if let Some(&word) = self.words.get(self.at)
            && let Some(raw) = word.strip_prefix('$')
        {
            let i = raw
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=64).contains(n))
                .ok_or_else(|| self.syntax())?
                - 1;
            self.require(word)?;
            if i >= params.len() {
                params.resize(i + 1, None)
            }
            if let Some(Some(ty)) = self.declared.get(i) {
                params[i] = Some(*ty);
            }
            return Ok(value(
                "?column?",
                params[i].unwrap_or(Type::Text),
                Node::Parameter(i),
            ));
        }
        if self.peek().starts_with('\'') {
            return Ok(value(
                "?column?",
                Type::Text,
                Node::Literal(Scalar::Text(self.catalog_literal()?)),
            ));
        }
        if self.peek() == "-" || self.peek().starts_with(|c: char| c.is_ascii_digit()) {
            return Ok(value(
                "?column?",
                Type::Int4,
                Node::Literal(Scalar::Integer(self.number()?).cast(Type::Int4, chrono_tz::UTC)?),
            ));
        }
        if self.take("null") {
            return Ok(value("?column?", Type::Text, Node::Literal(Scalar::Null)));
        }
        if self.take("true") || self.take("false") {
            return Ok(value(
                "?column?",
                Type::Bool,
                Node::Literal(Scalar::Bool(self.words[self.at - 1] == "true")),
            ));
        }
        if self.take("current_user") {
            return Ok(value("current_user", Type::Name, Node::Session(1)));
        }
        if self.catalog_prefix() {
            self.at += 2;
        }
        let identifier = self.catalog_name()?;
        let first = identifier.as_ref();
        if self.take("(") {
            if first == "count" && self.take("*") {
                self.require(")")?;
                return Ok(value(first, Type::Int8, Node::CountAll));
            }
            let mut args = vec![];
            let mut order = vec![];
            if !self.take(")") {
                args = self.list(|p| p.catalog_expr(slots, depth, params, 0))?;
                order = self.catalog_by("order", slots, depth, params)?;
                self.require(")")?;
            }
            if args.is_empty()
                && let Some((i, &(name, ty))) =
                    Source::Session
                        .fields()
                        .iter()
                        .enumerate()
                        .find(|(_, (n, _))| {
                            *n == first
                                && !matches!(
                                    *n,
                                    "current_user" | "current_catalog" | "current_timestamp"
                                )
                        })
            {
                return Ok(value(name, ty, Node::Session(i)));
            }
            // Resolve unknown literals and parameters before Describe. Accept
            // only implicit conversions to the admitted function signatures.
            let expected: &[Type] = match first {
                "pg_type_is_visible" => &[Type::Oid],
                "current_schemas" => &[Type::Bool],
                "format_type" => &[Type::Oid, Type::Int4],
                "to_regtype" | "to_regclass" => &[Type::Text],
                "pg_table_is_visible" => &[Type::Oid],
                "pg_get_constraintdef" => &[Type::Oid, Type::Bool],
                "pg_get_indexdef" => &[Type::Oid, Type::Int4, Type::Bool],
                "pg_get_serial_sequence" => &[Type::Text, Type::Text],
                "pg_get_expr" => &[Type::PgNodeTree, Type::Oid, Type::Bool],
                "array_upper" | "array_lower" | "generate_subscripts" if args.len() == 2 => {
                    if element(args[0].field.ty).is_err() {
                        return Err(diagnostic(self.sql, &span, "42883", "expected array"));
                    }
                    &[args[0].field.ty, Type::Int4]
                }
                _ => &[],
            };
            for (arg, &target) in args.iter_mut().zip(expected) {
                match &mut arg.kind {
                    Node::Literal(v @ (Scalar::Text(_) | Scalar::Null)) => {
                        *v = eval::cast(v.clone(), target)?;
                        arg.field.ty = target;
                    }
                    Node::Parameter(i) if self.declared.get(*i).copied().flatten().is_none() => {
                        infer(&mut params[*i], target)?;
                        arg.field.ty = target;
                    }
                    _ if arg.field.ty == target
                        || matches!(
                            (arg.field.ty, target),
                            (
                                Type::Int2
                                    | Type::Int4
                                    | Type::Int8
                                    | Type::Regclass
                                    | Type::Regtype
                                    | Type::Regproc,
                                Type::Oid
                            ) | (Type::Int2, Type::Int4)
                                | (Type::Name | Type::YesOrNo | Type::Varchar, Type::Text)
                        ) => {}
                    _ => {
                        return Err(diagnostic(
                            self.sql,
                            &span,
                            "42883",
                            "incompatible catalog function arguments",
                        ));
                    }
                }
            }
            if let ("array_position", [array, needle]) = (first, args.as_mut_slice()) {
                let target =
                    element(array.field.ty).map_err(|_| error("42883", "expected array"))?;
                comparison_literal(needle, target)?;
            }
            if let ("nullif", [left, right]) = (first, args.as_mut_slice()) {
                comparison_literal(right, left.field.ty)?;
            }
            let ty = match (first, args.as_slice()) {
                ("array_agg", [v]) => array(v.field.ty)?,
                ("min", [v]) => v.field.ty,
                ("nullif", [a, _]) => a.field.ty,
                ("bool_and", [item]) if item.field.ty == Type::Bool => Type::Bool,
                ("pg_has_role" | "has_database_privilege", [objects @ .., privilege])
                    if matches!(objects, [_] | [_, _])
                        && objects.iter().all(|arg| {
                            matches!(
                                arg.field.ty,
                                Type::Text
                                    | Type::YesOrNo
                                    | Type::Varchar
                                    | Type::Name
                                    | Type::Oid
                                    | Type::Int4
                                    | Type::Int2
                            )
                        })
                        && matches!(
                            privilege.field.ty,
                            Type::Text | Type::YesOrNo | Type::Varchar | Type::Name
                        ) =>
                {
                    Type::Bool
                }
                ("pg_table_is_visible" | "pg_type_is_visible", [_]) => Type::Bool,
                ("current_schemas", [_]) => Type::NameArray,
                ("format_type", [_, _]) => Type::Text,
                ("to_regtype", [_]) => Type::Regtype,
                ("to_regclass", [_]) => Type::Regclass,
                ("pg_get_constraintdef", [_] | [_, _])
                | ("pg_get_indexdef", [_] | [_, _, _])
                | ("pg_get_serial_sequence", [_, _]) => Type::Text,
                ("pg_get_expr", [_, _] | [_, _, _]) => Type::Text,
                ("array_upper" | "array_lower", [_, _]) => Type::Int4,
                ("unnest", [v]) => {
                    element(v.field.ty).map_err(|_| error("42883", "expected array"))?
                }
                ("generate_subscripts" | "array_position", [_, _]) => Type::Int4,
                ("json_build_object", _) => Type::Json,
                _ => {
                    return Err(diagnostic(
                        self.sql,
                        &span,
                        "42883",
                        "unknown catalog function",
                    ));
                }
            };
            let kind = if matches!(first, "array_agg" | "min" | "bool_and") {
                if args.iter().chain(&order).any(Value::aggregate) {
                    return Err(error("42803", "aggregate function calls cannot be nested"));
                }
                Node::Aggregate(first.into(), Box::new(args.remove(0)), order)
            } else {
                Node::Call(first.into(), args)
            };
            return Ok(value(first, ty, kind));
        }
        let (alias, name) = if self.take(".") {
            (Some(first), self.catalog_name()?)
        } else {
            (None, identifier)
        };
        let nearest =
            alias.and_then(|a| slots.iter().rev().find(|s| s.alias == a).map(|s| s.level));
        let mut found = None;
        for (i, s) in slots.iter().enumerate().rev() {
            if nearest.is_some_and(|level| s.level < level) {
                break;
            }
            if alias.is_none_or(|a| s.alias == a) && s.field.name == name {
                if let Some((_, level)) = found {
                    if level == s.level {
                        return Err(diagnostic(self.sql, &span, "42702", "ambiguous column"));
                    }
                    break;
                }
                found = Some((i, s.level));
            }
        }
        let (i, _) =
            found.ok_or_else(|| diagnostic(self.sql, &span, "42703", "unknown catalog column"))?;
        Ok(Value {
            field: slots[i].field.clone(),
            kind: Node::Column(i),
        })
    }
}
