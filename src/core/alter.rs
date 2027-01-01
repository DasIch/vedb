//! ALTER keeps stable homes and integer keys. The catalog descriptor is
//! logical. Each immutable tuple still uses its page's physical descriptor.
//! !A<comma-separated int4 defaults>;<ordinary descriptor> identifies
//! trailing columns that can be absent on older pages.
use super::*;
use sql::{Alter, Field, Scalar, Type};

fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}

pub(super) fn split(text: &str) -> Option<(&str, &str)> {
    text.strip_prefix("!A")?.split_once(';')
}

fn values(text: &str) -> Result<Vec<i64>, InvalidRedo> {
    if text.is_empty() {
        return Ok(vec![]);
    }
    text.split(',')
        .map(|s| {
            s.parse::<i32>()
                .map(i64::from)
                .map_err(|_| "invalid default")
        })
        .collect()
}

pub(super) fn fits(ty: Type, n: i64) -> bool {
    match ty {
        Type::Int2 => i16::try_from(n).is_ok(),
        Type::Int4 => i32::try_from(n).is_ok(),
        Type::Int8 => true,
        _ => false,
    }
}

pub(super) fn fields(defaults: &str, base: &str) -> Result<Vec<Field>, InvalidRedo> {
    let defaults = values(defaults)?;
    if base.starts_with("!A") || base.starts_with("!@") || base.starts_with("!C") {
        return Err("invalid altered descriptor");
    }
    let fields = tuple::nested_fields(base)?;
    if defaults.len() >= fields.len()
        || fields
            .iter()
            .rev()
            .zip(defaults.iter().rev())
            .any(|(f, &n)| !fits(f.ty, n))
    {
        return Err("invalid default column");
    }
    Ok(fields)
}

impl Binding {
    pub(super) fn defaults(&self) -> Option<Vec<i64>> {
        split(&self.descriptor).map(|(list, _)| values(list).expect("validated defaults"))
    }
}

// Catalog replay may append one default or change one integer width.
// Ownership, constraint identity, names and the position of every key survive.
pub(super) fn transition(old: &str, new: &str, writer: Option<u64>) -> bool {
    let Some((list, _)) = split(new) else {
        return false;
    };
    if old.starts_with("!L")
        || partition::descriptor(old)
        || old.starts_with("!@")
        || old.starts_with("!C")
        || unique::constraint(old) != unique::constraint(new)
    {
        return false;
    }
    let (Ok(before), Ok(after)) = (tuple::fields(old), tuple::fields(new)) else {
        return false;
    };
    let previous = split(old).map_or("", |(s, _)| s);
    if after.len() == before.len() + 1 {
        return after.starts_with(&before)
            && after.last().unwrap().ty == Type::Int4
            && list.rsplit_once(',').unwrap_or(("", list)).0 == previous
            && !list.is_empty();
    }
    let mut edits = before.iter().zip(&after).filter(|(a, b)| a != b);
    writer.is_some()
        && after.len() == before.len()
        && previous == list
        && edits
            .next()
            .is_some_and(|(a, b)| a.name == b.name && a.ty.integer() && b.ty.integer())
        && edits.next().is_none()
}

pub(super) fn compatible(root: &Page, page: &Page) -> Result<bool, InvalidRedo> {
    if root[10..HEADER] == page[10..HEADER] {
        return Ok(true);
    }
    let old = name(root, 74)?;
    let new = name(page, 74)?;
    let Some((list, _)) = split(new) else {
        return Ok(false);
    };
    if root[10..74] != page[10..74]
        || old.starts_with("!@")
        || old.starts_with("!C")
        || unique::constraint(old) != unique::constraint(new)
    {
        return Ok(false);
    }
    let before = tuple::fields(old)?;
    let after = tuple::fields(new)?;
    Ok(before.len() + values(list)?.len() == after.len()
        && before
            .iter()
            .zip(after)
            .all(|(a, b)| a.name == b.name && (a.ty == b.ty || a.ty.integer() && b.ty.integer())))
}

pub(super) fn decode(
    page: &Page,
    slot: usize,
    fields: &[Field],
    defaults: Option<&[i64]>,
    resolve: impl FnMut(usize, Type, overflow::Reference) -> Result<Scalar, InvalidRedo>,
) -> Result<sql::Row, InvalidRedo> {
    let Some(defaults) = defaults else {
        return tuple::decode(page, slot, fields, resolve);
    };
    let physical = tuple::fields(name(page, 74)?)?;
    let mut row = tuple::decode(page, slot, &physical, resolve)?;
    let missing = fields
        .len()
        .checked_sub(row.len())
        .ok_or("wrong physical schema")?;
    let start = defaults
        .len()
        .checked_sub(missing)
        .ok_or("missing column default")?;
    row.extend(defaults[start..].iter().copied().map(Scalar::Integer));
    Ok(row)
}

pub(super) fn check_widths(fields: &[Field], row: &[Scalar]) -> Result<(), Diagnostic> {
    for (field, v) in fields.iter().zip(row) {
        if let Scalar::Integer(n) = v
            && field.ty.integer()
            && !fits(field.ty, *n)
        {
            return Err(error("22003", "integer out of range"));
        }
    }
    Ok(())
}

impl Heap {
    pub(super) fn alter(
        &mut self,
        session: &Session,
        request: &sql::Query,
        table: &str,
        op: Alter,
        index: u64,
    ) -> Result<Bound, Diagnostic> {
        let (key, binding) = self
            .resolve_relation(session, table)
            .ok_or_else(|| error("42P01", "unknown table"))?;
        binding.check_owner(session)?;
        // ALTER has no output columns. Validate the operation only after
        // acquiring the lock, when a concurrent schema change is visible.
        if matches!(request.phase, sql::Phase::Describe) {
            return Ok(Bound::Empty);
        }
        let binding = binding.clone();
        if binding.descriptor.starts_with("!L") || partition::descriptor(&binding.descriptor) {
            return Err(error(
                "0A000",
                "cannot alter partitioned or unlogged layouts",
            ));
        }
        if binding.descriptor.starts_with("!@") || binding.descriptor.starts_with("!C") {
            return Err(error(
                "0A000",
                "ALTER unsupported for identity, sequence or collated relation",
            ));
        }
        let mut fields = tuple::fields(&binding.descriptor).map_err(storage_error)?;
        let mut defaults = binding.defaults().unwrap_or_default();
        let mut rewrite = None;
        match op {
            Alter::Add(name, value) => {
                if fields.iter().any(|f| f.name == name) {
                    return Err(error("42701", "duplicate column name"));
                }
                fields.push(Field {
                    name,
                    ty: Type::Int4,
                });
                defaults.push(value.into());
            }
            Alter::Type(name, ty) => {
                // A table rewrite must include rows committed before the lock
                // grant even if the user took an older repeatable-read snapshot.
                let current = Session {
                    transaction: Transaction {
                        state: session.transaction.state,
                        ..Default::default()
                    },
                    ..Default::default()
                };
                let field = fields
                    .iter_mut()
                    .find(|f| f.name == name)
                    .ok_or_else(|| error("42703", "unknown column"))?;
                if !field.ty.integer() {
                    return Err(error("42804", "expected an integer column"));
                }
                if request.context.update_count.is_some() {
                    if field.ty != ty
                        || session.transaction.state.writer().is_none()
                        || request.context.candidates.is_none()
                    {
                        return Err(error("55000", "missing provisional schema"));
                    }
                    let (plan, _) = sql::typed::Update::rewrite().bind(
                        sql::typed::BindContext::new(request.inputs(), &|_| false),
                        &fields,
                        None,
                        None,
                    )?;
                    return self
                        .update(&binding, &current, request, plan, false, index)
                        .map(Bound::Update);
                }
                if field.ty == ty {
                    return Err(error("0A000", "expected a different integer width"));
                }
                field.ty = ty;
                if fields
                    .iter()
                    .rev()
                    .zip(defaults.iter().rev())
                    .any(|(f, &n)| !fits(f.ty, n))
                {
                    return Err(error("22003", "column default out of range"));
                }
                if !request.context.probe {
                    return Err(error("0A000", "rewrite requires the relation lock manager"));
                }
                let (plan, _) = sql::typed::Update::rewrite().bind(
                    sql::typed::BindContext::new(request.inputs(), &|_| false),
                    &tuple::fields(&binding.descriptor).map_err(storage_error)?,
                    None,
                    None,
                )?;
                rewrite = Some(
                    self.update(&binding, &current, request, plan, false, index)?
                        .homes,
                );
            }
        }
        let base = unique::descriptor(&fields, None, unique::constraint(&binding.descriptor))?;
        let list = defaults
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let descriptor = format!("!A{list};{base}");
        if descriptor.len() > 63 {
            return Err(error("54000", "altered descriptor exceeds 63 bytes"));
        }
        let change = Change {
            before: key.clone(),
            after: key,
            edit: None,
            expected_version: binding.version,
            relation: binding.relation,
            descriptor,
        };
        Ok(match rewrite {
            Some(homes) => Bound::Rewrite(change, homes),
            None => Bound::Catalog(change),
        })
    }
}
