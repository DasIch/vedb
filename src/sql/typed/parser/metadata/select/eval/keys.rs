//! Deparse the same catalog rows visible to the caller. Include immutable
//! bootstrap objects in lookups as for ordinary joined scans.
use super::*;

// Supported names are lower-case ASCII. PostgreSQL also quotes dollar
// signs and keywords outside the unreserved category in deparsed SQL.
pub(super) fn identifier(value: &Scalar) -> String {
    let name = value.text();
    if name.contains('$')
        || include_str!("../../builtin/quoted_keywords.tsv")
            .lines()
            .any(|k| k == name)
    {
        format!(r#""{name}""#)
    } else {
        name
    }
}

fn lookup(ctx: &Context, source: Source, conditions: &[(usize, Scalar)]) -> ResultOf<Option<Row>> {
    ctx.charge(32)?;
    if let Some(row) = source
        .inventory()
        .iter()
        .find(|row| conditions.iter().all(|(i, key)| row[*i] == *key))
    {
        return Ok(Some(row.clone()));
    }
    let mut scan = Metadata::scan(source);
    for (i, key) in conditions {
        scan.filters.push(Filter::Values(*i, vec![key.clone()]));
    }
    Ok((ctx.scan)(scan)?.into_iter().next())
}

fn attribute(ctx: &Context, table: &Scalar, ordinal: Scalar) -> ResultOf<Scalar> {
    Ok(
        lookup(ctx, Source::Attribute, &[(0, table.clone()), (3, ordinal)])?
            .map_or(Null, |r| Text(identifier(&r[1]))),
    )
}

pub(super) fn constraint(ctx: &Context, id: Scalar) -> ResultOf<Scalar> {
    let Some(row) = lookup(ctx, Source::Constraints, &[(0, id)])? else {
        return Ok(Null);
    };
    let keys = elements(&row[20], Type::Int2Array)?;
    let col = attribute(ctx, &row[8], keys[0].clone())?.text();
    Ok(Text(match row[3].text().as_str() {
        "p" => format!("PRIMARY KEY ({col})"),
        "u" => format!("UNIQUE ({col})"),
        _ => format!("NOT NULL {col}"),
    }))
}

fn qualified(ctx: &Context, relation: &Row) -> ResultOf<String> {
    let schema = lookup(ctx, Source::Namespace, &[(0, relation[2].clone())])?
        .ok_or_else(|| error("3F000", "unknown schema"))?;
    Ok(format!(
        "{}.{}",
        identifier(&schema[1]),
        identifier(&relation[1])
    ))
}

pub(super) fn index(ctx: &Context, id: Scalar, position: Option<&Scalar>) -> ResultOf<Scalar> {
    let Some(row) = lookup(ctx, Source::Indexes, &[(0, id.clone())])? else {
        return Ok(Null);
    };
    let keys = elements(&row[15], Type::Int2Vector)?;
    let col = attribute(ctx, &row[1], keys[0].clone())?;
    if let Some(Integer(n)) = position
        && *n != 0
    {
        return Ok(if *n == 1 { col } else { Text(String::new()) });
    }
    let Some(index) = lookup(ctx, Source::Class, &[(0, id)])? else {
        return Ok(Null);
    };
    let Some(table) = lookup(ctx, Source::Class, &[(0, row[1].clone())])? else {
        return Ok(Null);
    };
    let only = if table[3].text() == "p" { "ONLY " } else { "" };
    Ok(Text(format!(
        "CREATE UNIQUE INDEX {} ON {only}{} USING btree ({})",
        identifier(&index[1]),
        qualified(ctx, &table)?,
        col.text()
    )))
}

pub(super) fn serial(ctx: &Context, name: &Scalar, column: &Scalar) -> ResultOf<Scalar> {
    let id = oid(&regclass(name.clone(), ctx)?);
    let attr = lookup(
        ctx,
        Source::Attribute,
        &[(0, id.clone()), (1, column.clone())],
    )?
    .ok_or_else(|| error("42703", "unknown column"))?;
    let Some(link) = lookup(
        ctx,
        Source::Dependencies,
        &[
            (0, Integer(1259)),
            (3, Integer(1259)),
            (4, id),
            (5, attr[3].clone()),
            (6, Text("i".into())),
        ],
    )?
    else {
        return Ok(Null);
    };
    let Some(sequence) = lookup(ctx, Source::Class, &[(0, link[1].clone())])? else {
        return Ok(Null);
    };
    Ok(Text(qualified(ctx, &sequence)?))
}
