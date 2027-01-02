//! Views over the declared key, partition and sequence descriptors. Heap
//! lookup accelerators exist on unconstrained tables too and are never indexes
//! in this catalog.
use super::*;
use sql::{
    Constraint, Row,
    Scalar::{Bool, Integer, Null, Registered, Text},
    Type,
    typed::{Metadata, Source},
};

fn opclass(ty: Type) -> i64 {
    match ty {
        Type::Int2 => 1979,
        Type::Int4 => 1978,
        Type::Int8 => 3124,
        Type::Text => 3126,
        _ => unreachable!("unsupported logical key type"),
    }
}

// pg_class reserves roots 16384+3n and temporary relations 16385+3n.
// Use the third residue for generated relations. OIDs in pg_constraint
// are independent, with two slots per relation for a key and NOT NULL.
fn generated(oid: i64, slot: i64) -> Result<i64, Diagnostic> {
    let id = 16386 + (oid - 16384) * 6 + slot * 3;
    // Both id and u32::MAX are multiples of three, so a smaller ID
    // always leaves two more positions for the constraint OIDs.
    if id >= i64::from(u32::MAX) {
        return Err(schema_error(
            "54000",
            "generated relation OID range exhausted",
        ));
    }
    Ok(id)
}

fn generated_name(table: &str, column: Option<&str>, suffix: &str) -> String {
    // Identifiers are ASCII. Split the remaining bytes evenly, giving
    // the table the odd byte and either name any space the other leaves.
    let budget = 63 - suffix.len() - 1 - usize::from(column.is_some());
    let column_len = column.map_or(0, str::len);
    let left = table.len().min(budget - column_len.min(budget / 2));
    let right = column_len.min(budget - left);
    let table = &table[..left];
    match column {
        Some(col) => format!("{table}_{}_{suffix}", &col[..right]),
        None => format!("{table}_{suffix}"),
    }
}

fn attribute(oid: i64, ordinal: i64, name: &str, ty: Type, required: bool) -> Row {
    vec![
        Integer(oid),
        Text(name.into()),
        Integer(ty as i64),
        Integer(ordinal),
        Integer(-1),
        Bool(required),
        Bool(false),
        Text(String::new()),
        Text(String::new()),
        Bool(false),
        Integer(if ty == Type::Text { 16382 } else { 0 }),
        Integer(ty.size().into()),
        Integer(0),
    ]
}

fn dependency(class: i64, id: i64, target: i64, object: i64, column: i64, kind: &str) -> Row {
    vec![
        Integer(class),
        Integer(id),
        Integer(0),
        Integer(target),
        Integer(object),
        Integer(column),
        Text(kind.into()),
    ]
}

pub(super) struct Keys<'a> {
    pub table: &'a Discovery<'a>,
    pub original: &'a str,
    pub parent: Option<(i64, &'a str)>,
    pub sequence: Option<&'a sequence::Allocator>,
    pub can_read_sequence: bool,
}

impl Keys<'_> {
    pub(super) fn project(
        &self,
        source: Source,
        session: &Session,
        emit: &mut impl FnMut(&str, Row) -> Result<(), Diagnostic>,
    ) -> Result<(), Diagnostic> {
        let t = self.table;
        let mut send = |row| emit(t.schema, row);
        if source == Source::Dependencies {
            send(dependency(1259, t.oid, 2615, t.namespace, 0, "n"))?;
        }
        if let Some(seq) = self.sequence {
            self.sequence_rows(seq, source, session, &mut send)?;
        }
        if let Some((parent, _)) = self.parent {
            match source {
                Source::Inherits => send(vec![
                    Integer(t.oid),
                    Integer(parent),
                    Integer(1),
                    Bool(false),
                ])?,
                Source::Dependencies => send(dependency(1259, t.oid, 1259, parent, 0, "a"))?,
                _ => {}
            }
        }
        let key = if t.constraint == Some(Constraint::Ascii) {
            Some(0)
        } else {
            secondary::column(t.fields)
        };
        if t.kind == "p"
            && let Some(i) = key
        {
            let pos = i as i64 + 1;
            match source {
                Source::Partitioned => send(vec![
                    Integer(t.oid),
                    Text("r".into()),
                    Integer(1),
                    Integer(0),
                    Text(pos.to_string()),
                    Text(opclass(t.fields[i].ty).to_string()),
                    Text("0".into()),
                    Null,
                ])?,
                Source::Dependencies => {
                    let mut row = dependency(1259, t.oid, 1259, t.oid, 0, "i");
                    row[2] = Integer(pos);
                    send(row)?;
                }
                _ => {}
            }
        }
        let primary = t.constraint == Some(Constraint::Primary);
        if let Some(i) = key
            && t.constraint.is_some()
        {
            let name = if primary {
                generated_name(self.original, None, "pkey")
            } else {
                generated_name(self.original, Some(&t.fields[i].name), "key")
            };
            let index = generated(t.oid, 0)?;
            match source {
                Source::Class => {
                    send(self.class(index, name.clone(), if t.kind == "p" { "I" } else { "i" }))?
                }
                Source::Attribute => send(attribute(
                    index,
                    1,
                    &t.fields[i].name,
                    t.fields[i].ty,
                    false,
                ))?,
                Source::Indexes => send(Metadata::index_row(
                    index,
                    t.oid,
                    i as i64 + 1,
                    opclass(t.fields[i].ty),
                    primary,
                ))?,
                Source::Dependencies => {
                    send(dependency(1259, index, 2606, index + 1, 0, "i"))?;
                    if let Some((parent, _)) = self.parent {
                        for (class, offset) in [(1259, 0), (2606, 1)] {
                            send(dependency(
                                class,
                                index + offset,
                                class,
                                generated(parent, 0)? + offset,
                                0,
                                "P",
                            ))?;
                            send(dependency(class, index + offset, 1259, t.oid, 0, "S"))?;
                        }
                    }
                }
                Source::Inherits => {
                    if let Some((parent, _)) = self.parent {
                        send(vec![
                            Integer(index),
                            Integer(generated(parent, 0)?),
                            Integer(1),
                            Bool(false),
                        ])?;
                    }
                }
                _ => {}
            }
            self.constraint_rows(
                source,
                session,
                i,
                &name,
                if primary { "p" } else { "u" },
                &mut send,
            )?;
        }
        let pk = key.filter(|_| primary);
        for i in pk
            .into_iter()
            .chain(t.identity.map(|(i, _)| i).filter(|i| Some(*i) != pk))
        {
            let name = generated_name(
                self.parent.map_or(self.original, |(_, n)| n),
                Some(&t.fields[i].name),
                "not_null",
            );
            self.constraint_rows(source, session, i, &name, "n", &mut send)?;
        }
        Ok(())
    }

    fn class(&self, id: i64, name: String, kind: &str) -> Row {
        let t = self.table;
        let seq = kind == "S";
        vec![
            Integer(id),
            Text(name),
            Integer(t.namespace),
            Text(kind.into()),
            Integer(0),
            Text("n".into()),
            Integer(t.owner.into()),
            Text(t.persistence.into()),
            Integer(if seq { 3 } else { 1 }),
            Bool(t.child),
            Integer(if seq { 0 } else { 403 }),
            Null,
            Integer(i64::from(kind == "i")),
            Integer(if kind == "i" { 0 } else { -1 }),
        ]
    }

    fn constraint_rows(
        &self,
        source: Source,
        session: &Session,
        i: usize,
        name: &str,
        kind: &str,
        send: &mut impl FnMut(Row) -> Result<(), Diagnostic>,
    ) -> Result<(), Diagnostic> {
        let t = self.table;
        let required = kind == "n";
        let ordinal = i as i64 + 1;
        let index = generated(t.oid, 0)?;
        let id = if required && t.identity.is_some_and(|(col, _)| col == i) {
            generated(t.oid, 1)? + 1
        } else {
            index + 1 + i64::from(required)
        };
        let row = match source {
            Source::Constraints => {
                let parent = match self.parent {
                    Some((oid, _)) if !required => generated(oid, 0)? + 1,
                    _ => 0,
                };
                vec![
                    Integer(id),
                    Text(name.into()),
                    Integer(t.namespace),
                    Text(kind.into()),
                    Bool(false),
                    Bool(false),
                    Bool(true),
                    Bool(true),
                    Integer(t.oid),
                    Integer(0),
                    Integer(if required { 0 } else { index }),
                    Integer(parent),
                    Integer(0),
                    Text(" ".into()),
                    Text(" ".into()),
                    Text(" ".into()),
                    Bool(!t.child),
                    Integer(i64::from(t.child)),
                    Bool(!required && !t.child),
                    Bool(false),
                    Text(format!("{{{ordinal}}}")),
                    Null,
                    Null,
                    Null,
                    Null,
                    Null,
                    Null,
                    Null,
                ]
            }
            Source::Dependencies => dependency(2606, id, 1259, t.oid, ordinal, "a"),
            Source::TableConstraints | Source::KeyUsage => {
                let database = session
                    .database_name
                    .as_ref()
                    .map_or(Null, |n| Text(n.to_string()));
                let mut row = vec![
                    database.clone(),
                    Text(t.schema.into()),
                    Text(name.into()),
                    database,
                    Text(t.schema.into()),
                    Text(t.name.into()),
                ];
                if source == Source::TableConstraints {
                    row.extend([
                        Text(
                            match kind {
                                "p" => "PRIMARY KEY",
                                "u" => "UNIQUE",
                                _ => "CHECK",
                            }
                            .into(),
                        ),
                        Text("NO".into()),
                        Text("NO".into()),
                        Text("YES".into()),
                        if kind == "u" {
                            Text("YES".into())
                        } else {
                            Null
                        },
                    ]);
                } else if !required {
                    row.extend([Text(t.fields[i].name.clone()), Integer(1), Null]);
                } else {
                    return Ok(());
                }
                row
            }
            _ => return Ok(()),
        };
        send(row)
    }

    fn sequence_rows(
        &self,
        seq: &sequence::Allocator,
        source: Source,
        session: &Session,
        send: &mut impl FnMut(Row) -> Result<(), Diagnostic>,
    ) -> Result<(), Diagnostic> {
        let t = self.table;
        let def = seq.definition;
        let (id, name, i) = if let Some((i, _)) = def.identity {
            let id = generated(t.oid, 1)?;
            let name = generated_name(self.original, Some(&t.fields[i].name), "seq");
            if source == Source::Attribute {
                send(attribute(id, 1, "last_value", Type::Int8, true))?;
                send(attribute(id, 2, "log_cnt", Type::Int8, true))?;
                return send(attribute(id, 3, "is_called", Type::Bool, true));
            }
            if source == Source::Class {
                return send(self.class(id, name, "S"));
            }
            if source == Source::Dependencies {
                send(dependency(1259, id, 2615, t.namespace, 0, "n"))?;
                return send(dependency(1259, id, 1259, t.oid, i as i64 + 1, "i"));
            }
            (id, name, i)
        } else {
            (t.oid, t.name.into(), 0)
        };
        let ty = t.fields[i].ty;
        let limit = def.limit(ty)?;
        let (min, max) = if def.step.is_positive() {
            (1, limit)
        } else {
            (limit, -1)
        };
        match source {
            Source::Sequence => send(vec![
                Integer(id),
                Integer(ty as i64),
                Integer(def.start),
                Integer(def.step),
                Integer(max),
                Integer(min),
                Integer(def.cache),
                Bool(false),
            ]),
            Source::Sequences => {
                let owner = session
                    .roles
                    .iter()
                    .find(|r| r.id.0.get() == u64::from(t.owner))
                    .map(|r| r.name.as_str())
                    .or_else(|| {
                        if session.role_oid().is_none() || session.role_oid() == Some(t.owner) {
                            session.login.as_deref()
                        } else {
                            None
                        }
                    });
                let display = match ty {
                    Type::Int2 => "smallint",
                    Type::Int4 => "integer",
                    _ => "bigint",
                };
                send(vec![
                    Text(t.schema.into()),
                    Text(name),
                    owner.map_or(Null, |s| Text(s.into())),
                    Registered(ty as u32, display.into()),
                    Integer(def.start),
                    Integer(min),
                    Integer(max),
                    Integer(def.step),
                    Bool(false),
                    Integer(def.cache),
                    seq.last
                        .filter(|_| self.can_read_sequence)
                        .map_or(Null, Integer),
                ])
            }
            _ => Ok(()),
        }
    }
}

#[test]
fn generated_identity_limits_and_name_truncation() {
    // OIDs reserve two following positions for constraint identities.
    for (oid, slot, id) in [
        (16384, 0, 16386),
        (16384, 1, 16389),
        (16385, 0, 16392),
        (16387, 0, 16404),
        (715841535, 0, 4294967292),
        (715841534, 1, 4294967289),
    ] {
        assert_eq!(generated(oid, slot).unwrap(), id);
    }
    for (oid, slot) in [(715841536, 0), (715841535, 1)] {
        assert_eq!(generated(oid, slot).unwrap_err().code, "54000");
    }
    for (table, col, suffix, left, right) in [
        (58, 0, "pkey", 58, 0),
        (63, 0, "pkey", 58, 0),
        (63, 3, "seq", 55, 3),
        (3, 63, "key", 3, 55),
        (50, 50, "not_null", 27, 26),
        (29, 29, "key", 29, 29),
        (30, 30, "key", 29, 29),
        (26, 28, "not_null", 26, 27),
        (28, 26, "not_null", 27, 26),
        (3, 5, "key", 3, 5),
    ] {
        let table = "t".repeat(table);
        let column = "c".repeat(col);
        let name = generated_name(&table, (col != 0).then_some(&column), suffix);
        let mut expected = "t".repeat(left);
        if right != 0 {
            expected.push('_');
            expected.push_str(&"c".repeat(right));
        }
        assert_eq!(name, format!("{expected}_{suffix}"));
    }
}
