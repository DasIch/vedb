//! pgoutput protocol version 1. Stored logical inputs carry a database,
//! immutable heap root and historical descriptor. Never decode a past row
//! with today's layout or publish a replacement table under a reused name.
use super::*;
use sql::{Field, Scalar, Type};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub slot: u64,
    pub name: String,
    pub tables: BTreeMap<u32, String>,
}

impl Publication {
    pub(super) fn check(&self, heap: &Heap, session: &Session) -> Result<(), InvalidRedo> {
        let denied = "publication requires SELECT on every configured relation";
        if session.database != DatabaseId::default()
            || session.role.is_none()
            || session.publication.as_deref() != Some(self)
            || self.tables.is_empty()
        {
            return Err(denied);
        }
        for (&oid, table) in &self.tables {
            let b = heap.lookup(session.database, table, None).ok_or(denied)?;
            if partition::descriptor(&b.descriptor)
                || b.descriptor.starts_with("!L")
                || b.descriptor.starts_with("!@0/")
                || tuple::fields(&b.descriptor)?
                    .iter()
                    .any(|f| f.ty == Type::Numeric)
            {
                return Err("unsupported publication relation");
            }
            if catalog_oid(b.relation.1 as u64) != Some(oid)
                || !heap.permits(session, b, Usage::Read)
            {
                return Err(denied);
            }
        }
        Ok(())
    }

    pub(super) fn includes(&self, batch: &[u8]) -> Option<(u32, &str)> {
        if batch.len() < 17 || redo::word(&batch[1..]) != 0 {
            return None;
        }
        let oid = catalog_oid(redo::word(&batch[9..]))?;
        Some((oid, self.tables.get(&oid)?))
    }

    /// One retained batch at a time bounds scratch independently of the
    /// number of mutations in this transaction. Emit relation metadata
    /// before the first row in each batch, including after a schema edit.
    pub fn pgoutput(&self, batch: &[u8]) -> Result<Vec<Vec<u8>>, &'static str> {
        let (oid, table) = self.includes(batch).ok_or("unpublished logical input")?;
        let mut frames = vec![];
        let mut status: Result<(), InvalidRedo> = Ok(());
        logical::walk(batch, |_, descriptor, op, images| {
            if status.is_err() {
                return;
            }
            status = (|| {
                let fields = tuple::fields(descriptor)?;
                if frames.is_empty() {
                    let mut r = vec![b'R'];
                    r.extend(oid.to_be_bytes());
                    r.extend(b"public\0");
                    r.extend(table.as_bytes());
                    r.extend([0, b'f']);
                    r.extend((fields.len() as u16).to_be_bytes());
                    for field in &fields {
                        r.push(1); // every column participates in FULL
                        r.extend(field.name.as_bytes());
                        r.push(0);
                        r.extend((field.ty as u32).to_be_bytes());
                        r.extend((-1i32).to_be_bytes());
                    }
                    frames.push(r);
                }
                let mut row = vec![op];
                row.extend(oid.to_be_bytes());
                let mut values = images;
                if op != b'I' {
                    row.push(b'O');
                    let (old, rest) = values.split_at(fields.len());
                    encode(&mut row, &fields, old)?;
                    values = rest;
                }
                if op != b'D' {
                    row.push(b'N');
                    encode(&mut row, &fields, values)?;
                }
                frames.push(row);
                Ok(())
            })();
        })?;
        status?;
        Ok(frames)
    }
}

fn catalog_oid(root: u64) -> Option<u32> {
    let n = u32::try_from(root).ok()?;
    (n <= (u32::MAX - 16386) / 3).then(|| 16384 + 3 * n)
}

fn encode(
    out: &mut Vec<u8>,
    fields: &[Field],
    values: &[Option<&[u8]>],
) -> Result<(), InvalidRedo> {
    let invalid = "invalid pgoutput value";
    out.extend((fields.len() as u16).to_be_bytes());
    for (field, value) in fields.iter().zip(values) {
        let Some(data) = *value else {
            out.push(b'n');
            continue;
        };
        let text = match field.ty {
            Type::Int2 => i16::from_be_bytes(data.try_into().map_err(|_| invalid)?).to_string(),
            Type::Int4 => i32::from_be_bytes(data.try_into().map_err(|_| invalid)?).to_string(),
            Type::Int8 => i64::from_be_bytes(data.try_into().map_err(|_| invalid)?).to_string(),
            Type::Bool => match data {
                [0] => "f".into(),
                [1] => "t".into(),
                _ => return Err(invalid),
            },
            Type::Timestamp | Type::Timestamptz => Scalar::decode_timestamp(field.ty, data)
                .ok_or(invalid)?
                .text(),
            Type::Text => std::str::from_utf8(data).map_err(|_| invalid)?.to_owned(),
            Type::Bytea => Scalar::Bytea(data.to_vec()).text(),
            _ => return Err("unsupported pgoutput column type"),
        };
        out.push(b't');
        out.extend((text.len() as u32).to_be_bytes());
        out.extend(text.as_bytes());
    }
    Ok(())
}
#[test]
fn pgoutput_filters_database_and_table_and_rechecks_select_before_feedback() {
    use super::tests::step;
    use SlotRequest::*;
    let mut core = Core::default();
    core.apply_committed(1, redo::ACTIVATE_LOGICAL).unwrap();
    let mut owner = Session::default().authenticated(RoleId::new(1).unwrap());
    for sql in [
        "create table t(id int primary key, v int)",
        "create table hidden(id int)",
    ] {
        step(&mut core, &mut owner, sql).unwrap();
    }
    let create = core.decide(&Session::default(), Create, core.applied + 1);
    let id = create.reply.unwrap().slot.as_ref().unwrap().id;
    core.apply_committed(id, &create.proposal.unwrap()).unwrap();
    let p = Arc::new(Publication {
        slot: id,
        name: "pub".into(),
        tables: [(16384, "t".into())].into(),
    });
    let role = RoleId::new(2).unwrap();
    let mut reader = Session::default().authenticated(role);
    reader.set_login("reader", "postgres", Some(p.clone()));
    let edit = |c: &mut Core, who: &mut Session, sql: &str| {
        let d = c.decide(who, sql::Query::from(sql).with_grantee(role), c.applied + 1);
        d.reply.unwrap();
        c.apply_committed(c.applied + 1, &d.proposal.unwrap())
            .unwrap();
        *who = d.session;
    };
    assert!(
        core.decide(&reader, Stream(p.clone(), id), core.applied + 1)
            .reply
            .is_err()
    );
    edit(&mut core, &mut owner, "grant select on t to reader");
    for sql in [
        "begin",
        "insert into hidden values (7)",
        "insert into t values(3,null)",
        "update t set v=-5 where id=3",
        "delete from t where id=3",
        "commit",
        "alter table t add column more int default 0",
    ] {
        step(&mut core, &mut owner, sql).unwrap();
    }
    let mut reply = core
        .decide(&reader, Stream(p.clone(), id), core.applied + 1)
        .reply
        .unwrap();
    let slot = reply.slot.take().unwrap();
    assert_eq!(slot.batches.len(), 3);
    assert_eq!(slot.acknowledged, id);
    let mut foreign = slot.batches[0].to_vec();
    foreign[1] = 1;
    assert!(p.pgoutput(&foreign).is_err());
    let frames = slot
        .batches
        .iter()
        .map(|b| p.pgoutput(b).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(&frames[0][0][..17], b"R\0\0@\0public\0t\0f\0\x02");
    assert_eq!(frames[0][1], b"I\0\0@\0N\0\x02t\0\0\0\x013n");
    assert_eq!(
        frames[1][1],
        b"U\0\0@\0O\0\x02t\0\0\0\x013nN\0\x02t\0\0\0\x013t\0\0\0\x02-5"
    );
    assert_eq!(frames[2][1], b"D\0\0@\0O\0\x02t\0\0\0\x013t\0\0\0\x02-5");
    let last = slot.through;
    assert!(
        core.decide(&reader, Stream(p.clone(), last), core.applied + 1)
            .reply
            .unwrap()
            .slot
            .as_ref()
            .unwrap()
            .batches
            .is_empty()
    );
    assert_eq!(core.slot_info(id).unwrap().acknowledged, id);
    edit(&mut core, &mut owner, "revoke select on t from reader");
    for request in [Stream(p.clone(), id), Feedback(p, last)] {
        let d = core.decide(&reader, request, core.applied + 1);
        assert!(d.reply.is_err() && d.proposal.is_none());
    }
}
