//! ADR 033 insert-only oracle for small, complete, uncompacted test histories.
//! The fixture designates an ordinary committed read barrier out of band.
//! No capture capability or new record type is implied by a read in production.
use super::*;
use crate::voter::Voter;

#[derive(Debug, PartialEq)]
pub(crate) struct Insert {
    pub root: usize,
    pub version: u64,
    pub column: String,
    pub value: i64,
}

// Rebuild catalog and marker history from the log alone. Read the appended
// tuple directly from its record, never from a later image of the same page.
pub(crate) fn inserts(
    voter: &Voter,
    activation: u64,
    from: u64,
) -> Result<Vec<Insert>, InvalidRedo> {
    let (end, log) = voter.persisted_log();
    let prefix = &log[..end];
    if from < activation {
        return Err("before activation");
    }
    if !prefix
        .iter()
        .any(|e| e.index == activation && e.context.as_ref() == b"read" && e.data.is_empty())
    {
        return Err("missing committed barrier");
    }
    let mut core = Core::default();
    let mut pending = BTreeMap::<u64, Vec<(u64, Insert)>>::new();
    let mut output = vec![];
    for entry in prefix {
        let at = entry.index;
        core.apply_committed(at, &entry.data)?;
        if at <= activation {
            if at == activation && core.open_count() != 0 {
                return Err("writer spans activation");
            }
            continue;
        }
        let heap = core.heap.lock().unwrap();
        let (db, page, writer) = match redo::decode(&entry.data)? {
            Command::Noop | Command::Mark(..) => continue,
            Command::Image(db, _, bytes, writer) => {
                (db, bytes.try_into().map_err(|_| "invalid page")?, writer)
            }
            // An autocommit insert can reuse a discarded home.
            Command::Update(db, dest, page, None, _) if dest.reinsert => (db, page, None),
            Command::Outcome(id, commit) => {
                let rows = pending.remove(&id).unwrap_or_default();
                if commit && at >= from {
                    for (segment, row) in rows {
                        if heap.markers.owner(segment) == Some(id) {
                            output.push(row);
                        }
                    }
                }
                continue;
            }
            _ => return Err("expected insert-only history"),
        };
        if db != DatabaseId::default() {
            return Err("expected default database");
        }
        let last = count(page).checked_sub(1).ok_or("unexpected create")?;
        let binding = heap
            .lookup(db, name(page, 10)?, writer)
            .ok_or("expected legacy table")?;
        let fields = tuple::fields(&binding.descriptor)?;
        let row = tuple::decode(page, last, &fields, |_, _, _| Err("unexpected overflow"))?;
        let [sql::Scalar::Integer(value)] = row.as_slice() else {
            return Err("expected one integer");
        };
        let insert = Insert {
            root: binding.relation.1,
            version: binding.version,
            column: fields[0].name.clone(),
            value: *value,
        };
        if let Some(id) = writer {
            pending
                .entry(id)
                .or_default()
                .push((heap.markers.segment(id), insert));
        } else if at >= from {
            output.push(insert);
        }
    }
    Ok(output)
}
