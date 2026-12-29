//! The first heap page is never reused. Its allocation number, scoped to a
//! database, survives renames. A scan pins this identity, never a spelling.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Relation(pub(super) DatabaseId, pub(super) usize);

#[derive(Clone, PartialEq)]
pub(super) struct Binding {
    pub owner: Option<RoleId>,
    pub relation: Relation,
    pub version: u64,
    pub descriptor: String,
}

pub(crate) struct Change {
    pub(super) edit: Option<Edit>,
    pub(super) relation: Relation,
    pub(super) expected_version: u64,
    pub(super) before: String,
    pub(super) after: String,
    pub(super) descriptor: String,
}

impl Change {
    pub(super) fn qualified(&self) -> bool {
        self.before.contains('.') || self.after.contains('.')
    }
    pub(crate) fn has_access(&self) -> bool {
        self.edit.is_some()
    }

    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        let Relation(database, root) = self.relation;
        out.extend(database.0.to_le_bytes());
        out.extend((root as u64).to_le_bytes());
        out.extend(self.expected_version.to_le_bytes());
        // A length above the identifier limit distinguishes ACL records
        // even if a truncated CREATE loses its entire owner suffix.
        if self.has_access() {
            out.push(0x80);
        }
        for s in [&self.before, &self.after, &self.descriptor] {
            out.push(s.len() as u8);
            out.extend(s.as_bytes());
        }
        if let Some(edit) = self.edit {
            edit.encode(out)
        }
    }

    pub(super) fn decode(mut bytes: &[u8]) -> Result<Self, InvalidRedo> {
        let invalid = "invalid catalog change";
        let (header, rest) = bytes.split_at_checked(24).ok_or(invalid)?;
        let access = rest.starts_with(&[0x80]);
        bytes = if access { &rest[1..] } else { rest };
        let mut read = || {
            let (&len, rest) = bytes.split_first().ok_or(invalid)?;
            let (s, tail) = rest.split_at_checked(len as usize).ok_or(invalid)?;
            bytes = tail;
            if len > 63 {
                return Err(invalid);
            }
            Ok(std::str::from_utf8(s).map_err(|_| invalid)?.to_owned())
        };
        let row = Self {
            relation: Relation(
                DatabaseId(redo::word(header)),
                redo::word(&header[8..]).try_into().map_err(|_| invalid)?,
            ),
            expected_version: redo::word(&header[16..]),
            before: read()?,
            after: read()?,
            descriptor: read()?,
            edit: Edit::decode(bytes)?,
        };
        tuple::fields(&row.descriptor)?;
        if [&row.before, &row.after]
            .iter()
            .any(|name| !name.is_empty() && !valid_key(name))
        {
            return Err(invalid);
        }
        if row.before.starts_with('.')
            || (row.after.starts_with('.')
                && (!row.before.is_empty() || row.descriptor != "schema"))
        {
            return Err(invalid);
        }
        let valid_edit = match row.edit {
            None => row.before != row.after,
            Some(Edit::Owner(_)) if row.before.is_empty() => !row.after.is_empty(),
            Some(_) => !row.before.is_empty() && row.before == row.after,
        };
        if access != row.has_access()
            || !valid_edit
            || row.before.is_empty() != (row.expected_version == 0)
        {
            return Err(invalid);
        }
        Ok(row)
    }
}

pub(super) enum Apply {
    Redo,
    Validate,
    Restore,
}

struct Version {
    writer: Option<u64>,
    row: Option<Binding>,
}

#[derive(Default)]
pub(super) struct Catalog {
    names: BTreeMap<(DatabaseId, String), Vec<Version>>,
    // Physical names of original V1 pages are immutable, even when their
    // SQL name is dropped and reused. New allocations use #<root> instead.
    legacy: BTreeMap<(DatabaseId, String), Relation>,
    pub records: Vec<u8>,
    pub(super) grants: access::Grants,
}

impl Catalog {
    pub(super) fn legacy_count(&self) -> usize {
        self.legacy.len()
    }
}

impl Heap {
    pub(super) fn visible_version(&self, writer: Option<u64>, viewer: Option<u64>) -> bool {
        writer == viewer
            || writer.is_none_or(|id| matches!(self.outcomes[&id], Outcome::Committed(_)))
    }

    pub(super) fn lookup(
        &self,
        db: DatabaseId,
        table: &str,
        owner: Option<u64>,
    ) -> Option<&Binding> {
        self.catalog
            .names
            .get(&(db, table.into()))?
            .iter()
            .rev()
            .find(|v| self.visible_version(v.writer, owner))?
            .row
            .as_ref()
    }

    pub(super) fn validate_new_page(
        &mut self,
        db: DatabaseId,
        id: usize,
        page: &Page,
    ) -> Result<(), InvalidRedo> {
        let physical = name(page, 10)?;
        let root = if let Some(root) = physical.strip_prefix('#') {
            let root = root.parse().map_err(|_| "invalid relation root")?;
            if root != id && !self.tables.contains_key(&Relation(db, root)) {
                return Err("unknown relation root");
            }
            root
        } else {
            self.catalog
                .legacy
                .get(&(db, physical.into()))
                .map_or(id, |rel| rel.1)
        };
        if root != id {
            let original = self.pages.pin(db, root, true)?;
            if original[10..HEADER] != page[10..HEADER] {
                return Err("inconsistent table descriptor");
            }
        }
        Ok(())
    }

    pub(super) fn register_page(
        &mut self,
        db: DatabaseId,
        id: usize,
        page: &Page,
    ) -> Result<(), InvalidRedo> {
        let physical = name(page, 10)?;
        let relation = if let Some(root) = physical.strip_prefix('#') {
            let root = root.parse::<usize>().map_err(|_| "invalid relation root")?;
            if root != id && !self.tables.contains_key(&Relation(db, root)) {
                return Err("unknown relation root");
            }
            Relation(db, root)
        } else {
            let key = (db, physical.to_owned());
            let rel = *self
                .catalog
                .legacy
                .entry(key.clone())
                .or_insert(Relation(db, id));
            if rel.1 == id {
                self.catalog.names.insert(
                    key,
                    vec![Version {
                        writer: None,
                        row: Some(Binding {
                            owner: None,
                            relation: rel,
                            version: id as u64 + 1,
                            descriptor: name(page, 74)?.into(),
                        }),
                    }],
                );
            }
            rel
        };
        self.tables.entry(relation).or_default().push(id);
        Ok(())
    }

    pub(super) fn apply_catalog(
        &mut self,
        lsn: u64,
        change: Change,
        writer: Option<u64>,
        mode: Apply,
    ) -> Result<(), InvalidRedo> {
        let relation @ Relation(db, root) = change.relation;
        let restoring = matches!(mode, Apply::Restore);
        let validate_only = matches!(mode, Apply::Validate);
        if let Some(w) = writer
            && (w > lsn
                || if restoring {
                    !self.outcomes.contains_key(&w)
                        || matches!(self.outcomes[&w],Outcome::Committed(at) if at <= lsn)
                } else {
                    w != lsn && !self.open.contains(&w)
                })
        {
            return Err("invalid catalog writer");
        }
        if let Some((schema, _)) = change.after.split_once('.')
            && !schema.is_empty()
            && self.lookup(db, &format!(".{schema}"), writer).is_none()
        {
            return Err("unknown schema");
        }
        if !change.before.is_empty()
            && self.lookup(db, &change.before, writer).is_none_or(|b| {
                b.relation != relation
                    || b.version != change.expected_version
                    || b.descriptor != change.descriptor
            })
        {
            return Err("stale catalog change");
        }
        let mut owner = self
            .lookup(db, &change.before, writer)
            .and_then(|b| b.owner);
        if change.before != change.after
            && !change.after.is_empty()
            && self.lookup(db, &change.after, writer).is_some()
        {
            return Err("duplicate catalog name");
        }
        if change.before.is_empty() {
            if restoring {
                if !self.tables.contains_key(&relation) {
                    return Err("missing catalog root");
                }
                let page = self.pages.pin(db, root, true)?;
                if name(&page, 10)? != format!("#{root}") || name(&page, 74)? != change.descriptor {
                    return Err("invalid catalog root");
                }
            } else {
                if root != self.pages.len() {
                    return Err("invalid new relation");
                }
                if !validate_only {
                    let page = empty_page(lsn, &format!("#{root}"), &change.descriptor);
                    self.pages.install(db, root, page)?;
                    self.register_page(db, root, &page)?;
                }
            }
        }
        if validate_only {
            return Ok(());
        }
        if change.before.is_empty() && change.descriptor.starts_with("!@") {
            self.sequences
                .insert(relation, sequence::Allocator::new(&change.descriptor)?);
        }
        if !restoring && writer == Some(lsn) {
            self.open.insert(lsn);
            self.outcomes.insert(lsn, Outcome::Open);
        }
        if let Some(edit) = change.edit {
            self.edit_rights(relation, owner, writer, edit);
            if let Edit::Owner(role) = edit {
                owner = Some(role)
            }
        }
        let bytes = &mut self.catalog.records;
        bytes.extend(lsn.to_le_bytes());
        bytes.extend(writer.unwrap_or(0).to_le_bytes());
        let offset = bytes.len();
        bytes.push(0);
        change.encode(bytes);
        bytes[offset] = (bytes.len() - offset - 1) as u8;
        if !change.before.is_empty() && change.before != change.after {
            self.catalog
                .names
                .entry((db, change.before))
                .or_default()
                .push(Version { writer, row: None });
        }
        if !change.after.is_empty() {
            self.catalog
                .names
                .entry((db, change.after))
                .or_default()
                .push(Version {
                    writer,
                    row: Some(Binding {
                        owner,
                        relation,
                        version: lsn,
                        descriptor: change.descriptor,
                    }),
                });
        }
        Ok(())
    }
}

pub(super) fn empty_page(lsn: u64, table: &str, descriptor: &str) -> Page {
    let mut page = [0; SIZE];
    page[..8].copy_from_slice(&lsn.to_le_bytes());
    if descriptor.starts_with('!') {
        page[9] = 0x80;
    }
    for (offset, s) in [(10, table), (74, descriptor)] {
        page[offset] = s.len() as u8;
        page[offset + 1..offset + 1 + s.len()].copy_from_slice(s.as_bytes());
    }
    page
}

// Legacy/public keys are bare. A leading dot names a schema root, which
// inherits the same outcome, checkpoint and replay rules as a table root.
fn valid_key(key: &str) -> bool {
    use sql::typed::identifier;
    match key.split_once('.') {
        None => identifier(key),
        Some((schema, name)) => identifier(name) && (schema.is_empty() || identifier(schema)),
    }
}

fn relation_key(schema: &str, table: &str) -> String {
    if schema == "public" {
        table.into()
    } else {
        format!("{schema}.{table}")
    }
}

impl Heap {
    pub(super) fn resolve_relation(
        &self,
        session: &Session,
        name: &str,
    ) -> Option<(String, &Binding)> {
        let name = name.to_ascii_lowercase();
        let find = |key: String| {
            self.lookup(session.database, &key, session.state.writer())
                .map(|b| (key, b))
        };
        if let Some((schema, table)) = name.split_once('.') {
            find(relation_key(schema.trim(), table.trim()))
        } else {
            session.path().find_map(|s| find(relation_key(s, &name)))
        }
    }

    pub(super) fn creation_key(&self, session: &Session, name: &str) -> Result<String, Diagnostic> {
        let name = name.to_ascii_lowercase();
        let schema =
            |s: &str| self.lookup(session.database, &format!(".{s}"), session.state.writer());
        let (s, table) = if let Some((s, t)) = name.split_once('.') {
            (s.trim(), t.trim())
        } else {
            (
                session
                    .path()
                    .find(|&s| s == "public" || schema(s).is_some())
                    .ok_or_else(|| schema_error("3F000", "no schema selected"))?,
                name.as_str(),
            )
        };
        if s != "public" {
            schema(s)
                .ok_or_else(|| schema_error("3F000", "unknown schema"))?
                .check_owner(session)?;
        }
        let key = relation_key(s, table);
        if key.len() > 63 || !valid_key(&key) {
            return Err(schema_error("54000", "invalid or oversized relation key"));
        }
        Ok(key)
    }
}
fn schema_error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}
