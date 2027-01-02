//! The first heap page is never reused. Its allocation number, scoped to a
//! database, survives renames. A scan pins this identity, never a spelling.
use super::*;
mod keys;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Relation(pub(super) DatabaseId, pub(super) usize);

#[derive(Clone, PartialEq)]
pub(super) struct Binding {
    // Rebuilt from catalog history, including after a rename or ADD.
    pub rewrite_writer: Option<u64>,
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
            None => {
                row.before != row.after
                    || (!row.before.is_empty()
                        && (row.descriptor.starts_with("!C") || row.descriptor.starts_with("!A")))
            }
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
    layouts: BTreeMap<Relation, Vec<Layout>>,
    // Replay the CREATE spelling so a table rename preserves generated names.
    created: BTreeMap<Relation, String>,
    names: BTreeMap<(DatabaseId, String), Vec<Version>>,
    // Physical names of original V1 pages are immutable, even when their
    // SQL name is dropped and reused. New allocations use #<root> instead.
    legacy: BTreeMap<(DatabaseId, String), Relation>,
    pub records: Vec<u8>,
    pub(super) grants: access::Grants,
}

impl Catalog {
    pub(super) fn legacy_root(&self, db: DatabaseId, physical: &str) -> Option<usize> {
        self.legacy.get(&(db, physical.into())).map(|t| t.1)
    }
    pub(super) fn legacy_count(&self) -> usize {
        self.legacy.len()
    }
}

impl Heap {
    pub(super) fn visible_version(&self, writer: Option<u64>, viewer: Option<u64>) -> bool {
        writer.is_none_or(|segment| {
            self.transactions.markers.owner(segment).is_some_and(|id| {
                Some(id) == viewer
                    || matches!(self.transactions.outcomes[&id], Outcome::Committed(_))
            })
        })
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

    pub(super) fn visible_bindings(
        &self,
        db: DatabaseId,
        writer: Option<u64>,
    ) -> impl Iterator<Item = &Binding> {
        self.catalog
            .names
            .iter()
            .filter(move |((database, _), _)| *database == db)
            .filter_map(move |(_, versions)| {
                versions
                    .iter()
                    .rev()
                    .find(|v| self.visible_version(v.writer, writer))?
                    .row
                    .as_ref()
            })
    }

    pub(super) fn pending_bindings(
        &self,
        db: DatabaseId,
        viewer: Option<u64>,
    ) -> impl Iterator<Item = &Binding> {
        self.catalog
            .names
            .iter()
            .filter(move |((database, _), _)| *database == db)
            .flat_map(|(_, versions)| versions)
            .filter(move |v| {
                v.writer
                    .and_then(|segment| self.transactions.markers.owner(segment))
                    .is_some_and(|id| Some(id) != viewer && self.transactions.open.contains(&id))
            })
            .filter_map(|v| v.row.as_ref())
    }

    pub(super) fn pending_catalog(&self, db: DatabaseId, name: &str) -> bool {
        self.catalog
            .names
            .get(&(db, name.to_owned()))
            .is_some_and(|versions| {
                versions
                    .iter()
                    .rev()
                    .take_while(|v| !self.visible_version(v.writer, None))
                    .any(|v| {
                        v.writer
                            .and_then(|segment| self.transactions.markers.owner(segment))
                            .is_some_and(|w| self.transactions.open.contains(&w))
                    })
            })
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
        if root == id && name(page, 74)?.starts_with("!A") {
            return Err("invalid initial layout");
        }
        if root != id {
            let original = self.pages.pin(db, root, true)?;
            if !alter::compatible(&original, page)? {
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
                            rewrite_writer: None,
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
                    !self.transactions.outcomes.contains_key(&w)
                        || matches!(self.transactions.outcomes[&w],Outcome::Committed(at) if at <= lsn)
                } else {
                    w != lsn && !self.transactions.open.contains(&w)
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
                    || if change.before == change.after && change.edit.is_none() {
                        if change.descriptor.starts_with("!A") {
                            !alter::transition(&b.descriptor, &change.descriptor, writer)
                        } else {
                            writer.is_some()
                                || !collation::transition(&b.descriptor, &change.descriptor)
                        }
                    } else {
                        b.descriptor != change.descriptor
                    }
            })
        {
            return Err("stale catalog change");
        }
        let prior = self.lookup(db, &change.before, writer);
        let mut owner = prior.and_then(|b| b.owner);
        let mut rewrite_writer = prior.and_then(|b| b.rewrite_writer);
        if let Some(b) = prior
            && change.descriptor.starts_with("!A")
            && b.descriptor != change.descriptor
            && tuple::fields(&b.descriptor)?.len() == tuple::fields(&change.descriptor)?.len()
        {
            rewrite_writer = writer;
        }
        if change.before != change.after
            && !change.after.is_empty()
            && self.lookup(db, &change.after, writer).is_some()
        {
            return Err("duplicate catalog name");
        }
        if change.before.is_empty() {
            if change.descriptor.starts_with("!B") {
                self.validate_partition(db, writer, &change.descriptor)?;
            }
            if change.descriptor.starts_with("!A") {
                return Err("invalid initial layout");
            }
            if change.descriptor.starts_with("!C") && !change.descriptor.starts_with("!C11") {
                return Err("invalid initial collation");
            }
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
        if change.before.is_empty() {
            self.catalog
                .created
                .insert(relation, change.after.rsplit('.').next().unwrap().into());
        }
        if change.before.is_empty() && change.descriptor.starts_with("!@") {
            self.sequences
                .insert(relation, sequence::Allocator::new(&change.descriptor)?);
        }
        if !restoring && writer == Some(lsn) {
            self.transactions.begin(lsn);
        }
        if let Some(edit) = change.edit {
            self.edit_rights(relation, owner, writer, edit);
            if let Edit::Owner(role) = edit {
                owner = Some(role)
            }
        }
        if change.before == change.after
            && change.edit.is_none()
            && change.descriptor.starts_with("!A")
        {
            self.catalog
                .layouts
                .entry(relation)
                .or_default()
                .push(Layout {
                    lsn,
                    segment: writer.map(|w| self.transactions.markers.segment(w)),
                    descriptor: change.descriptor.clone(),
                });
        }
        let bytes = &mut self.catalog.records;
        bytes.extend(lsn.to_le_bytes());
        bytes.extend(writer.unwrap_or(0).to_le_bytes());
        let offset = bytes.len();
        bytes.push(0);
        change.encode(bytes);
        bytes[offset] = (bytes.len() - offset - 1) as u8;
        self.purge.anchored.extend(writer);
        let writer = writer.map(|w| self.transactions.markers.segment(w));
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
                        rewrite_writer,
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

pub(super) fn relation_key(schema: &str, table: &str) -> String {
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
        let (schema, table) = sql::relation_parts(&name);
        self.resolve_parts(session, schema, table)
    }

    fn resolve_parts(
        &self,
        session: &Session,
        schema: Option<&str>,
        table: &str,
    ) -> Option<(String, &Binding)> {
        let find = |key: String| {
            self.lookup(session.database, &key, session.transaction.state.writer())
                .map(|b| (key, b))
        };
        if let Some(schema) = schema {
            find(relation_key(schema, table))
        } else {
            session
                .path(self)
                .find_map(|s| find(relation_key(s, table)))
        }
    }

    pub(super) fn creation_key(&self, session: &Session, name: &str) -> Result<String, Diagnostic> {
        let name = name.to_ascii_lowercase();
        let schema = |s: &str| {
            self.lookup(
                session.database,
                &format!(".{s}"),
                session.transaction.state.writer(),
            )
        };
        let (s, table) = if let (Some(s), t) = sql::relation_parts(&name) {
            (s, t)
        } else {
            (
                session
                    .path(self)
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
impl Heap {
    pub(super) fn schema_visible(&self, session: &Session, name: &str) -> bool {
        matches!(name, "public" | "pg_catalog" | "information_schema")
            || self
                .lookup(
                    session.database,
                    &format!(".{name}"),
                    session.transaction.state.writer(),
                )
                .is_some_and(|schema| session.can_inspect(schema.owner))
    }

    /// Resolve under the same heap guard and writer as ordinary table binding.
    /// The relation root survives every rename and is never allocated twice.
    pub(super) fn metadata(
        &self,
        session: &Session,
        request: &sql::Query,
        plan: &sql::typed::Metadata,
        index: u64,
        allocate: &std::cell::Cell<bool>,
        budget: usize,
    ) -> Result<Vec<sql::Row>, Diagnostic> {
        use sql::{
            Scalar::{Bool, Integer, Lsn, Null, Text},
            typed::Source,
        };
        let fail = |code, message| Diagnostic {
            code,
            message,
            position: 0,
        };
        if plan.text_count() != 0 && matches!(request.phase, sql::Phase::Simple) {
            return Err(fail("42P02", "missing parameter"));
        }
        // pg_catalog precedes the search path unless explicitly positioned.
        let precedes_catalog = |schema: &str| {
            let path: Vec<_> = session.path(self).collect();
            path.contains(&"pg_catalog")
                && path
                    .into_iter()
                    .take_while(|s| *s != "pg_catalog")
                    .any(|s| s == schema)
        };
        // A driver casting regtype to unqualified text can instead bind a
        // preceding user composite. Reject that cast during Describe too.
        if plan.unqualified_text
            && let Some((key, binding)) = self.resolve_parts(session, None, "text")
            && !binding.descriptor.starts_with("!@0/")
            && precedes_catalog(key.split_once('.').map_or("public", |(schema, _)| schema))
        {
            return Err(fail("42846", "cannot cast regtype to a composite type"));
        }
        if matches!(request.phase, sql::Phase::Describe) {
            return Ok(vec![]);
        }
        if plan.select.is_some() || plan.resolves_type() {
            return plan.execute_catalog(
                budget,
                &request.text_values,
                session
                    .path(self)
                    .filter_map(|s| {
                        if matches!(s, "pg_temp" | "pg_temp_1")
                            && session.temp.tables().next().is_some()
                        {
                            Some("pg_temp_1")
                        } else {
                            self.schema_visible(session, s).then_some(s)
                        }
                    })
                    .collect(),
                |scan| self.metadata(session, request, &scan, index, allocate, budget),
            );
        }
        let publication = session
            .publication
            .as_deref()
            .filter(|_| session.database == DatabaseId::default());
        let mut rows = vec![];
        let mut budget = 96 * 1024usize;
        let oid_for = |root: usize| {
            if root > (u32::MAX as usize - 16386) / 3 {
                return Err(fail("54000", "catalog OID range exhausted"));
            }
            Ok(16384 + 3 * root as i64)
        };
        let finish = |mut rows: Vec<(Option<sql::Scalar>, sql::Row)>| {
            if plan.order.is_some() {
                rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            }
            rows.into_iter().map(|(_, row)| row).collect()
        };
        let mut emit = |schema: &str, mut row: sql::Row| -> Result<(), Diagnostic> {
            if plan.joined {
                row.extend([row[2].clone(), Text(schema.into())]);
            }
            if !plan.matches(&row, &request.text_values) {
                return Ok(());
            }
            let projected = plan.project(&row);
            let key = plan.order.map(|i| row[i].clone());
            let bytes = projected
                .iter()
                .chain(key.iter())
                .map(|v| {
                    std::mem::size_of::<sql::Scalar>()
                        + match v {
                            Text(s) | sql::Scalar::Registered(_, s) => s.len(),
                            _ => 0,
                        }
                })
                .sum::<usize>();
            budget = budget
                .checked_sub(bytes + 128)
                .ok_or_else(|| fail("54000", "catalog result exceeds snapshot budget"))?;
            rows.push((key, projected));
            Ok(())
        };
        if matches!(
            plan.source,
            Source::Publication
                | Source::Slots
                | Source::Roles
                | Source::Members
                | Source::Databases
                | Source::Session
        ) {
            match plan.source {
                Source::Session => {
                    let identifier = |value: &Option<Arc<str>>| {
                        value.as_ref().map_or(Null, |v| Text(v.to_string()))
                    };
                    let database = identifier(&session.database_name);
                    let confirmed = if plan.reads_session("vedb_confirmed_flush_lsn") {
                        match request
                            .context
                            .slot_info
                            .filter(|_| publication.is_some() && !session.replica)
                        {
                            Some(SlotInfo::Available { ack, .. }) => Lsn(ack),
                            Some(SlotInfo::Expired) => {
                                return Err(fail("55000", slots::EXPIRED));
                            }
                            None => return Err(fail("55000", "logical slot unavailable")),
                        }
                    } else {
                        Null
                    };
                    let mut xid = Null;
                    if plan.reads_session("pg_current_xact_id") {
                        if session.replica || matches!(session.transaction.state, State::Idle) {
                            return Err(fail(
                                "0A000",
                                "transaction ID requires an explicit transaction on the primary",
                            ));
                        }
                        let writer = session.transaction.state.writer().unwrap_or_else(|| {
                            allocate.set(true);
                            index
                        });
                        xid = Integer(
                            i64::try_from(writer)
                                .map_err(|_| fail("22003", "transaction ID out of range"))?,
                        );
                    }
                    if plan.reads_session("pg_current_wal_lsn") && session.replica {
                        return Err(fail("55000", "recovery is in progress"));
                    }
                    emit(
                        "",
                        vec![
                            Text(
                                concat!(
                                    "PostgreSQL 18.0 compatible VEDB ",
                                    env!("CARGO_PKG_VERSION")
                                )
                                .into(),
                            ),
                            identifier(&session.login),
                            database.clone(),
                            database,
                            Bool(session.replica),
                            session
                                .path(self)
                                .find(|name| self.schema_visible(session, name))
                                .map_or(Null, |s| Text(s.into())),
                            request.context.start.map_or(Null, |v| {
                                sql::Scalar::Timestamptz(v.with_timezone(&request.zone))
                            }),
                            Lsn(request.context.applied),
                            xid,
                            if session.replica {
                                Lsn(request.context.applied)
                            } else {
                                Null
                            },
                            confirmed,
                        ],
                    )?;
                }
                // Registry entries have no inherited memberships.
                Source::Members => {}
                Source::Databases => {
                    for (name, id) in self.namespaces.databases() {
                        let oid = u32::try_from(id.0)
                            .ok()
                            .and_then(|n| n.checked_add(1))
                            .ok_or_else(|| fail("54000", "database OID range exhausted"))?;
                        emit(
                            "",
                            vec![
                                Integer(i64::from(oid)),
                                Text(name.into()),
                                Bool(true),
                                Bool(false),
                                Integer(6),
                            ],
                        )?;
                    }
                }
                Source::Roles => {
                    let mut role_row =
                        |role: RoleId, name: &str, admin: bool, replication: bool| {
                            let oid = u32::try_from(role.0.get())
                                .map_err(|_| fail("54000", "role OID range exhausted"))?;
                            emit(
                                "",
                                vec![
                                    Integer(i64::from(oid)),
                                    Text(name.into()),
                                    Bool(admin),
                                    Bool(true),
                                    Bool(false),
                                    Bool(admin),
                                    Bool(true),
                                    Bool(replication),
                                ],
                            )
                        };
                    if session.roles.is_empty() {
                        if let (Some(role), Some(name)) = (session.role, &session.login) {
                            role_row(role, name, session.admin, session.publication.is_some())?;
                        }
                    } else {
                        for role in session.roles.iter() {
                            role_row(role.id, &role.name, role.admin, role.replication)?;
                        }
                    }
                }
                Source::Publication => {
                    if let Some(p) = publication {
                        // Registry publications have no catalog OID or owning SQL role.
                        emit(
                            "",
                            vec![
                                Null,
                                Text(p.name.clone()),
                                Null,
                                Bool(false),
                                Bool(true),
                                Bool(true),
                                Bool(true),
                                Bool(false),
                                Bool(false),
                                Text("n".into()),
                            ],
                        )?;
                    }
                }
                Source::Slots => {
                    if let (Some(p), Some(database), Some(info)) = (
                        publication,
                        &session.database_name,
                        request.context.slot_info,
                    ) {
                        let (restart, ack, status, reason) = match info {
                            SlotInfo::Available { ack, restart } => {
                                // An acknowledged commit remains a valid inclusive
                                // resume point even when its inputs have been pruned.
                                (Lsn(restart.min(ack)), Lsn(ack), "reserved", Null)
                            }
                            SlotInfo::Expired => (Null, Null, "lost", Text("wal_removed".into())),
                        };
                        emit(
                            "",
                            vec![
                                Text(format!("vedb_{}", p.slot)),
                                Text("pgoutput".into()),
                                Text("logical".into()),
                                session
                                    .database_oid()
                                    .map_or(Null, |id| Integer(i64::from(id))),
                                Text(database.to_string()),
                                Bool(false),
                                Bool(session.slot_active),
                                Null, // No dedicated WAL sender process.
                                Null, // No transaction or catalog XID horizons.
                                Null,
                                restart,
                                ack,
                                Text(status.into()),
                                Null, // Retention is a shared input budget, not WAL bytes.
                                Bool(false),
                                Null,
                                Null, // Inactive timestamps are not retained.
                                Bool(false),
                                reason,
                                Bool(false),
                                Bool(false),
                            ],
                        )?;
                    }
                }
                _ => unreachable!(),
            }
            return Ok(finish(rows));
        }
        // A joined scan borrows immutable bootstrap rows directly.
        if plan.inventory_only() {
            return Ok(vec![]);
        }
        if plan.source == Source::Namespace {
            emit("public", vec![Integer(2200), Text("public".into())])?;
            emit("pg_catalog", vec![Integer(11), Text("pg_catalog".into())])?;
            emit(
                "information_schema",
                vec![Integer(13699), Text("information_schema".into())],
            )?;
        }
        // Joined scans stream static inventory in the executor. A direct scan
        // uses the same rows here so filters run before snapshot accounting.
        if !plan.fields.is_empty() && matches!(plan.source, Source::Class | Source::Attribute) {
            for row in plan.source.inventory() {
                let schema = if plan.source == Source::Class && row[2] == Integer(13699) {
                    "information_schema"
                } else {
                    "pg_catalog"
                };
                emit(schema, row.clone())?;
            }
        }
        if plan.source == Source::Description {
            return Ok(vec![]);
        }
        if session.temp.tables().next().is_some() && plan.source == Source::Namespace {
            emit("pg_temp_1", vec![Integer(16383), Text("pg_temp_1".into())])?;
        }
        if matches!(
            plan.source,
            Source::Class
                | Source::Tables
                | Source::Columns
                | Source::Attribute
                | Source::Indexes
                | Source::Constraints
                | Source::Dependencies
                | Source::Sequence
                | Source::Sequences
                | Source::Inherits
                | Source::Partitioned
                | Source::TableConstraints
                | Source::KeyUsage
        ) {
            for (name, table) in session.temp.tables() {
                let owner = session
                    .role
                    .map_or(Ok(10), |role| u32::try_from(role.0.get()))
                    .map_err(|_| fail("54000", "role OID range exhausted"))?;
                let table = Discovery {
                    oid: temporary_oid(table.generation)?,
                    namespace: 16383,
                    schema: "pg_temp_1",
                    name,
                    owner,
                    fields: &table.fields,
                    kind: "r",
                    persistence: "t",
                    child: false,
                    full: false,
                    constraint: table.constraint,
                    identity: None,
                    defaults: vec![],
                };
                keys::Keys {
                    table: &table,
                    original: name,
                    parent: None,
                    sequence: None,
                    can_read_sequence: false,
                }
                .project(plan.source, session, &mut emit)?;
                table.project(plan.source, session, &mut emit)?;
            }
        }
        for ((db, name), versions) in &self.catalog.names {
            if *db != session.database {
                continue;
            }
            let Some(binding) = versions
                .iter()
                .rev()
                .find(|v| self.visible_version(v.writer, session.transaction.state.writer()))
                .and_then(|v| v.row.as_ref())
            else {
                continue;
            };
            if !session.can_inspect(binding.owner)
                && !self.permits(session, binding, Usage::Read)
                && !self.permits(session, binding, Usage::Insert)
            {
                continue;
            }
            let oid = oid_for(binding.relation.1)?;
            if let Some(schema) = name.strip_prefix('.') {
                if plan.source == Source::Namespace {
                    emit(schema, vec![Integer(oid), Text(schema.into())])?;
                }
                continue;
            }
            if plan.source == Source::Namespace {
                continue;
            }
            let sequence = binding.descriptor.starts_with("!@0/");
            if sequence
                && !matches!(
                    plan.source,
                    Source::Class
                        | Source::Attribute
                        | Source::Sequence
                        | Source::Sequences
                        | Source::Dependencies
                )
            {
                continue;
            }
            let (schema, table_name) = name.split_once('.').unwrap_or(("public", name.as_str()));
            let namespace = if schema == "public" {
                2200
            } else {
                let Some(ns) = self.lookup(
                    *db,
                    &format!(".{schema}"),
                    session.transaction.state.writer(),
                ) else {
                    continue;
                };
                oid_for(ns.relation.1)?
            };
            match plan.source {
                Source::Class
                | Source::Tables
                | Source::Columns
                | Source::Attribute
                | Source::AttrDef
                | Source::Indexes
                | Source::Constraints
                | Source::Dependencies
                | Source::Sequence
                | Source::Sequences
                | Source::Inherits
                | Source::Partitioned
                | Source::TableConstraints
                | Source::KeyUsage => {
                    let descriptor = &binding.descriptor;
                    let fields = if sequence && plan.source == Source::Attribute {
                        [
                            ("last_value", sql::Type::Int8),
                            ("log_cnt", sql::Type::Int8),
                            ("is_called", sql::Type::Bool),
                        ]
                        .into_iter()
                        .map(|(name, ty)| sql::Field {
                            name: name.into(),
                            ty,
                        })
                        .collect()
                    } else {
                        tuple::fields(descriptor).map_err(storage_error)?
                    };
                    let owner = binding
                        .owner
                        .map_or(Ok(10), |role| u32::try_from(role.0.get()))
                        .map_err(|_| fail("54000", "role OID range exhausted"))?;
                    let child = descriptor.starts_with("!B");
                    let base = if child {
                        descriptor.split_once(';').unwrap().1
                    } else {
                        descriptor
                    };
                    let identity = if descriptor.starts_with("!@") {
                        sequence::decode(descriptor)
                            .map_err(storage_error)?
                            .1
                            .identity
                    } else {
                        None
                    };
                    let table = Discovery {
                        oid,
                        namespace,
                        schema,
                        name: table_name,
                        owner,
                        fields: &fields,
                        kind: if sequence {
                            "S"
                        } else if descriptor.starts_with("!R") {
                            "p"
                        } else {
                            "r"
                        },
                        persistence: if descriptor.starts_with("!L") {
                            "u"
                        } else {
                            "p"
                        },
                        child,
                        full: publication.is_some_and(|p| p.tables.contains_key(&(oid as u32))),
                        constraint: if collation::State::split(base).is_some() {
                            Some(sql::Constraint::Ascii)
                        } else {
                            unique::constraint(base)
                        },
                        identity,
                        defaults: binding.defaults().unwrap_or_default(),
                    };
                    let original = |rel| {
                        self.catalog
                            .created
                            .get(&rel)
                            .map_or(table_name, String::as_str)
                    };
                    let parent = if child {
                        let root = partition::parent_root(descriptor)
                            .ok_or_else(|| storage_error("invalid partition parent"))?;
                        Some((oid_for(root)?, original(Relation(*db, root))))
                    } else {
                        None
                    };
                    if !matches!(plan.source, Source::TableConstraints)
                        || session.can_inspect(binding.owner)
                        || self.permits(session, binding, Usage::Insert)
                    {
                        keys::Keys {
                            table: &table,
                            original: original(binding.relation),
                            parent,
                            sequence: self.sequences.get(&binding.relation),
                            can_read_sequence: session.can_inspect(binding.owner),
                        }
                        .project(plan.source, session, &mut emit)?;
                    }
                    table.project(plan.source, session, &mut emit)?;
                }
                Source::Types => {
                    let display = if self
                        .resolve_parts(session, None, table_name)
                        .is_some_and(|(_, visible)| visible.relation == binding.relation)
                        && (sql::typed::Metadata::builtin_type(table_name).is_none()
                            || precedes_catalog(schema))
                    {
                        table_name.into()
                    } else {
                        format!("{schema}.{table_name}")
                    };
                    let owner = binding
                        .owner
                        .map_or(Ok(10), |role| u32::try_from(role.0.get()))
                        .map_err(|_| fail("54000", "role OID range exhausted"))?;
                    let types = sql::typed::Metadata::composite(
                        oid,
                        namespace,
                        i64::from(owner),
                        table_name,
                        &display,
                    );
                    for row in types {
                        emit(schema, row)?;
                    }
                }
                Source::Methods
                | Source::Opclasses
                | Source::Description
                | Source::Routines
                | Source::Operators
                | Source::Casts
                | Source::Collations
                | Source::Enums
                | Source::Ranges
                | Source::Namespace
                | Source::Publication
                | Source::Slots
                | Source::Roles
                | Source::Members
                | Source::Databases
                | Source::Session => {
                    unreachable!()
                }
            }
        }
        Ok(finish(rows))
    }
}

// Permanent relation OIDs are 1 modulo 3. Use a separate residue for
// session-local relation generations so rollback cannot resurrect an alias.
fn temporary_oid(generation: usize) -> Result<i64, Diagnostic> {
    let id = 16385u64.saturating_add((generation as u64).saturating_mul(3));
    u32::try_from(id)
        .map(i64::from)
        .map_err(|_| schema_error("54000", "temporary OID range exhausted"))
}

struct Discovery<'a> {
    oid: i64,
    namespace: i64,
    schema: &'a str,
    name: &'a str,
    owner: u32,
    fields: &'a [sql::Field],
    kind: &'a str,
    persistence: &'a str,
    child: bool,
    full: bool,
    constraint: Option<sql::Constraint>,
    identity: Option<(usize, bool)>,
    defaults: Vec<i64>,
}

impl Discovery<'_> {
    fn project(
        &self,
        source: sql::typed::Source,
        session: &Session,
        emit: &mut impl FnMut(&str, sql::Row) -> Result<(), Diagnostic>,
    ) -> Result<(), Diagnostic> {
        use sql::{
            Scalar::{Bool, Integer, Null, Text},
            Type,
            typed::Source,
        };
        let oid = Integer(self.oid);
        let schema = || Text(self.schema.into());
        let name = || Text(self.name.into());
        let database = || {
            session
                .database_name
                .as_ref()
                .map_or(Null, |n| Text(n.to_string()))
        };
        match source {
            Source::Class => {
                return emit(
                    self.schema,
                    vec![
                        oid,
                        name(),
                        Integer(self.namespace),
                        Text(self.kind.into()),
                        Integer(if self.kind == "S" || self.persistence == "t" {
                            0
                        } else {
                            self.oid + 2
                        }),
                        Text(
                            if self.kind == "S" {
                                "n"
                            } else if self.full {
                                "f"
                            } else {
                                "d"
                            }
                            .into(),
                        ),
                        Integer(self.owner.into()),
                        Text(self.persistence.into()),
                        Integer(if self.kind == "S" {
                            3
                        } else {
                            self.fields.len() as i64
                        }),
                        Bool(self.child),
                        Integer(if self.kind == "r" { 2 } else { 0 }),
                        Null,
                        Integer(0),
                        Integer(-1),
                    ],
                );
            }
            Source::Tables => {
                return emit(
                    self.schema,
                    vec![
                        schema(),
                        name(),
                        Text(
                            if self.persistence == "t" {
                                "LOCAL TEMPORARY"
                            } else {
                                "BASE TABLE"
                            }
                            .into(),
                        ),
                        database(),
                    ],
                );
            }
            Source::AttrDef | Source::Attribute | Source::Columns => {}
            _ => return Ok(()),
        }
        let primary = if self.constraint == Some(sql::Constraint::Primary) {
            secondary::column(self.fields)
        } else {
            None
        };
        for (i, f) in self.fields.iter().enumerate() {
            let ordinal = Integer(i as i64 + 1);
            let default = i
                .checked_sub(self.fields.len() - self.defaults.len())
                .map(|index| self.defaults[index]);
            let identity = self
                .identity
                .filter(|&(col, _)| col == i)
                .map(|(_, always)| always);
            let required = self.kind == "S" || primary == Some(i) || identity.is_some();
            let ascii = self.constraint == Some(sql::Constraint::Ascii);
            let expression = |n: i64| {
                Text(if n < 0 {
                    format!("'{n}'::integer")
                } else {
                    n.to_string()
                })
            };
            let row = match source {
                Source::AttrDef => {
                    let Some(n) = default else { continue };
                    // Attribute numbers are stable across the supported ALTER operations.
                    let id = (self.oid - 16384) / 3 * 64 + i as i64 + 16384;
                    if id > u32::MAX.into() {
                        return Err(schema_error("54000", "default OID range exhausted"));
                    }
                    vec![Integer(id), oid.clone(), ordinal, expression(n)]
                }
                Source::Columns => vec![
                    schema(),
                    name(),
                    Text(f.name.clone()),
                    ordinal,
                    Text(
                        match f.ty {
                            Type::Int2 => "smallint",
                            Type::Int4 => "integer",
                            Type::Int8 => "bigint",
                            Type::Bool => "boolean",
                            Type::Timestamp => "timestamp without time zone",
                            Type::Timestamptz => "timestamp with time zone",
                            ty => ty.name(),
                        }
                        .into(),
                    ),
                    default.map_or(Null, expression),
                    Text(if required { "NO" } else { "YES" }.into()),
                    Text(if identity.is_some() { "YES" } else { "NO" }.into()),
                    identity.map_or(Null, |always| {
                        Text(if always { "ALWAYS" } else { "BY DEFAULT" }.into())
                    }),
                    if ascii {
                        Text("vedb_ascii".into())
                    } else {
                        Null
                    },
                    Text(f.ty.name().into()),
                    database(),
                ],
                Source::Attribute => vec![
                    oid.clone(),
                    Text(f.name.clone()),
                    Integer(f.ty as i64),
                    ordinal,
                    Integer(-1),
                    Bool(required),
                    Bool(default.is_some()),
                    Text(
                        match identity {
                            Some(true) => "a",
                            Some(false) => "d",
                            None => "",
                        }
                        .into(),
                    ),
                    Text(String::new()),
                    Bool(false),
                    Integer(if ascii {
                        16382
                    } else if f.ty == Type::Text {
                        100
                    } else {
                        0
                    }),
                    Integer(f.ty.size().into()),
                    Integer(0),
                ],
                _ => unreachable!(),
            };
            emit(self.schema, row)?;
        }
        Ok(())
    }
}

struct Layout {
    lsn: u64,
    segment: Option<u64>,
    descriptor: String,
}

impl Heap {
    // At restart pages precede catalog records, so repeat this check after
    // restoring outcomes, savepoint cuts and the writer of each last append.
    pub(super) fn check_layout(
        &self,
        db: DatabaseId,
        page: &Page,
        segment: Option<u64>,
    ) -> Result<(), InvalidRedo> {
        let descriptor = name(page, 74)?;
        if descriptor.starts_with("!L") && count(page) != 0 {
            return Err("unlogged rows in shared storage");
        }
        let physical = name(page, 10)?;
        let invalid = "page layout does not match catalog history";
        let root = if let Some(id) = physical.strip_prefix('#') {
            id.parse::<usize>().map_err(|_| invalid)?
        } else if let Some(id) = self.catalog.legacy_root(db, physical) {
            id
        } else {
            return if descriptor.starts_with("!A") {
                Err(invalid)
            } else {
                Ok(())
            };
        };
        let lsn = redo::word(page);
        let owner_at = |id: u64| match self.transactions.markers.discarded.get(&id) {
            Some(&(writer, cut)) => (lsn < cut).then_some(writer),
            None => self.transactions.markers.owner(id),
        };
        let writer = segment.and_then(owner_at);
        let visible = |s| {
            owner_at(s).is_some_and(|id| {
                Some(id) == writer
                    || matches!(self.transactions.outcomes.get(&id), Some(Outcome::Committed(at)) if *at < lsn)
            })
        };
        let layout = self
            .catalog
            .layouts
            .get(&Relation(db, root))
            .and_then(|history| {
                history
                    .iter()
                    .rev()
                    .find(|entry| entry.lsn < lsn && entry.segment.is_none_or(visible))
            });
        if layout.is_some_and(|v| v.descriptor != descriptor)
            || layout.is_none() && descriptor.starts_with("!A")
        {
            return Err(invalid);
        }
        Ok(())
    }
}

const LOCK_CATALOG_BUDGET: usize = 4096;

impl Session {
    /// Relation grants use a shared basename across schemas. Resolve only
    /// unique visible bindings, after releasing the listener graph mutex.
    pub fn lock_relation_oids<'a>(
        &self,
        names: impl Iterator<Item = &'a str>,
    ) -> Result<BTreeMap<String, Option<u32>>, Diagnostic> {
        let mut roots = BTreeMap::new();
        let Some(heap) = self.temp.heap.upgrade() else {
            return Ok(roots);
        };
        let names = names.collect::<BTreeSet<_>>();
        if names.is_empty() {
            return Ok(roots);
        }
        let viewer = self.transaction.state.writer();
        let mut budget = LOCK_CATALOG_BUDGET;
        let mut visit = || {
            budget = budget
                .checked_sub(1)
                .ok_or_else(|| schema_error("54000", "lock catalog lookup exceeds work budget"))?;
            Ok::<_, Diagnostic>(())
        };
        let heap = heap.lock().unwrap();
        for ((db, name), versions) in heap.catalog.names.range((self.database, String::new())..) {
            if *db != self.database {
                break;
            }
            visit()?;
            let base = name.rsplit('.').next().unwrap();
            if name.starts_with('.') || !names.contains(base) {
                continue;
            }
            for version in versions.iter().rev() {
                visit()?;
                if !heap.visible_version(version.writer, viewer) {
                    continue;
                }
                if let Some(binding) = &version.row {
                    roots
                        .entry(base.to_owned())
                        .and_modify(|oid| *oid = None)
                        .or_insert_with(|| pgoutput::catalog_oid(binding.relation.1 as u64));
                }
                break;
            }
        }
        Ok(roots)
    }
}

#[test]
fn lock_catalog_budget_counts_names_and_hidden_versions() {
    let core = Core::default();
    let mut session = Session::default();
    session.temp.heap = Arc::downgrade(&core.heap);
    let key = (session.database, "t".to_string());
    core.heap.lock().unwrap().transactions.begin(1);
    let add = |count| {
        let mut heap = core.heap.lock().unwrap();
        let versions = heap.catalog.names.entry(key.clone()).or_default();
        versions.extend((0..count).map(|_| Version {
            writer: Some(1),
            row: None,
        }));
    };
    add(LOCK_CATALOG_BUDGET - 1);
    let lookup = || session.lock_relation_oids(["t"].into_iter());
    assert!(lookup().unwrap().is_empty());
    add(1);
    assert_eq!(lookup().unwrap_err().code, "54000");
    let mut heap = core.heap.lock().unwrap();
    heap.catalog.names.clear();
    for i in 0..LOCK_CATALOG_BUDGET {
        heap.catalog.names.insert(
            (session.database, format!("n{i}")),
            vec![Version {
                writer: None,
                row: None,
            }],
        );
    }
    drop(heap);
    assert!(lookup().unwrap().is_empty());
    add(1);
    assert_eq!(lookup().unwrap_err().code, "54000");
}

#[test]
fn discovery_default_oid_exhaustion_is_a_catalog_error() {
    use sql::{Field, Type, typed::Source};
    // Exercise the final two positions in the last representable OID block.
    let fields = (0..64)
        .map(|i| Field {
            name: format!("v{i}"),
            ty: Type::Int4,
        })
        .collect::<Vec<_>>();
    let mut relation = Discovery {
        oid: 16384 + 3 * ((u32::MAX as i64 - 16384) / 64),
        namespace: 2200,
        schema: "public",
        name: "t",
        owner: 10,
        fields: &fields,
        kind: "r",
        persistence: "p",
        child: false,
        full: false,
        constraint: None,
        identity: None,
        defaults: vec![7, 0],
    };
    let session = Session::default();
    let mut rows = vec![];
    relation
        .project(Source::AttrDef, &session, &mut |_, row| {
            rows.push(row);
            Ok(())
        })
        .unwrap();
    assert_eq!(rows[0][0], sql::Scalar::Integer(i64::from(u32::MAX) - 1));
    assert_eq!(rows[1][0], sql::Scalar::Integer(i64::from(u32::MAX)));
    assert_eq!(rows[1][3].text(), "0");
    relation.oid += 3;
    let err = relation
        .project(Source::AttrDef, &session, &mut |_, _| panic!("wrapped OID"))
        .unwrap_err();
    assert_eq!(err.code, "54000");
    assert_eq!(temporary_oid(usize::MAX).unwrap_err().code, "54000");
}
