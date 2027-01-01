//! A CREATE's committed index is its permanent database identity. DROP
//! retires that identity without recycling relation roots or grants.
use super::*;

#[derive(Default)]
pub(super) struct Namespaces {
    live: BTreeMap<String, (DatabaseId, Arc<()>)>,
    retired: BTreeSet<DatabaseId>,
}

pub(crate) struct Change {
    name: String,
    expected: DatabaseId,
}

impl Change {
    pub(super) fn create(&self) -> bool {
        self.expected == DatabaseId::default()
    }

    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        out.extend(self.expected.0.to_le_bytes());
        out.push(self.name.len() as u8);
        out.extend(self.name.as_bytes());
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self, InvalidRedo> {
        let invalid = "invalid database change";
        let (header, name) = bytes.split_at_checked(9).ok_or(invalid)?;
        let name = std::str::from_utf8(name).map_err(|_| invalid)?;
        if header[8] as usize != name.len() || !sql::typed::identifier(name) || name == "postgres" {
            return Err(invalid);
        }
        Ok(Self {
            name: name.into(),
            expected: DatabaseId(redo::word(header)),
        })
    }
}

impl Namespaces {
    pub(super) fn databases(&self) -> impl Iterator<Item = (&str, DatabaseId)> {
        std::iter::once(("postgres", DatabaseId::default()))
            .chain(self.live.iter().map(|(name, (id, _))| (name.as_str(), *id)))
    }

    pub(super) fn expired(&self, id: DatabaseId) -> bool {
        self.retired.contains(&id)
    }

    pub(super) fn bind(
        &self,
        session: &Session,
        name: String,
        create: bool,
    ) -> Result<Change, Diagnostic> {
        let error = |code, message| Diagnostic {
            code,
            message,
            position: 1,
        };
        if session.status() != b'I' {
            return Err(error(
                "25001",
                "database commands cannot run inside a transaction block",
            ));
        }
        if session.role.is_some() && !session.admin {
            return Err(access::denied("database administrator required"));
        }
        let existing = self.live.get(&name);
        let expected = if create {
            if existing.is_some() || name == "postgres" {
                return Err(error("42P04", "database already exists"));
            }
            DatabaseId::default()
        } else {
            if name == "postgres" && session.database == DatabaseId::default()
                || existing.is_some_and(|(id, _)| *id == session.database)
            {
                return Err(error("55006", "cannot drop the currently open database"));
            }
            if name == "postgres" {
                return Err(error("0A000", "cannot drop the bootstrap database"));
            }
            let (id, lease) = existing.ok_or_else(|| error("3D000", "database does not exist"))?;
            if Arc::strong_count(lease) > 1 {
                return Err(error("55006", "database is being accessed by other users"));
            }
            *id
        };
        Ok(Change { name, expected })
    }
}

impl Core {
    pub(crate) fn connect(&self, name: &str) -> Option<(DatabaseId, Arc<()>)> {
        if let Some(id) = DatabaseId::resolve(name.as_bytes()) {
            return Some((id, Arc::new(())));
        }
        self.heap.lock().unwrap().namespaces.live.get(name).cloned()
    }
}

impl Heap {
    pub(super) fn apply_namespace(
        &mut self,
        lsn: u64,
        change: Change,
        validate: bool,
    ) -> Result<(), InvalidRedo> {
        let ns = &mut self.namespaces;
        if ns
            .live
            .get(&change.name)
            .map(|(id, _)| *id)
            .unwrap_or_default()
            != change.expected
        {
            return Err("stale database change");
        }
        if validate {
            return Ok(());
        }
        // Reserve the impossible writer ID for database lifecycle records
        // in the ordered VEC5 catalog stream.
        let bytes = &mut self.catalog.records;
        bytes.extend(lsn.to_le_bytes());
        bytes.extend(u64::MAX.to_le_bytes());
        bytes.push((9 + change.name.len()) as u8);
        change.encode(bytes);
        if change.create() {
            ns.live.insert(change.name, (DatabaseId(lsn), Arc::new(())));
        } else {
            ns.live.remove(&change.name);
            ns.retired.insert(change.expected);
        }
        Ok(())
    }
}
