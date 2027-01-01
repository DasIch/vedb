//! Version access changes with the same writer and outcome as the table.
//! Each edit touches at most two grantees, independent of the ACL length.
use super::*;
use sql::{Operation, Rights};

#[derive(Clone, Copy)]
pub(super) enum Edit {
    Owner(RoleId),
    Grant(Option<RoleId>, Rights),
    Revoke(Option<RoleId>, Rights),
}

impl Edit {
    pub fn encode(self, out: &mut Vec<u8>) {
        let (op, role, bits) = match self {
            Self::Owner(role) => (1, Some(role), 0),
            Self::Grant(role, rights) => (2, role, rights.bits()),
            Self::Revoke(role, rights) => (3, role, rights.bits()),
        };
        out.extend([op, bits]);
        out.extend(role.map_or(0, |id| id.0.get()).to_le_bytes());
    }

    pub fn decode(bytes: &[u8]) -> Result<Option<Self>, InvalidRedo> {
        let invalid = "invalid access change";
        if bytes.is_empty() {
            return Ok(None);
        }
        let [op, bits, id @ ..] = bytes else {
            return Err(invalid);
        };
        if id.len() != 8 {
            return Err(invalid);
        }
        let role = RoleId::new(redo::word(id));
        Ok(Some(match (op, bits) {
            (1, 0) => Self::Owner(role.ok_or(invalid)?),
            (2, _) => Self::Grant(role, Rights::decode(*bits).ok_or(invalid)?),
            (3, _) => Self::Revoke(role, Rights::decode(*bits).ok_or(invalid)?),
            _ => return Err(invalid),
        }))
    }
}

struct Version {
    writer: Option<u64>,
    rights: Rights,
}

#[derive(Default)]
pub(super) struct Grants(BTreeMap<(Relation, Option<RoleId>), Vec<Version>>);

impl Heap {
    fn rights(&self, relation: Relation, role: Option<RoleId>, writer: Option<u64>) -> Rights {
        self.catalog
            .grants
            .0
            .get(&(relation, role))
            .and_then(|versions| {
                versions
                    .iter()
                    .rev()
                    .find(|v| self.visible_version(v.writer, writer))
            })
            .map_or(Rights::NONE, |v| v.rights)
    }

    pub(super) fn edit_rights(
        &mut self,
        relation: Relation,
        old_owner: Option<RoleId>,
        writer: Option<u64>,
        edit: Edit,
    ) {
        let rights = |role| self.rights(relation, role, writer);
        let writer = writer.map(|w| self.transactions.markers.segment(w));
        let (role, updated) = match edit {
            Edit::Owner(role) => {
                let inherited = old_owner.map_or(Rights::ALL, |id| rights(Some(id)));
                let updated = rights(Some(role)).union(inherited);
                if let Some(old) = old_owner
                    && old != role
                {
                    self.catalog
                        .grants
                        .0
                        .entry((relation, Some(old)))
                        .or_default()
                        .push(Version {
                            writer,
                            rights: Rights::NONE,
                        });
                }
                (Some(role), updated)
            }
            Edit::Grant(role, add) => (role, rights(role).union(add)),
            Edit::Revoke(role, remove) => (role, rights(role).without(remove)),
        };
        self.catalog
            .grants
            .0
            .entry((relation, role))
            .or_default()
            .push(Version {
                writer,
                rights: updated,
            });
    }

    pub(super) fn permits(&self, session: &Session, binding: &Binding, usage: Usage) -> bool {
        if session.admin {
            return true;
        }
        let Some(role) = session.role else {
            // The loopback development identity owns only unowned tables.
            return binding.owner.is_none();
        };
        let writer = session.transaction.state.writer();
        let rights = self
            .rights(binding.relation, Some(role), writer)
            .union(self.rights(binding.relation, None, writer));
        match usage {
            Usage::Read => rights.includes(Rights::SELECT),
            Usage::Update => rights.includes(Rights::LOCK.union(Rights::SELECT)),
            Usage::Insert => rights.includes(Rights::INSERT),
            Usage::Lock(mode) => match mode {
                sql::Mode::AccessShare => rights != Rights::NONE,
                sql::Mode::RowShare | sql::Mode::RowExclusive => {
                    rights.includes(Rights::INSERT) || rights.includes(Rights::LOCK)
                }
                _ => rights.includes(Rights::LOCK),
            },
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Usage {
    Read,
    Update,
    Insert,
    Lock(sql::Mode),
}

impl Binding {
    pub(super) fn check_owner(&self, session: &Session) -> Result<(), Diagnostic> {
        if session.admin || session.role == self.owner {
            Ok(())
        } else {
            Err(denied("must be owner of table"))
        }
    }

    pub(super) fn edit(
        &self,
        session: &Session,
        request: &sql::Query,
        access: sql::Access,
    ) -> Result<Edit, Diagnostic> {
        self.check_owner(session)?;
        if session.role.is_none() {
            return Err(denied("table privileges require SQL authentication"));
        }
        let role = if access.role.is_some() {
            Some(request.grantee.ok_or_else(|| {
                sql::diagnostic(&request.sql, &access.table, "42704", "role does not exist")
            })?)
        } else {
            None
        };
        Ok(match access.operation {
            Operation::Owner => {
                // No role membership or SET ROLE yet. Only administrators
                // can transfer ownership to another role.
                if !session.admin && role != self.owner {
                    return Err(denied("must be able to SET ROLE to new owner"));
                }
                Edit::Owner(role.expect("OWNER TO requires a named login"))
            }
            Operation::Grant(rights) => Edit::Grant(role, rights),
            Operation::Revoke(rights) => Edit::Revoke(role, rights),
        })
    }
}

pub(super) fn denied(message: &'static str) -> Diagnostic {
    Diagnostic {
        code: "42501",
        message,
        position: 0,
    }
}
