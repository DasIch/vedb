//! A request is local policy. Only application of the committed record
//! changes the write format. The same executable supplies the PITR tools.
use super::*;
use crate::core::redo::{ACTIVATE, ACTIVATE_INDEX, ACTIVATE_LOGICAL};
use raft::eraftpb::MessageType;

const CAPABILITY: u32 = 1000; // optional VED4 protobuf extension
const CATALOG: u32 = 1001;
const NUMERIC: u32 = 1009;
const NAMESPACE: u32 = 1005;

const SCHEMA: u32 = 1011;
const SAVEPOINT: u32 = 1015;
const LOGICAL: u32 = 1021;
const UNLOGGED: u32 = 1022;
const PARTITION: u32 = 1020;
const ALTER: u32 = 1019;
const OVERFLOW: u32 = 1018;
const PURGE: u32 = 1017;
const COLLATION: u32 = 1016;
const UNIQUE: u32 = 1014;
const INDEX: u32 = 1013;
const DELETE: u32 = 1012;
const SEQUENCE: u32 = 1008;
const UPDATE: u32 = 1006;
const TEMPORAL: u32 = 1007;
const TYPED: u32 = 1003;
const ACCESS: u32 = 1002;
const READER: u64 = 1;
const REQUEST: u64 = 2;
const PROTECTED: u64 = 3;

#[derive(Default)]
pub(super) struct Rollout {
    pub(super) requested: bool,
    pub(super) index_requested: bool,
    pub(super) logical_requested: bool,
    logical_acks: [Option<(u64, u64, u64)>; 3],
    index_acks: [Option<(u64, u64, u64)>; 3],
    // One acknowledgment per physical slot, scoped to the complete member
    // identity, leader term and exact pre-activation prefix.
    access_readers: [Option<(u64, u64)>; 3],
    numeric_readers: [Option<(u64, u64)>; 3],
    namespace_readers: [Option<(u64, u64)>; 3],

    savepoint_readers: [Option<(u64, u64)>; 3],
    unlogged_readers: [Option<(u64, u64)>; 3],
    partition_readers: [Option<(u64, u64)>; 3],
    alter_readers: [Option<(u64, u64)>; 3],
    overflow_readers: [Option<(u64, u64)>; 3],
    purge_readers: [Option<(u64, u64)>; 3],
    collation_readers: [Option<(u64, u64)>; 3],
    unique_readers: [Option<(u64, u64)>; 3],
    delete_readers: [Option<(u64, u64)>; 3],
    schema_readers: [Option<(u64, u64)>; 3],
    sequence_readers: [Option<(u64, u64)>; 3],
    update_readers: [Option<(u64, u64)>; 3],
    temporal_readers: [Option<(u64, u64)>; 3],
    typed_readers: [Option<(u64, u64)>; 3],
    catalog_readers: [Option<(u64, u64)>; 3],
    acknowledgments: [Option<(u64, u64, u64)>; 3],
}

pub(super) fn check_reader(reader: &Path) -> io::Result<()> {
    use std::{fs::File, os::unix::fs::PermissionsExt};
    // Reject devices and FIFOs before attempting a blocking read.
    if !reader.is_file() {
        return Err(io::Error::other("expected recovery reader file"));
    }
    let mut candidate = File::open(reader)?;
    let mut running = File::open(std::env::current_exe()?)?;
    let meta = candidate.metadata()?;
    let mismatch = || io::Error::other("expected an executable copy of this vedb recovery reader");
    if !meta.is_file()
        || meta.permissions().mode() & 0o111 == 0
        || meta.len() != running.metadata()?.len()
    {
        return Err(mismatch());
    }
    let mut actual = [0; 8192];
    let mut expected = [0; 8192];
    loop {
        let n = running.read(&mut expected)?;
        if n == 0 {
            return Ok(());
        }
        candidate.read_exact(&mut actual[..n])?;
        if expected[..n] != actual[..n] {
            return Err(mismatch());
        }
    }
}

pub(in crate::database) fn index_requested() -> io::Result<bool> {
    if let Some(reader) = std::env::var_os("VEDB_ACTIVATE_INDEX_READER") {
        check_reader(reader.as_ref())?;
        return Ok(true);
    }
    Ok(false)
}

pub(in crate::database) fn logical_requested() -> io::Result<bool> {
    if let Some(reader) = std::env::var_os("VEDB_ACTIVATE_LOGICAL_READER") {
        check_reader(reader.as_ref())?;
        return Ok(true);
    }
    Ok(false)
}

fn capability(msg: &Message, feature: u32) -> Option<u64> {
    match msg.get_unknown_fields().get(feature)?.varint.as_slice() {
        [value @ (READER | REQUEST | PROTECTED)] => Some(*value),
        _ => None,
    }
}

pub(super) fn protected(msg: &Message) -> bool {
    capability(msg, CAPABILITY) == Some(PROTECTED)
}

fn catalog_support(msg: &Message, field: u32) -> Option<u64> {
    match msg.get_unknown_fields().get(field)?.varint.as_slice() {
        [value @ (READER | PROTECTED)] => Some(*value),
        _ => None,
    }
}

pub(super) fn magic(msg: &Message) -> &'static [u8; 4] {
    if catalog_support(msg, UNLOGGED) == Some(PROTECTED) {
        b"VEDQ"
    } else if capability(msg, LOGICAL) == Some(PROTECTED) {
        b"VEDP"
    } else if catalog_support(msg, PARTITION) == Some(PROTECTED) {
        b"VEDO"
    } else if catalog_support(msg, ALTER) == Some(PROTECTED) {
        b"VEDN"
    } else if catalog_support(msg, OVERFLOW) == Some(PROTECTED) {
        b"VEDM"
    } else if catalog_support(msg, PURGE) == Some(PROTECTED) {
        b"VEDL"
    } else if catalog_support(msg, COLLATION) == Some(PROTECTED) {
        b"VEDK"
    } else if catalog_support(msg, SAVEPOINT) == Some(PROTECTED) {
        b"VEDJ"
    } else if catalog_support(msg, UNIQUE) == Some(PROTECTED) {
        b"VEDI"
    } else if capability(msg, INDEX) == Some(PROTECTED) {
        b"VEDH"
    } else if catalog_support(msg, DELETE) == Some(PROTECTED) {
        b"VEDG"
    } else if catalog_support(msg, SCHEMA) == Some(PROTECTED) {
        b"VEDF"
    } else if catalog_support(msg, SEQUENCE) == Some(PROTECTED) {
        b"VEDD"
    } else if catalog_support(msg, TEMPORAL) == Some(PROTECTED) {
        b"VEDC"
    } else if catalog_support(msg, NUMERIC) == Some(PROTECTED) {
        b"VED9"
    } else if catalog_support(msg, UPDATE) == Some(PROTECTED) {
        b"VEDB"
    } else if catalog_support(msg, NAMESPACE) == Some(PROTECTED) {
        b"VEDA"
    } else if catalog_support(msg, TYPED) == Some(PROTECTED) {
        b"VED8"
    } else if catalog_support(msg, ACCESS) == Some(PROTECTED) {
        b"VED7"
    } else if catalog_support(msg, CATALOG) == Some(PROTECTED) {
        b"VED6"
    } else if protected(msg) {
        b"VED5"
    } else {
        b"VED4"
    }
}

fn catalog_change(bytes: &[u8]) -> Option<u32> {
    use crate::core::redo::{Command, decode};
    let Command::Catalog(change, _) = decode(bytes).ok()? else {
        return None;
    };
    Some(if change.has_access() { ACCESS } else { CATALOG })
}

fn typed_change(bytes: &[u8]) -> bool {
    crate::core::redo::decode(bytes).is_ok_and(|cmd| cmd.typed())
}

impl<W: Wal> Replica<W> {
    // The first catalog entry is itself the durable format switch, even
    // when its SQL transaction subsequently aborts. Check every voter.
    pub(super) fn catalog_ready(&self, term: u64, redo: &[u8]) -> bool {
        use crate::core::redo::{Command, decode};
        let Ok(cmd) = decode(redo) else {
            return false;
        };
        let core = &self.node.core;
        if cmd.numeric()
            && !core.numeric_active
            && !self.readers_ready(term, &self.rollout.numeric_readers)
        {
            return false;
        }
        if matches!(cmd, Command::Database(..)) {
            return core.namespace_active
                || self.readers_ready(term, &self.rollout.namespace_readers);
        }
        if matches!(cmd, Command::Mark(..)) {
            return core.savepoint_active
                || self.readers_ready(term, &self.rollout.savepoint_readers);
        }
        if cmd.unlogged()
            && !core.unlogged_active
            && !self.readers_ready(term, &self.rollout.unlogged_readers)
        {
            return false;
        }
        if cmd.partition()
            && !core.partition_active
            && !self.readers_ready(term, &self.rollout.partition_readers)
        {
            return false;
        }
        if cmd.alter()
            && !core.alter_active
            && !self.readers_ready(term, &self.rollout.alter_readers)
        {
            return false;
        }
        if crate::core::redo::overflow(redo)
            && !core.overflow_active
            && !self.readers_ready(term, &self.rollout.overflow_readers)
        {
            return false;
        }
        if cmd.recycles()
            && !core.purge_active
            && !self.readers_ready(term, &self.rollout.purge_readers)
        {
            return false;
        }
        if cmd.collation()
            && !core.collation_active
            && !self.readers_ready(term, &self.rollout.collation_readers)
        {
            return false;
        }
        if cmd.unique()
            && !core.unique_active
            && !self.readers_ready(term, &self.rollout.unique_readers)
        {
            return false;
        }
        if cmd.delete()
            && !core.delete_active
            && !self.readers_ready(term, &self.rollout.delete_readers)
        {
            return false;
        }
        if cmd.schema()
            && !core.schema_active
            && !self.readers_ready(term, &self.rollout.schema_readers)
        {
            return false;
        }

        if cmd.sequence()
            && !core.sequence_active
            && !self.readers_ready(term, &self.rollout.sequence_readers)
        {
            return false;
        }
        if cmd.temporal()
            && !core.temporal_active
            && !self.readers_ready(term, &self.rollout.temporal_readers)
        {
            return false;
        }
        if matches!(cmd, Command::Update(..))
            && !core.update_active
            && !self.readers_ready(term, &self.rollout.update_readers)
        {
            return false;
        }
        if cmd.typed()
            && !core.typed_active
            && !self.readers_ready(term, &self.rollout.typed_readers)
        {
            return false;
        }
        let Command::Catalog(change, _) = cmd else {
            return true;
        };
        (core.catalog_active || self.readers_ready(term, &self.rollout.catalog_readers))
            && (!change.has_access()
                || core.access_active
                || self.readers_ready(term, &self.rollout.access_readers))
    }
    pub(super) fn purge_ready(&self, term: u64) -> bool {
        self.node.core.purge_active
            || (self.readers_ready(term, &self.rollout.purge_readers)
                && self.readers_ready(term, &self.rollout.update_readers)
                && self.readers_ready(term, &self.rollout.typed_readers))
    }
    fn readers_ready(&self, term: u64, readers: &[Option<(u64, u64)>; 3]) -> bool {
        let v = &self.node.voter;
        let conf = v.membership();
        !v.changing_membership()
            && conf.learners.is_empty()
            && conf.voters_outgoing.is_empty()
            && conf.voters.len() == 3
            && conf
                .voters
                .iter()
                .all(|&id| id == v.id() || readers[slot(id)] == Some((id, term)))
    }

    pub(super) fn advertise(&self, mut msg: Message) -> Message {
        // A pre-upgrade voter must reject even the first activation append.
        let code = if self.node.core.activated
            || msg.entries.iter().any(|e| e.data.as_ref() == ACTIVATE)
        {
            PROTECTED
        } else if self.rollout.requested {
            REQUEST
        } else {
            READER
        };
        let logical = if self.node.core.logical_active
            || msg
                .entries
                .iter()
                .any(|e| e.data.as_ref() == ACTIVATE_LOGICAL || crate::core::redo::logical(&e.data))
        {
            PROTECTED
        } else if self.rollout.logical_requested {
            REQUEST
        } else {
            READER
        };
        msg.mut_unknown_fields().remove(LOGICAL);
        msg.mut_unknown_fields().add_varint(LOGICAL, logical);
        let index = if self.node.core.index_active
            || msg
                .entries
                .iter()
                .any(|e| e.data.as_ref() == ACTIVATE_INDEX)
        {
            PROTECTED
        } else if self.rollout.index_requested {
            REQUEST
        } else {
            READER
        };
        msg.mut_unknown_fields().remove(INDEX);
        msg.mut_unknown_fields().add_varint(INDEX, index);
        let numeric = self.node.core.numeric_active
            || msg
                .entries
                .iter()
                .any(|e| crate::core::redo::decode(&e.data).is_ok_and(|cmd| cmd.numeric()));
        msg.mut_unknown_fields().remove(NUMERIC);
        msg.mut_unknown_fields()
            .add_varint(NUMERIC, if numeric { PROTECTED } else { READER });
        use crate::core::redo::{Command, decode};
        let namespace = self.node.core.namespace_active
            || msg
                .entries
                .iter()
                .any(|e| matches!(decode(&e.data), Ok(Command::Database(..))));
        msg.mut_unknown_fields().remove(NAMESPACE);
        msg.mut_unknown_fields()
            .add_varint(NAMESPACE, if namespace { PROTECTED } else { READER });

        let savepoint = self.node.core.savepoint_active
            || msg
                .entries
                .iter()
                .any(|e| matches!(decode(&e.data), Ok(Command::Mark(..))));
        msg.mut_unknown_fields().remove(SAVEPOINT);
        msg.mut_unknown_fields()
            .add_varint(SAVEPOINT, if savepoint { PROTECTED } else { READER });
        let unlogged = self.node.core.unlogged_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.unlogged()));
        msg.mut_unknown_fields().remove(UNLOGGED);
        msg.mut_unknown_fields()
            .add_varint(UNLOGGED, if unlogged { PROTECTED } else { READER });
        let partition = self.node.core.partition_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.partition()));
        msg.mut_unknown_fields().remove(PARTITION);
        msg.mut_unknown_fields()
            .add_varint(PARTITION, if partition { PROTECTED } else { READER });
        let alter = self.node.core.alter_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.alter()));
        msg.mut_unknown_fields().remove(ALTER);
        msg.mut_unknown_fields()
            .add_varint(ALTER, if alter { PROTECTED } else { READER });
        let overflow = self.node.core.overflow_active
            || msg
                .entries
                .iter()
                .any(|e| crate::core::redo::overflow(&e.data));
        msg.mut_unknown_fields().remove(OVERFLOW);
        msg.mut_unknown_fields()
            .add_varint(OVERFLOW, if overflow { PROTECTED } else { READER });
        let purge = self.node.core.purge_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.recycles()));
        msg.mut_unknown_fields().remove(PURGE);
        msg.mut_unknown_fields()
            .add_varint(PURGE, if purge { PROTECTED } else { READER });
        let collation = self.node.core.collation_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.collation()));
        msg.mut_unknown_fields().remove(COLLATION);
        msg.mut_unknown_fields()
            .add_varint(COLLATION, if collation { PROTECTED } else { READER });
        let unique = self.node.core.unique_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.unique()));
        msg.mut_unknown_fields().remove(UNIQUE);
        msg.mut_unknown_fields()
            .add_varint(UNIQUE, if unique { PROTECTED } else { READER });
        let delete = self.node.core.delete_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.delete()));
        msg.mut_unknown_fields().remove(DELETE);
        msg.mut_unknown_fields()
            .add_varint(DELETE, if delete { PROTECTED } else { READER });
        let schema = self.node.core.schema_active
            || msg
                .entries
                .iter()
                .any(|e| crate::core::redo::decode(&e.data).is_ok_and(|cmd| cmd.schema()));
        msg.mut_unknown_fields().remove(SCHEMA);
        msg.mut_unknown_fields()
            .add_varint(SCHEMA, if schema { PROTECTED } else { READER });

        let sequence = self.node.core.sequence_active
            || msg
                .entries
                .iter()
                .any(|e| crate::core::redo::decode(&e.data).is_ok_and(|cmd| cmd.sequence()));
        msg.mut_unknown_fields().remove(SEQUENCE);
        msg.mut_unknown_fields()
            .add_varint(SEQUENCE, if sequence { PROTECTED } else { READER });
        let update = self.node.core.update_active
            || msg
                .entries
                .iter()
                .any(|e| matches!(decode(&e.data), Ok(Command::Update(..))));
        msg.mut_unknown_fields().remove(UPDATE);
        msg.mut_unknown_fields()
            .add_varint(UPDATE, if update { PROTECTED } else { READER });
        let temporal = self.node.core.temporal_active
            || msg
                .entries
                .iter()
                .any(|e| decode(&e.data).is_ok_and(|cmd| cmd.temporal()));
        msg.mut_unknown_fields().remove(TEMPORAL);
        msg.mut_unknown_fields()
            .add_varint(TEMPORAL, if temporal { PROTECTED } else { READER });
        let typed =
            self.node.core.typed_active || msg.entries.iter().any(|e| typed_change(&e.data));
        msg.mut_unknown_fields().remove(TYPED);
        msg.mut_unknown_fields()
            .add_varint(TYPED, if typed { PROTECTED } else { READER });
        let mut catalog_active = savepoint || namespace || self.node.core.catalog_active;
        let mut access_active = self.node.core.access_active;
        for change in msg.entries.iter().filter_map(|e| catalog_change(&e.data)) {
            catalog_active = true;
            access_active |= change == ACCESS;
        }
        msg.mut_unknown_fields().remove(ACCESS);
        msg.mut_unknown_fields()
            .add_varint(ACCESS, if access_active { PROTECTED } else { READER });
        let catalog = if catalog_active { PROTECTED } else { READER };
        msg.mut_unknown_fields().remove(CATALOG);
        msg.mut_unknown_fields().add_varint(CATALOG, catalog);
        msg.mut_unknown_fields().remove(CAPABILITY);
        msg.mut_unknown_fields().add_varint(CAPABILITY, code);
        msg
    }

    pub(super) fn compatible(&mut self, msg: &Message) -> bool {
        for (feature, active, readers) in [
            (
                CATALOG,
                self.node.core.catalog_active,
                &mut self.rollout.catalog_readers,
            ),
            (
                ACCESS,
                self.node.core.access_active,
                &mut self.rollout.access_readers,
            ),
            (
                NUMERIC,
                self.node.core.numeric_active,
                &mut self.rollout.numeric_readers,
            ),
            (
                NAMESPACE,
                self.node.core.namespace_active,
                &mut self.rollout.namespace_readers,
            ),
            (
                SAVEPOINT,
                self.node.core.savepoint_active,
                &mut self.rollout.savepoint_readers,
            ),
            (
                UNLOGGED,
                self.node.core.unlogged_active,
                &mut self.rollout.unlogged_readers,
            ),
            (
                PARTITION,
                self.node.core.partition_active,
                &mut self.rollout.partition_readers,
            ),
            (
                ALTER,
                self.node.core.alter_active,
                &mut self.rollout.alter_readers,
            ),
            (
                OVERFLOW,
                self.node.core.overflow_active,
                &mut self.rollout.overflow_readers,
            ),
            (
                PURGE,
                self.node.core.purge_active,
                &mut self.rollout.purge_readers,
            ),
            (
                COLLATION,
                self.node.core.collation_active,
                &mut self.rollout.collation_readers,
            ),
            (
                UNIQUE,
                self.node.core.unique_active,
                &mut self.rollout.unique_readers,
            ),
            (
                DELETE,
                self.node.core.delete_active,
                &mut self.rollout.delete_readers,
            ),
            (
                SCHEMA,
                self.node.core.schema_active,
                &mut self.rollout.schema_readers,
            ),
            (
                SEQUENCE,
                self.node.core.sequence_active,
                &mut self.rollout.sequence_readers,
            ),
            (
                TEMPORAL,
                self.node.core.temporal_active,
                &mut self.rollout.temporal_readers,
            ),
            (
                UPDATE,
                self.node.core.update_active,
                &mut self.rollout.update_readers,
            ),
            (
                TYPED,
                self.node.core.typed_active,
                &mut self.rollout.typed_readers,
            ),
        ] {
            let capable = catalog_support(msg, feature).is_some();
            if active && !capable {
                return false;
            }
            if msg.to == self.node.voter.id() && self.node.voter.leader_term() == Some(msg.term) {
                let ack = &mut readers[slot(msg.from)];
                if !capable {
                    *ack = None;
                } else if msg.get_msg_type() == MessageType::MsgAppendResponse && !msg.reject {
                    *ack = Some((msg.from, msg.term));
                }
            }
        }
        for (field, active, requested, acks) in [
            (
                LOGICAL,
                self.node.core.logical_active,
                self.rollout.logical_requested,
                &mut self.rollout.logical_acks,
            ),
            (
                CAPABILITY,
                self.node.core.activated,
                self.rollout.requested,
                &mut self.rollout.acknowledgments,
            ),
            (
                INDEX,
                self.node.core.index_active,
                self.rollout.index_requested,
                &mut self.rollout.index_acks,
            ),
        ] {
            let support = capability(msg, field);
            if active && support.is_none() {
                return false;
            }
            if requested
                && !active
                && msg.to == self.node.voter.id()
                && self.node.voter.leader_term() == Some(msg.term)
            {
                let ack = &mut acks[slot(msg.from)];
                if support != Some(REQUEST) {
                    *ack = None;
                } else if msg.get_msg_type() == MessageType::MsgAppendResponse && !msg.reject {
                    *ack = Some((msg.from, msg.term, msg.index));
                }
            }
        }
        true
    }

    pub(super) fn activate(&mut self) -> io::Result<bool> {
        let node = &mut self.node;
        if node.core.applied + 1 != node.voter.next_index() {
            return Ok(false);
        }
        let (command, acknowledgments) = if self.rollout.requested && !node.core.activated {
            (ACTIVATE, &self.rollout.acknowledgments)
        } else if self.rollout.index_requested && !node.core.index_active {
            (ACTIVATE_INDEX, &self.rollout.index_acks)
        } else if self.rollout.logical_requested
            && !node.core.logical_active
            && node.core.open_count() == 0
        {
            (ACTIVATE_LOGICAL, &self.rollout.logical_acks)
        } else {
            return Ok(false);
        };
        let Some(term) = node.voter.leader_term() else {
            return Ok(false);
        };
        let conf = node.voter.membership();
        if node.voter.changing_membership()
            || !conf.learners.is_empty()
            || !conf.voters_outgoing.is_empty()
            || conf.voters.len() != 3
            || !conf.voters.iter().all(|&id| {
                id == node.voter.id()
                    || acknowledgments[slot(id)] == Some((id, term, node.core.applied))
                        && node.voter.caught_up(id)
            })
            || !node.journal.permits(
                OVERHEAD + command.len() as u64,
                node.core.open_count(),
                node.voter.next_index(),
            )
        {
            return Ok(false);
        }
        node.voter.propose(command.to_vec())?;
        Ok(true)
    }
}
