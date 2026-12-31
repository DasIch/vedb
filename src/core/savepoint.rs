//! Markers partition one writer's provisional versions. The listener owns
//! names and lock snapshots. Only the boundary and any discarded suffix
//! need to survive replay. RELEASE leaves all versions with their parent.
use super::*;

pub(super) const MARKER: u64 = u64::MAX - 1;

#[derive(Default)]
pub(super) struct Markers {
    pub(super) discarded: BTreeMap<u64, (u64, u64)>,
    // An invalidated segment must never inherit the root's final outcome.
    owners: BTreeMap<u64, Option<u64>>,
    live: BTreeMap<u64, BTreeSet<u64>>,
}

impl Markers {
    pub fn segment(&self, writer: u64) -> u64 {
        self.live
            .get(&writer)
            .and_then(|s| s.last())
            .copied()
            .unwrap_or(writer)
    }

    pub fn owner(&self, segment: u64) -> Option<u64> {
        self.owners.get(&segment).copied().unwrap_or(Some(segment))
    }

    pub fn valid(&self, segment: u64, outcomes: &BTreeMap<u64, Outcome>) -> bool {
        self.owners.contains_key(&segment) || outcomes.contains_key(&segment)
    }
}

impl Heap {
    pub(super) fn mark(
        &mut self,
        lsn: u64,
        writer: u64,
        cut: u64,
        restoring: bool,
    ) -> Result<(), InvalidRedo> {
        if writer == 0
            || writer > lsn
            || if restoring {
                !self.outcomes.contains_key(&writer)
                    || matches!(self.outcomes[&writer], Outcome::Committed(at) if at <= lsn)
            } else {
                writer != lsn && !self.open.contains(&writer)
            }
        {
            return Err("invalid savepoint writer");
        }
        if cut != 0 {
            let Some(live) = self
                .markers
                .live
                .get_mut(&writer)
                .filter(|live| live.contains(&cut))
            else {
                return Err("invalid savepoint boundary");
            };
            for id in live.split_off(&cut) {
                self.markers.discarded.insert(id, (writer, lsn));
                self.markers.owners.insert(id, None);
            }
        }
        if writer == lsn && !restoring {
            self.open.insert(writer);
            self.outcomes.insert(writer, Outcome::Open);
        }
        self.purge.anchored.insert(writer);
        self.markers.live.entry(writer).or_default().insert(lsn);
        self.markers.owners.insert(lsn, Some(writer));
        // Replay in catalog order so a rename before a rollback can still
        // resolve its source, including grants and names later reused.
        let bytes = &mut self.catalog.records;
        bytes.extend(lsn.to_le_bytes());
        bytes.extend(MARKER.to_le_bytes());
        bytes.push(16);
        bytes.extend(writer.to_le_bytes());
        bytes.extend(cut.to_le_bytes());
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Savepoint {
    pub name: String,
    marker: u64,
    temp: Box<temp::Storage>,
    path: Option<Arc<str>>,
    zone: Option<chrono_tz::Tz>,
    local_zone: Option<chrono_tz::Tz>,
    timeout: Option<u32>,
    local_timeout: Option<u32>,
}

impl Session {
    pub fn savepoint_depth(&self) -> usize {
        self.savepoints.len()
    }

    pub(super) fn change_savepoint(
        &mut self,
        action: sql::Savepoint,
        index: u64,
    ) -> Option<Vec<u8>> {
        let stack = Arc::make_mut(&mut self.savepoints);
        let cut = match action {
            sql::Savepoint::Create(name) => {
                stack.push(Savepoint {
                    name,
                    marker: index,
                    temp: self.temp.clone(),
                    path: self.pending_path.clone(),
                    zone: self.pending_zone,
                    local_zone: self.local_zone,
                    timeout: self.pending_timeout,
                    local_timeout: self.local_timeout,
                });
                0
            }
            sql::Savepoint::Release(name) => {
                stack.truncate(stack.iter().rposition(|s| s.name == name).unwrap());
                return None;
            }
            sql::Savepoint::Rollback(name) => {
                stack.truncate(stack.iter().rposition(|s| s.name == name).unwrap() + 1);
                let saved = stack.last_mut().unwrap();
                self.state = State::Active(self.state.writer());
                self.temp.rewind(&saved.temp);
                self.pending_path = saved.path.clone();
                self.pending_zone = saved.zone;
                self.local_zone = saved.local_zone;
                self.pending_timeout = saved.timeout;
                self.local_timeout = saved.local_timeout;
                std::mem::replace(&mut saved.marker, index)
            }
        };
        if self.replica {
            return None;
        }
        let writer = self.state.begin_write(index).unwrap();
        Some(Command::Mark(writer, cut).encode())
    }
}
