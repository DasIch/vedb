//! Durable writer state. The open set backs WAL reservations, so transitions
//! must update it together with the visibility map under the heap lock.
use super::*;

#[derive(Default)]
pub(super) struct Transactions {
    pub(super) writers: BTreeMap<(DatabaseId, usize, usize), u64>,
    pub(super) markers: savepoint::Markers,
    pub(super) open: BTreeSet<u64>,
    pub(super) outcomes: BTreeMap<u64, Outcome>,
}

impl Transactions {
    pub(super) fn begin(&mut self, writer: u64) {
        self.open.insert(writer);
        self.outcomes.insert(writer, Outcome::Open);
    }

    pub(super) fn finish(
        &mut self,
        writer: u64,
        commit: bool,
        lsn: u64,
        validate_only: bool,
    ) -> Result<(), InvalidRedo> {
        let Some(status @ Outcome::Open) = self.outcomes.get_mut(&writer) else {
            return Err("invalid transaction outcome");
        };
        if !validate_only {
            self.open.remove(&writer);
            *status = if commit {
                Outcome::Committed(lsn)
            } else {
                Outcome::Aborted
            };
        }
        Ok(())
    }

    pub(super) fn abort_open(&mut self) {
        for writer in std::mem::take(&mut self.open) {
            self.outcomes.insert(writer, Outcome::Aborted);
        }
    }
}
