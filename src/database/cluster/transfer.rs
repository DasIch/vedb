//! A planned transfer is local to one term. Its last proposal is a fresh
//! quorum barrier. The target must have persisted that exact prefix before
//! Raft may ask it to campaign. Only an election can confer authority.
use super::*;

pub(super) type ResultCode = Result<(), &'static str>;

pub(super) struct Transfer {
    term: u64,
    target: u64,
    ticks: u8,
    requested: bool,
    reply: oneshot::Sender<ResultCode>,
}

impl Transfer {
    pub(super) fn tick(&mut self) {
        self.ticks = self.ticks.saturating_sub(1);
    }
}

impl<W: Wal> Replica<W> {
    pub(super) fn begin_transfer(
        &mut self,
        target: u64,
        reply: oneshot::Sender<ResultCode>,
    ) -> io::Result<()> {
        let v = &mut self.node.voter;
        let conf = v.membership();
        let reject = if v.leader_term().is_none() {
            Some("not the leader")
        } else if target == v.id() || !conf.voters.contains(&target) {
            Some("expected another voting member ID")
        } else if self.pending.is_some()
            || self.transfer.is_some()
            || self.join.is_some()
            || v.changing_membership()
            || !conf.learners.is_empty()
            || !conf.voters_outgoing.is_empty()
        {
            Some("transfer, statement or membership change in progress")
        } else if !self
            .node
            .journal
            .permits(OVERHEAD, self.node.core.open_count(), v.next_index())
        {
            Some("insufficient space for transfer barrier")
        } else {
            None
        };
        if let Some(reason) = reject {
            let _ = reply.send(Err(reason));
            return Ok(());
        }
        // Invalidate even idle connections. On timeout, re-run the normal
        // barrier and abort inherited writers before admitting SQL again.
        v.barrier(false)?;
        self.generation += 1;
        self.node.core.fence_unlogged();
        self.ready_term = None;
        self.transfer = Some(Transfer {
            term: v.leader_term().unwrap(),
            target,
            ticks: 30,
            requested: false,
            reply,
        });
        Ok(())
    }

    // True means that Raft has produced new messages. Drive another Ready.
    pub(super) fn advance_transfer(&mut self) -> bool {
        let transfer = self.transfer.as_mut().unwrap();
        let v = &mut self.node.voter;
        let result = if transfer.requested && v.follows(transfer.target, transfer.term) {
            Ok(())
        } else if transfer.ticks == 0 {
            v.cancel_transfer();
            Err("transfer timed out, verify leadership before retrying")
        } else if v.leader_term() == Some(transfer.term) {
            if !transfer.requested
                && self.node.core.applied + 1 == v.next_index()
                && v.caught_up(transfer.target)
            {
                v.transfer(transfer.target);
                transfer.requested = true;
                return true;
            }
            return false;
        } else if v.has_leader() || !transfer.requested {
            Err("leadership changed, verify the current primary")
        } else {
            // A vote in a higher term may precede the new leader's first append.
            return false;
        };
        let _ = self.transfer.take().unwrap().reply.send(result);
        false
    }
}

impl Cluster {
    pub async fn transfer_leadership(&self, target: u64) -> ResultCode {
        let (reply, rx) = oneshot::channel();
        // Queue behind the active query. No later primary query can be
        // submitted before the driver receives this drain request.
        {
            let _gate = self.gate.lock().await;
            self.events
                .as_ref()
                .unwrap()
                .try_send(Event::Transfer(target, reply))
                .map_err(|_| "voter busy or unavailable")?;
        }
        rx.await
            .map_err(|_| "voter stopped, transfer outcome unknown")?
    }
}
