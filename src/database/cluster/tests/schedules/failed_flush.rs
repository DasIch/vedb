//! cargo test --locked --lib schedules::failed_flush -- --nocapture
//! Captured stderr includes the exact batch, durable image and outbound traffic.
use super::*;
use crate::database::simulation::Fault;
use MessageType::*;

const CUTS: [Fault; 3] = [Fault::SyncFailed, Fault::LostSyncCompletion, Fault::None];

fn check_release(sent: &[Message], kind: MessageType, success: bool) {
    let grants = sent
        .iter()
        .filter(|m| m.get_msg_type() == kind && !m.reject)
        .count();
    assert_eq!(grants, usize::from(success), "unexpected positive reply");
}

#[test]
#[should_panic(expected = "unexpected positive reply")]
fn fabricated_ack() {
    let mut m = Message {
        from: 2,
        to: 1,
        index: 10,
        ..Default::default()
    };
    m.set_msg_type(MsgAppendResponse);
    check_release(&[m], MsgAppendResponse, false);
}

// Intercept a real request immediately before Replica::drive. Inspecting
// pending twice is idempotent and leaves the ticket with the production driver.
fn flush_b(s: &mut Schedule, request: Message, cut: Fault, kind: MessageType) -> Vec<Message> {
    eprintln!("{cut:?} request={request:?}");
    let b = &mut s.sim.members[1];
    b.receive(request).unwrap();
    let (_, bytes) = b.node.voter.pending().unwrap().unwrap();
    assert!(!bytes.is_empty());
    let frame = crate::journal::encode(bytes).unwrap();
    let mut expected = b.node.journal.durable.clone();
    if !matches!(cut, Fault::SyncFailed) {
        expected.extend(&frame);
    }
    b.node.journal.fault = cut;
    let mut sent = vec![];
    let result = b.drive(|m| sent.push(m));
    let disk = &mut b.node.journal;
    eprintln!("frame={frame:?} durable={:?} sent={sent:?}", disk.durable);
    assert_eq!(disk.durable, expected);
    let ok = matches!(cut, Fault::None);
    if ok {
        assert!(result.unwrap().is_none());
    } else {
        assert!(result.is_err());
    }
    check_release(&sent, kind, ok);
    // Drop the buffer, fault and live Raft state. Preserve replies in flight.
    let mut image = Disk::default();
    image.durable = std::mem::take(&mut disk.durable);
    *b = reopen(2, image);
    s.check();
    sent
}

fn take(s: &mut Schedule, from: u64, to: u64, kind: MessageType) -> Message {
    let q = &mut s.sim.messages;
    let n = q
        .iter()
        .position(|m| (m.from, m.to, m.get_msg_type()) == (from, to, kind))
        .unwrap();
    q.remove(n).unwrap()
}

fn step(s: &mut Schedule, m: Message) -> Option<Reply> {
    s.sim.messages.push_front(m);
    s.deliver(0)
}

fn candidate(s: &mut Schedule, id: u64) -> Message {
    let i = slot(id);
    s.sim.members[i].node.voter.campaign().unwrap();
    assert!(s.sim.drive(i).is_none());
    let pre = take(s, id, 2, MsgRequestPreVote);
    assert!(step(s, pre).is_none());
    let response = take(s, 2, id, MsgRequestPreVoteResponse);
    assert!(step(s, response).is_none());
    take(s, id, 2, MsgRequestVote)
}

#[test]
fn deciding_vote() {
    for cut in CUTS {
        let mut s = Schedule::baseline();
        for i in 0..3 {
            s.restart(i);
        }
        // Only deliver A-B and C-B. Both candidates have their own vote.
        let a = candidate(&mut s, 1);
        let c = candidate(&mut s, 3);
        assert_eq!(a.term, c.term);
        let delayed = flush_b(&mut s, a.clone(), cut, MsgRequestVoteResponse);
        assert!(s.sim.members[0].node.voter.leader_term().is_none());
        let persisted = !matches!(cut, Fault::SyncFailed);
        let hs = s.sim.members[1]
            .node
            .voter
            .storage()
            .rl()
            .hard_state()
            .clone();
        assert_eq!((hs.term, hs.vote) == (a.term, 1), persisted);
        // Competing vote, then a retry of the original request. A durable
        // vote is binding even if nobody observed its completion.
        let elected = if persisted { 1 } else { 3 };
        for request in [c, a] {
            let id = request.from;
            assert!(step(&mut s, request).is_none());
            let response = take(&mut s, 2, id, MsgRequestVoteResponse);
            eprintln!("after restart {response:?}");
            assert_eq!(response.reject, id != elected);
            assert!(step(&mut s, response).is_none());
        }
        for m in delayed {
            assert!(step(&mut s, m).is_none());
        }
        let winner = slot(elected);
        assert!(s.sim.members[winner].node.voter.leader_term().is_some());
        recover(s, winner, &[42, 44]);
    }
}

#[test]
fn deciding_append() {
    for cut in CUTS {
        let mut s = Schedule::baseline();
        s.sim.cut = Some(2);
        s.sim
            .begin_query(0, &mut Session::default(), "insert into t values(43)");
        let mut stale = None;
        let mut budget = 200;
        let request = loop {
            assert!(budget > 0, "no transaction append");
            budget -= 1;
            let m = s.sim.messages.front().unwrap();
            if m.to == 2 && m.entries.iter().any(|e| !e.data.is_empty()) {
                break s.sim.messages.pop_front().unwrap();
            }
            if m.from == 2 && m.get_msg_type() == MsgAppendResponse && !m.reject {
                stale = Some(m.clone());
            }
            assert!(s.deliver(0).is_none());
        };
        let index = request.entries.last().unwrap().index;
        let delayed = flush_b(&mut s, request, cut, MsgAppendResponse);
        let old = stale.unwrap();
        assert!(old.index < index);
        assert!(step(&mut s, old).is_none());
        assert!(s.sim.members[0].node.voter.committed() < index);
        assert!(matches!(
            s.sim.members[0].pending.as_ref().unwrap().stage,
            Stage::Apply(_)
        ));
        if matches!(cut, Fault::None) {
            let reply = step(&mut s, delayed.into_iter().next().unwrap()).unwrap();
            reply.unwrap().reply.unwrap();
            s.acknowledged = index as usize;
        } else {
            // No inbound progress. A must fence or stall, even if B's disk
            // happens to contain the entry that timed out.
            for _ in 0..40 {
                assert!(!matches!(s.tick(0, 20), Some(Ok(_))));
            }
            assert!(s.sim.members[0].node.voter.committed() < index);
        }
        // Even a lost response resolves to commit here. A has the longest
        // durable log and participates in the only available quorum.
        recover(s, 0, &[42, 43, 44]);
    }
}

// A and B (or C and B) recover in at most 60 virtual ticks. Schedule::query
// then allows 200 FIFO deliveries without advancing the clock.
fn recover(mut s: Schedule, candidate: usize, expected: &[i32]) {
    s.sim.cut = Some(2 - candidate);
    for pass in 0..2 {
        s.sim.messages.clear();
        for i in 0..3 {
            s.restart(i);
        }
        let leader = (0..60)
            .find_map(|_| {
                s.round();
                [candidate, 1]
                    .into_iter()
                    .find(|&i| s.sim.members[i].node.voter.leader_term().is_some())
            })
            .expect("no leader in 60 ticks");
        if pass == 0 {
            s.query(leader, "insert into t values(44)");
            s.acknowledged = s.sim.members[leader].node.core.applied as usize;
            s.check();
        }
        let mut rows = s.query(leader, "select * from t");
        rows.sort();
        assert_eq!(rows, expected);
        s.sim.cut = Some(leader);
        s.sim.begin_query(
            leader,
            &mut Session::default(),
            if pass == 0 {
                "select * from t"
            } else {
                "insert into t values(45)"
            },
        );
        for _ in 0..40 {
            assert!(!matches!(s.tick(leader, 20), Some(Ok(_))));
        }
        s.sim.cut = Some(2 - candidate);
    }
}
