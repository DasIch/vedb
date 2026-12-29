//! Replay with cargo test --locked --lib replacement:: -- --nocapture.
//! The test runner retains the direction, interruption point and observations
//! on failure. All queues and election deadlines are deterministic.
//! Allow 100 virtual ticks to converge after healing. After restart,
//! campaign immediately, tick once to drain notifications and allow
//! 200 FIFO deliveries per statement without further ticks.
use super::*;
use raft::eraftpb::MessageType::*;

fn pair(sim: &mut Sim, leader: usize, first: i32) -> Session {
    let mut session = Session::default();
    sim.sql(leader, &mut session, "begin");
    for v in [first, first + 1] {
        sim.sql(leader, &mut session, &format!("insert into t values({v})"));
    }
    session
}

// Seed a reply in flight before the cut so that even a partition blocking
// requests to 2 has traffic in the reverse direction.
fn partition(sim: &mut Sim, outbound: bool) -> (Vec<Message>, Session) {
    sim.tick();
    sim.members[0].tick(|m| sim.messages.push_back(m));
    sim.drive(0);
    while !sim.messages.iter().any(|m| m.from == 2) {
        sim.deliver();
    }
    let late = sim.messages.iter().find(|m| m.from == 2).unwrap().clone();
    let mut held = Vec::new();
    let mut delivered = 0;
    let mut session = Session::default();
    for sql in [
        "begin",
        "insert into t values(1)",
        "insert into t values(2)",
        "commit",
        "begin",
        "insert into t values(3)",
        "insert into t values(4)",
    ] {
        sim.begin_query(0, &mut session, sql);
        loop {
            let msg = sim.messages.front().expect("surviving quorum stalled");
            if msg.from == 2 || msg.to == 2 {
                let hold = (msg.from == 2) == outbound;
                eprintln!(
                    "{sql} {:?} {} -> {} held={hold}",
                    msg.get_msg_type(),
                    msg.from,
                    msg.to
                );
                if hold {
                    held.push(sim.messages.pop_front().unwrap());
                    continue;
                }
                delivered += 1;
            }
            if let Some(result) = sim.deliver() {
                let decision = result.unwrap();
                decision.reply.unwrap();
                session = decision.session;
                break;
            }
        }
    }
    eprintln!(
        "acknowledged [1,2], held={} delivered={delivered}",
        held.len()
    );
    assert!(!held.is_empty() && delivered > 0);
    // Keep an extra copy for delayed replay in the inbound-cut case.
    if !outbound {
        held = vec![late];
    }
    (held, session)
}

fn replace(sim: &mut Sim, joint: bool, old_only: bool) {
    sim.members[1] = reopen(5, Disk::default());
    sim.members[1].tick(|m| sim.messages.push_back(m));
    for _ in 0..512 {
        if !sim.members[0]
            .node
            .voter
            .membership()
            .voters_outgoing
            .is_empty()
        {
            break;
        }
        assert!(sim.deliver().is_none());
    }
    let voter = &sim.members[0].node.voter;
    let mut conf = voter.membership();
    conf.voters.sort();
    conf.voters_outgoing.sort();
    eprintln!("joint {conf:?}");
    assert_eq!(conf.voters_outgoing, [1, 2, 3]);
    assert_eq!(conf.voters, [1, 3, 5]);
    if !joint {
        for _ in 0..30 {
            sim.tick();
            let voter = &sim.members[0].node.voter;
            if voter.retired(2) && voter.caught_up(5) {
                return;
            }
        }
        panic!("replacement never caught up");
    }
    // Probe the outstanding leave-joint entry with a synthetic matching
    // acknowledgement. {1,2} and {1,5} each satisfy only one majority.
    let index = voter.next_index() - 1;
    let committed = voter.persisted_log().0;
    assert!(index > committed as u64);
    let from = if old_only { 2 } else { 5 };
    let mut msg = Message {
        from,
        to: 1,
        term: voter.leader_term().unwrap(),
        index,
        ..Default::default()
    };
    msg.set_msg_type(MsgAppendResponse);
    let msg = sim.members[1].advertise(msg);
    sim.messages.push_front(msg);
    assert!(sim.deliver().is_none());
    let voter = &sim.members[0].node.voter;
    assert!(voter.caught_up(from));
    assert_eq!(voter.persisted_log().0, committed);
    assert!(!voter.membership().voters_outgoing.is_empty());
}

fn interrupt(sim: &mut Sim, mut writer: Session, joint: bool) {
    sim.begin_query(0, &mut writer, "commit");
    if !joint {
        // Lose the response after local application.
        loop {
            if let Some(decision) = sim.deliver() {
                decision.unwrap().reply.unwrap();
                break;
            }
        }
    }
    eprintln!("unknown [3,4], interrupt joint={joint}");
    sim.messages.clear();
    sim.cut = Some(0);
    for _ in 0..40 {
        if let Some(result) = sim.tick() {
            assert!(result.is_err());
        }
    }
    for sql in ["select * from t", "insert into t values(99)"] {
        assert_eq!(
            sim.try_sql(0, &mut Session::default(), sql)
                .unwrap_err()
                .code,
            "08006"
        );
    }
    sim.cut = None;
    for ticks in 1..=100 {
        sim.tick();
        if sim.members.iter().all(|r| r.node.voter.retired(2)) {
            eprintln!("replacement converged after {ticks} healing ticks");
            return;
        }
    }
    panic!("membership did not converge within 100 healing ticks");
}

// Use an actual response from 3 as the positive control. A response with
// identical term and index from 2 would supply a false second vote or ACK.
fn retired_response(sim: &mut Sim, kind: raft::eraftpb::MessageType) {
    for _ in 0..128 {
        let msg = sim.messages.front().unwrap();
        if msg.from == 3
            && msg.get_msg_type() == kind
            && !msg.reject
            && (kind != MsgAppendResponse
                || msg.index == sim.members[0].pending.as_ref().unwrap().target)
        {
            let mut forged = msg.clone();
            forged.from = 2;
            eprintln!("inject {kind:?} term={} index={}", msg.term, msg.index);
            sim.messages.push_front(forged);
            assert!(sim.deliver().is_none());
            return;
        }
        if msg.from == 5 {
            sim.messages.pop_front();
        } else {
            assert!(sim.deliver().is_none());
        }
    }
    panic!("missing control {kind:?}");
}

fn recover(sim: &mut Sim, late: Vec<Message>) -> Vec<i32> {
    sim.messages.clear();
    for r in &mut sim.members {
        *r = reopen(r.node.voter.id(), std::mem::take(&mut r.node.journal));
        assert!(r.node.voter.retired(2));
    }
    for msg in late {
        eprintln!(
            "release {:?} from {} index={}",
            msg.get_msg_type(),
            msg.from,
            msg.index
        );
        assert_eq!(msg.from, 2);
        sim.messages.push_back(msg);
        assert!(sim.deliver().is_none());
        assert!(sim.messages.is_empty());
    }
    sim.members[0].node.voter.campaign().unwrap();
    sim.drive(0);
    retired_response(sim, MsgRequestVoteResponse);
    assert!(sim.members[0].node.voter.leader_term().is_none());
    sim.deliver();
    assert!(sim.members[0].node.voter.leader_term().is_some());
    sim.tick();
    let mut s = Session::default();
    for sql in [
        "begin",
        "insert into t values(7)",
        "insert into t values(8)",
    ] {
        s = fresh(sim, s, sql).session;
    }
    sim.begin_query(0, &mut s, "commit");
    for _ in 0..70 {
        if matches!(
            sim.members[0].pending.as_ref().unwrap().stage,
            Stage::Apply(_)
        ) {
            break;
        }
        assert!(sim.deliver().is_none());
    }
    assert!(matches!(
        sim.members[0].pending.as_ref().unwrap().stage,
        Stage::Apply(_)
    ));
    let committed = sim.members[0].node.voter.persisted_log().0;
    retired_response(sim, MsgAppendResponse);
    assert_eq!(sim.members[0].node.voter.persisted_log().0, committed);
    sim.deliver().unwrap().unwrap().reply.unwrap();
    eprintln!("acknowledged [7,8]");
    let rows = fresh(sim, Session::default(), "select * from t")
        .reply
        .unwrap()
        .collect_rows();
    eprintln!("recovered in one tick, rows={rows:?}");
    rows
}

fn fresh(sim: &mut Sim, mut session: Session, sql: &str) -> Decision {
    sim.begin_query(0, &mut session, sql);
    for _ in 0..200 {
        if let Some(result) = sim.deliver() {
            let decision = result.unwrap();
            decision.reply.as_ref().unwrap();
            return decision;
        }
    }
    panic!("recovery exceeded 200 deliveries for {sql}");
}

#[test]
fn directional_loss_during_replacement() {
    for outbound in [true, false] {
        for joint in [true, false] {
            eprintln!("outbound={outbound} joint={joint}");
            let mut sim = Sim::new();
            assert_eq!(sim.elect(), 0);
            sim.sql(0, &mut Session::default(), "create table t(v int)");
            let (late, writer) = partition(&mut sim, outbound);
            replace(&mut sim, joint, outbound);
            interrupt(&mut sim, writer, joint);
            let leader = sim.elect();
            let mut aborted = pair(&mut sim, leader, 5);
            sim.sql(leader, &mut aborted, "rollback");
            let mut rows = sim.sql(leader, &mut Session::default(), "select * from t");
            rows.sort();
            eprintln!("before restart {rows:?}");
            assert!(joint && rows == [1, 2] || rows == [1, 2, 3, 4]);
            sim.tick();
            let mut actual = recover(&mut sim, late);
            rows.extend([7, 8]);

            actual.sort();
            assert_eq!(actual, rows);
        }
    }
}
