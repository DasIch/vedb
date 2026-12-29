//! Serial client calls over the same virtual network as raft_schedules.
use super::*;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::io::Write;

#[derive(Clone, Copy, Debug)]
enum Statement {
    Begin,
    Insert(i32),
    Commit,
    Read,
}

impl Statement {
    fn sql(self) -> String {
        match self {
            Self::Begin => "BEGIN".into(),
            Self::Insert(v) => format!("INSERT INTO t VALUES ({v})"),
            Self::Commit => "COMMIT".into(),
            Self::Read => "SELECT * FROM t".into(),
        }
    }
}

// This oracle has no access to the cluster. Only client observations can
// eliminate a possible multiset, including after several lost replies.
struct History {
    worlds: BTreeSet<Vec<i32>>,
    pending: BTreeMap<usize, Vec<i32>>,
    events: Vec<Value>,
}

impl History {
    fn baseline() -> Self {
        let mut history = Self {
            worlds: BTreeSet::from([vec![]]),
            pending: BTreeMap::new(),
            events: vec![],
        };
        history.observe(0, Statement::Insert(42), vec![], false);
        history
    }

    fn observe(&mut self, who: usize, stmt: Statement, mut rows: Vec<i32>, lost: bool) {
        use Statement::*;
        let start = 2 * self.events.len();
        self.events.push(json!({
            "session": who, "sql": stmt.sql(), "rows": rows,
            "invoke": start, "complete": start + 1,
            "sqlstate": null, "ambiguous": lost
        }));
        assert!(!lost || matches!(stmt, Commit));
        let writes = match stmt {
            Begin => {
                assert!(self.pending.insert(who, vec![]).is_none());
                return;
            }
            Insert(v) => {
                if let Some(writes) = self.pending.get_mut(&who) {
                    writes.push(v);
                    return;
                }
                vec![v]
            }
            Commit => self.pending.remove(&who).unwrap(),
            Read => {
                assert!(!self.pending.contains_key(&who));
                rows.sort_unstable();
                assert!(
                    self.worlds.contains(&rows),
                    "impossible read {rows:?}, expected {:?}",
                    self.worlds
                );
                self.worlds = BTreeSet::from([rows]);
                return;
            }
        };
        let mut next = BTreeSet::new();
        for rows in &self.worlds {
            let mut committed = rows.clone();
            committed.extend(&writes);
            committed.sort_unstable();
            next.insert(committed);
        }
        if lost {
            next.append(&mut self.worlds);
        }
        self.worlds = next;
    }

    fn export(&self, seed: u64, actions: &str) {
        let Some(path) = std::env::var_os("VEDB_SIM_HISTORY") else {
            return;
        };
        let record = json!({
            "build": std::env::var("VEDB_BUILD").unwrap(),
            "target": "three-voter", "isolation": "READ COMMITTED", "seed": seed,
            "faults": actions, "events": self.events
        });
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(format!("{record}\n").as_bytes())
            .unwrap();
    }
}

fn synthetic(lost: bool, reads: &[&[i32]]) {
    use Statement::*;
    let mut history = History::baseline();
    for stmt in [Begin, Insert(1), Insert(2)] {
        history.observe(1, stmt, vec![], false);
    }
    history.observe(1, Commit, vec![], lost);
    for (i, rows) in reads.iter().enumerate() {
        history.observe(i + 2, Read, rows.to_vec(), false);
    }
}

#[test]
fn ambiguous_outcomes() {
    synthetic(true, &[&[42], &[42]]);
    synthetic(true, &[&[42, 2, 1], &[1, 2, 42]]);
}

#[test]
#[should_panic(expected = "impossible read")]
fn missing_acknowledged_row() {
    synthetic(false, &[&[1, 2]]);
}

#[test]
#[should_panic(expected = "impossible read")]
fn partial_pair() {
    synthetic(true, &[&[1, 42]]);
}

#[test]
#[should_panic(expected = "impossible read")]
fn changed_outcome() {
    synthetic(true, &[&[42], &[1, 2, 42]]);
}

struct Writer {
    id: usize,
    leader: usize,
    term: u64,
    session: Session,
}

struct Commit {
    writer: Writer,
    entry: Entry,
    success: bool, // local reply held for delivery
    disconnected: bool,
}

struct Run {
    net: Schedule,
    history: History,
    sessions: usize,
    writer: Option<Writer>,
    request: Option<Commit>,
}

impl Run {
    fn new() -> Self {
        let net = Schedule::baseline();
        Self {
            net,
            history: History::baseline(),
            sessions: 0,
            writer: None,
            request: None,
        }
    }

    fn read(&mut self, leader: usize) -> Vec<i32> {
        assert!(self.request.is_none());
        self.sessions += 1;
        let mut rows = self.net.query(leader, &Statement::Read.sql());
        self.history
            .observe(self.sessions, Statement::Read, rows.clone(), false);
        rows.sort_unstable();
        rows
    }

    fn write(&mut self, leader: usize, stmt: Statement) {
        assert!(self.request.is_none());
        if matches!(stmt, Statement::Begin) {
            self.sessions += 1;
            self.writer = Some(Writer {
                id: self.sessions,
                leader,
                term: self.net.sim.members[leader]
                    .node
                    .voter
                    .leader_term()
                    .unwrap(),
                session: Session::default(),
            });
        }
        let w = self.writer.as_mut().unwrap();
        assert_eq!(leader, w.leader);
        self.net.sim.sql(leader, &mut w.session, &stmt.sql());
        self.history.observe(w.id, stmt, vec![], false);
        self.net.check();
    }

    fn pair(&mut self, leader: usize) {
        self.write(leader, Statement::Begin);
        self.write(leader, Statement::Insert(1));
        self.write(leader, Statement::Insert(2));
        self.net.round();
        assert_eq!(self.net.sim.members[leader].node.core.open_count(), 1);
    }

    // Stop after the admission barrier and local flush, before delivering
    // any append containing this COMMIT.
    fn propose(&mut self) {
        let mut writer = self.writer.take().unwrap();
        let i = writer.leader;
        self.net.sim.begin_query(i, &mut writer.session, "COMMIT");
        for _ in 0..512 {
            let pending = self.net.sim.members[i].pending.as_ref().unwrap();
            if matches!(pending.stage, Stage::Apply(_)) {
                let pos = pending.target as usize - 1;
                let entry = self.net.sim.members[i].node.voter.persisted_log().1[pos].clone();
                assert_eq!(entry.term, writer.term);
                assert!(!entry.data.is_empty());
                for (j, r) in self.net.sim.members.iter().enumerate() {
                    let (known, log) = r.node.voter.persisted_log();
                    assert!(known <= pos);
                    assert_eq!(log.get(pos) == Some(&entry), i == j);
                }
                self.request = Some(Commit {
                    writer,
                    entry,
                    success: false,
                    disconnected: false,
                });
                return;
            }
            assert!(self.net.deliver(0).is_none());
        }
        panic!("COMMIT never proposed");
    }

    fn disconnect(&mut self) {
        let Some(c) = &mut self.request else { return };
        if !c.disconnected {
            self.history
                .observe(c.writer.id, Statement::Commit, vec![], true);
            c.disconnected = true;
        }
    }

    fn capture(&mut self, reply: Option<Reply>) {
        let Some(reply) = reply else { return };
        let c = self.request.as_mut().unwrap();
        assert!(!c.success);
        match reply {
            Ok(decision) => {
                decision.reply.unwrap();
                let r = &self.net.sim.members[c.writer.leader];
                assert_eq!(r.node.voter.leader_term(), Some(c.writer.term));
                let (known, log) = r.node.voter.persisted_log();
                assert!(known >= c.entry.index as usize);
                assert_eq!(log[c.entry.index as usize - 1], c.entry);
                assert!(r.node.core.applied >= c.entry.index);
                assert_eq!(r.node.core.open_count(), 0);
                c.success = true;
            }
            Err(error) => {
                assert_eq!(error.code, "08006");
                self.disconnect();
                self.request = None;
            }
        }
    }

    fn deliver_reply(&mut self) {
        let c = self.request.take().unwrap();
        assert!(c.success);
        if !c.disconnected {
            self.history
                .observe(c.writer.id, Statement::Commit, vec![], false);
        }
    }

    fn fault(&mut self, step: u8) {
        if (28..=33).contains(&step) {
            let i = usize::from(step % 3);
            if self.request.as_ref().is_some_and(|c| c.writer.leader == i) {
                self.disconnect();
                self.request = None;
            }
            if self.writer.as_ref().is_some_and(|w| w.leader == i) {
                self.writer = None;
            }
        }
        let reply = self.net.fault(step);
        self.capture(reply);
    }

    fn drain(&mut self) {
        for _ in 0..512 {
            if self.net.sim.messages.is_empty() {
                return;
            }
            self.fault(34);
        }
        panic!("delivery budget exhausted");
    }

    fn round(&mut self) {
        for i in 0..3 {
            let reply = self.net.tick(i, 20 + i * 3);
            self.capture(reply);
        }
        self.drain();
    }

    fn recover(&mut self) -> usize {
        self.net.heal();
        for r in &mut self.net.sim.members {
            r.pause_file = None;
        }
        for _ in 0..80 {
            self.round();
            if self.request.as_ref().is_some_and(|c| c.success) {
                self.deliver_reply();
            }
            let terms = self
                .net
                .sim
                .members
                .each_ref()
                .map(|r| r.node.voter.leader_term());
            if self.request.is_none() && terms.iter().flatten().count() == 1 {
                let i = terms.iter().position(Option::is_some).unwrap();
                if self
                    .writer
                    .as_ref()
                    .is_some_and(|w| w.leader != i || Some(w.term) != terms[i])
                {
                    self.writer = None;
                }
                return i;
            }
        }
        panic!("workload did not resume after healing");
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Open,
    Discard,
    Survive,
    Lost,
    Acknowledged,
}

impl Run {
    fn elect_b(&mut self) {
        for _ in 0..80 {
            for i in 0..3 {
                assert!(self.net.tick(i, if i == 1 { 20 } else { 27 }).is_none());
            }
            self.drain();
            if self.net.sim.members[1].node.voter.leader_term().is_some() {
                return;
            }
        }
        panic!("B did not win");
    }

    fn failover(&mut self, case: Case) {
        use Case::*;
        self.pair(0);
        let a = &self.net.sim.members[0];
        assert!(a.pending.is_none());
        let term = a.node.voter.leader_term().unwrap();
        if case != Open {
            self.net.sim.cut = Some(2);
            self.propose();
            let target = self.request.as_ref().unwrap().entry.index;
            if matches!(case, Discard | Survive) {
                self.disconnect();
            }
            if case != Discard {
                for _ in 0..512 {
                    if self.net.sim.members[1].node.voter.persisted_log().1.len() >= target as usize
                    {
                        break;
                    }
                    self.fault(34);
                }
                let b = &self.net.sim.members[1];
                assert_eq!(b.node.voter.persisted_log().1.len(), target as usize);
                assert!(!self.request.as_ref().unwrap().success);
                assert!(self.net.sim.members[0].node.core.applied < target);
            }
            if matches!(case, Lost | Acknowledged) {
                for _ in 0..512 {
                    if self.request.as_ref().unwrap().success {
                        break;
                    }
                    self.fault(34);
                }
                assert!(self.request.as_ref().unwrap().success);
                assert!(self.net.sim.members[1].node.core.applied < target);
                if case == Acknowledged {
                    self.deliver_reply();
                }
            }
        }
        self.fault(30); // crash A, discard outstanding traffic at election
        self.net.sim.messages.clear();
        self.net.sim.cut = None;
        self.elect_b();
        let successor = self.net.sim.members[1].node.voter.leader_term().unwrap();
        assert!(successor > term);
        self.fault(33);
        for _ in 0..10 {
            self.net.round();
        }
        assert_eq!(
            self.net.sim.members[0].node.core.applied,
            self.net.sim.members[1].node.core.applied
        );
        assert_eq!(
            self.net.sim.members[1].node.core.open_count(),
            u64::from(matches!(case, Open | Discard))
        );
        let expected = match case {
            Open | Discard => vec![42],
            Survive | Lost | Acknowledged => vec![1, 2, 42],
        };
        assert_eq!(self.read(1), expected);
        assert_eq!(self.net.sim.members[1].node.core.open_count(), 0);
        self.net.round();
        self.fault(28);
        self.fault(31);
        self.elect_b();
        assert!(self.net.sim.members[1].node.voter.leader_term().unwrap() > successor);
        assert_eq!(self.read(1), expected);
    }
}

#[test]
fn failovers() {
    use Case::*;
    for case in [Open, Discard, Survive, Lost, Acknowledged] {
        eprintln!("interruption: {case:?}");
        let mut run = Run::new();
        run.failover(case);
        run.history.export(146, &format!("{case:?}"));
    }
}

#[test]
fn follower_restart() {
    let mut run = Run::new();
    run.pair(0);
    run.fault(28);
    run.fault(31);
    assert_eq!(run.net.sim.members[1].node.core.open_count(), 1);
    run.propose();
    run.drain();
    run.deliver_reply();
    assert_eq!(run.read(0), [1, 2, 42]);
    run.history.export(146, "follower restart");
}

#[test]
fn displaced_request() {
    let mut run = Run::new();
    run.pair(0);
    run.propose();
    let target = run.request.as_ref().unwrap().entry.index;
    let queue = &mut run.net.sim.messages;
    let n = queue
        .iter()
        .position(|m| {
            m.from == 3
                && m.get_msg_type() == MessageType::MsgAppendResponse
                && m.index == target - 1
        })
        .unwrap();
    let late = queue.remove(n).unwrap();
    queue.clear();
    run.net.sim.cut = Some(0);
    // Keep A alive without ticking it, so it still has the old request.
    for _ in 0..80 {
        for i in 1..3 {
            assert!(run.net.tick(i, 20 + i * 3).is_none());
        }
        run.drain();
        if run.net.sim.members[1].node.voter.leader_term().is_some() {
            break;
        }
    }
    let b = &run.net.sim.members[1];
    assert!(b.node.voter.leader_term().unwrap() > late.term);
    assert!(b.node.core.applied >= target);
    let a = &run.net.sim.members[0];
    assert_eq!(a.pending.as_ref().unwrap().target, target);
    let original = a.node.voter.persisted_log().1[target as usize - 1].clone();
    run.net.sim.cut = None;
    run.net.sim.messages.push_front(late);
    run.fault(34);
    assert!(!run.request.as_ref().unwrap().success);
    // Delay A's request check until it has applied the replacement.
    // Drive the same Ready batches as Replica::drive up to that boundary.
    for _ in 0..512 {
        if run.net.sim.members[0].node.core.applied >= target {
            break;
        }
        if run.net.sim.messages.is_empty() {
            assert!(run.net.tick(1, 23).is_none());
        } else if run.net.sim.messages[0].to == 1 {
            assert_eq!(run.net.receive(0), Some(0));
            let a = &mut run.net.sim.members[0];
            while let Some(mut output) = a.node.flush_ready().unwrap() {
                for msg in output.messages.drain(..) {
                    run.net.sim.messages.push_back(a.advertise(msg));
                }
                a.node.apply(output).unwrap();
            }
        } else {
            run.fault(34);
        }
    }
    let a = &run.net.sim.members[0];
    assert!(a.node.core.applied >= target);
    assert_ne!(
        a.node.voter.persisted_log().1[target as usize - 1],
        original
    );
    assert_eq!(a.pending.as_ref().unwrap().target, target);
    let reply = run.net.sim.drive(0);
    run.capture(reply);
    assert!(run.request.is_none(), "expected fencing");
    run.drain();
    assert_eq!(run.read(1), [42]);
    run.history.export(146, "displaced");
}

impl Run {
    fn next_statement(&mut self, leader: usize) {
        let Some(w) = &self.writer else {
            self.write(leader, Statement::Begin);
            return;
        };
        match self.history.pending[&w.id].len() {
            0 => self.write(leader, Statement::Insert(1)),
            1 => self.write(leader, Statement::Insert(2)),
            _ => self.propose(),
        }
    }

    fn finish_pair(&mut self, leader: usize) {
        for _ in 0..4 {
            self.next_statement(leader);
            if self.request.is_some() {
                return;
            }
        }
        panic!("COMMIT not reached");
    }

    fn generated(&mut self, actions: &[u16]) {
        self.pair(0);
        self.propose();
        for &action in actions {
            match action {
                0..=255 => self.fault(action as u8),
                256 => self.disconnect(),
                257 => self.drain(),
                258 => {
                    let leader = self.recover();
                    self.read(leader);
                }
                259 => {
                    let leader = self.recover();
                    self.next_statement(leader);
                }
                260 => {
                    let leader = self.recover();
                    self.finish_pair(leader);
                }
                261..=263 => {
                    // The existing pause hook checks only path existence.
                    let r = &mut self.net.sim.members[usize::from(action - 261)];
                    r.pause_file = r.pause_file.is_none().then(|| ".".into());
                }
                264 => {
                    // Receive without driving Ready. A later tick/delivery
                    // flushes it, or a crash loses the volatile batch.
                    if !self.net.sim.messages.is_empty() {
                        self.net.receive(0);
                    }
                }
                265 | 266 => {
                    if action == 266
                        && let Some(i) = self
                            .net
                            .sim
                            .members
                            .iter()
                            .position(|r| r.node.voter.leader_term().is_some())
                    {
                        self.fault([30, 28, 29][i]);
                    }
                    for _ in 0..30 {
                        self.round();
                    }
                }
                267 => {
                    if self.request.as_ref().is_some_and(|c| c.success) {
                        self.deliver_reply();
                    }
                }
                _ => panic!("unknown action {action}"),
            }
        }
        let leader = self.recover();
        self.read(leader);
        // Finish any surviving writer or start a new one. Repeated pairs
        // exercise multiplicity and require the healed cluster to accept writes.
        self.finish_pair(leader);
        self.drain();
        self.deliver_reply();
        self.read(leader);
    }
}

fn replay(seed: u64, actions: &[u16]) {
    let mut run = Run::new();
    if let Err(error) =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run.generated(actions)))
    {
        let reason = error
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| error.downcast_ref::<&str>().copied())
            .unwrap_or("schedule failed");
        panic!(
            "{reason}\nHEGEL_SEED={seed} VEDB_RAFT_ACTIONS='{actions:?}'\nobservations={}\nexpected={:?} pending={:?}",
            Value::Array(run.history.events),
            run.history.worlds,
            run.history.pending
        );
    }
    run.history.export(seed, &format!("{actions:?}"));
}

#[test]
fn generated_commits() {
    let seed = std::env::var("HEGEL_SEED").map_or(146, |s| s.parse().unwrap());
    if let Ok(actions) = std::env::var("VEDB_RAFT_ACTIONS") {
        replay(seed, &serde_json::from_str::<Vec<u16>>(&actions).unwrap());
        return;
    }
    Hegel::new(move |tc: TestCase| {
        let action = gs::one_of([
            gs::integers::<u16>().max_value(95),
            gs::integers::<u16>().min_value(256).max_value(267),
            gs::integers::<u16>().min_value(258).max_value(260),
        ]);
        let actions = tc.draw(gs::vecs(action).max_size(64));
        tc.note(&format!(
            "HEGEL_SEED={seed} VEDB_RAFT_ACTIONS='{actions:?}'"
        ));
        replay(seed, &actions);
    })
    .settings(Settings::default().seed(Some(seed)))
    .run();
}
