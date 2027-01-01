//! Replay with cargo test --locked --lib schedules::waiting_writer -- --nocapture.
//! Cargo captures each deterministic schedule and its observations on failure.
use super::*;
use crate::sql::Action;

const READ: &str = "SELECT v FROM t";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Update {
    Committed,
    LostCommit,
    NoEffect,
}

// Enumerate just the possible winners. Both fresh reads must admit the
// same choice for every lost reply, including the choice of no winner.
fn feasible(a: Update, b: Update, reads: &[Vec<i32>; 2]) -> bool {
    (0..=2).any(|winner| {
        let allows = |writer, update| match update {
            Update::Committed => winner == writer,
            Update::LostCommit => true,
            Update::NoEffect => winner != writer,
        };
        allows(1, a) && allows(2, b) && reads.iter().all(|rows| rows == &[winner])
    })
}

#[test]
fn one_stable_winner() {
    use Update::*;
    let stable = |v| [vec![v], vec![v]];
    assert!(feasible(LostCommit, NoEffect, &stable(0)));
    assert!(feasible(LostCommit, NoEffect, &stable(1)));
    assert!(!feasible(Committed, Committed, &stable(2)));
    assert!(!feasible(Committed, NoEffect, &stable(0)));
    assert!(!feasible(LostCommit, NoEffect, &[vec![0], vec![1]]));
    assert!(!feasible(LostCommit, NoEffect, &[vec![1, 1], vec![1]]));
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Cut {
    BeforeQuorum,
    Applied,
    AfterWaiter,
}

struct Race {
    net: Schedule,
    clock: usize,
}

impl Race {
    fn event(&mut self, detail: std::fmt::Arguments<'_>) {
        eprintln!("{} {detail}", self.clock);
        self.clock += 1;
    }

    // The binary's lock manager waits outside the Raft gate. Drive the same
    // probe and update_batch requests, parking B on A's exact row between them.
    fn execute(
        &mut self,
        session: &mut Session,
        query: Query,
    ) -> Result<StatementOutput, Diagnostic> {
        let sim = &mut self.net.sim;
        assert!(
            sim.members[0]
                .start(std::mem::take(session), query)
                .unwrap()
                .is_none()
        );
        assert!(sim.drive(0).is_none());
        for _ in 0..512 {
            if let Some(reply) = self.net.deliver(0) {
                let decision = reply?;
                *session = decision.session;
                return decision.reply;
            }
        }
        panic!("request stalled")
    }

    fn probe(&mut self, who: &str, session: &mut Session, sql: &str) -> (Query, StatementOutput) {
        self.event(format_args!("invoke {who} {sql}"));
        let query = Query::from(sql);
        let Some(Action::Update(_, probe)) = query.lock_action(true) else {
            unreachable!()
        };
        let set = self.execute(session, probe).unwrap();
        assert_eq!(set.update_homes().len(), 1);
        (query, set)
    }

    fn propose(&mut self, a: &mut Session, end: &str, cut: Cut) {
        self.event(format_args!("invoke A {end}"));
        self.net.sim.begin_query(0, a, end);
        let mut target = None;
        for _ in 0..512 {
            let pending = self.net.sim.members[0].pending.as_ref().unwrap();
            if matches!(pending.stage, Stage::Apply(_)) {
                target = Some(pending.target);
                break;
            }
            assert!(self.net.deliver(0).is_none());
        }
        let target = target.expect("missing local proposal");
        for (i, r) in self.net.sim.members.iter().enumerate() {
            let (commit, log) = r.node.voter.persisted_log();
            assert!(commit < target as usize);
            assert_eq!(log.len() >= target as usize, i == 0);
        }
        if cut != Cut::BeforeQuorum {
            let reply = (0..512).find_map(|_| self.net.deliver(0)).unwrap().unwrap();
            assert_eq!(reply.reply.unwrap().tag, end);
            assert!(self.net.sim.members[0].node.core.applied >= target);
            self.event(format_args!("hold A reply after apply at {target}"));
        }
    }

    fn resume(&mut self, b: &mut Session, update: Query, isolation: &str, end: &str) -> Update {
        let mut second = Update::NoEffect;
        let result = self.execute(b, update);
        let finish = match result {
            Ok(result) => {
                self.event(format_args!("complete B {}", result.tag));
                if end == "ROLLBACK" {
                    assert_eq!(result.tag, "UPDATE 1");
                    second = Update::Committed;
                } else {
                    assert_eq!(isolation, "READ COMMITTED");
                    assert_eq!(result.tag, "UPDATE 0");
                }
                "COMMIT"
            }
            Err(error) => {
                self.event(format_args!("complete B sqlstate={}", error.code));
                assert_eq!(
                    (isolation, end, error.code),
                    ("REPEATABLE READ", "COMMIT", "40001")
                );
                "ROLLBACK"
            }
        };
        self.event(format_args!("invoke B {finish}"));
        let tag = self.execute(b, finish.into()).unwrap().result.tag;
        self.event(format_args!("complete B {tag}"));
        assert_eq!(tag, finish);
        second
    }

    fn recover(&mut self) -> [Vec<i32>; 2] {
        let mut reads = [vec![], vec![]];
        for (i, rows) in reads.iter_mut().enumerate() {
            if i == 1 {
                self.net.sim.messages.clear();
                self.net.sim.cut = None;
                for voter in 0..3 {
                    self.net.restart(voter);
                }
            }
            let leader = self.net.sim.elect();
            self.event(format_args!("invoke reader {i} on {leader} {READ}"));
            *rows = self.net.query(leader, READ);
            self.event(format_args!("complete reader {i} rows={rows:?}"));
        }
        reads
    }

    fn play(&mut self, isolation: &str, end: &str, cut: Cut) {
        self.event(format_args!("{isolation} A={end} crash={cut:?}"));
        self.net.query(0, "UPDATE t SET v=0 WHERE v=42");
        let (mut a, mut b) = (Session::default(), Session::default());
        let begin = format!("BEGIN ISOLATION LEVEL {isolation}");
        for (who, s) in [("A", &mut a), ("B", &mut b)] {
            for sql in [begin.as_str(), READ] {
                self.event(format_args!("invoke {who} {sql}"));
                let rows = self.net.statement(0, s, sql);
                self.event(format_args!("complete {who} rows={rows:?}"));
                if sql == READ {
                    assert_eq!(rows, [0]);
                }
            }
        }
        let (query, set) = self.probe("A", &mut a, "UPDATE t SET v=1 WHERE v=0");
        let home = set.update_homes()[0];
        let result = self.execute(&mut a, query.update_batch(set)).unwrap();
        self.event(format_args!("complete A {}", result.tag));
        assert_eq!(result.tag, "UPDATE 1");
        let (query, set) = self.probe("B", &mut b, "UPDATE t SET v=2 WHERE v=0");
        assert_eq!(set.update_homes(), [home]);
        self.event(format_args!("B waiting on {home:?}"));
        self.propose(&mut a, end, cut);
        let mut second = Update::NoEffect;
        if cut == Cut::AfterWaiter {
            second = self.resume(&mut b, query.update_batch(set), isolation, end);
            self.event(format_args!("complete A {end}"));
        }
        self.net.sim.messages.clear();
        self.net.sim.crash(0);
        let first = if cut != Cut::AfterWaiter {
            self.event(format_args!("complete B disconnected before recheck"));
            self.event(format_args!(
                "complete A disconnected ambiguous={}",
                end == "COMMIT"
            ));
            if end == "COMMIT" {
                Update::LostCommit
            } else {
                Update::NoEffect
            }
        } else if end == "COMMIT" {
            Update::Committed
        } else {
            Update::NoEffect
        };

        let reads = self.recover();
        assert!(feasible(first, second, &reads));
        // These deterministic cuts also establish which side of an
        // ambiguous COMMIT we exercised, independently of client evidence.
        let expected = match (end, cut) {
            ("COMMIT", Cut::Applied | Cut::AfterWaiter) => 1,
            ("ROLLBACK", Cut::AfterWaiter) => 2,
            _ => 0,
        };
        assert_eq!(reads[0], [expected]);
    }
}

#[test]
fn waiting_writer_across_failover() {
    for isolation in ["READ COMMITTED", "REPEATABLE READ"] {
        for end in ["COMMIT", "ROLLBACK"] {
            for cut in [Cut::BeforeQuorum, Cut::Applied, Cut::AfterWaiter] {
                Race {
                    net: Schedule::baseline(),
                    clock: 0,
                }
                .play(isolation, end, cut);
            }
        }
    }
}
