//! Two transactions read one another's keys and update disjoint pairs.
//! The primary processes one statement at a time, but reply delivery can lag.
use super::*;
use serde_json::{Value, json};
use std::io::Write;

struct Workload {
    net: Schedule,
    leader: usize,
    isolation: &'static str,
    clock: usize,
    events: Vec<Value>,
}

impl Workload {
    fn run(&mut self, who: usize, session: &mut Session, sql: &str) -> Vec<i32> {
        let rows = self.net.statement(self.leader, session, sql);
        self.record(who, sql, &rows, false);
        rows
    }

    fn record(&mut self, who: usize, sql: &str, rows: &[i32], lost: bool) {
        self.events.push(json!({
            "session": who, "sql": sql, "rows": rows, "voter": self.leader + 1,
            "invoke": self.clock, "complete": self.clock + 1,
            "sqlstate": null, "ambiguous": lost
        }));
        self.clock += 2;
    }

    fn read(&mut self, who: usize, session: &mut Session, key: usize) -> i32 {
        let rows = self.run(
            who,
            session,
            &format!("SELECT v FROM registers WHERE k={key}"),
        );
        let [v] = rows[..] else {
            panic!("expected one register: {rows:?}")
        };
        v
    }

    // Stop at the local COMMIT proposal so even a short trace can change
    // durability. A restart of the caller's voter loses its response.
    fn interrupt(&mut self, who: usize, session: &mut Session, steps: &[u8]) -> bool {
        let i = self.leader;
        self.net.sim.begin_query(i, session, "COMMIT");
        self.net.check();
        while !matches!(
            self.net.sim.members[i].pending.as_ref().unwrap().stage,
            Stage::Apply(_)
        ) {
            assert!(self.net.deliver(0).is_none());
        }
        let mut replied = false;
        let mut lost = false;
        for &step in steps {
            if (28..=33).contains(&step) && usize::from(step % 3) == i {
                lost = true;
            }
            let q = &mut self.net.sim.messages;
            match step {
                96..=127 if !q.is_empty() => {
                    q.remove(usize::from(step - 96) % q.len());
                }
                128..=159 if !q.is_empty() => {
                    q.push_back(q[usize::from(step - 128) % q.len()].clone())
                }
                161 | 162 => continue, // client scheduling, handled by play
                _ => {
                    if let Some(reply) = self.net.fault(step) {
                        assert!(!replied);
                        match reply {
                            Ok(d) => {
                                d.reply.unwrap();
                                replied = true;
                                self.net.acknowledged =
                                    self.net.sim.members[i].node.core.applied as usize;
                                self.net.check();
                            }
                            Err(e) => {
                                assert_eq!(e.code, "08006");
                                lost = true;
                            }
                        }
                    }
                }
            }
        }
        if !replied {
            self.net.restart(i);
            lost = true;
        }
        self.record(who, "COMMIT", &[], lost);
        self.net.heal();
        for _ in 0..80 {
            self.net.round();
            let leaders = self
                .net
                .sim
                .members
                .each_ref()
                .map(|r| r.node.voter.leader_term());
            if leaders.iter().flatten().count() == 1
                && self
                    .net
                    .sim
                    .members
                    .iter()
                    .all(|r| r.node.voter.has_leader())
            {
                self.leader = leaders.iter().position(Option::is_some).unwrap();
                return lost;
            }
        }
        panic!("no leader after healing");
    }

    fn play(&mut self, steps: &[u8]) {
        self.net.query(0, "CREATE TABLE registers(k int,v int)");
        for k in 0..4 {
            self.net
                .query(0, &format!("INSERT INTO registers VALUES ({k},0)"));
        }
        let mut expected = [0; 4];
        let begin = format!("BEGIN ISOLATION LEVEL {}", self.isolation);
        for (round, actions) in steps.split(|&a| a == 160).enumerate() {
            let id = round * 4;
            let mut clients = [Session::default(), Session::default()];
            let mut next = expected;
            let start = usize::from(actions.contains(&161));
            let first = start ^ usize::from(actions.contains(&162));
            for x in [start, 1 - start] {
                let s = &mut clients[x];
                self.run(id + x, s, &begin);
                let other = 2 * (1 - x);
                assert_eq!(self.read(id + x, s, other), expected[other]);
                for key in [2 * x, 2 * x + 1] {
                    let v = (id + key + 1) as i32;
                    self.run(
                        id + x,
                        s,
                        &format!("UPDATE registers SET v={v} WHERE k={key}"),
                    );
                    next[key] = v;
                }
                assert_eq!(self.read(id + x, s, 2 * x), next[2 * x]);
            }
            // The server finishes COMMIT, but the client receives its reply
            // only after the other session has completed another read.
            let invoke = self.clock;
            self.clock += 1;
            let held = self.events.len();
            let reply = self
                .net
                .statement(self.leader, &mut clients[first], "COMMIT");
            let applied = self.net.sim.members[self.leader].node.core.applied;
            let second = 1 - first;
            let key = 2 * first;
            let observed = self.read(id + second, &mut clients[second], key);
            self.record(id + first, "COMMIT", &reply, false);
            self.events.swap(held, held + 1);
            self.events[held]["invoke"] = json!(invoke);
            self.net.acknowledged = applied as usize;
            self.net.check();
            let snapshot = self.isolation == "REPEATABLE READ";
            assert_eq!(observed, if snapshot { expected[key] } else { next[key] });
            assert_eq!(self.read(id + second, &mut clients[second], key), observed);
            expected[key..key + 2].copy_from_slice(&next[key..key + 2]);
            let lost = self.interrupt(id + second, &mut clients[second], actions);
            for who in [id + 2, id + 3] {
                let mut s = Session::default();
                self.run(who, &mut s, &begin);
                let seen = std::array::from_fn(|k| self.read(who, &mut s, k));
                self.run(who, &mut s, "COMMIT");
                assert!(
                    seen == next || (lost && seen == expected),
                    "impossible read {seen:?}"
                );
                expected = seen;
                next = seen;
            }
        }
    }
}

fn replay(seed: u64, steps: &[u8]) {
    for isolation in ["READ COMMITTED", "REPEATABLE READ"] {
        let mut w = Workload {
            net: Schedule::baseline(),
            leader: 0,
            isolation,
            clock: 0,
            events: vec![],
        };
        w.play(steps);
        if let Some(path) = std::env::var_os("VEDB_REGISTER_HISTORY") {
            let h = json!({
                "build": std::env::var("VEDB_BUILD").unwrap(), "target": "three-voter-registers",
                "seed": seed, "isolation": isolation, "faults": steps, "events": w.events
            });
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap();
            writeln!(f, "{h}").unwrap();
        }
    }
}

#[test]
fn register_failover() {
    replay(
        0,
        &[
            24, 128, 96, 30, 160, 34, 34, 34, 34, 34, 34, 34, 34, 160, 161, 162, 34, 30,
        ],
    );
}

#[test]
fn generated_registers() {
    let seed = std::env::var("HEGEL_SEED").map_or(146, |v| v.parse().unwrap());
    if let Ok(steps) = std::env::var("VEDB_REGISTER_ACTIONS") {
        replay(seed, &serde_json::from_str::<Vec<u8>>(&steps).unwrap());
        return;
    }
    Hegel::new(move |tc: TestCase| {
        let action = gs::one_of([
            gs::integers::<u8>().max_value(160),
            gs::integers::<u8>().min_value(34).max_value(40),
            gs::integers::<u8>().min_value(159).max_value(162),
        ]);
        let steps = tc.draw(gs::vecs(action).max_size(32));
        tc.note(&format!("VEDB_REGISTER_ACTIONS='{steps:?}'"));
        replay(seed, &steps);
    })
    .settings(Settings::default().seed(Some(seed)))
    .run();
}
