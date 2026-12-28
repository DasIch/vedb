//! One client request in flight. Each event advances the virtual clock one step.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Event {
    Append,
    Flush,
    Apply,
    Deliver,
    Crash,
}

#[derive(Debug)]
struct Schedule {
    seed: u64,
    writes: [i32; 2],
    events: Vec<Event>,
}

impl Schedule {
    fn new(seed: u64) -> Self {
        use Event::*;
        // Stratify by the low two bits so four consecutive seeds cover every cut.
        let mut events = [Append, Flush, Apply, Deliver][..=seed as usize % 4].to_vec();
        events.push(Crash);
        let value = (seed >> 2) as i32;
        Self {
            seed,
            writes: [value, !value],
            events,
        }
    }
}

#[derive(Debug, PartialEq)]
enum Reply {
    Tag(String),
    SqlState(&'static str),
    Disconnected,
}

#[derive(Debug, PartialEq)]
struct History {
    commit: Reply,
    reads: Vec<Vec<i32>>,
}

// Model only the observable workload. The acknowledged baseline row must
// survive. A disconnect allows either whole outcome, fixed across all reads.
fn legal(writes: [i32; 2], history: &History) -> bool {
    let mut all = vec![42];
    all.extend(writes);
    all.sort_unstable();
    let committed = history.reads.iter().all(|rows| *rows == all);
    let absent = history.reads.iter().all(|rows| rows == &[42]);
    history.reads.len() == 2
        && match &history.commit {
            Reply::Tag(tag) => tag == "COMMIT" && committed,
            Reply::Disconnected => absent || committed,
            Reply::SqlState(_) => false,
        }
}

fn until_crash(schedule: &Schedule) -> (Vec<u8>, Reply) {
    use Event::*;
    let mut node = boot(vec![]);
    let mut writer = Session::default();
    run(&mut node, &mut writer, "create table t (v int)");
    run(&mut node, &mut writer, "insert into t values (42)");
    run(&mut node, &mut writer, "begin");
    for value in schedule.writes {
        run(
            &mut node,
            &mut writer,
            &format!("insert into t values ({value})"),
        );
    }
    let index = node.voter.next_index();
    let decision = node.decide(&writer, "commit");
    node.voter.propose(decision.proposal.unwrap()).unwrap();
    let mut ticket = None;
    let mut ready = None;
    let mut outbound = None;
    let mut delivered = None;
    for event in &schedule.events {
        match event {
            Append => {
                let (id, needs_sync) = node.append_ready().unwrap().unwrap();
                assert!(needs_sync && !node.journal.buffered.is_empty());
                ticket = Some(id);
            }
            Flush => {
                node.journal.sync().unwrap();
                let output = node.voter.flushed(ticket.take().unwrap()).unwrap().unwrap();
                assert_eq!(output.committed.last().unwrap().index, index);
                assert_eq!(node.core.applied, index - 1);
                ready = Some(output);
            }
            Apply => {
                node.apply(ready.take().unwrap()).unwrap();
                assert_eq!(node.core.applied, index);
                outbound = Some(match &decision.reply {
                    Ok(result) => Reply::Tag(result.tag.clone()),
                    Err(error) => Reply::SqlState(error.code),
                });
            }
            Deliver => delivered = Some(outbound.take().unwrap()),
            // Drop the voter, session, buffered writes and undelivered reply.
            Crash => {
                return (
                    node.journal.durable,
                    delivered.unwrap_or(Reply::Disconnected),
                );
            }
        }
    }
    unreachable!("schedule must end in a crash")
}

fn play(schedule: &Schedule) -> History {
    let (mut durable, commit) = until_crash(schedule);
    let mut reads = vec![];
    for _ in 0..2 {
        let mut recovered = boot(durable);
        let mut rows = run(&mut recovered, &mut Session::default(), "select * from t");
        rows.sort_unstable();
        reads.push(rows);
        durable = recovered.journal.durable;
    }
    History { commit, reads }
}

#[test]
fn replay_commit() {
    let seeds = match std::env::var("VEDB_COMMIT_SEED") {
        Ok(seed) => vec![seed.parse().unwrap()],
        Err(_) => (0..16).collect(),
    };
    for seed in seeds {
        let schedule = Schedule::new(seed);
        eprintln!("VEDB_COMMIT_SEED={} {schedule:?}", schedule.seed);
        let history = play(&schedule);
        assert_eq!(play(&schedule), history);
        export(&schedule, &history);
        assert!(legal(schedule.writes, &history), "{history:?}");
        // The disk oracle knows more than the disconnected client.
        assert_eq!(
            history.commit == Reply::Disconnected,
            !schedule.events.contains(&Event::Deliver)
        );
        assert_eq!(
            history.reads[0].len() == 3,
            schedule.events.contains(&Event::Flush)
        );
    }
}

#[test]
fn history_rejects_partial_or_changing_outcomes() {
    for reads in [
        vec![vec![1, 42]; 2],
        vec![vec![42], vec![1, 2, 42]],
        vec![vec![1, 2]; 2],
    ] {
        assert!(!legal(
            [1, 2],
            &History {
                commit: Reply::Disconnected,
                reads
            }
        ));
    }
    assert!(!legal(
        [1, 2],
        &History {
            commit: Reply::Tag("COMMIT".into()),
            reads: vec![vec![42]; 2]
        }
    ));
}

// The independent client checker consumes observations, never log state.
fn export(schedule: &Schedule, history: &History) {
    use serde_json::json;
    use std::io::Write;
    let Some(path) = std::env::var_os("VEDB_SIM_HISTORY") else {
        return;
    };
    let mut events = Vec::new();
    let mut record = |session: usize, sql: &str, rows: &[i32], reply: Option<&Reply>| {
        let start = 2 * events.len();
        let code = match reply {
            Some(Reply::SqlState(code)) => Some(*code),
            _ => None,
        };
        events.push(json!({
            "session": session, "sql": sql, "rows": rows,
            "invoke": start, "complete": start + 1,
            "sqlstate": code, "ambiguous": matches!(reply, Some(Reply::Disconnected))
        }));
    };
    record(0, "INSERT INTO t VALUES (42)", &[], None);
    record(0, "BEGIN", &[], None);
    for value in schedule.writes {
        record(0, &format!("INSERT INTO t VALUES ({value})"), &[], None);
    }
    record(0, "COMMIT", &[], Some(&history.commit));
    for (i, rows) in history.reads.iter().enumerate() {
        record(i + 1, "SELECT * FROM t", rows, None);
    }
    let entry = json!({
        "build": std::env::var("VEDB_BUILD").expect("set VEDB_BUILD to the tested revision"),
        "target": "simulator", "isolation": "READ COMMITTED", "seed": schedule.seed,
        "faults": format!("{:?}", schedule.events), "events": events
    });
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    file.write_all(format!("{entry}\n").as_bytes()).unwrap();
}

#[hegel::test]
fn generated_client_histories(tc: TestCase) {
    let schedule = Schedule::new(tc.draw(gs::integers::<u64>()));
    let history = play(&schedule);
    export(&schedule, &history);
    assert!(legal(schedule.writes, &history), "{schedule:?} {history:?}");
}
