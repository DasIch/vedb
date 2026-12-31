//! Test decoder for a small retained, authoritative WAL prefix. Borrow fields
//! from the log until commit. No replay of the heap or catalog is required.
use super::*;
use crate::voter::Voter;

type Row = Vec<Option<Vec<u8>>>;
#[derive(Debug, PartialEq)]
pub(crate) struct Event {
    pub db: u64,
    pub root: u64,
    pub version: u64,
    pub descriptor: String,
    pub old: Option<Row>,
    pub new: Option<Row>,
}

const INVALID: &str = "invalid logical batch";

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], InvalidRedo> {
    let (data, rest) = input.split_at_checked(n).ok_or(INVALID)?;
    *input = rest;
    Ok(data)
}

fn emit(mut bytes: &[u8], output: &mut Vec<Event>) -> Result<(), InvalidRedo> {
    let header = take(&mut bytes, 26)?;
    let descriptor =
        std::str::from_utf8(take(&mut bytes, header[25] as usize)?).map_err(|_| INVALID)?;
    let width = tuple::fields(descriptor)?.len();
    let [op @ (b'I' | b'U' | b'D'), n @ 1..=64] = *take(&mut bytes, 2)? else {
        return Err(INVALID);
    };
    let mut row = || -> Result<Row, InvalidRedo> {
        (0..width)
            .map(|_| {
                let n = u16::from_le_bytes(take(&mut bytes, 2)?.try_into().unwrap());
                (n != u16::MAX)
                    .then(|| take(&mut bytes, n as usize).map(<[u8]>::to_vec))
                    .transpose()
            })
            .collect()
    };
    for _ in 0..n {
        output.push(Event {
            db: redo::word(&header[1..]),
            root: redo::word(&header[9..]),
            version: redo::word(&header[17..]),
            descriptor: descriptor.to_owned(),
            old: (op != b'I').then(&mut row).transpose()?,
            new: (op != b'D').then(&mut row).transpose()?,
        });
    }
    if !bytes.is_empty() {
        return Err(INVALID);
    }
    Ok(())
}

pub(crate) fn events(voter: &Voter, from: u64) -> Result<Vec<Event>, InvalidRedo> {
    let (end, log) = voter.persisted_log();
    let prefix = &log[..end];
    let start = prefix
        .iter()
        .position(|e| e.data.as_ref() == redo::ACTIVATE_LOGICAL)
        .ok_or("missing committed barrier")?;
    if from < prefix[start].index {
        return Err("before activation");
    }
    let mut pending = BTreeMap::<u64, Vec<(u64, &[u8])>>::new();
    let mut output = vec![];
    for entry in &prefix[start + 1..] {
        let at = entry.index;
        let envelope = redo::split(&entry.data)?;
        match redo::decode_inner(envelope.inner)? {
            Command::Mark(id, cut) if cut != 0 => {
                if let Some(changes) = pending.get_mut(&id) {
                    changes.retain(|(lsn, _)| *lsn < cut);
                }
            }
            Command::Outcome(id, commit) => {
                let rows = pending.remove(&id).unwrap_or_default();
                if commit && at >= from {
                    for (_, input) in rows {
                        emit(input, &mut output)?;
                    }
                }
            }
            Command::Update(_, _, _, writer, _) | Command::Image(_, _, _, writer) => {
                if let Some(input) = envelope.logical {
                    if let Some(id) = writer {
                        pending.entry(id).or_default().push((at, input));
                    } else if at >= from {
                        emit(input, &mut output)?;
                    }
                }
            }
            _ => (),
        }
    }
    Ok(output)
}

impl Core {
    pub(crate) fn logical_overflow_bytes(&self) -> usize {
        self.heap.lock().unwrap().overflow.bytes
    }
}

#[test]
fn logical_capture_rejects_mismatched_images_and_epochs() {
    let mut c = Core::default();
    let s = Session::default();
    let sql = "insert into t values(1)";
    let create = c.decide(&s, "create table t(v int)", 1).proposal.unwrap();
    c.apply_committed(1, &create).unwrap();
    let base = c.checkpoint(u64::MAX).unwrap();
    let mut legacy = Core::restore(1, &base).unwrap();
    legacy.apply_committed(2, &[]).unwrap();
    let plain = legacy.decide(&s, sql, 3).proposal.unwrap();
    c.apply_committed(2, redo::ACTIVATE_LOGICAL).unwrap();
    let input = c.decide(&s, sql, 3).proposal.unwrap();
    assert!(legacy.apply_committed(3, &input).is_err());
    assert!(c.apply_committed(3, &plain).is_err());
    assert!(c.apply_committed(3, redo::ACTIVATE_LOGICAL).is_err());
    for i in 0..input.len() - plain.len() {
        let mut damaged = input.clone();
        damaged[i] ^= 1;
        assert!(c.apply_committed(3, &damaged).is_err(), "{i}");
        assert_eq!(c.applied, 2);
    }
    c.apply_committed(3, &input).unwrap();
    let restored = Core::restore(3, &c.checkpoint(c.checkpoint_size()).unwrap()).unwrap();
    assert!(restored.logical_active);
    assert_eq!(
        restored
            .decide(&s, "select v from t", 4)
            .reply
            .unwrap()
            .collect_rows(),
        [1]
    );
}

#[test]
fn logical_capture_replays_checked_and_indexed_records_from_old_base() {
    let mut c = Core::default();
    let s = Session::default();
    let q = "create table t(v int)";
    let ddl = c.decide(&s, q, 1).proposal.unwrap();
    c.apply_committed(1, &ddl).unwrap();
    let image = c.checkpoint(u64::MAX).unwrap();
    let mut replay = Core::restore(1, &image).unwrap();
    for activation in [redo::ACTIVATE, redo::ACTIVATE_INDEX, redo::ACTIVATE_LOGICAL] {
        c.apply_committed(c.applied + 1, activation).unwrap();
        replay
            .apply_committed(replay.applied + 1, activation)
            .unwrap();
    }
    for q in ["insert into t values(3)", "update t set v=7"] {
        let data = c.decide(&s, q, c.applied + 1).proposal.unwrap();
        let data = redo::stamp(data, c.commit_floor(), 25, true);
        assert!(redo::logical(&data));
        c.apply_committed(c.applied + 1, &data).unwrap();
        replay.apply_committed(replay.applied + 1, &data).unwrap();
    }
    let bytes = replay.checkpoint(replay.checkpoint_size()).unwrap();
    assert_eq!(bytes, c.checkpoint(u64::MAX).unwrap());
    let restored = Core::restore(replay.applied, &bytes).unwrap();
    assert!(restored.logical_active && restored.activated && restored.index_active);
    assert_eq!(
        restored
            .decide(&s, "select v from t", 7)
            .reply
            .unwrap()
            .collect_rows(),
        [7]
    );
}

#[test]
fn logical_capture_refuses_oversize_batch_before_proposing() {
    let mut c = Core::default();
    let s = Session::default();
    c.apply_committed(1, redo::ACTIVATE_LOGICAL).unwrap();
    let q = format!("insert into t values(1,'{}')", "x".repeat(9000));
    for q in ["create table t(k int,v text)", &q, &q, &q] {
        let data = c.decide(&s, q, c.applied + 1).proposal.unwrap();
        c.apply_committed(c.applied + 1, &data).unwrap();
    }
    let decision = c.decide(&s, "update t set k=2", c.applied + 1);
    assert!(decision.proposal.is_none());
    assert_eq!(decision.reply.err().unwrap().code, "54000");
    assert_eq!(
        c.decide(&s, "select k from t", c.applied + 1)
            .reply
            .unwrap()
            .collect_rows(),
        [1, 1, 1]
    );
}

#[test]
fn logical_capture_rejects_unknown_versions_and_excess_input() {
    // Refuse malformed headers even when only inspecting a WAL command.
    assert!(redo::decode(&[7, 1, 0, 2]).is_err());
    let mut excess = vec![7, 1, 192, 1];
    excess.resize(4 + 48 * 1024, 0);
    assert!(redo::decode(&excess).is_err());
    assert!(redo::decode(&[7, 1, 0]).is_err());
    assert!(redo::decode(&[7, 1]).is_err());
}

#[test]
fn logical_capture_delete_limit_counts_all_old_values() {
    // 28 header bytes, 6 descriptor bytes, six rows each containing
    // two field lengths, an int4 and the text bytes.
    let budget = 48 * 1024 - 28 - b"!ik,tv".len() - 6 * 8;
    for extra in [0, 1] {
        let mut c = Core::default();
        let s = Session::default();
        c.apply_committed(1, redo::ACTIVATE_LOGICAL).unwrap();
        let create = c
            .decide(&s, "create table t(k int,v text)", 2)
            .proposal
            .unwrap();
        c.apply_committed(2, &create).unwrap();
        for i in 0..6 {
            let width = if i < 5 {
                budget / 6
            } else {
                budget - 5 * (budget / 6) + extra
            };
            let q = format!("insert into t values(1,'{}')", "x".repeat(width));
            let data = c.decide(&s, q.as_str(), c.applied + 1).proposal.unwrap();
            c.apply_committed(c.applied + 1, &data).unwrap();
        }
        let decision = c.decide(&s, "delete from t", c.applied + 1);
        if extra == 0 {
            let data = decision.proposal.unwrap();
            assert_eq!(
                redo::split(&data).unwrap().logical.unwrap().len(),
                48 * 1024
            );
            c.apply_committed(c.applied + 1, &data).unwrap();
        } else {
            assert!(decision.proposal.is_none());
            assert_eq!(decision.reply.err().unwrap().code, "54000");
        }
    }
}
