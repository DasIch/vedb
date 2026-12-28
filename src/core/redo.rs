use super::{DatabaseId, InvalidRedo, SIZE};

const VERSION: u8 = 1;
const PAGE_VERSION: u8 = 1;
const AUTO: u8 = 1;
const PROVISIONAL: u8 = 2;
const COMMIT: u8 = 3;
const ABORT: u8 = 4;

pub(crate) enum Command<'a> {
    Noop,
    Outcome(u64, bool),
    Image(DatabaseId, u64, &'a [u8], Option<u64>),
}

fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

impl Command<'_> {
    pub(super) fn encode(self) -> Vec<u8> {
        match self {
            Self::Noop => vec![],
            Self::Outcome(writer, commit) => {
                let mut data = vec![VERSION, if commit { COMMIT } else { ABORT }];
                data.extend(writer.to_le_bytes());
                data
            }
            Self::Image(db, id, page, writer) => {
                let mut data = vec![VERSION, if writer.is_some() { PROVISIONAL } else { AUTO }];
                data.extend(db.0.to_le_bytes());
                data.extend(id.to_le_bytes());
                data.push(PAGE_VERSION);
                data.extend(page);
                if let Some(writer) = writer {
                    data.extend(writer.to_le_bytes());
                }
                data
            }
        }
    }
}

pub(crate) fn decode(data: &[u8]) -> Result<Command<'_>, InvalidRedo> {
    match data {
        [] => Ok(Command::Noop),
        [VERSION, op @ (COMMIT | ABORT), body @ ..] if body.len() == 8 => {
            Ok(Command::Outcome(word(body), *op == COMMIT))
        }
        [VERSION, op @ (AUTO | PROVISIONAL), body @ ..] if body.len() >= 17 => {
            if body[16] != PAGE_VERSION {
                return Err("unsupported heap page version");
            }
            let writer = match (*op, body.get(17 + SIZE..)) {
                (AUTO, Some([])) => None,
                (PROVISIONAL, Some(w)) if w.len() == 8 => Some(word(w)),
                _ => return Err("invalid image length"),
            };
            Ok(Command::Image(
                DatabaseId(word(body)),
                word(&body[8..]),
                &body[17..17 + SIZE],
                writer,
            ))
        }
        [VERSION, ..] => Err("invalid redo command"),
        _ => Err("unsupported redo version"),
    }
}

// Only the offline VED1 reader may infer a command from its length.
pub(crate) fn upgrade(data: &[u8]) -> Result<Vec<u8>, InvalidRedo> {
    let command = match data {
        [] => Command::Noop,
        outcome if outcome.len() == 14 => Command::Outcome(
            word(data),
            match &data[8..] {
                b"COMMIT" => true,
                b"ABORT!" => false,
                _ => return Err("invalid legacy outcome"),
            },
        ),
        _ => {
            let (db, body) = match data.get(16 + SIZE..) {
                Some(tag) if matches!(tag.len(), 6 | 8) => (DatabaseId(word(data)), &data[8..]),
                _ => (DatabaseId::default(), data),
            };
            let writer = match body.get(8 + SIZE..) {
                Some(b"COMMIT") => None,
                Some(w) if w.len() == 8 => Some(word(w)),
                _ => return Err("invalid legacy image"),
            };
            Command::Image(db, word(body), &body[8..8 + SIZE], writer)
        }
    };
    Ok(command.encode())
}
