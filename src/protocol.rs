//! Query responses, encoded lazily so the shell can stream each row.
use vedb::sql::{Diagnostic, ResultSet};

type Message = (u8, Vec<u8>);

pub fn description(column: &str, text: bool, binary: bool) -> Message {
    let mut body = Vec::new();
    body.extend(1u16.to_be_bytes());
    body.extend(column.as_bytes());
    body.push(0);
    body.extend(0u32.to_be_bytes()); // no table
    body.extend(0u16.to_be_bytes()); // no attribute
    let (oid, size): (u32, i16) = if text { (25, -1) } else { (23, 4) };
    body.extend(oid.to_be_bytes());
    body.extend(size.to_be_bytes());
    body.extend((-1i32).to_be_bytes()); // no type modifier
    body.extend(u16::from(binary).to_be_bytes());
    (b'T', body)
}

fn row(bytes: impl AsRef<[u8]>) -> Message {
    let text = bytes.as_ref();
    let mut body = Vec::with_capacity(6 + text.len());
    body.extend(1u16.to_be_bytes());
    body.extend((text.len() as u32).to_be_bytes());
    body.extend(text);
    (b'D', body)
}

pub enum Step {
    Send(Message),
    Yield,
    Failed(std::io::Error),
}

pub fn response(result: Result<ResultSet, Diagnostic>) -> impl Iterator<Item = Step> {
    responses::<128>(result)
}

pub fn error(error: Diagnostic) -> Message {
    let severity = if error.code == "08006" {
        "FATAL"
    } else {
        "ERROR"
    };
    let mut fields = format!(
        "S{severity}\0V{severity}\0C{}\0M{}\0",
        error.code, error.message
    );
    if error.position != 0 {
        fields.push_str(&format!("P{}\0", error.position));
    }
    fields.push('\0');
    (b'E', fields.into_bytes())
}

fn responses<const N: usize>(result: Result<ResultSet, Diagnostic>) -> impl Iterator<Item = Step> {
    let (mut set, mut first) = match result {
        Err(err) => (None, Some(error(err))),
        Ok(set) => {
            let first = set
                .column
                .as_ref()
                .map(|name| description(name, set.text.is_some(), false));
            (Some(set), first)
        }
    };
    let mut stream = Stream::<N>::new(false, 0);
    std::iter::from_fn(move || {
        if let Some(msg) = first.take() {
            return Some(Step::Send(msg));
        }
        stream.next(set.as_mut()?)
    })
}

pub struct PortalSteps {
    pub set: ResultSet,
    stream: Stream<128>,
}

impl PortalSteps {
    pub fn new(set: ResultSet, binary: bool, limit: usize) -> Self {
        Self {
            set,
            stream: Stream::new(binary, limit),
        }
    }
}

impl Iterator for PortalSteps {
    type Item = Step;
    fn next(&mut self) -> Option<Step> {
        self.stream.next(&mut self.set)
    }
}

/// One Execute. Do not fetch beyond the requested batch, even to probe EOF.
/// A suspended portal keeps its ResultSet, including its original snapshot.
pub struct Stream<const N: usize> {
    binary: bool,
    limit: usize,
    sent: usize,
    batch: [i32; N],
    pending: std::ops::Range<usize>,
    done: bool,
}

impl<const N: usize> Stream<N> {
    pub fn new(binary: bool, limit: usize) -> Self {
        Self {
            binary,
            limit: if limit == 0 { usize::MAX } else { limit },
            sent: 0,
            batch: [0; N],
            pending: 0..0,
            done: false,
        }
    }

    pub fn next(&mut self, set: &mut ResultSet) -> Option<Step> {
        if self.done {
            return None;
        }
        if self.sent == self.limit {
            self.done = true;
            return Some(Step::Send((b's', vec![])));
        }
        if let Some(text) = set.text.take() {
            self.sent += 1;
            return Some(Step::Send(row(text)));
        }
        if self.pending.is_empty() {
            let count = N.min(self.limit - self.sent);
            self.pending = match set.pull_step(&mut self.batch[..count]) {
                Ok(Some(n)) => 0..n,
                Ok(None) => return Some(Step::Yield),
                Err(error) => {
                    self.done = true;
                    return Some(Step::Failed(error));
                }
            };
        }
        if let Some(i) = self.pending.next() {
            self.sent += 1;
            let value = self.batch[i];
            return Some(Step::Send(if self.binary {
                row(value.to_be_bytes())
            } else {
                row(value.to_string())
            }));
        }
        self.done = true;
        Some(Step::Send(if set.tag.is_empty() {
            (b'I', vec![])
        } else if set.tag.starts_with("SELECT ") {
            (b'C', format!("SELECT {}\0", self.sent).into_bytes())
        } else {
            (b'C', format!("{}\0", set.tag).into_bytes())
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    fn message(step: Step) -> Message {
        match step {
            Step::Send(message) => message,
            Step::Failed(error) => panic!("{error}"),
            Step::Yield => panic!("unexpected empty page"),
        }
    }

    #[test]
    fn syntax_cursor_is_absent_for_arithmetic_failures() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = vedb::Database::open(dir.path()).unwrap();
        for (sql, code, position) in [
            ("SELECT 1 / 0", "22012", None),
            ("SELECT $$π$$ )", "42601", Some("P14")),
        ] {
            let (tag, body) = response(db.execute(sql)).map(message).next().unwrap();
            assert_eq!(tag, b'E');
            let fields = std::str::from_utf8(&body).unwrap();
            assert!(fields.contains(&format!("C{code}\0")));
            assert_eq!(fields.split('\0').find(|s| s.starts_with('P')), position);
        }
    }

    #[test]
    fn paused_response_resumes_in_order_and_counts_visible_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = vedb::Database::open(dir.path()).unwrap();
        db.execute("create table t (v int)").unwrap();
        for i in 0..7 {
            db.execute(&format!("insert into t values ({i})")).unwrap();
        }
        let mut messages = responses::<2>(db.execute("select * from t")).map(message);
        assert_eq!(messages.next().unwrap().0, b'T');
        for i in 0..7 {
            assert_eq!(messages.next(), Some(row(i.to_string())));
            if i == 1 {
                db.execute("insert into t values (7)").unwrap();
            }
        }
        assert_eq!(messages.next(), Some((b'C', b"SELECT 7\0".to_vec())));
        assert_eq!(messages.next(), None);
        let mut disconnected = responses::<2>(db.execute("select * from t")).map(message);
        assert_eq!(disconnected.nth(1), Some(row("0")));
        drop(disconnected);
        assert_eq!(
            response(db.execute("select * from t")).map(message).last(),
            Some((b'C', b"SELECT 8\0".to_vec()))
        );
    }

    #[hegel::test]
    fn text_rows_preserve_values_and_lengths(tc: TestCase) {
        let values = tc.draw(gs::vecs(gs::integers::<i32>()));
        for value in &values {
            let (tag, body) = row(value.to_string());
            assert_eq!(tag, b'D');
            assert_eq!(&body[..2], &[0, 1]);
            assert_eq!(
                u32::from_be_bytes(body[2..6].try_into().unwrap()) as usize,
                body.len() - 6
            );
            assert_eq!(&body[6..], value.to_string().as_bytes());
        }
    }
}
