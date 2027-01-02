//! Query responses, encoded lazily so the shell can stream each row.
use vedb::sql::{Diagnostic, Field, ResultSet, Row, Scalar, Type};

type Message = (u8, Vec<u8>);

pub fn description(fields: &[Field], formats: &[bool]) -> Message {
    let mut body = Vec::new();
    body.extend((fields.len() as u16).to_be_bytes());
    for (i, field) in fields.iter().enumerate() {
        body.extend(field.name.as_bytes());
        body.push(0);
        body.extend(0u32.to_be_bytes());
        body.extend(0u16.to_be_bytes());
        // Describe a domain through its base type and type modifier.
        let (ty, modifier) = if field.ty == Type::YesOrNo {
            (Type::Varchar, 7i32)
        } else {
            (field.ty, -1)
        };
        body.extend((ty as u32).to_be_bytes());
        body.extend(field.ty.size().to_be_bytes());
        body.extend(modifier.to_be_bytes());
        body.extend(u16::from(formats.get(i) == Some(&true)).to_be_bytes());
    }
    (b'T', body)
}

pub(crate) fn data_row(fields: &[Field], row: &[Scalar], formats: &[bool]) -> Message {
    let mut body = Vec::new();
    body.extend((fields.len() as u16).to_be_bytes());
    for (i, (field, v)) in fields.iter().zip(row).enumerate() {
        if v == &Scalar::Null {
            body.extend((-1i32).to_be_bytes());
            continue;
        }
        let data = if formats.get(i) == Some(&true) {
            v.binary(field.ty)
        } else {
            v.text().into_bytes()
        };
        body.extend((data.len() as i32).to_be_bytes());
        body.extend(data);
    }
    (b'D', body)
}

#[cfg(test)]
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
    Sql(Diagnostic),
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
            let first = (!set.fields.is_empty()).then(|| description(&set.fields, &[]));
            (Some(set), first)
        }
    };
    let mut stream = Stream::<N>::new(vec![], 0);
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
    pub fn new(set: ResultSet, binary: Vec<bool>, limit: usize) -> Self {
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
    binary: Vec<bool>,
    limit: usize,
    sent: usize,
    scalar: Row,
    batch: Vec<Row>,
    pending: std::ops::Range<usize>,
    done: bool,
}

impl<const N: usize> Stream<N> {
    pub fn new(binary: Vec<bool>, limit: usize) -> Self {
        Self {
            binary,
            limit: if limit == 0 { usize::MAX } else { limit },
            sent: 0,
            scalar: Row::new(),
            batch: Vec::new(),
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
        let buffer = if set.is_point() {
            std::slice::from_mut(&mut self.scalar)
        } else {
            self.batch.resize_with(N, Row::new);
            &mut self.batch[..]
        };
        if self.pending.is_empty() {
            let count = (buffer.len() / set.fields.len().max(1))
                .max(1)
                .min(self.limit - self.sent)
                .min(if set.fields.iter().any(|f| f.ty.size() < 0) {
                    1
                } else {
                    N
                });
            self.pending = match set.pull_rows(&mut buffer[..count]) {
                Ok(Some(n)) => 0..n,
                Ok(None) => return Some(Step::Yield),
                Err(error) => {
                    self.done = true;
                    return Some(if error.code == "58030" {
                        Step::Failed(std::io::Error::other(error.message))
                    } else {
                        Step::Sql(error)
                    });
                }
            };
        }
        if let Some(i) = self.pending.next() {
            self.sent += 1;
            return Some(Step::Send(data_row(&set.fields, &buffer[i], &self.binary)));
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
pub(crate) async fn within<T>(
    deadline: std::time::Duration,
    operation: impl std::fmt::Display,
    exchange: impl Future<Output = T>,
) -> T {
    tokio::time::timeout(deadline, exchange)
        .await
        .unwrap_or_else(|_| panic!("protocol timed out after {deadline:?} waiting for {operation}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[test]
    fn discovery_describes_domains_and_ordinary_columns_separately() {
        for (ty, oid, size, modifier) in [
            (Type::YesOrNo, 1043u32, -1i16, 7i32),
            (Type::Varchar, 1043, -1, -1),
            (Type::Regclass, 2205, 4, -1),
            (Type::Char, 18, 1, -1),
            (Type::Bool, 16, 1, -1),
        ] {
            let (tag, body) = description(
                &[Field {
                    name: "v".into(),
                    ty,
                }],
                &[true],
            );
            assert_eq!(tag, b'T');
            assert_eq!(&body[10..14], &oid.to_be_bytes());
            assert_eq!(&body[14..16], &size.to_be_bytes());
            assert_eq!(&body[16..20], &modifier.to_be_bytes());
            assert_eq!(&body[20..], &1i16.to_be_bytes());
        }
    }

    fn message(step: Step) -> Message {
        match step {
            Step::Send(message) => message,
            Step::Sql(error) => panic!("{error:?}"),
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
    fn stream_splits_the_batch_budget_across_result_columns() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = vedb::Database::open(dir.path()).unwrap();
        db.execute("create table t(k int, v int)").unwrap();
        for k in 0..4 {
            db.execute(&format!("insert into t values({k},1)")).unwrap();
        }
        let mut result = db.execute("select k,v from t").unwrap();
        let mut stream = Stream::<4>::new(vec![], 0);
        for pending in [1, 0, 1, 0] {
            assert!(matches!(
                stream.next(&mut result),
                Some(Step::Send((b'D', _)))
            ));
            assert_eq!(stream.pending.len(), pending);
        }
        assert!(matches!(
            stream.next(&mut result),
            Some(Step::Send((b'C', _)))
        ));
    }

    #[test]
    fn primary_point_stream_does_not_allocate_a_batch() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = vedb::Database::open(dir.path()).unwrap();
        db.execute("create table t(k int primary key)").unwrap();
        db.execute("insert into t values(7)").unwrap();
        let mut result = db.execute("select k from t where k=7").unwrap();
        assert!(result.is_point());
        let mut stream = Stream::<128>::new(vec![], 0);
        assert_eq!(message(stream.next(&mut result).unwrap()), row("7"));
        assert_eq!(
            message(stream.next(&mut result).unwrap()),
            (b'C', b"SELECT 1\0".to_vec())
        );
        assert_eq!(stream.batch.capacity(), 0);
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
            let (tag, body) = data_row(
                &[Field {
                    name: "v".into(),
                    ty: vedb::sql::Type::Int4,
                }],
                &[Scalar::Integer((*value).into())],
                &[],
            );
            assert_eq!(tag, b'D');
            assert_eq!(&body[..2], &[0, 1]);
            assert_eq!(
                u32::from_be_bytes(body[2..6].try_into().unwrap()) as usize,
                body.len() - 6
            );
            assert_eq!(&body[6..], value.to_string().as_bytes());
        }
    }

    #[tokio::test]
    #[should_panic(expected = "protocol timed out after 1ms waiting for ReadyForQuery")]
    async fn silent_peer_fails_at_the_deadline() {
        let (mut client, _peer) = tokio::io::duplex(1);
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            within(
                std::time::Duration::from_millis(1),
                "ReadyForQuery",
                tokio::io::AsyncReadExt::read_u8(&mut client),
            ),
        )
        .await
        .expect("deadline missing")
        .unwrap();
    }
}
