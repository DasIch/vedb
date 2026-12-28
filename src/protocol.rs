//! Simple-query responses, encoded lazily so the shell can stream each row.
use vedb::sql::{Diagnostic, ResultSet};

type Message = (u8, Vec<u8>);

fn description(column: String, text: bool) -> Message {
    let mut body = Vec::new();
    body.extend(1u16.to_be_bytes());
    body.extend(column.into_bytes());
    body.push(0);
    body.extend(0u32.to_be_bytes()); // no table
    body.extend(0u16.to_be_bytes()); // no attribute
    let (oid, size): (u32, i16) = if text { (25, -1) } else { (23, 4) };
    body.extend(oid.to_be_bytes());
    body.extend(size.to_be_bytes());
    body.extend((-1i32).to_be_bytes()); // no type modifier
    body.extend(0u16.to_be_bytes()); // text format
    (b'T', body)
}

fn row(text: String) -> Message {
    let mut body = Vec::with_capacity(6 + text.len());
    body.extend(1u16.to_be_bytes());
    body.extend((text.len() as u32).to_be_bytes());
    body.extend(text.into_bytes());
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

fn responses<const N: usize>(result: Result<ResultSet, Diagnostic>) -> impl Iterator<Item = Step> {
    let (mut result, mut error) = match result {
        Err(error) => {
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
            (None, Some((b'E', fields.into_bytes())))
        }
        Ok(result) => (Some(result), None),
    };
    let mut batch = [0; N];
    let mut pending = 0..0;
    std::iter::from_fn(move || {
        if error.is_some() {
            return error.take().map(Step::Send);
        }
        let set = result.as_mut()?;
        if let Some(column) = set.column.take() {
            return Some(Step::Send(description(column, set.text.is_some())));
        }
        if let Some(text) = set.text.take() {
            return Some(Step::Send(row(text)));
        }
        if pending.is_empty() {
            pending = match set.pull_step(&mut batch) {
                Ok(Some(n)) => 0..n,
                Ok(None) => return Some(Step::Yield),
                Err(error) => {
                    result.take();
                    return Some(Step::Failed(error));
                }
            };
        }
        if let Some(i) = pending.next() {
            return Some(Step::Send(row(batch[i].to_string())));
        }
        let tag = result.take()?.tag;
        Some(Step::Send(if tag.is_empty() {
            (b'I', vec![])
        } else {
            (b'C', format!("{tag}\0").into_bytes())
        }))
    })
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
        assert_eq!(disconnected.nth(1), Some(row("0".into())));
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
