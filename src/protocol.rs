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

pub fn response(result: Result<ResultSet, Diagnostic>) -> impl Iterator<Item = Message> {
    let (column, rows, text, end) = match result {
        Err(error) => {
            let severity = if error.code == "08006" {
                "FATAL"
            } else {
                "ERROR"
            };
            let fields = format!(
                "S{severity}\0V{severity}\0C{}\0M{}\0P{}\0\0",
                error.code, error.message, error.position
            );
            (None, vec![], None, (b'E', fields.into_bytes()))
        }
        Ok(result) => {
            let end = if result.tag.is_empty() {
                (b'I', vec![])
            } else {
                (b'C', format!("{}\0", result.tag).into_bytes())
            };
            (result.column, result.rows, result.text, end)
        }
    };
    let is_text = text.is_some();
    column
        .into_iter()
        .map(move |column| description(column, is_text))
        .chain(text.into_iter().map(row))
        .chain(rows.into_iter().map(|v| row(v.to_string())))
        .chain([end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[hegel::test]
    fn text_results_preserve_order_and_lengths(tc: TestCase) {
        let values = tc.draw(gs::vecs(gs::integers::<i32>()));
        let mut messages = response(Ok(ResultSet {
            column: Some("v".into()),
            text: None,
            rows: values.clone(),
            tag: format!("SELECT {}", values.len()),
        }));
        assert_eq!(messages.next().unwrap().0, b'T');
        for value in &values {
            let (tag, body) = messages.next().unwrap();
            assert_eq!(tag, b'D');
            assert_eq!(&body[..2], &[0, 1]);
            assert_eq!(
                u32::from_be_bytes(body[2..6].try_into().unwrap()) as usize,
                body.len() - 6
            );
            assert_eq!(&body[6..], value.to_string().as_bytes());
        }
        assert_eq!(
            messages.next(),
            Some((b'C', format!("SELECT {}\0", values.len()).into_bytes()))
        );
        assert!(messages.next().is_none());
    }
}
