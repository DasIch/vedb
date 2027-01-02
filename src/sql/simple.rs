//! Simple Query parses the entire message before any statement binds. Keep
//! slices rather than one allocated syntax tree per statement. The ordinary
//! execution gate reparses each slice against the then-current catalog.
use super::{Diagnostic, Statement, parse, scan};

pub struct Command {
    pub span: std::ops::Range<usize>,
    pub begin: bool,
    pub savepoint: bool,
    offset: usize,
}

impl Command {
    pub fn locate(&self, mut error: Diagnostic) -> Diagnostic {
        if matches!(error.code, "25P02" | "42P07" | "22023") {
            error.position = 0;
        } else if error.position != 0 {
            error.position += self.offset;
        }
        error
    }
}

/// None retains the one-statement path, including a single trailing delimiter.
pub fn batch(sql: &str) -> Result<Option<Vec<Command>>, Diagnostic> {
    if !sql.contains(';') {
        return Ok(None);
    }
    let tokens = scan::tokens(sql)?;
    if !tokens.iter().rev().skip(1).any(|s| &sql[s.clone()] == ";") {
        return Ok(None);
    }
    let mut list = Vec::new();
    let mut start = 0;
    let mut offset = 0;
    let mut present = false;
    for token in tokens {
        if &sql[token.clone()] != ";" {
            present = true;
            continue;
        }
        if present {
            list.push(command(sql, start..token.end, offset)?);
        }
        offset += sql[start..token.end].chars().count();
        start = token.end;
        present = false;
    }
    if present {
        list.push(command(sql, start..sql.len(), offset)?);
    }
    Ok(Some(list))
}

fn command(sql: &str, span: std::ops::Range<usize>, offset: usize) -> Result<Command, Diagnostic> {
    let text = &sql[span.clone()];
    let mut item = Command {
        span,
        offset,
        begin: false,
        savepoint: false,
    };
    match parse(text) {
        Ok(syntax) => {
            item.begin = matches!(syntax.statement, Statement::Begin(_));
            item.savepoint = matches!(syntax.statement, Statement::Savepoint(_));
        }
        // Invalid setting values are runtime failures. Preserve successful
        // earlier tags and the effects of any intervening COMMIT.
        Err(e) if e.code == "22023" => (),
        Err(e) => return Err(item.locate(e)),
    }
    Ok(item)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_top_level_delimiters_split() {
        for sql in ["", "SELECT 1", "SELECT ';'; -- ;", "SELECT $$;$$"] {
            assert!(batch(sql).unwrap().is_none());
        }
        let sql = ";; /* ; */ SELECT 'a;''b'; -- ;\n BEGIN; ; START TRANSACTION";
        let items = batch(sql).unwrap().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(&sql[items[0].span.clone()], " /* ; */ SELECT 'a;''b';");
        assert!(!items[0].begin);
        assert!(items[1].begin && items[2].begin);
        assert!(batch(";;").unwrap().unwrap().is_empty());
    }

    #[test]
    fn dense_input_stops_at_the_message_token_limit() {
        let error = batch(&";".repeat(1024 * 1024 - 5)).err().unwrap();
        assert_eq!((error.code, error.position), ("54000", 1025));
    }

    #[test]
    fn errors_reference_the_message() {
        for sql in [
            "SELECT 'π'; SELECT (",
            "SELECT 1; SELECT 1+;",
            "SELECT 1; /*",
        ] {
            let error = batch(sql).err().unwrap();
            assert_eq!(error.code, "42601");
            assert_eq!(
                error.position,
                sql.trim_end_matches([';', '/', '*']).chars().count() + 1
            );
        }
        assert_eq!(batch(&";".repeat(1025)).err().unwrap().code, "54000");
    }
}
