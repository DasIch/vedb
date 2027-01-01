//! Constraint keys are logical integer values, independent of leaf splits.
//! The secondary index retains old and aborted candidates, so every hit
//! must be checked against the latest committed version plus own writes.
use super::*;
use sql::Constraint;
use update::Home;

pub(super) fn split(text: &str) -> Option<(Constraint, &str)> {
    if let Some(base) = text.strip_prefix("!P") {
        return Some((Constraint::Primary, base));
    }
    text.strip_prefix("!U")
        .map(|base| (Constraint::Unique, base))
}

// Validated descriptors may have an identity envelope before the fields.
pub(super) fn constraint(text: &str) -> Option<Constraint> {
    let text = text
        .strip_prefix("!R")
        .or_else(|| text.strip_prefix("!L"))
        .unwrap_or(text);
    let base = if text.starts_with("!@") || text.starts_with("!A") {
        text.split_once(';')?.1
    } else {
        text
    };
    split(base).map(|(kind, _)| kind)
}

pub(super) fn descriptor(
    fields: &[sql::Field],
    seq: Option<sql::Sequence>,
    kind: Option<Constraint>,
) -> Result<String, Diagnostic> {
    let mut text = sequence::descriptor(fields, seq)?;
    if let Some(kind) = kind {
        let start = text.find(';').map_or(0, |i| i + 1);
        text.insert_str(
            start,
            match kind {
                Constraint::Primary => "!P",
                Constraint::Unique => "!U",
                Constraint::Ascii => "!C11",
            },
        );
        if text.len() > 63 {
            return Err(error("54000", "constrained descriptor exceeds 63 bytes"));
        }
    }
    Ok(text)
}

fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}
fn duplicate() -> Diagnostic {
    error("23505", "duplicate key value violates unique constraint")
}

// Old and replacement keys for a single home. An absent replacement
// denotes DELETE, while Some(None) stores SQL NULL.
pub(super) type Change = (Option<Home>, Option<i64>, Option<Option<i64>>);

impl Heap {
    pub(super) fn enforce(
        &mut self,
        binding: &Binding,
        session: &Session,
        request: &sql::Query,
        kind: Constraint,
        fields: &[sql::Field],
        changes: &[Change],
    ) -> Result<Option<Bound>, Diagnostic> {
        let table = binding.relation;
        let mut keys = BTreeSet::new();
        let mut writes = BTreeSet::new();
        for &(_, old, new) in changes {
            if new == Some(None) && kind == Constraint::Primary {
                return Err(error("23502", "null value in primary key column"));
            }
            if let Some(key) = new.flatten()
                && !writes.insert(key)
            {
                return Err(duplicate());
            }
            // A change away from a key must also make a racing INSERT wait.
            keys.extend(
                old.into_iter()
                    .chain(new.flatten())
                    .map(|key| (table.1, key)),
            );
        }
        let keys: Vec<_> = keys.into_iter().collect();
        if request.context.granted
            && keys.as_slice() != request.context.unique_keys.as_ref()
            && !keys.is_empty()
        {
            return Ok(Some(Bound::Keys(keys)));
        }
        let col = secondary::column(fields).unwrap();
        let owner = session.transaction.state.writer();
        // Bound synchronous work inside the proposal gate even when
        // partition budgets force a fallback to checking every home.
        let mut probes = 65536usize;
        let mut rechecks = 4096usize;
        let limit = || error("54000", "unique check exceeds scan budget");
        // Apply immediate uniqueness in home order. Earlier replacements
        // in this page have vacated their old keys. The writes set above
        // already verifies the replacement values against one another.
        let mut replaced = BTreeSet::new();
        for &(home, _, new) in changes {
            replaced.extend(home);
            let Some(key) = new.flatten() else { continue };
            for j in 0..self.tables[&table].len() {
                probes = probes.checked_sub(1).ok_or_else(limit)?;
                let id = self.tables[&table][j];
                let hits = self.secondary.candidates(id, None, key..=key);
                let end = match &hits {
                    Some(bits) => bits.len(),
                    None => count(&*self.pages.pin(table.0, id, true).map_err(storage_error)?),
                };
                for slot in 0..end {
                    let other = (id, slot);
                    if hits.as_ref().is_some_and(|bits| !bits[slot]) || replaced.contains(&other) {
                        continue;
                    }
                    rechecks = rechecks.checked_sub(1).ok_or_else(limit)?;
                    // A listener grant alone cannot establish uniqueness.
                    // Embedded writers do not take listener locks.
                    if self.pending_key(table.0, other, owner, col, key)? {
                        return Err(error("55P03", "key locked by another transaction"));
                    }
                    if self.matches_key(table.0, other, owner, col, key)? {
                        return Err(duplicate());
                    }
                }
            }
        }
        Ok(None)
    }

    pub(super) fn matches_key(
        &mut self,
        db: DatabaseId,
        home: Home,
        owner: Option<u64>,
        col: usize,
        key: i64,
    ) -> Result<bool, Diagnostic> {
        if !self.visible_insert(db, home, owner, u64::MAX, None, false) {
            return Ok(false);
        }
        let Some((id, i)) = self.version(home, owner, u64::MAX, u64::MAX) else {
            return Ok(false);
        };
        let page = self.pages.pin(db, id, true).map_err(storage_error)?;
        let physical =
            tuple::fields(name(&page, 74).map_err(storage_error)?).map_err(storage_error)?;
        let row = tuple::inline_fields(&page, i, &physical).map_err(storage_error)?;
        Ok(secondary::key(&row[col]) == Some(key))
    }
}
