use super::{Diagnostic, Field, Row, Scalar};

pub struct ResultSet {
    pub(crate) candidates: Vec<(usize, usize)>,
    pub fields: Vec<Field>,
    /// Empty for unordered output. Keys refer to zero-based output slots.
    pub ordering: Vec<super::SortKey>,
    pub(crate) relation: Option<crate::core::Relation>,
    pub text: Option<String>,
    pub(crate) rows: crate::core::Rows,
    pub tag: String,
    pub(crate) returned: usize,
}

impl ResultSet {
    pub(crate) fn empty() -> Self {
        Self {
            candidates: vec![],
            fields: vec![],
            ordering: vec![],
            relation: None,
            text: None,
            rows: crate::core::Rows::Empty,
            returned: 0,
            tag: String::new(),
        }
    }
    pub fn row_locks(&self) -> impl Iterator<Item = String> + '_ {
        self.candidates
            .iter()
            .map(|(page, slot)| format!("@{page}/{slot}"))
    }

    /// A bound portal retains rows from a specific database and root.
    pub fn same_relation(&self, current: &Self) -> bool {
        self.relation == current.relation
    }

    /// Reserve through the last pull, including suspended portal lifetime.
    pub fn sort_bytes(&self) -> u32 {
        match &self.rows {
            crate::core::Rows::Scan(scan) => scan.ordered.sort_bytes(),
            _ => 0,
        }
    }

    pub fn is_scan(&self) -> bool {
        matches!(self.rows, crate::core::Rows::Scan(_))
    }

    /// Fill a nonempty reusable buffer. Zero indicates completion, at which
    /// point the SELECT tag includes the total number of rows returned.
    pub fn pull(&mut self, buffer: &mut [i32]) -> std::io::Result<usize> {
        loop {
            if let Some(n) = self.pull_step(buffer)? {
                return Ok(n);
            }
        }
    }

    /// Compatibility adapter for callers expecting one non-null int4.
    pub fn pull_step(&mut self, buffer: &mut [i32]) -> std::io::Result<Option<usize>> {
        let mut rows = vec![Row::new(); buffer.len().min(128)];
        let n = self
            .pull_rows(&mut rows)
            .map_err(|e| std::io::Error::other(e.message))?;
        for (slot, row) in buffer.iter_mut().zip(rows).take(n.unwrap_or(0)) {
            let [Scalar::Integer(value)] = row.as_slice() else {
                return Err(std::io::Error::other("expected one integer"));
            };
            *slot = (*value).try_into().map_err(std::io::Error::other)?;
        }
        Ok(n)
    }

    /// Inspect at most one page. None means the operator has no output yet
    /// and the caller should yield before trying again. Some(n) reports
    /// the initialized prefix of the nonempty buffer. Some(0) is permanent EOF.
    ///
    /// A suspended scan retains its original visibility frontier and page
    /// bounds. Each step may block on storage and releases its pin before
    /// returning. Check cancellation between steps and drop the result on
    /// cancellation or I/O error. An error never signals successful EOF.
    pub fn pull_rows(&mut self, buffer: &mut [Row]) -> Result<Option<usize>, Diagnostic> {
        use crate::core::Rows;
        assert!(!buffer.is_empty());
        if let Some(text) = self.text.take() {
            buffer[0] = vec![Scalar::Text(text)];
            return Ok(Some(1));
        }
        Ok(Some(match &mut self.rows {
            Rows::Empty => 0,
            Rows::Constant(plan) => {
                let row = plan.project(&[])?;
                self.rows = Rows::Empty;
                self.tag = format!("SELECT {}", usize::from(row.is_some()));
                if let Some(row) = row {
                    buffer[0] = row;
                    1
                } else {
                    0
                }
            }
            Rows::Single(value) => {
                buffer[0] = std::mem::take(value);
                self.rows = Rows::Empty;
                1
            }
            Rows::Scan(scan) => {
                let Some(n) = scan.pull_page(buffer)? else {
                    return Ok(None);
                };
                self.returned += n;
                if n == 0 {
                    self.tag = format!("SELECT {}", self.returned);
                    self.rows = Rows::Empty;
                }
                n
            }
        }))
    }

    #[cfg(test)]
    pub(crate) fn collect_rows(mut self) -> Vec<i32> {
        let mut rows = Vec::new();
        let mut batch = [0; 16];
        loop {
            let n = self.pull(&mut batch).unwrap();
            if n == 0 {
                return rows;
            }
            rows.extend_from_slice(&batch[..n]);
        }
    }
}
