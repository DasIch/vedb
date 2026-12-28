pub struct ResultSet {
    pub(crate) relation: Option<crate::core::Relation>,
    pub column: Option<String>,
    pub text: Option<String>,
    pub(crate) rows: crate::core::Rows,
    pub tag: String,
    pub(crate) returned: usize,
}

impl ResultSet {
    pub(crate) fn empty() -> Self {
        Self {
            relation: None,
            column: None,
            text: None,
            rows: crate::core::Rows::Empty,
            returned: 0,
            tag: String::new(),
        }
    }
    /// A bound portal retains rows from a specific database and root.
    pub fn same_relation(&self, current: &Self) -> bool {
        self.relation == current.relation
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

    /// Inspect at most one page. None means the page had no visible rows
    /// and the caller should yield before trying again. Some(n) reports
    /// the initialized prefix of the nonempty buffer. Some(0) is permanent EOF.
    ///
    /// A suspended scan retains its original visibility frontier and page
    /// bounds. Each step may block on storage and releases its pin before
    /// returning. Check cancellation between steps and drop the result on
    /// cancellation or I/O error. An error never signals successful EOF.
    pub fn pull_step(&mut self, buffer: &mut [i32]) -> std::io::Result<Option<usize>> {
        use crate::core::Rows;
        assert!(!buffer.is_empty());
        Ok(Some(match &mut self.rows {
            Rows::Empty => 0,
            Rows::Scalar(value) => {
                buffer[0] = *value;
                self.rows = Rows::Empty;
                1
            }
            Rows::Scan(scan) => {
                let Some(n) = scan.pull_page(buffer).map_err(std::io::Error::other)? else {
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
