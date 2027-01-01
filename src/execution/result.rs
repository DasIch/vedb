use crate::core::Rows;
use crate::sql::typed::{Ordered, Plan, SortKey};
use crate::sql::{Diagnostic, Field, Row, Scalar};

pub struct Output {
    pub result: ResultSet,
    pub(crate) private_destination: Option<String>,
    pub(crate) row_mode: Option<crate::sql::Mode>,
    pub(crate) unique_keys: Vec<(usize, i64)>,
    pub(crate) continuation: super::Continuation,
}
pub struct ResultSet {
    pub slot: Option<Box<crate::SlotReply>>,
    // A suspended portal retains the local table image or monitoring snapshot.
    pub(crate) temp_credit: Option<std::sync::Arc<tokio::sync::OwnedSemaphorePermit>>,

    pub fields: Vec<Field>,
    /// Empty for unordered output. Keys refer to zero-based output slots.
    pub ordering: Vec<SortKey>,
    ordered: Option<Box<(Ordered, Vec<SortKey>)>>,
    pub(crate) relations: Vec<crate::core::Relation>,
    pub text: Option<String>,
    pub(crate) rows: Rows,
    pub tag: String,
    pub(crate) returned: usize,
}

impl std::ops::Deref for Output {
    type Target = ResultSet;
    fn deref(&self) -> &ResultSet {
        &self.result
    }
}
impl std::ops::DerefMut for Output {
    fn deref_mut(&mut self) -> &mut ResultSet {
        &mut self.result
    }
}
impl Output {
    pub(crate) fn empty() -> Self {
        Self {
            private_destination: None,
            row_mode: None,
            unique_keys: vec![],
            continuation: Default::default(),
            result: ResultSet {
                slot: None,
                temp_credit: None,
                fields: vec![],
                ordering: vec![],
                ordered: None,
                relations: vec![],
                text: None,
                rows: Rows::Empty,
                returned: 0,
                tag: String::new(),
            },
        }
    }
    pub fn private_destination(&self) -> Option<&str> {
        self.private_destination.as_deref()
    }

    pub fn unique_keys(&self) -> &[(usize, i64)] {
        &self.unique_keys
    }

    pub fn has_update_candidates(&self) -> bool {
        self.continuation.pending()
    }

    pub fn row_mode(&self) -> crate::sql::Mode {
        self.row_mode.expect("row selection has a lock mode")
    }

    pub fn update_homes(&self) -> &[(usize, usize)] {
        self.continuation.candidates.as_slice()
    }

    pub fn row_locks(&self) -> impl Iterator<Item = String> + '_ {
        self.update_homes()
            .iter()
            .map(|(page, slot)| format!("@{page}/{slot}"))
    }
}
impl ResultSet {
    /// A bound portal retains rows from a specific database and root.
    pub fn same_relation(&self, current: &Self) -> bool {
        self.relations == current.relations
    }

    pub(crate) fn set_order(&mut self, plan: &Plan, provided: &[SortKey]) {
        self.ordering = plan.ordering();
        if !plan.order.is_empty() || plan.limit != usize::MAX {
            self.ordered = Some(Box::new((
                Ordered::new(&plan.order, provided, plan.limit),
                plan.order.clone(),
            )));
        }
    }

    /// Execute owns the cancellation signal. Refresh it on portal resume
    /// so a previous Execute cannot cancel a later spill or merge.
    pub fn set_spill_cancel(&mut self, signal: &tokio::sync::watch::Receiver<bool>) {
        if let Some(ordered) = &mut self.ordered {
            ordered.0.set_spill_cancel(signal);
        }
        match &mut self.rows {
            Rows::Scan(scan) => {
                if let Some(plan) = &mut scan.plan {
                    plan.set_spill_cancel(signal);
                }
            }
            Rows::View(_, plan, _) => plan.set_spill_cancel(signal),
            Rows::Join(join) => join.plan.set_spill_cancel(signal),
            _ => {}
        }
    }

    pub fn workspace_bytes(&self) -> u32 {
        let groups = match &self.rows {
            Rows::Scan(scan) => scan.plan.as_ref().map_or(0, Plan::group_bytes),
            Rows::View(_, plan, _) => plan.group_bytes(),
            Rows::Join(join) => {
                join.plan.group_bytes()
                    + join
                        .outer_sort
                        .as_ref()
                        .map_or(0, |(sort, _)| sort.sort_bytes())
            }
            _ => 0,
        };
        groups + self.ordered.as_ref().map_or(0, |o| o.0.sort_bytes())
    }

    /// Capture the listener-local view after ordinary admission and binding.
    pub fn observe(
        &mut self,
        state: &crate::Session,
        snapshot: impl FnOnce(crate::sql::View) -> Result<Vec<Row>, Diagnostic>,
    ) -> Result<(), Diagnostic> {
        if let crate::core::Rows::View(Some(view), _, rows) = &mut self.rows {
            let credit = state.monitoring_credit()?;
            *rows = snapshot(*view)?.into_iter();
            self.temp_credit = Some(credit);
        }
        Ok(())
    }

    pub fn is_point(&self) -> bool {
        matches!(self.rows, Rows::Point(_))
    }

    pub fn is_scan(&self) -> bool {
        matches!(
            self.rows,
            Rows::Point(_) | Rows::Metadata(..) | Rows::View(..) | Rows::Scan(_) | Rows::Join(_)
        )
    }

    /// Fill a nonempty reusable buffer. Zero indicates completion, at which
    /// point the SELECT tag includes the total number of rows returned.
    pub fn pull(&mut self, buffer: &mut [i32]) -> std::io::Result<usize> {
        // Fixture queries must finish even when a broken operator yields forever.
        #[cfg(test)]
        let mut yields = crate::test_limits::query_steps();
        loop {
            if let Some(n) = self.pull_step(buffer)? {
                return Ok(n);
            }
            #[cfg(test)]
            yields.next().unwrap();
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

    /// Inspect at most one page. None means the operator made progress without output
    /// and the caller should yield before trying again. Some(n) reports
    /// the initialized prefix of the nonempty buffer. Some(0) is permanent EOF.
    ///
    /// A suspended scan retains its original visibility frontier and page
    /// bounds. Each step may block on storage and releases its pin before
    /// returning. Check cancellation between steps and drop the result on
    /// cancellation or I/O error. An error never signals successful EOF.
    pub fn pull_rows(&mut self, buffer: &mut [Row]) -> Result<Option<usize>, Diagnostic> {
        assert!(!buffer.is_empty());
        if let Some(text) = self.text.take() {
            buffer[0] = vec![Scalar::Text(text)];
            return Ok(Some(1));
        }
        Ok(Some(match &mut self.rows {
            Rows::Empty => 0,
            Rows::Metadata(rows) => {
                let n = rows.len().min(buffer.len());
                for (dest, row) in buffer.iter_mut().zip(rows) {
                    *dest = row;
                }
                return Ok(self.progress(Some(n)));
            }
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
            Rows::Point(point) => {
                let Some(row) = point.pull()? else {
                    return Ok(self.progress(Some(0)));
                };
                buffer[0] = row;
                return Ok(self.progress(Some(1)));
            }
            Rows::Single(value) => {
                buffer[0] = std::mem::take(value);
                self.rows = Rows::Empty;
                1
            }
            Rows::View(..) | Rows::Scan(_) | Rows::Join(_) => {
                let mut pull = |dest: &mut [Row]| match &mut self.rows {
                    Rows::View(_, plan, rows) => {
                        let mut n = 0;
                        for input in rows.by_ref().take(128) {
                            if let Some(row) = plan.consume(input)? {
                                dest[n] = row;
                                n += 1;
                                if n == dest.len() {
                                    break;
                                }
                            }
                        }
                        if n == 0 && rows.len() == 0 {
                            plan.drain_groups(dest).map(Some)
                        } else {
                            Ok((n != 0).then_some(n))
                        }
                    }
                    Rows::Scan(scan) => scan.pull_page(dest),
                    Rows::Join(join) => join.pull(dest),
                    _ => unreachable!(),
                };
                let step = if let Some((ordered, keys)) = self.ordered.as_deref_mut() {
                    let step = ordered.pull(keys, buffer, pull)?;
                    if let Some(n) = step {
                        let plan = match &self.rows {
                            Rows::Scan(scan) => scan.plan.as_ref().unwrap(),
                            Rows::View(_, plan, _) => plan,
                            Rows::Join(join) => &join.plan,
                            _ => unreachable!(),
                        };
                        plan.finish_sort(&mut buffer[..n])?;
                    }
                    step
                } else {
                    pull(buffer)?
                };
                // Each input step has now dropped its heap guard and page pins.
                // Flush a sealed group directory before requesting more input.
                if step.is_none() {
                    match &mut self.rows {
                        Rows::Scan(scan) => {
                            if let Some(plan) = &mut scan.plan {
                                plan.flush_groups()?;
                            }
                        }
                        Rows::View(_, plan, _) => plan.flush_groups()?,
                        Rows::Join(join) => join.plan.flush_groups()?,
                        _ => unreachable!(),
                    }
                }
                return Ok(self.progress(step));
            }
        }))
    }

    fn progress(&mut self, step: Option<usize>) -> Option<usize> {
        let n = step?;
        self.returned += n;
        if n == 0 {
            if self.tag == "SELECT" {
                self.tag = format!("SELECT {}", self.returned);
            }
            self.rows = Rows::Empty;
            self.ordered = None;
        }
        Some(n)
    }
}
#[cfg(test)]
impl Output {
    pub(crate) fn collect_rows(self) -> Vec<i32> {
        self.result.collect_rows()
    }
}
impl ResultSet {
    #[cfg(test)]
    pub(crate) fn collect_rows(mut self) -> Vec<i32> {
        let mut rows = Vec::new();
        let mut batch = [0; 16];
        for _ in crate::test_limits::query_steps() {
            let n = self.pull(&mut batch).unwrap();
            if n == 0 {
                break;
            }
            rows.extend_from_slice(&batch[..n]);
        }
        rows
    }
}

#[test]
fn resumed_spills_watch_the_current_execute() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = crate::Database::open(dir.path()).unwrap();
    db.execute("create table t(v text)").unwrap();
    db.execute("begin").unwrap();
    for i in 0..48 {
        db.execute(&format!("insert into t values('{i}{}')", "a".repeat(2000)))
            .unwrap();
    }
    db.execute("commit").unwrap();
    for (query, kib) in [
        ("select v from t order by v", 128),
        ("select v,count(*) from t group by v", 320),
        (
            "select x.v,count(*) from t x join t y on x.v=y.v group by x.v",
            320,
        ),
        ("select pid,count(*) from pg_locks group by pid", 320),
    ] {
        let mut result = db.execute(query).unwrap();
        assert_eq!(result.workspace_bytes(), kib * 1024, "{query}");
        let mut state = crate::Session::default();
        state.set_temp_pool(std::sync::Arc::new(tokio::sync::Semaphore::new(512 * 1024)));
        result
            .observe(&state, |_| {
                Ok((0..129)
                    .map(|pid| {
                        vec![
                            Scalar::Text("relation".into()),
                            Scalar::Integer(1),
                            Scalar::Integer(16384),
                            Scalar::Null,
                            Scalar::Null,
                            Scalar::Null,
                            Scalar::Null,
                            Scalar::Null,
                            Scalar::Null,
                            Scalar::Null,
                            Scalar::Null,
                            Scalar::Integer(pid),
                            Scalar::Text("AccessShareLock".into()),
                            Scalar::Bool(true),
                            Scalar::Bool(false),
                            Scalar::Null,
                            Scalar::Text("t".into()),
                        ]
                    })
                    .collect())
            })
            .unwrap();
        let (old, first) = tokio::sync::watch::channel(false);
        result.set_spill_cancel(&first);
        let mut row = [vec![]];
        let first_row = crate::test_limits::retry(query, || result.pull_rows(&mut row).unwrap());
        assert_eq!(first_row, 1);
        old.send_replace(true);
        let (active, next) = tokio::sync::watch::channel(false);
        result.set_spill_cancel(&next);
        assert_eq!(result.pull_rows(&mut row).unwrap(), Some(1));
        active.send_replace(true);
        assert_eq!(result.pull_rows(&mut row).unwrap_err().code, "57014");
    }
}

#[test]
fn monitoring_credit_precedes_capture_and_lives_with_rows() {
    use std::sync::Arc;
    use tokio::sync::Semaphore;
    let dir = tempfile::tempdir().unwrap();
    let mut db = crate::Database::open(dir.path()).unwrap();
    for view in ["pg_stat_activity", "pg_locks"] {
        let mut result = db
            .execute(format!("select pid from {view}").as_str())
            .unwrap();
        let mut state = crate::Session::default();
        let pool = Arc::new(Semaphore::new(512 * 1024 - 1));
        state.set_temp_pool(pool.clone());
        assert_eq!(
            result
                .observe(&state, |_| panic!("capture before admission"))
                .unwrap_err()
                .code,
            "53300"
        );
        pool.add_permits(1);
        assert!(
            result
                .observe(&state, |_| Err(Diagnostic {
                    code: "54000",
                    message: "limit",
                    position: 0
                }))
                .is_err()
        );
        assert_eq!(pool.available_permits(), 512 * 1024);
        result
            .observe(&state, |_| {
                assert_eq!(pool.available_permits(), 0);
                Ok(vec![])
            })
            .unwrap();
        assert_eq!(pool.available_permits(), 0);
        drop(result);
        assert_eq!(pool.available_permits(), 512 * 1024);
    }
}
