use super::{Output, Query};
use crate::sql::Phase;
use crate::{
    Session,
    sql::{self, Diagnostic},
};

/// One statement across proposal gates. The caller owns scheduling and
/// cancellation. Only a transaction opened by this run may be finalized here.
pub struct StatementRun {
    query: Query,
    autocommit: bool,
    batched: bool,
}

impl StatementRun {
    pub(crate) fn direct(session: &Session, mut query: Query) -> Self {
        let copy = !query.context.probe
            && query.context.update_count.is_none()
            && !matches!(query.phase, Phase::Describe)
            && sql::parse(query.text())
                .is_ok_and(|s| matches!(s.statement, sql::Statement::CopyFromTemp(..)));
        if copy {
            query.context.update_count = Some(0);
        }
        Self {
            query,
            autocommit: copy && session.status() == b'I',
            batched: copy,
        }
    }

    pub fn after_probe(query: Query, selection: Output, autocommit: bool) -> Self {
        Self {
            query: query.update_batch(selection),
            autocommit,
            batched: true,
        }
    }

    pub fn request(&self) -> Query {
        self.query.clone()
    }

    pub fn advance(
        &mut self,
        result: Result<Output, Diagnostic>,
    ) -> std::ops::ControlFlow<Result<Output, Diagnostic>> {
        match result {
            Ok(page) if self.batched && page.has_update_candidates() => {
                self.query = self.query.clone().update_batch(page);
                std::ops::ControlFlow::Continue(())
            }
            done => std::ops::ControlFlow::Break(done),
        }
    }

    pub fn finish(&self, session: &Session, success: bool) -> Option<&'static str> {
        (self.autocommit && session.status() != b'I').then_some(if success {
            "COMMIT"
        } else {
            "ROLLBACK"
        })
    }
}
