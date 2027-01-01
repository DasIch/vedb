//! Statement execution owns lock probes, selections and progress. Only the
//! completed result crosses into the PostgreSQL response encoder.
mod continuation;
mod locking;
mod query;
mod result;
mod statement;
pub(crate) use continuation::{Candidates, Continuation};
pub use locking::Action;
pub use query::{Kind, Query};
pub use result::{Output, ResultSet};
pub use statement::StatementRun;
