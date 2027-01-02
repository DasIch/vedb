//! Source spans and syntax only. Binding supplies session and catalog inputs.
use super::{Access, Field, Mode, Sequence, Span, Type, View, expression, typed};
pub(crate) struct Syntax {
    pub span: Span,
    pub statement: Statement,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Constraint {
    Primary,
    Unique,
    Ascii,
}

#[derive(Clone, Copy)]
pub(crate) enum CollationEdit {
    Upgrade,
    Validate,
    Revert,
}

pub(crate) enum Savepoint {
    Create(String),
    Release(String),
    Rollback(String),
}

pub(crate) enum Alter {
    Add(String, i32),
    Type(String, Type),
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum OnCommit {
    #[default]
    Preserve,
    Delete,
    Drop,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Isolation {
    #[default]
    ReadCommitted,
    ReadUncommitted,
    RepeatableRead,
}

pub(crate) enum SearchPath {
    Set(String),
    Reset,
    SetConfig(String),
}

pub(crate) enum Statement {
    Unlogged(Span, Vec<Field>, Option<Constraint>),
    Temporary(Span, Vec<Field>, Option<Constraint>, OnCommit),
    CopyFromTemp(Span, Vec<Span>, Span),
    Alter(Span, Alter),
    Savepoint(Savepoint),
    Metadata(Box<typed::Metadata>),
    View(View, typed::Select),
    Database(Span, bool),
    Schema(Span),
    SearchPath(SearchPath),
    ShowParameter(super::settings::Key),
    SetParameter(super::settings::Change),
    Access(Access),
    Lock(Span, Mode, bool),
    Blockers(u32),
    Timeout(u32, bool),
    Zone(Option<chrono_tz::Tz>, bool),
    ShowZone,
    ShowIsolation,
    ResetTimeout,
    ShowTimeout,
    HeapStats,
    AppliedIndex,
    LastCommit,
    Begin(Isolation),
    Commit,
    Rollback,
    Partition(Span, Span, i64, i64),
    Range(Span, Vec<Field>, Option<Constraint>),
    Create(Span, Vec<Field>, Option<Sequence>, Option<Constraint>),
    Sequence(String, bool),
    Rename(Span, Span),
    Collation(Span, CollationEdit),
    Drop(Span),
    Update(Span, typed::Update),
    Insert(Span, Vec<Span>, Vec<typed::Expr>),
    Join(Box<typed::Join>),
    Scan(Option<Span>, typed::Select),
    Empty,
    Parameter(Span, bool),
    Scalar(expression::Expression),
    Setting(&'static str, &'static str),
}
