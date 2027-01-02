//! Per-connection extended query protocol. Only Execute can produce SQL effects.
mod simple;
#[cfg(test)]
mod tests;

use super::{Connection, Server, protocol, send};
use std::{collections::BTreeMap, io, sync::Arc};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vedb::{
    Session,
    sql::{Diagnostic, Field, Kind, Query, ResultSet},
};

pub enum Failure {
    Sql(Diagnostic),
    Io(io::Error),
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
impl From<Diagnostic> for Failure {
    fn from(error: Diagnostic) -> Self {
        Self::Sql(error)
    }
}

fn error(code: &'static str, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        message,
        position: 0,
    }
}
fn malformed() -> Diagnostic {
    error("08P01", "invalid extended query message")
}
fn missing_statement() -> Diagnostic {
    error("26000", "prepared statement does not exist")
}
fn missing_portal() -> Diagnostic {
    error("34000", "portal does not exist")
}

fn binary_catalog_value(data: &[u8], ty: u32) -> Result<String, Diagnostic> {
    let bad = || error("22P03", "invalid binary catalog parameter");
    Ok(match ty {
        16 if data.len() == 1 => (data[0] != 0).to_string(),
        21 => i16::from_be_bytes(data.try_into().map_err(|_| bad())?).to_string(),
        23 => i32::from_be_bytes(data.try_into().map_err(|_| bad())?).to_string(),
        24 | 26 | 2205 | 2206 => {
            u32::from_be_bytes(data.try_into().map_err(|_| bad())?).to_string()
        }
        20 => i64::from_be_bytes(data.try_into().map_err(|_| bad())?).to_string(),
        1005 | 1007 | 1009 | 1015 | 1028 => {
            let mut array = Frame(data);
            let dim = array.int()?;
            let flags = array.int()?;
            let element = array.int()? as u32;
            let expected = match ty {
                1005 => 21,
                1007 => 23,
                1009 => 25,
                1015 => 1043,
                _ => 26,
            };
            if !(0..=1).contains(&dim) || !(0..=1).contains(&flags) || element != expected {
                return Err(bad());
            }
            let mut values = vec![];
            if dim == 1 {
                let n = array.int()?;
                if !(0..=256).contains(&n) || array.int()? != 1 {
                    return Err(bad());
                }
                for _ in 0..n {
                    let len = array.int()?;
                    if len == -1 {
                        values.push("NULL".into());
                        continue;
                    }
                    let item = array.bytes(usize::try_from(len).map_err(|_| bad())?)?;
                    values.push(if matches!(element, 25 | 1043) {
                        let s = std::str::from_utf8(item).map_err(|_| bad())?;
                        if s.contains('\0') {
                            return Err(bad());
                        }
                        format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
                    } else {
                        binary_catalog_value(item, element)?
                    });
                }
            }
            array.finish()?;
            format!("{{{}}}", values.join(","))
        }
        _ => return Err(bad()),
    })
}

struct Frame<'a>(&'a [u8]);
impl<'a> Frame<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], Diagnostic> {
        let (bytes, rest) = self.0.split_at_checked(n).ok_or_else(malformed)?;
        self.0 = rest;
        Ok(bytes)
    }
    fn string(&mut self) -> Result<&'a str, Diagnostic> {
        let n = self.0.iter().position(|b| *b == 0).ok_or_else(malformed)?;
        std::str::from_utf8(&self.bytes(n + 1)?[..n]).map_err(|_| error("22021", "invalid UTF-8"))
    }
    fn short(&mut self) -> Result<u16, Diagnostic> {
        Ok(u16::from_be_bytes(self.bytes(2)?.try_into().unwrap()))
    }
    fn int(&mut self) -> Result<i32, Diagnostic> {
        Ok(i32::from_be_bytes(self.bytes(4)?.try_into().unwrap()))
    }
    fn binary(&mut self) -> Result<bool, Diagnostic> {
        match self.short()? {
            0 => Ok(false),
            1 => match self.short()? {
                0 => Ok(false),
                1 => Ok(true),
                _ => Err(error("22023", "invalid format code")),
            },
            _ => Err(malformed()),
        }
    }
    #[cfg(test)]
    fn texts(&mut self, count: usize) -> Result<Vec<Option<String>>, Diagnostic> {
        self.catalog_values(&vec![25; count])
    }

    fn catalog_values(&mut self, types: &[u32]) -> Result<Vec<Option<String>>, Diagnostic> {
        let count = types.len();
        let formats = usize::from(self.short()?);
        if formats > 1 && formats != count {
            return Err(malformed());
        }
        let mut codes = vec![];
        for _ in 0..formats {
            let code = self.short()?;
            codes.push(code);
            if code > 1 {
                return Err(error("22023", "invalid format code"));
            }
        }
        if usize::from(self.short()?) != count {
            return Err(malformed());
        }
        types
            .iter()
            .enumerate()
            .map(|(i, &ty)| {
                let binary = codes.get(if formats == 1 { 0 } else { i }) == Some(&1);
                if !binary || matches!(ty, 19 | 25 | 1043) {
                    return Ok(self.text_value()?.map(str::to_owned));
                }
                let n = self.int()?;
                if n == -1 {
                    return Ok(None);
                }
                let data = self.bytes(usize::try_from(n).map_err(|_| malformed())?)?;
                binary_catalog_value(data, ty).map(Some)
            })
            .collect()
    }

    fn text_value(&mut self) -> Result<Option<&'a str>, Diagnostic> {
        let len = self.int()?;
        if len == -1 {
            return Ok(None);
        }
        let bytes = self.bytes(usize::try_from(len).map_err(|_| malformed())?)?;
        if bytes.contains(&0) {
            return Err(error("22021", "invalid text parameter"));
        }
        Ok(Some(
            std::str::from_utf8(bytes).map_err(|_| error("22021", "invalid UTF-8"))?,
        ))
    }
    fn parameter(&mut self, expected: bool) -> Result<Option<i32>, Diagnostic> {
        let binary = self.binary()?;
        if self.short()? != u16::from(expected) {
            return Err(malformed());
        }
        if !expected {
            return Ok(None);
        }
        let len = match self.int()? {
            -1 => return Ok(None),
            n => usize::try_from(n).map_err(|_| malformed())?,
        };
        let bytes = self.bytes(len)?;
        let value = if binary {
            if bytes.len() < 4 {
                return Err(malformed());
            }
            i32::from_be_bytes(
                bytes
                    .try_into()
                    .map_err(|_| error("22P03", "invalid binary int4"))?,
            )
        } else {
            let text = std::str::from_utf8(bytes).map_err(|_| error("22021", "invalid UTF-8"))?;
            text.trim_ascii()
                .parse::<i32>()
                .map_err(|e| match e.kind() {
                    std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                        error("22003", "int4 out of range")
                    }
                    _ => error("22P02", "invalid int4"),
                })?
        };
        Ok(Some(value))
    }
    fn finish(self) -> Result<(), Diagnostic> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(malformed())
        }
    }
}

struct Prepared {
    query: Query,
    sql_bytes: usize,
    kind: Kind,
    parameter: bool,
    text_types: Vec<u32>,
    fields: Vec<Field>,
    _credit: OwnedSemaphorePermit,
}

impl Prepared {
    // Metadata and privileges may change even while a portal retains
    // a frozen snapshot. Never authorize old rows via a replacement table.
    async fn recheck(
        &self,
        db: &Server,
        state: &mut Session,
        locks: &crate::locks::Locks,
        bound: Option<&ResultSet>,
        cancel: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), Diagnostic> {
        if self.query.references_relation() {
            let query = locks.resolve(self.query.clone()).await;
            let current = db.execute_cancellable(state, query, cancel.clone()).await?;
            if self.fields != current.fields {
                return Err(error("0A000", "cached plan must not change result type"));
            }
            if bound.is_some_and(|set| !set.same_relation(&current)) {
                return Err(error("42501", "portal relation has changed"));
            }
        }
        Ok(())
    }
}

struct Portal {
    depth: usize,
    statement: Arc<Prepared>,
    value: Option<i32>,
    binary: Vec<bool>,
    result: Option<ResultSet>,
    workspace: Option<OwnedSemaphorePermit>,
    _credit: OwnedSemaphorePermit,
}

pub struct Extended {
    pub locks: crate::locks::Locks,
    statements: BTreeMap<String, Arc<Prepared>>,
    portals: BTreeMap<String, Portal>,
    implicit: bool,
    pub skipping: bool,
}

// Charge keys, nodes, metadata and the retained SQL plus parser scratch.
// ResultSet::observe separately admits monitoring snapshots before capture
// on both the simple and extended paths.
// Closing a statement cannot release its credit while a portal references it.
fn retain(
    pool: &Arc<Semaphore>,
    bytes: usize,
    snapshot: bool,
) -> Result<OwnedSemaphorePermit, Diagnostic> {
    pool.clone()
        .try_acquire_many_owned(
            16 * 1024 + 8 * bytes as u32 + if snapshot { 128 * 1024 } else { 0 },
        )
        .map_err(|_| error("53300", "extended query memory exhausted"))
}

pub(super) fn workspace_credit(
    pool: &Arc<Semaphore>,
    set: &ResultSet,
) -> Result<Option<OwnedSemaphorePermit>, Diagnostic> {
    let bytes = set.workspace_bytes();
    if bytes == 0 {
        return Ok(None);
    }
    pool.clone()
        .try_acquire_many_owned(bytes)
        .map(Some)
        .map_err(|_| error("53300", "query workspace memory exhausted"))
}

impl Extended {
    pub fn new(locks: crate::locks::Locks) -> Self {
        Self {
            locks,
            statements: BTreeMap::new(),
            portals: BTreeMap::new(),
            implicit: false,
            skipping: false,
        }
    }
    pub fn simple(&mut self) {
        self.statements.remove("");
        self.portals.remove("");
    }

    pub fn cleanup(&mut self, state: &Session) {
        let depth = state.savepoint_depth();
        let rewind = std::mem::take(&mut self.locks.rewound_portals);
        if state.status() != b'T' && depth == 0 {
            self.portals.clear();
            self.locks.release();
        } else {
            // RELEASE transfers portals to the parent. ROLLBACK TO closes
            // only the portals created inside the discarded scope.
            self.portals.retain(|_, portal| {
                if rewind && portal.depth >= depth {
                    return false;
                }
                portal.depth = portal.depth.min(depth);
                true
            });
        }
    }

    pub async fn sync(&mut self, db: &Server, state: &mut Session) -> Result<(), Diagnostic> {
        self.skipping = false;
        if self.implicit {
            let finish = if state.status() == b'E' {
                "ROLLBACK"
            } else {
                "COMMIT"
            };
            db.execute_in(state, finish).await?;
            self.implicit = false;
        }
        if state.status() == b'E' {
            self.locks.release_failed(db, state).await?;
        }
        self.cleanup(state);
        Ok(())
    }

    pub async fn process(
        &mut self,
        conn: &mut Connection,
        db: &Server,
        state: &mut Session,
        pool: &Arc<Semaphore>,
        (tag, body): (u8, &[u8]),
        cancel: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), Failure> {
        let mut frame = Frame(body);
        match tag {
            b'P' => {
                let name = frame.string()?;
                let sql = frame.string()?;
                let declared = frame.short()?;
                if declared > 64 {
                    return Err(error("0A000", "too many parameters").into());
                }
                let mut types = (0..declared)
                    .map(|_| frame.int().map(|oid| oid as u32))
                    .collect::<Result<Vec<_>, _>>()?;
                frame.finish()?;
                if name.is_empty() {
                    self.statements.remove("");
                } else if self.statements.contains_key(name) {
                    return Err(error("42P05", "duplicate prepared statement").into());
                }
                let credit = retain(pool, body.len(), false)?;
                let (mut query, kind, parameter) = Query::prepare_typed(sql, &types)?;
                let count = query.text_count();
                if count == 0 {
                    if declared > 1 {
                        return Err(error("0A000", "only one integer parameter supported").into());
                    }
                    types.clear();
                } else if let Some(inferred) = query.catalog_types() {
                    if types.len() > count {
                        return Err(malformed().into());
                    }
                    types.resize(count, 0);
                    for (oid, default) in types.iter_mut().zip(inferred) {
                        if *oid == 0 {
                            *oid = default;
                        }
                        if !matches!(
                            *oid,
                            16 | 19
                                | 20
                                | 21
                                | 23
                                | 24
                                | 2205
                                | 2206
                                | 25
                                | 26
                                | 1043
                                | 1005
                                | 1007
                                | 1009
                                | 1015
                                | 1028
                        ) {
                            return Err(error("0A000", "unsupported catalog parameter type").into());
                        }
                    }
                    query.declare_catalog_types(&types)?;
                } else {
                    if types.len() > count || types.iter().any(|oid| !matches!(oid, 0 | 25 | 1043))
                    {
                        return Err(error("0A000", "expected text parameters").into());
                    }
                    types.resize(count, 0);
                    for oid in &mut types {
                        if *oid == 0 {
                            *oid = 25;
                        }
                    }
                }
                let set = db
                    .execute_cancellable(
                        state,
                        self.locks.resolve(query.clone()).await,
                        cancel.clone(),
                    )
                    .await?;
                self.statements.insert(
                    name.into(),
                    Arc::new(Prepared {
                        query,
                        sql_bytes: sql.len(),
                        kind,
                        parameter,
                        text_types: types,
                        fields: set.result.fields,
                        _credit: credit,
                    }),
                );
                send(conn, b'1', &[]).await?;
            }
            b'B' => {
                let name = frame.string()?;
                let statement = self
                    .statements
                    .get(frame.string()?)
                    .ok_or_else(missing_statement)?;
                if name.is_empty() {
                    self.portals.remove("");
                } else if self.portals.contains_key(name) {
                    return Err(error("42P03", "duplicate portal").into());
                }
                if state.status() == b'E' && !matches!(statement.kind, Kind::End | Kind::Savepoint)
                {
                    return Err(error("25P02", "current transaction is aborted").into());
                }
                let (value, bound) = if !statement.text_types.is_empty() {
                    let values = frame.catalog_values(&statement.text_types)?;
                    let refs = values.iter().map(Option::as_deref).collect::<Vec<_>>();
                    (None, statement.query.bind_texts(&refs))
                } else {
                    let value = frame.parameter(statement.parameter)?;
                    (value, statement.query.bind(value))
                };
                let count = frame.short()? as usize;
                if count > 1 && count != statement.fields.len() {
                    return Err(malformed().into());
                }
                let mut binary = Vec::with_capacity(statement.fields.len().max(1));
                for _ in 0..count {
                    binary.push(match frame.short()? {
                        0 => false,
                        1 => true,
                        _ => return Err(error("22023", "invalid format code").into()),
                    });
                }
                if count == 1 {
                    binary.resize(statement.fields.len(), binary[0]);
                }
                frame.finish()?;
                let credit = retain(
                    pool,
                    name.len() + statement.sql_bytes,
                    statement.query.retains_snapshot(),
                )?;
                // PostgreSQL freezes a SELECT's statement snapshot at Bind.
                let result = if statement.kind == Kind::Read {
                    Some(
                        self.locks
                            .execute(conn, db, state, bound, cancel.clone(), self.implicit)
                            .await?,
                    )
                } else {
                    statement
                        .recheck(db, state, &self.locks, None, cancel)
                        .await?;
                    None
                };
                if let Some(set) = &result
                    && set.fields != statement.fields
                {
                    return Err(error("0A000", "cached plan must not change result type").into());
                }
                let workspace = match &result {
                    Some(set) => workspace_credit(pool, set)?,
                    None => None,
                };
                self.portals.insert(
                    name.into(),
                    Portal {
                        depth: state.savepoint_depth(),
                        statement: statement.clone(),
                        value,
                        binary,
                        result,
                        workspace,
                        _credit: credit,
                    },
                );
                send(conn, b'2', &[]).await?;
            }
            b'D' | b'C' => {
                let target = frame.bytes(1)?[0];
                let name = frame.string()?;
                frame.finish()?;
                if !matches!(target, b'S' | b'P') {
                    return Err(malformed().into());
                }
                if tag == b'C' {
                    if target == b'S' {
                        self.statements.remove(name);
                    } else {
                        self.portals.remove(name);
                    }
                    send(conn, b'3', &[]).await?;
                    return Ok(());
                }
                let (statement, binary) = if target == b'S' {
                    let stmt = self.statements.get(name).ok_or_else(missing_statement)?;
                    stmt.recheck(db, state, &self.locks, None, cancel).await?;
                    let mut encoded = Vec::new();
                    let types: &[u8] = if !stmt.text_types.is_empty() {
                        encoded.extend((stmt.text_types.len() as u16).to_be_bytes());
                        for oid in &stmt.text_types {
                            encoded.extend(oid.to_be_bytes());
                        }
                        &encoded
                    } else if stmt.parameter {
                        &[0, 1, 0, 0, 0, 23]
                    } else {
                        &[0, 0]
                    };
                    send(conn, b't', types).await?;
                    (stmt, &[][..])
                } else {
                    let portal = self.portals.get(name).ok_or_else(missing_portal)?;
                    portal
                        .statement
                        .recheck(db, state, &self.locks, portal.result.as_ref(), cancel)
                        .await?;
                    (&portal.statement, portal.binary.as_slice())
                };
                if !statement.fields.is_empty() {
                    let (tag, body) = protocol::description(&statement.fields, binary);
                    send(conn, tag, &body).await?;
                } else {
                    send(conn, b'n', &[]).await?;
                }
            }
            b'E' => {
                let name = frame.string()?;
                let limit = frame.int()?.max(0) as usize;
                frame.finish()?;
                let portal = self.portals.get_mut(name).ok_or_else(missing_portal)?;
                let kind = portal.statement.kind;
                if portal.result.is_some()
                    && matches!(
                        kind,
                        Kind::AutocommitDdl
                            | Kind::Ddl
                            | Kind::Insert
                            | Kind::Update
                            | Kind::Savepoint
                            | Kind::Begin
                            | Kind::Lock
                            | Kind::Setting
                    )
                {
                    return Err(error("55000", "portal cannot be run again").into());
                }
                if self.implicit && kind == Kind::Savepoint {
                    return Err(error("25P01", "savepoint requires an explicit transaction").into());
                }
                if portal.result.is_none() {
                    // Hold pipeline writes until Sync so later errors roll back the group.
                    if matches!(
                        kind,
                        Kind::Ddl | Kind::Insert | Kind::Update | Kind::Setting
                    ) && state.status() == b'I'
                    {
                        db.execute_cancellable(state, "BEGIN", cancel.clone())
                            .await?;
                        self.implicit = true;
                    }
                    portal.result = Some(
                        self.locks
                            .execute(
                                conn,
                                db,
                                state,
                                portal.statement.query.bind(portal.value),
                                cancel.clone(),
                                self.implicit,
                            )
                            .await?,
                    );
                    if matches!(kind, Kind::Begin | Kind::End) {
                        self.implicit = false;
                    }
                } else if kind == Kind::Read {
                    // A suspended portal may resume after Sync or another Bind.
                    // Refresh only the reported activity, retaining the bound rows.
                    self.locks.active(state, &portal.statement.query);
                    portal
                        .statement
                        .recheck(db, state, &self.locks, portal.result.as_ref(), cancel)
                        .await?;
                }
                let mut set = portal.result.take().unwrap();
                set.set_spill_cancel(cancel);
                let scan = set.is_scan();
                let steps = protocol::PortalSteps::new(set, portal.binary.clone(), limit);
                let signal = (kind == Kind::Read).then_some(cancel);
                let completed = crate::stream_steps(conn, scan, steps, signal)
                    .await??
                    .ok_or_else(|| state.cancel_statement())?;
                // EOF drops the operators. A suspended portal still owns
                // them, even if its LIMIT was reached on the last row.
                if !completed.set.is_scan() {
                    portal.workspace = None;
                }
                portal.result = Some(completed.set);
                if kind == Kind::Savepoint {
                    self.cleanup(state);
                }
                if kind == Kind::End {
                    self.locks.release();
                    self.portals.clear();
                }
            }
            _ => return Err(malformed().into()),
        }
        Ok(())
    }
}
