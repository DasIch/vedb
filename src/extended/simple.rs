//! A simple Query owns one cancellation signal and one ReadyForQuery.
//! Transaction boundaries also end the lifetime of named portals.
use super::*;
use crate::{Shared, cancel, query, stream_steps};
use vedb::sql::simple::{Command, batch};

fn offload_preflight(sql: &str) -> bool {
    sql.len() >= 16 * 1024 && sql.contains(';')
}

impl Extended {
    pub async fn simple_query(
        &mut self,
        conn: &mut Connection,
        sql: &str,
        db: &Shared,
        state: &mut Session,
        backend: &cancel::Backend,
        pool: &Arc<Semaphore>,
    ) -> Result<(), Failure> {
        self.simple();
        let cancel = backend.begin();
        let result = async {
            // The frame credit covers an owned dispatch copy. Await the worker
            // before releasing it, including when a cancellation arrives.
            let parsed = if offload_preflight(sql) {
                let owned = sql.to_owned();
                tokio::task::spawn_blocking(move || batch(&owned))
                    .await
                    .map_err(io::Error::other)?
            } else {
                batch(sql)
            };
            if *cancel.borrow() {
                return Err(Failure::Sql(state.cancel_statement()));
            }
            match parsed? {
                None => {
                    query(conn, sql, db.clone(), state, cancel, &mut self.locks, pool).await?;
                    self.sync(db, state).await?;
                    Ok(())
                }
                Some(commands) => {
                    self.commands(conn, (sql, commands), db, state, &cancel, pool)
                        .await
                }
            }
        }
        .await;
        backend.finish();
        if let Err(Failure::Sql(_)) = result {
            state.fail();
            self.sync(db, state).await?;
        }
        result
    }

    async fn commands(
        &mut self,
        conn: &mut Connection,
        (sql, commands): (&str, Vec<Command>),
        db: &Server,
        state: &mut Session,
        cancel: &tokio::sync::watch::Receiver<bool>,
        pool: &Arc<Semaphore>,
    ) -> Result<(), Failure> {
        if commands.is_empty() {
            self.sync(db, state).await?;
            send(conn, b'I', &[]).await?;
            return Ok(());
        }
        let multiple = commands.len() > 1;
        let mut commands = commands.into_iter();
        while let Some(command) = commands.next() {
            if multiple && state.status() == b'I' && !command.begin {
                db.execute_cancellable(state, "BEGIN", cancel.clone())
                    .await?;
                self.implicit = true;
            }
            if self.implicit && command.savepoint {
                return Err(error("25P01", "savepoint requires an explicit transaction").into());
            }
            // PostgreSQL permits LOCK TABLE inside a simple-query batch.
            let mut set = self
                .locks
                .execute(
                    conn,
                    db,
                    state,
                    (&sql[command.span.clone()]).into(),
                    cancel.clone(),
                    false,
                )
                .await
                .map_err(|e| command.locate(e))?;
            if command.begin || state.status() == b'I' {
                // BEGIN makes the implicit block explicit, keeping its writes.
                self.implicit = false;
            }
            let _workspace = workspace_credit(pool, &set)?;
            set.set_spill_cancel(cancel);
            let scan = set.is_scan();
            let signal = (!set.fields.is_empty()).then_some(cancel);
            let steps = Pending {
                steps: protocol::response(Ok(set)),
                tag: None,
            };
            let complete = stream_steps(conn, scan, steps, signal)
                .await?
                .map_err(|e| command.locate(e))?
                .ok_or_else(|| state.cancel_statement())?;
            let tag = complete
                .tag
                .expect("successful statement has a command tag");
            if commands.len() == 0 {
                self.sync(db, state).await?;
            } else {
                self.cleanup(state);
            }
            send(conn, b'C', &tag).await?;
        }
        Ok(())
    }
}

// Stream rows in bounded batches but withhold the final CommandComplete
// until the implicit transaction's durable outcome is known.
struct Pending<I> {
    steps: I,
    tag: Option<Vec<u8>>,
}

impl<I: Iterator<Item = protocol::Step>> Iterator for Pending<I> {
    type Item = protocol::Step;
    fn next(&mut self) -> Option<Self::Item> {
        match self.steps.next()? {
            protocol::Step::Send((b'C', tag)) => {
                self.tag = Some(tag);
                None
            }
            step => Some(step),
        }
    }
}

#[test]
fn preflight_offloads_only_large_queries_with_delimiters() {
    let mut sql = ";".to_owned();
    sql.push_str(&" ".repeat(16_382));
    assert!(!offload_preflight(&sql));
    sql.push(' ');
    assert!(offload_preflight(&sql));
    sql.push(' ');
    assert!(offload_preflight(&sql));
    assert!(!offload_preflight(&sql[1..]));
}
