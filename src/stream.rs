use super::*;
pub(super) async fn query(
    conn: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin),
    sql: &str,
    db: Shared,
    state: &mut Session,
    backend: &cancel::Backend,
    locks: &mut locks::Locks,
    pool: &Arc<tokio::sync::Semaphore>,
) -> io::Result<()> {
    let cancel = backend.begin();
    let result = locks
        .execute(conn, &db, state, sql.into(), cancel.clone(), false)
        .await;
    let mut _workspace = None;
    let result = result.and_then(|mut set| {
        set.set_spill_cancel(&cancel);
        _workspace = extended::workspace_credit(pool, &set).inspect_err(|_| state.fail())?;
        Ok(set)
    });
    if state.status() == b'I' && !result.as_ref().is_ok_and(|set| set.is_scan()) {
        locks.release();
    }
    // Never replace a completed write's reply with a cancellation.
    let streaming = result.as_ref().is_ok_and(|set| !set.fields.is_empty());
    let fatal = matches!(&result, Err(error) if error.code == "08006");
    // A scan can fault in a page or wait behind writeback. Move a bounded
    // batch off the executor and return all pins before awaiting the socket.
    let scan = result.as_ref().is_ok_and(|set| set.is_scan());
    match stream_steps(
        conn,
        scan,
        protocol::response(result),
        streaming.then_some(&cancel),
    )
    .await?
    {
        Ok(Some(_)) => (),
        outcome => {
            let error = match outcome {
                Err(e) => {
                    state.fail();
                    e
                }
                _ => state.cancel_statement(),
            };
            let (tag, body) = protocol::error(error);
            send(conn, tag, &body).await?;
        }
    }
    backend.finish();
    if fatal {
        conn.flush().await?;
        return Err(io::ErrorKind::ConnectionReset.into());
    }
    Ok(())
}

pub(super) async fn stream_steps<I: Iterator<Item = protocol::Step> + Send + 'static>(
    conn: &mut (impl tokio::io::AsyncWrite + Unpin),
    scan: bool,
    mut steps: I,
    cancel: Option<&tokio::sync::watch::Receiver<bool>>,
) -> io::Result<Result<Option<I>, vedb::sql::Diagnostic>> {
    let mut batch = Vec::new();
    loop {
        if scan {
            (steps, batch) = tokio::task::spawn_blocking(move || {
                let mut bytes = 0;
                for step in steps.by_ref().take(128) {
                    if let protocol::Step::Send((_, body)) = &step {
                        bytes += body.len();
                    }
                    if bytes >= 16 * 1024 || matches!(step, protocol::Step::Yield) {
                        batch.push(step);
                        break;
                    }
                    batch.push(step);
                }
                (steps, batch)
            })
            .await?;
        } else {
            batch.extend(steps.by_ref().take(128));
        }
        if batch.is_empty() {
            break;
        }
        let failed = matches!(batch.last(), Some(protocol::Step::Failed(_)));
        for step in batch.drain(..) {
            // Complete each frame before observing cancellation. Never
            // suppress a storage failure discovered while filling the batch.
            if !failed && cancel.is_some_and(|rx| *rx.borrow()) {
                return Ok(Ok(None));
            }
            match step {
                protocol::Step::Send((tag, body)) => send(conn, tag, &body).await?,
                protocol::Step::Yield => tokio::task::yield_now().await,
                protocol::Step::Sql(error) => return Ok(Err(error)),
                protocol::Step::Failed(error) => {
                    send(conn, b'E', b"SFATAL\0C58030\0Mheap access failed\0\0").await?;
                    conn.flush().await?;
                    return Err(error);
                }
            }
        }
    }
    Ok(Ok(Some(steps)))
}

#[tokio::test]
async fn disconnect_while_writing_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let mut local = Database::open(dir.path()).unwrap();
    local.execute("create table t (v int)").unwrap();
    for i in 0..4 {
        local
            .execute(&format!("insert into t values ({i})"))
            .unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let (mut writer, mut reader) = tokio::io::duplex(1);
    let mut session = Session::default();
    let read = async {
        assert_eq!(reader.read_u8().await.unwrap(), b'T');
        let len = reader.read_u32().await.unwrap();
        reader
            .read_exact(&mut vec![0; len as usize - 4])
            .await
            .unwrap();
        assert_eq!(reader.read_u8().await.unwrap(), b'D');
        // With only one byte of capacity the writer is blocked mid-row.
        db.execute_in(&mut Session::default(), "select 1")
            .await
            .unwrap();
        drop(reader);
    };
    let (backend, _) = cancel::Backend::register().unwrap();
    let mut locks = locks::Locks::new(locks::Manager::default(), backend.pid());
    let pool = Arc::new(tokio::sync::Semaphore::new(0));
    let write = async {
        let result = query(
            &mut writer,
            "select * from t",
            db.clone(),
            &mut session,
            &backend,
            &mut locks,
            &pool,
        )
        .await;
        drop(writer);
        result
    };
    let (result, ()) =
        crate::protocol::within(std::time::Duration::from_secs(5), "disconnect", async {
            tokio::join!(write, read)
        })
        .await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    db.execute_in(&mut session, "insert into t values (4)")
        .await
        .unwrap();
}

#[tokio::test]
async fn cancel_mid_frame_preserves_row_and_next_command() {
    let dir = tempfile::tempdir().unwrap();
    let mut local = Database::open(dir.path()).unwrap();
    local.execute("create table t(v int)").unwrap();
    for value in [1, 3] {
        local
            .execute(&format!("insert into t values({value})"))
            .unwrap();
    }
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let (backend, key) = cancel::Backend::register().unwrap();
    let (mut writer, mut reader) = tokio::io::duplex(1);
    let mut state = Session::default();
    let write = async {
        query(
            &mut writer,
            "select * from t",
            db.clone(),
            &mut state,
            &backend,
            &mut locks::Locks::new(locks::Manager::default(), backend.pid()),
            &Arc::new(tokio::sync::Semaphore::new(0)),
        )
        .await
        .unwrap();
        query(
            &mut writer,
            "select 2",
            db,
            &mut state,
            &backend,
            &mut locks::Locks::new(locks::Manager::default(), backend.pid()),
            &Arc::new(tokio::sync::Semaphore::new(0)),
        )
        .await
        .unwrap();
        drop(writer);
    };
    let read = async {
        for (i, tag) in b"TDETDC".iter().enumerate() {
            assert_eq!(reader.read_u8().await.unwrap(), *tag);
            if i == 1 {
                cancel::request(key);
            }
            let n = reader.read_u32().await.unwrap();
            let mut body = vec![0; n as usize - 4];
            reader.read_exact(&mut body).await.unwrap();
            if *tag == b'D' {
                // The buffered second row (3) must not leak into the next response.
                assert_eq!(&body[6..], if i == 1 { b"1" } else { b"2" });
            }
            if *tag == b'E' {
                assert!(body.windows(6).any(|s| s == b"C57014"));
            }
        }
    };
    crate::protocol::within(
        std::time::Duration::from_secs(5),
        "mid-frame cancellation",
        async { tokio::join!(write, read) },
    )
    .await;
}

#[cfg(test)]
mod pressure;
