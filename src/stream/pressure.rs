use super::*;

async fn frame(reader: &mut tokio::io::DuplexStream, expected: u8) -> Vec<u8> {
    assert_eq!(reader.read_u8().await.unwrap(), expected);
    let len = reader.read_u32().await.unwrap();
    assert!((4..=8192).contains(&len));
    let mut body = vec![0; len as usize - 4];
    reader.read_exact(&mut body).await.unwrap();
    body
}

// Schedule by protocol frame, never by wall time. One byte of capacity
// forces the writer to park inside a row until the consumer resumes.
async fn schedule(sql: &str, completed: usize, disconnect: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut local = Database::open(dir.path()).unwrap();
    local.execute("create table t(v text)").unwrap();
    local.execute("create table hot(v int)").unwrap();
    local.execute("begin").unwrap();
    for i in 0..144 {
        local
            .execute(&format!(
                "insert into t values('{i:03}{}')",
                "a".repeat(1024)
            ))
            .unwrap();
    }
    local.execute("commit").unwrap();
    let bytes = local.execute(sql).unwrap().workspace_bytes();
    assert!(bytes > 0);
    let pool = Arc::new(tokio::sync::Semaphore::new(bytes as usize));
    let db = Arc::new(Server::Local(Arc::new(Mutex::new(local))));
    let (backend, key) = cancel::Backend::register().unwrap();
    let (mut writer, mut reader) = tokio::io::duplex(1);
    let write = async {
        query(
            &mut writer,
            sql,
            db.clone(),
            &mut Session::default(),
            backend.begin(),
            &mut locks::Locks::new(locks::Manager::default(), backend.pid()),
            &pool,
        )
        .await
    };
    let read = async {
        frame(&mut reader, b'T').await;
        for _ in 0..completed {
            frame(&mut reader, b'D').await;
        }
        assert_eq!(reader.read_u8().await.unwrap(), b'D');
        assert_eq!(pool.available_permits(), 0);
        let contender = db.execute_in(&mut Session::default(), sql).await.unwrap();
        assert_eq!(
            extended::workspace_credit(&pool, &contender)
                .unwrap_err()
                .code,
            "53300"
        );
        drop(contender);
        db.execute_in(&mut Session::default(), "insert into hot values(1)")
            .await
            .unwrap();
        if disconnect {
            drop(reader);
            return;
        }
        cancel::request(key);
        let len = reader.read_u32().await.unwrap();
        assert!((4..=8192).contains(&len));
        reader
            .read_exact(&mut vec![0; len as usize - 4])
            .await
            .unwrap();
        assert!(
            frame(&mut reader, b'E')
                .await
                .windows(6)
                .any(|s| s == b"C57014")
        );
    };
    let (result, ()) = tokio::join!(write, read);
    if disconnect {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    } else {
        result.unwrap();
    }
    assert_eq!(pool.available_permits(), bytes as usize);
    let retry = db.execute_in(&mut Session::default(), sql).await.unwrap();
    assert!(extended::workspace_credit(&pool, &retry).unwrap().is_some());
}

#[tokio::test]
async fn workspace_pressure() {
    for sql in [
        "select v from t order by v",
        "select v,count(*) from t group by v",
    ] {
        for completed in [0, 17] {
            for disconnect in [false, true] {
                crate::protocol::within(
                    std::time::Duration::from_secs(30),
                    format!("pressure {sql}, completed={completed}, disconnect={disconnect}"),
                    schedule(sql, completed, disconnect),
                )
                .await;
            }
        }
    }
}
