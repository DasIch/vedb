use crate::*;
use std::{net::Ipv4Addr, time::Duration};

fn voters() -> (tempfile::TempDir, [std::path::PathBuf; 3], Vec<Shared>) {
    // Keep each port reserved until its voter binds. Another process can
    // still win the close/bind race, so retry only that setup failure.
    let mut retries = 3;
    'setup: loop {
        let temp = tempfile::tempdir().unwrap();
        let reserved: [_; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
        let ports = reserved.each_ref().map(|l| l.local_addr().unwrap().port());
        let paths: [_; 3] = std::array::from_fn(|i| temp.path().join(i.to_string()));
        let mut nodes = Vec::new();
        for (i, listener) in reserved.into_iter().enumerate() {
            drop(listener);
            match vedb::Cluster::open(&paths[i], i as u64 + 1, ports, None, 42, true) {
                Ok(cluster) => nodes.push(Arc::new(Server::Cluster(cluster))),
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && retries > 0 => {
                    retries -= 1;
                    continue 'setup;
                }
                Err(e) => panic!("starting voter {}: {e}", i + 1),
            }
        }
        return (temp, paths, nodes);
    }
}

#[tokio::test]
async fn pgoutput_replica_rejects_streaming_login() {
    let (temp, _, nodes) = voters();
    let replica = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            for node in &nodes {
                let Server::Cluster(cluster) = &**node else {
                    unreachable!()
                };
                if cluster
                    .admit_async(true, vedb::DatabaseId::default())
                    .await
                    .is_some()
                {
                    return node.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    auth::tests::check_replica(temp.path(), replica).await;
}

#[tokio::test]
async fn operator_socket_transfers_between_live_voters() {
    let (_temp, paths, nodes) = voters();
    let database = vedb::DatabaseId::default();
    let check = async {
        let (old, mut idle) = 'election: loop {
            for (i, db) in nodes.iter().enumerate() {
                let Server::Cluster(cluster) = &**db else {
                    unreachable!()
                };
                if let Some(mut session) = cluster.admit_async(false, database).await
                    && db.execute_in(&mut session, "select 1").await.is_ok()
                {
                    break 'election (i, session);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let next = (old + 1) % 3;
        let Server::Cluster(target) = &*nodes[next] else {
            unreachable!()
        };
        let mut replica = loop {
            if let Some(session) = target.admit_async(true, database).await {
                break session;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let reader = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let control = run_listeners(
            nodes[old].clone(),
            listener,
            Some(reader),
            &paths[old],
            Some("1".into()),
            None,
        );
        let operator = async {
            while !paths[old].join("admin/transfer").exists() {
                tokio::task::yield_now().await;
            }
            assert!(transfer::request(&paths[old], 0).await.is_err());
            transfer::request(&paths[old], next as u64 + 1)
                .await
                .unwrap();
            assert_eq!(
                nodes[old]
                    .execute_in(&mut idle, "select 1")
                    .await
                    .err()
                    .unwrap()
                    .code,
                "08006"
            );
            let mut primary = target.admit_async(false, database).await.unwrap();
            nodes[next]
                .execute_in(&mut primary, "create table t(v int)")
                .await
                .unwrap();
            assert_eq!(
                nodes[next]
                    .execute_in(&mut replica, "insert into t values(9)")
                    .await
                    .err()
                    .unwrap()
                    .code,
                "25006"
            );
        };
        tokio::select! {
            result = control => panic!("listener exited: {result:?}"),
            () = operator => {}
        }
    };
    tokio::time::timeout(Duration::from_secs(12), check)
        .await
        .unwrap();
}
