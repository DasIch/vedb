//! Exercise both listeners with unmodified psql/libpq across an election.
#[path = "fixtures/sql_auth.rs"]
mod fixtures;
use fixtures::{certificate, client, registry, sql};
use std::{
    fs,
    net::TcpListener,
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn server(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vedb"));
    for (name, _) in std::env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"VEDB_") {
            cmd.env_remove(name);
        }
    }
    cmd.current_dir(root)
        .env("VEDB_PORT", "0")
        .env("VEDB_SQL_CERT", "server.crt")
        .env("VEDB_SQL_KEY", "server.key")
        .env("VEDB_SQL_ROLES", "roles");
    cmd
}

fn wait_for<T>(mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(result) = probe() {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for an authenticated SQL endpoint"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn authenticated_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    certificate(root);
    registry(root, "first", 42);
    let listeners: Vec<_> = (0..9)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let ports: Vec<_> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().port())
        .collect();
    drop(listeners);
    let start = |i: usize, bootstrap: bool| {
        let child = server(root)
            .env("VEDB_PORT", ports[i].to_string())
            .env("VEDB_REPLICA_PORT", ports[i + 3].to_string())
            .env("VEDB_NODE_ID", (i + 1).to_string())
            .env("VEDB_CLUSTER_ID", "42")
            .env("VEDB_TRANSFER", "1")
            .env("VEDB_BOOTSTRAP", u8::from(bootstrap).to_string())
            .env(
                "VEDB_PEERS",
                format!("{},{},{}", ports[6], ports[7], ports[8]),
            )
            .env("VEDB_DATA_DIR", root.join(i.to_string()))
            .spawn()
            .unwrap();
        Server(child)
    };
    let mut nodes: Vec<_> = (0..3).map(|i| Some(start(i, true))).collect();
    let accepts = |i: usize, password: &str| {
        let result = sql(&mut client(root, ports[i], password), "SELECT 1");
        result.status.success() && result.stdout == b"1\n"
    };
    let leader = wait_for(|| (0..3).find(|&i| accepts(i, "first")));
    let follower = wait_for(|| (0..3).find(|&i| accepts(i + 3, "first")));
    assert_ne!(leader, follower);
    assert!(!accepts(leader + 3, "first"));
    assert!(!accepts(follower, "first"));
    for i in [leader, follower + 3] {
        let run = || client(root, ports[i], "first");
        assert!(
            sql(
                run().env_remove("PGCHANNELBINDING").env_remove("PGSSLMODE"),
                "SELECT 1"
            )
            .status
            .success()
        );
        assert!(
            sql(run().env("PGCHANNELBINDING", "disable"), "SELECT 1")
                .status
                .success()
        );
        assert!(
            !sql(
                run()
                    .env("PGCHANNELBINDING", "disable")
                    .env("PGSSLMODE", "disable"),
                "SELECT 1"
            )
            .status
            .success()
        );
        assert!(
            !sql(run().args(["-U", "unknown"]), "SELECT 1")
                .status
                .success()
        );
        assert!(
            !sql(
                run().args(["-d", "dbname=postgres replication=database"]),
                "SELECT 1"
            )
            .status
            .success()
        );
        assert!(!accepts(i, "wrong"));
    }
    assert!(
        sql(
            &mut client(root, ports[leader], "first"),
            "CREATE TABLE t(v int)"
        )
        .status
        .success()
    );
    wait_for(|| {
        sql(
            &mut client(root, ports[follower + 3], "first"),
            "SELECT * FROM t",
        )
        .status
        .success()
        .then_some(())
    });
    let denied = sql(
        client(root, ports[follower + 3], "first").args(["-v", "VERBOSITY=verbose"]),
        "INSERT INTO t VALUES (1)",
    );
    assert!(!denied.status.success());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("25006"));
    let run_as = |i: usize, user: &str, password: &str, statement: &str| {
        sql(
            client(root, ports[i], password).args(["-U", user, "-v", "VERBOSITY=verbose"]),
            statement,
        )
    };
    let allowed = |i, user, password| {
        let output = run_as(i, user, password, "SELECT * FROM t");
        if !output.status.success() && !String::from_utf8_lossy(&output.stderr).contains("42501") {
            return None;
        }
        Some(output.status.success())
    };
    assert_eq!(allowed(leader, "reader", "first"), Some(false));
    assert!(
        run_as(leader, "app", "first", "GRANT SELECT ON t TO reader")
            .status
            .success()
    );
    wait_for(|| (allowed(follower + 3, "reader", "first") == Some(true)).then_some(()));
    assert!(
        run_as(leader, "app", "first", "REVOKE SELECT ON t FROM reader")
            .status
            .success()
    );
    wait_for(|| (allowed(follower + 3, "reader", "first") == Some(false)).then_some(()));
    assert!(
        run_as(leader, "manager", "first", "ALTER TABLE t OWNER TO reader")
            .status
            .success()
    );
    assert_eq!(allowed(leader, "app", "first"), Some(false));
    registry(root, "second", 42);
    for i in [leader, follower + 3] {
        assert!(!accepts(i, "first"));
        assert!(accepts(i, "second"));
    }
    registry(root, "second", 43);
    assert!(!accepts(leader, "second"));
    fs::write(root.join("roles"), "invalid").unwrap();
    assert!(!accepts(follower + 3, "second"));
    fs::remove_file(root.join("roles")).unwrap();
    assert!(!accepts(leader, "second"));
    registry(root, "second", 42);
    // Local control stays independent of SQL authentication. The promoted
    // voter and the old primary must both honor the rotated credential.
    let transfer = Command::new(env!("CARGO_BIN_EXE_vedb"))
        .arg("transfer-leadership")
        .arg(root.join(leader.to_string()))
        .arg((follower + 1).to_string())
        .output()
        .unwrap();
    assert!(transfer.status.success(), "{:?}", transfer.stderr);
    for i in [follower, leader + 3] {
        wait_for(|| accepts(i, "second").then_some(()));
        assert!(!accepts(i, "first"));
    }
    for i in [follower, leader + 3] {
        assert_eq!(allowed(i, "app", "second"), Some(false));
        assert_eq!(allowed(i, "reader", "second"), Some(true));
    }
    let leader = follower;
    drop(nodes[leader].take());
    let new = wait_for(|| (0..3).find(|&i| i != leader && accepts(i, "second")));
    assert!(!accepts(new, "first"));
    nodes[leader] = Some(start(leader, false));
    wait_for(|| accepts(leader + 3, "second").then_some(()));
    assert!(!accepts(leader + 3, "first"));
    for i in 0..3 {
        assert!(root.join(i.to_string()).join("sql-auth-required").exists());
    }
}
