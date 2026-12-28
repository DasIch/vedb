//! Exercise both listeners with unmodified psql/libpq across an election.
use base64::{Engine, engine::general_purpose::STANDARD};
use pgwire::api::auth::sasl::scram::{ScramSecret, gen_salted_password};
use std::{
    fs,
    net::TcpListener,
    path::Path,
    process::{Child, Command, Output, Stdio},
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

fn registry(root: &Path, password: &str, cluster: u64) {
    // Deterministic test salt. Operators provision PostgreSQL verifiers.
    let salt = vec![42; 16];
    let hash = gen_salted_password(password, &salt, 4096).unwrap();
    let ScramSecret::Verifier {
        salt,
        stored_key,
        server_key,
        ..
    } = ScramSecret::verifier_from_salted_password(salt, hash, 4096)
    else {
        unreachable!()
    };
    let roles = format!(
        "VEDB-SQL-1 {cluster}\n7 app SCRAM-SHA-256$4096:{}${}:{}\n",
        STANDARD.encode(salt),
        STANDARD.encode(stored_key),
        STANDARD.encode(server_key)
    );
    fs::write(root.join("new"), roles).unwrap();
    fs::rename(root.join("new"), root.join("roles")).unwrap();
}

fn client(root: &Path, port: u16, password: &str) -> Command {
    let mut cmd = Command::new("psql");
    cmd.args([
        "-XAtqw",
        "-v",
        "ON_ERROR_STOP=1",
        "-h",
        "127.0.0.1",
        "-p",
        &port.to_string(),
        "-U",
        "app",
        "-d",
        "postgres",
    ])
    .env("PGPASSWORD", password)
    .env("PGCONNECT_TIMEOUT", "3")
    .env("PGGSSENCMODE", "disable")
    .env("PGSSLROOTCERT", root.join("server.crt"))
    .env("PGSSLMODE", "verify-full")
    .env("PGCHANNELBINDING", "require");
    cmd
}

fn sql(cmd: &mut Command, query: &str) -> Output {
    cmd.args(["-c", query]).output().unwrap()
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
    assert!(
        Command::new("openssl")
            .current_dir(root)
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-keyout",
                "server.key",
                "-out",
                "server.crt"
            ])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    );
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
