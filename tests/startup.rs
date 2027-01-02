use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn server_command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vedb"));
    for (key, _) in std::env::vars_os() {
        if key.as_encoded_bytes().starts_with(b"VEDB_") {
            cmd.env_remove(key);
        }
    }
    cmd
}

#[test]
fn invalid_configuration_stops_startup() {
    for (settings, expected) in [
        (vec![], "SQL authentication requires"),
        (
            vec![("VEDB_SQL_AUTH", "cert"), ("VEDB_SQL_CLIENT_CA", "ca.crt")],
            "SQL authentication requires",
        ),
        (
            vec![
                ("VEDB_SQL_AUTH", "password"),
                ("VEDB_SQL_CLIENT_CA", "ca.crt"),
            ],
            "invalid VEDB_SQL_AUTH",
        ),
        (vec![("VEDB_SQL_AUTH", "cert")], "invalid VEDB_SQL_AUTH"),
        (
            vec![("VEDB_SQL_CLIENT_CA", "ca.crt")],
            "invalid VEDB_SQL_AUTH",
        ),
        (vec![("VEDB_SQL_AUTH", "trust")], "invalid VEDB_SQL_AUTH"),
        (
            vec![("VEDB_SQL_AUTH", "password")],
            "SQL authentication requires",
        ),
        (
            vec![("VEDB_SQL_AUTH", "scram-sha-256")],
            "SQL authentication requires",
        ),
        (
            vec![("VEDB_FOREGROUND_BYTES", "1Mb")],
            "invalid VEDB_FOREGROUND_BYTES",
        ),
        (
            vec![("VEDB_SPILL_BYTES", "1Mb")],
            "invalid VEDB_SPILL_BYTES",
        ),
        (
            vec![("VEDB_SPILL_BYTES", "18446744073709551615")],
            "VEDB_SPILL_BYTES too large",
        ),
        (vec![("VEDB_TRANSFER", "1")], "expected VEDB_TRANSFER"),
        (vec![("VEDB_HEAP_BYTES", "1KiB")], "VEDB_HEAP_BYTES"),
        (
            vec![("VEDB_HEAP_BYTES", "4KiB"), ("VEDB_DIRTY_BYTES", "8KiB")],
            "VEDB_DIRTY_BYTES",
        ),
        (vec![("VEDB_REPLICA_PORT", "0")], "requires cluster mode"),
        (vec![("VEDB_SQL_HOST", "0.0.0.0")], "limited to loopback"),
        (
            vec![("VEDB_SQL_CERT", "server.crt")],
            "SQL authentication requires",
        ),
        (
            vec![("VEDB_NODE_ID", "1"), ("VEDB_PEERS", "1001,1002")],
            "expected three VEDB_PEERS ports",
        ),
        (
            vec![
                ("VEDB_NODE_ID", "1"),
                ("VEDB_PEERS", "1001,1002,1003"),
                ("VEDB_CLUSTER_ID", "42"),
                ("VEDB_BOOTSTRAP", "yes"),
            ],
            "expected VEDB_BOOTSTRAP=0 or 1",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        if settings.is_empty() {
            std::fs::create_dir(dir.path().join("vedb-data")).unwrap();
            std::fs::write(dir.path().join("vedb-data/sql-auth-required"), "").unwrap();
        }
        let mut child = server_command()
            .current_dir(dir.path())
            .env("VEDB_PORT", "0")
            .envs(settings)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("server did not reject {expected}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains(expected),
            "{error}"
        );
    }
}

#[cfg(unix)]
#[path = "fixtures/sql_auth.rs"]
#[expect(
    dead_code,
    reason = "startup bounds the psql process instead of calling fixtures::sql"
)]
mod fixtures;

#[cfg(unix)]
#[test]
fn configured_sql_method_controls_the_tls_login() {
    struct Guard(std::process::Child);
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    for method in ["password", "scram-sha-256"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fixtures::certificate(root);
        fixtures::registry(root, "valid", 0);
        let log = root.join("startup.log");
        let mut server = Guard(
            server_command()
                .current_dir(root)
                .env("VEDB_PORT", "0")
                .env("VEDB_SQL_AUTH", method)
                .env("VEDB_SQL_CERT", "server.crt")
                .env("VEDB_SQL_KEY", "server.key")
                .env("VEDB_SQL_ROLES", "roles")
                .stdout(std::fs::File::create(&log).unwrap())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        let port = loop {
            let output = std::fs::read_to_string(&log).unwrap();
            if let Some(address) = output
                .strip_suffix('\n')
                .and_then(|line| line.strip_prefix("Listening on "))
            {
                break address.parse::<std::net::SocketAddr>().unwrap().port();
            }
            assert!(
                server.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
                "{output}"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        let mut client = fixtures::client(root, port, "valid");
        client
            .env_remove("PGHOSTADDR")
            .env_remove("PGSERVICE")
            .env("PGREQUIREAUTH", method);
        if method == "password" {
            client.env("PGCHANNELBINDING", "disable");
        }
        let stdout = root.join("psql.out");
        let stderr = root.join("psql.err");
        let mut probe = Guard(
            client
                .args(["-c", "SELECT 1"])
                .stdin(Stdio::null())
                .stdout(std::fs::File::create(&stdout).unwrap())
                .stderr(std::fs::File::create(&stderr).unwrap())
                .spawn()
                .unwrap(),
        );
        while probe.0.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "psql timed out with {method}");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            probe.0.wait().unwrap().success(),
            "{}",
            std::fs::read_to_string(stderr).unwrap()
        );
        assert_eq!(std::fs::read(stdout).unwrap(), b"1\n");
        assert!(
            Command::new("kill")
                .args(["-INT", &server.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        while server.0.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(server.0.wait().unwrap().success());
    }
}
