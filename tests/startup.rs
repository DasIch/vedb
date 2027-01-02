use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn invalid_configuration_stops_startup() {
    for (settings, expected) in [
        (vec![], "SQL authentication requires"),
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
        let mut server = Command::new(env!("CARGO_BIN_EXE_vedb"));
        for (key, _) in std::env::vars_os() {
            if key.as_encoded_bytes().starts_with(b"VEDB_") {
                server.env_remove(key);
            }
        }
        let mut child = server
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
