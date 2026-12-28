use base64::{Engine, engine::general_purpose::STANDARD};
use pgwire::api::auth::sasl::scram::{ScramSecret, gen_salted_password};
use std::{
    fs,
    path::Path,
    process::{Command, Output, Stdio},
};
pub fn registry(root: &Path, password: &str, cluster: u64) {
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
    let verifier = format!(
        "SCRAM-SHA-256$4096:{}${}:{}",
        STANDARD.encode(salt),
        STANDARD.encode(stored_key),
        STANDARD.encode(server_key)
    );
    let roles = format!(
        "VEDB-SQL-1 {cluster}\n7 app {verifier}\n8 reader {verifier}\n9 manager {verifier} admin\n"
    );
    fs::write(root.join("new"), roles).unwrap();
    fs::rename(root.join("new"), root.join("roles")).unwrap();
}

pub fn client(root: &Path, port: u16, password: &str) -> Command {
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

pub fn sql(cmd: &mut Command, query: &str) -> Output {
    cmd.args(["-c", query]).output().unwrap()
}

pub fn certificate(root: &Path) {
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
}
