#[test]
fn three_authenticated_voters_rotate_credentials_and_replace_a_member() {
    assert!(
        std::process::Command::new("python3")
            .arg("tests/peer_tls.py")
            .env("VEDB_BIN", env!("CARGO_BIN_EXE_vedb"))
            .status()
            .unwrap()
            .success()
    );
}
