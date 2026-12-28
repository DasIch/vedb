#[test]
#[ignore = "requires psql and python3"]
fn transfer_under_load() {
    assert!(
        std::process::Command::new("python3")
            .arg("tests/election.py")
            .env("VEDB_BIN", env!("CARGO_BIN_EXE_vedb"))
            .env("VEDB_TEST_TRANSFER_ONLY", "1")
            .status()
            .unwrap()
            .success()
    );
}
