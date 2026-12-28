#[test]
#[ignore = "requires tests/archive.sh"]
fn offline_archive_replay() {
    assert!(
        std::process::Command::new("python3")
            .arg("tests/archive.py")
            .env("VEDB_BIN", env!("CARGO_BIN_EXE_vedb"))
            .status()
            .unwrap()
            .success()
    );
}
