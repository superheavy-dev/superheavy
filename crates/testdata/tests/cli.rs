#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::process::Command;

fn run_snowflake(key_mode: u32) -> String {
    let dir = std::env::temp_dir().join(format!(
        "superheavy-cli-test-{}-{key_mode:o}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let key = dir.join("key.p8");
    std::fs::write(&key, "not a key").unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(key_mode)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_superheavy-testdata"))
        .arg("snowflake")
        .env_clear()
        .env("SNOWFLAKE_PRIVATE_KEY_PATH", &key)
        .output()
        .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(!output.status.success());
    String::from_utf8(output.stderr).unwrap()
}

#[test]
fn refuses_a_key_file_others_can_read_before_reading_other_settings() {
    let stderr = run_snowflake(0o644);
    assert!(stderr.contains("readable by other users"), "{stderr}");
}

#[test]
fn parses_an_owner_only_key_before_reading_other_settings() {
    let stderr = run_snowflake(0o600);
    assert!(!stderr.contains("readable by other users"), "{stderr}");
    assert!(!stderr.contains("is not set"), "{stderr}");
}
