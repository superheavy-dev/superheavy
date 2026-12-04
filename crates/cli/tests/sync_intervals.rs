#![cfg(unix)]

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::process::Command;

#[test]
fn an_interval_that_is_not_utf8_stops_plan_and_run_naming_the_variable() {
    let dir = tempfile::tempdir().unwrap();
    let plan = dir.path().join("plan.json");
    let root = dir.path().join("mirror");
    for name in [
        "SUPERHEAVY_POLL_EVERY_SECONDS",
        "SUPERHEAVY_CENSUS_EVERY_SECONDS",
    ] {
        for args in [
            vec![
                OsStr::new("plan"),
                OsStr::new("--credit-price"),
                OsStr::new("3"),
                OsStr::new("--plan"),
                plan.as_os_str(),
            ],
            vec![
                OsStr::new("run"),
                OsStr::new("--root"),
                root.as_os_str(),
                OsStr::new("--plan"),
                plan.as_os_str(),
            ],
        ] {
            let output = Command::new(env!("CARGO_BIN_EXE_superheavy"))
                .arg("sync")
                .args(&args)
                .env_clear()
                .env(name, OsStr::from_bytes(b"\xff"))
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success(), "{name} {args:?}: {stderr}");
            assert!(
                stderr.starts_with(&format!("error: {name} must be a whole number")),
                "{name} {args:?}: {stderr}"
            );
        }
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}
