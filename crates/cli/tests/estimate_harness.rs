//! Runs the Python harnesses in this directory against the built binary. They need only the
//! Python standard library and no network or Snowflake account.

use std::process::Command;

fn run(script: &str) {
    let path = format!("{}/tests/{script}", env!("CARGO_MANIFEST_DIR"));
    let output = match Command::new("python3")
        .arg(&path)
        .arg(env!("CARGO_BIN_EXE_superheavy"))
        .arg("estimate")
        .output()
    {
        Ok(output) => output,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("python3 not found; skipping {script}");
            return;
        }
        Err(e) => panic!("{script}: {e}"),
    };
    assert!(
        output.status.success(),
        "{script}\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn the_newest_eight_hours_are_always_left_out() {
    run("lookback_sql.py");
}

#[cfg(unix)]
#[test]
fn unattended_runs_never_wait_for_a_browser() {
    run("unattended.py");
}

#[test]
fn a_resize_inside_one_busy_stretch_stays_visible() {
    run("busy_sql.py");
}
