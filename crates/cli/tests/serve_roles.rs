use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};

const SNOWFLAKE: &str = "listen = \"127.0.0.1:0\"\nsnowflake = \"https://acme.snowflakecomputing.com\"\naudit_log = \"audit.jsonl\"\n[clients]\nallow = [\"127.0.0.1/32\"]\n";

const COPY_AND_PGWIRE: &str = "[copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n[pgwire]\nlisten = \"127.0.0.1:0\"\n";

fn command(home: &Path, args: &[&str]) -> Command {
    std::fs::create_dir_all(home.join("store")).expect("store");
    let mut command = Command::new(env!("CARGO_BIN_EXE_superheavy"));
    command
        .arg("serve")
        .args(args)
        .arg(home.join("superheavy.toml"))
        .current_dir(home)
        .env_clear()
        .env("PATH", std::env::var("PATH").expect("PATH is set"))
        .env("HOME", home)
        .env("SUPERHEAVY_TELEMETRY", "off");
    command
}

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn first_lines(home: &Path, config: &str, args: &[&str], count: usize) -> Vec<String> {
    std::fs::write(home.join("superheavy.toml"), config).expect("config");
    let mut child = command(home, args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("superheavy starts");
    let stdout = child.stdout.take().expect("stdout");
    let _running = Running(child);
    BufReader::new(stdout)
        .lines()
        .take(count)
        .map(|line| line.expect("stdout"))
        .collect()
}

fn refused(home: &Path, config: &str, args: &[&str]) -> Output {
    std::fs::write(home.join("superheavy.toml"), config).expect("config");
    command(home, args).output().expect("superheavy runs")
}

#[test]
fn one_process_runs_every_configured_server_unless_a_role_picks_one() {
    let dir = tempfile::tempdir().expect("dir");
    let both = format!("{SNOWFLAKE}{COPY_AND_PGWIRE}");
    let lines = first_lines(dir.path(), &both, &[], 2);
    assert!(
        lines[0].starts_with("superheavy listening on "),
        "{lines:?}"
    );
    assert!(lines[1].starts_with("postgres listening on "), "{lines:?}");

    let lines = first_lines(dir.path(), &both, &["--role", "pgwire"], 1);
    assert!(lines[0].starts_with("postgres listening on "), "{lines:?}");

    let lines = first_lines(dir.path(), COPY_AND_PGWIRE, &[], 1);
    assert!(lines[0].starts_with("postgres listening on "), "{lines:?}");
}

#[test]
fn a_role_the_file_does_not_configure_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    for (config, role, reason) in [
        (COPY_AND_PGWIRE, "serve", "--role serve needs listen"),
        (SNOWFLAKE, "pgwire", "--role pgwire needs [pgwire]"),
    ] {
        let output = refused(dir.path(), config, &["--role", role]);
        assert_eq!(output.status.code(), Some(1), "{role}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(reason), "{role}: {stderr}");
    }
}

#[test]
fn a_postgres_listener_off_loopback_without_tls_and_tenancy_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let exposed = COPY_AND_PGWIRE.replace(
        "[pgwire]\nlisten = \"127.0.0.1:0\"",
        "[pgwire]\nlisten = \"0.0.0.0:0\"",
    );
    let output = refused(dir.path(), &exposed, &[]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("[tls] and [pgwire.tenancy]"), "{stderr}");
}
