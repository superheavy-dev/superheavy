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
        (SNOWFLAKE, "sync", "--role sync needs [sync]"),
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

const SYNC: &str = "[sync]\ndatabases = [\"SALES\"]\nmax_usd_per_day = 5.0\ncredit_price = 3.0\naccount = \"acme\"\nuser = \"SYNC\"\nrole = \"SYNC\"\nwarehouse = \"WH\"\ndatabase = \"SUPERHEAVY\"\nschema = \"SYNC\"\nprivate_key_path = \"missing.p8\"\n";

const COPY: &str = "[copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n";

#[test]
fn a_sync_only_file_runs_sync_without_listen_snowflake_audit_log_or_clients() {
    let dir = tempfile::tempdir().expect("dir");
    let config = format!("{COPY}{SYNC}");
    for args in [
        &[][..],
        &["--role", "sync"],
        &["--dry-run"],
        &["--role", "sync", "--dry-run"],
    ] {
        let output = refused(dir.path(), &config, args);
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("missing.p8"), "{args:?}: {stderr}");
        assert!(!stderr.contains("nothing to run"), "{args:?}: {stderr}");
    }
    assert!(!dir.path().join("store").join("state").exists());
}

#[cfg(unix)]
#[test]
fn a_bad_sync_section_or_interval_is_refused_before_anything_starts() {
    let dir = tempfile::tempdir().expect("dir");
    for (config, args, reason) in [
        (
            format!(
                "{COPY}{}",
                SYNC.replace("databases = [\"SALES\"]", "databases = [\"SALES.PUBLIC\"]")
            ),
            &[][..],
            "[sync] databases: SALES.PUBLIC is not a database name",
        ),
        (
            format!(
                "{COPY}{}",
                SYNC.replace("max_usd_per_day = 5.0", "max_usd_per_day = 0.0")
            ),
            &[],
            "[sync] max_usd_per_day must be a positive number",
        ),
        (SYNC.to_string(), &["--role", "sync"], "[sync] needs [copy]"),
        (
            format!("{COPY}{SYNC}unknown = 1\n"),
            &[],
            "unknown field `unknown`",
        ),
        (
            format!("{SNOWFLAKE}{COPY}"),
            &["--dry-run"],
            "--dry-run needs [sync]",
        ),
        (
            format!("{SNOWFLAKE}{COPY}{SYNC}"),
            &["--role", "serve", "--dry-run"],
            "--dry-run previews [sync]",
        ),
    ] {
        let output = refused(dir.path(), &config, args);
        assert_eq!(output.status.code(), Some(1), "{reason}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(reason), "{reason}: {stderr}");
    }
    std::fs::write(dir.path().join("superheavy.toml"), format!("{COPY}{SYNC}")).expect("config");
    for (name, value) in [
        (
            "SUPERHEAVY_POLL_EVERY_SECONDS",
            std::os::unix::ffi::OsStrExt::from_bytes(&b"\xff"[..]),
        ),
        (
            "SUPERHEAVY_REPLAN_EVERY_SECONDS",
            std::ffi::OsStr::new("1.5"),
        ),
    ] {
        let output = command(dir.path(), &["--role", "sync"])
            .env(name, value)
            .output()
            .expect("superheavy runs");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{name}: {stderr}");
        assert!(
            stderr.contains(&format!("{name} must be a whole number")),
            "{name}: {stderr}"
        );
    }
    assert!(!dir.path().join("worker").exists());
}

#[cfg(unix)]
#[test]
fn a_sync_that_fails_after_start_leaves_the_servers_running_and_starts_again() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().expect("dir");
    let key = dir.path().join("rsa_key.p8");
    let made = Command::new("openssl")
        .args([
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
            "-out",
        ])
        .arg(&key)
        .stderr(Stdio::null())
        .status()
        .expect("openssl runs");
    assert!(made.success());
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    let config = format!(
        "{SNOWFLAKE}{COPY}{}",
        SYNC.replace("missing.p8", "rsa_key.p8")
    );
    std::fs::write(dir.path().join("superheavy.toml"), config).expect("config");
    let mut child = command(dir.path(), &[])
        .env("HTTPS_PROXY", "http://127.0.0.1:1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("superheavy starts");
    let stdout = child.stdout.take().expect("stdout");
    let stderr = child.stderr.take().expect("stderr");
    let mut running = Running(child);
    let mut stdout = BufReader::new(stdout).lines();
    let listening = stdout.next().expect("a line").expect("stdout");
    assert!(
        listening.starts_with("superheavy listening on "),
        "{listening}"
    );
    let failed = BufReader::new(stderr)
        .lines()
        .map(|line| line.expect("stderr"))
        .find(|line| line.contains("starting sync again in 5 s"))
        .expect("sync fails and starts again");
    assert!(failed.starts_with("error: sync: "), "{failed}");
    assert!(running.0.try_wait().expect("wait").is_none());
    let address = listening
        .trim_start_matches("superheavy listening on ")
        .split_whitespace()
        .next()
        .expect("address")
        .to_string();
    std::net::TcpStream::connect(&address).expect("the server still accepts connections");
    let terminated = Command::new("kill")
        .args(["-TERM", &running.0.id().to_string()])
        .status()
        .expect("kill runs");
    assert!(terminated.success());
    let signalled = std::time::Instant::now();
    let status = loop {
        if let Some(status) = running.0.try_wait().expect("wait") {
            break status;
        }
        assert!(
            signalled.elapsed() < std::time::Duration::from_secs(5),
            "serve still ran 5 s after SIGTERM"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    assert!(status.success(), "{status}");
    assert!(std::net::TcpStream::connect(&address).is_err());
}

#[test]
fn a_serve_only_role_ignores_a_sync_section_it_does_not_run() {
    let dir = tempfile::tempdir().expect("dir");
    let config = format!(
        "{SNOWFLAKE}{COPY}{}",
        SYNC.replace("private_key_path = \"missing.p8\"\n", "")
    );
    let lines = first_lines(dir.path(), &config, &["--role", "serve"], 1);
    assert!(
        lines[0].starts_with("superheavy listening on "),
        "{lines:?}"
    );
}
