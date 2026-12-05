//! The estimate binary's telemetry, end to end: what it sends, and that every opt-out sends
//! nothing and an unreachable collector costs the command nothing.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

const SENTINELS: [&str; 6] = [
    "acmesentinel-prod7",
    "SENTINEL_USER",
    "SENTINEL_ROLE",
    "SENTINEL_WH",
    "sentinel-key.p8",
    "sentinel-home",
];

/// A collector that records the body of every POST and answers 204.
fn collector() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!(
        "http://{}/v1/batch",
        listener.local_addr().expect("address")
    );
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&bodies);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut length = 0;
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|n| n > 2) {
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap_or(0);
                }
                line.clear();
            }
            let mut body = vec![0; length];
            let _ = reader.read_exact(&mut body);
            record
                .lock()
                .expect("record")
                .push(String::from_utf8_lossy(&body).into_owned());
            let mut stream = stream;
            let _ = stream.write_all(b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n");
        }
    });
    (url, bodies)
}

/// A collector that accepts connections and never answers.
fn black_hole() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!(
        "http://{}/v1/batch",
        listener.local_addr().expect("address")
    );
    thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming().flatten() {
            held.push(stream);
        }
    });
    url
}

struct Home(PathBuf);

impl Home {
    /// A home directory where the notice was already shown, unless FRESH.
    fn new(name: &str, fresh: bool) -> Home {
        let dir = std::env::temp_dir().join(format!("sentinel-home-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join(".config/superheavy")).expect("home");
        if !fresh {
            std::fs::write(
                dir.join(".config/superheavy/telemetry.toml"),
                "install_id = \"9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4\"\nnotice_shown = true\n",
            )
            .expect("settings");
        }
        Home(dir)
    }

    fn settings(&self) -> PathBuf {
        self.0.join(".config/superheavy/telemetry.toml")
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn estimate(home: &Path, endpoint: &str, extra: &[(&str, &str)], args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_superheavy"));
    command
        .arg("estimate")
        .env_clear()
        .env("HOME", home)
        .env("SNOWFLAKE_HOME", home)
        .env("SUPERHEAVY_TELEMETRY_ENDPOINT", endpoint)
        .env("SNOWFLAKE_ACCOUNT", SENTINELS[0])
        .env("SNOWFLAKE_USER", SENTINELS[1])
        .env("SNOWFLAKE_ROLE", SENTINELS[2])
        .env("SNOWFLAKE_WAREHOUSE", SENTINELS[3])
        .env("SNOWFLAKE_PRIVATE_KEY_PATH", home.join(SENTINELS[4]))
        .current_dir(home)
        .args(args);
    command.envs(extra.iter().copied());
    command.output().expect("the estimate runs")
}

fn wait_for(bodies: &Mutex<Vec<String>>, count: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if bodies.lock().expect("bodies").len() >= count {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    bodies.lock().expect("bodies").clone()
}

fn quiet_for(bodies: &Mutex<Vec<String>>) -> Vec<String> {
    thread::sleep(Duration::from_secs(2));
    bodies.lock().expect("bodies").clone()
}

#[test]
fn a_failed_run_sends_one_batch_with_kinds_and_counts_and_no_names() {
    let home = Home::new("failed", false);
    let (url, bodies) = collector();
    let output = estimate(&home.0, &url, &[], &["--days", "7", "--json", "--yes"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("Superheavy sends"), "{stderr}");

    let bodies = wait_for(&bodies, 1);
    assert_eq!(bodies.len(), 1, "{bodies:?}");
    let body = &bodies[0];
    for sentinel in SENTINELS {
        assert!(!body.contains(sentinel), "{sentinel} was sent: {body}");
    }
    let batch: Value = serde_json::from_str(body).expect("json");
    superheavy_telemetry::validate(&batch).expect("the batch matches the schema");
    assert_eq!(batch["install_id"], "9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4");
    assert_eq!(batch["product"], "estimate");
    let event = &batch["events"][0];
    assert_eq!(event["event"], "command");
    assert_eq!(event["command"], "estimate");
    assert_eq!(event["flags"], serde_json::json!(["days", "json", "yes"]));
    assert_eq!(event["days"], 7);
    assert_eq!(event["exit"], "failed");
    assert_eq!(event["error_kind"], "key");

    let history = home.0.join(".config/superheavy/telemetry-sent.jsonl");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !history.exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    let sent = std::fs::read_to_string(history).expect("the sent batch is kept for telemetry show");
    assert_eq!(sent.trim(), body.as_str());
}

#[test]
fn every_opt_out_sends_nothing() {
    let (url, bodies) = collector();
    for (label, extra, disabled) in [
        (
            "SUPERHEAVY_TELEMETRY=off",
            vec![("SUPERHEAVY_TELEMETRY", "off")],
            false,
        ),
        ("DO_NOT_TRACK=1", vec![("DO_NOT_TRACK", "1")], false),
        ("DO_NOT_TRACK=off", vec![("DO_NOT_TRACK", "off")], false),
        ("CI=true", vec![("CI", "true")], false),
        ("CI=0", vec![("CI", "0")], false),
        (
            "GITHUB_ACTIONS=true",
            vec![("GITHUB_ACTIONS", "true")],
            false,
        ),
        ("enabled = false", vec![], true),
    ] {
        let home = Home::new("opt-out", false);
        if disabled {
            let status = Command::new(env!("CARGO_BIN_EXE_superheavy"))
                .env_clear()
                .env("HOME", &home.0)
                .args(["telemetry", "disable"])
                .output()
                .expect("telemetry disable runs");
            assert!(status.status.success());
            assert!(
                String::from_utf8_lossy(&status.stdout).starts_with("Telemetry is off"),
                "{status:?}"
            );
        }
        let output = estimate(&home.0, &url, &extra, &["--yes"]);
        assert!(!output.status.success(), "{label}");
        assert!(
            !String::from_utf8_lossy(&output.stderr).contains("Superheavy sends"),
            "{label} printed the notice"
        );
        assert_eq!(
            quiet_for(&bodies),
            Vec::<String>::new(),
            "{label} sent a batch"
        );
        assert!(
            !home
                .0
                .join(".config/superheavy/telemetry-sent.jsonl")
                .exists(),
            "{label}"
        );
    }
}

#[test]
fn the_sender_keeps_every_number_exact_on_the_wire_and_in_history() {
    let fixture = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../collector/test/fixtures/accepted.json"),
    )
    .expect("accepted fixture");
    let literal = "0.9999999999999999";
    let batch = fixture.replace(
        "\"savings_high_pct\": 33.3",
        &format!("\"savings_high_pct\": {literal}"),
    );
    assert_ne!(batch, fixture);
    let (url, bodies) = collector();
    let home = Home::new("exact-numbers", false);
    let mut sender = Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .env_clear()
        .env("HOME", &home.0)
        .env("SUPERHEAVY_TELEMETRY_SEND", &url)
        .arg("--superheavy-telemetry-send")
        .stdin(std::process::Stdio::piped())
        .spawn()
        .expect("the sender runs");
    sender
        .stdin
        .take()
        .expect("stdin")
        .write_all(batch.as_bytes())
        .expect("write the batch");
    assert!(sender.wait().expect("the sender exits").success());
    let expected = format!("\"savings_high_pct\":{literal},");
    let sent = wait_for(&bodies, 1);
    assert_eq!(sent.len(), 1);
    assert!(sent[0].contains(&expected), "{}", sent[0]);
    let history = std::fs::read_to_string(home.0.join(".config/superheavy/telemetry-sent.jsonl"))
        .expect("history");
    assert!(history.contains(&expected), "{history}");
}

#[cfg(unix)]
#[test]
fn an_opt_out_value_that_is_not_unicode_still_opts_out() {
    use std::os::unix::ffi::OsStrExt;
    let (url, bodies) = collector();
    for (name, value) in [
        ("DO_NOT_TRACK", &b"\xff"[..]),
        ("CI", &b"\xff"[..]),
        ("NO_OPT_OUT", &b"1"[..]),
    ] {
        let home = Home::new(&format!("not-unicode-{name}"), false);
        let output = Command::new(env!("CARGO_BIN_EXE_superheavy"))
            .env_clear()
            .env("HOME", &home.0)
            .env("SUPERHEAVY_TELEMETRY_ENDPOINT", &url)
            .env(name, std::ffi::OsStr::from_bytes(value))
            .current_dir(&home.0)
            .args(["estimate", "--show-sql"])
            .output()
            .expect("the estimate runs");
        assert!(output.status.success(), "{name}");
        if name == "NO_OPT_OUT" {
            assert_eq!(
                wait_for(&bodies, 1).len(),
                1,
                "the control run sent nothing"
            );
        } else {
            assert_eq!(
                quiet_for(&bodies),
                Vec::<String>::new(),
                "{name} sent a batch"
            );
        }
    }
}

#[test]
fn the_first_run_prints_the_notice_to_stderr_only_and_sends_nothing() {
    let home = Home::new("first", true);
    let (url, bodies) = collector();
    let first = estimate(&home.0, &url, &[], &["--show-sql"]);
    assert!(first.status.success());
    let stdout = String::from_utf8_lossy(&first.stdout);
    let stderr = String::from_utf8_lossy(&first.stderr);
    assert!(stdout.starts_with("-- "), "{stdout}");
    assert!(
        !stdout.contains("Superheavy sends"),
        "the notice went to stdout"
    );
    assert!(
        stderr.contains("Superheavy sends anonymous usage data"),
        "{stderr}"
    );
    assert!(stderr.contains("telemetry disable"), "{stderr}");
    assert_eq!(
        quiet_for(&bodies),
        Vec::<String>::new(),
        "the notice run sent a batch"
    );
    assert!(home.settings().exists());

    let second = estimate(&home.0, &url, &[], &["--show-sql"]);
    assert!(!String::from_utf8_lossy(&second.stderr).contains("Superheavy sends"));
    assert_eq!(second.stdout, first.stdout);
    let bodies = wait_for(&bodies, 1);
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].contains("\"show_sql\""), "{}", bodies[0]);
}

#[test]
fn the_debug_variable_prints_the_batch_and_sends_nothing() {
    let home = Home::new("debug", false);
    let (url, bodies) = collector();
    let output = estimate(
        &home.0,
        &url,
        &[("SUPERHEAVY_TELEMETRY_DEBUG", "1")],
        &["--show-sql"],
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let line = stderr
        .lines()
        .find_map(|l| l.strip_prefix("telemetry (not sent): "))
        .unwrap_or_else(|| panic!("no batch printed: {stderr}"));
    let batch: Value = serde_json::from_str(line).expect("json");
    assert_eq!(batch["events"][0]["flags"], serde_json::json!(["show_sql"]));
    assert_eq!(quiet_for(&bodies), Vec::<String>::new());
}

#[test]
fn an_unreachable_collector_neither_fails_nor_slows_the_command() {
    let home = Home::new("unreachable", false);
    let run = |endpoint: &str, extra: &[(&str, &str)]| {
        let started = Instant::now();
        let output = estimate(&home.0, endpoint, extra, &["--show-sql"]);
        (output, started.elapsed())
    };
    let (baseline, baseline_time) = run(
        "http://127.0.0.1:9/v1/batch",
        &[("SUPERHEAVY_TELEMETRY", "off")],
    );
    assert!(baseline.status.success());
    for endpoint in [
        black_hole(),
        "http://127.0.0.1:9/v1/batch".to_string(),
        "https://telemetry.invalid/v1/batch".to_string(),
    ] {
        let (output, elapsed) = run(&endpoint, &[]);
        assert_eq!(output.status.code(), baseline.status.code(), "{endpoint}");
        assert_eq!(output.stdout, baseline.stdout, "{endpoint}");
        assert!(
            elapsed < baseline_time + Duration::from_millis(1500),
            "{endpoint}: {elapsed:?} against {baseline_time:?} with telemetry off"
        );
    }
    thread::sleep(Duration::from_secs(4));
    assert!(
        !home
            .0
            .join(".config/superheavy/telemetry-sent.jsonl")
            .exists(),
        "a batch no collector accepted is listed as sent"
    );
}

#[cfg(unix)]
#[test]
fn an_argument_that_is_not_utf_8_still_runs_the_command() {
    use std::os::unix::ffi::OsStrExt;
    let home = Home::new("not-utf-8", false);
    let (url, bodies) = collector();
    let mut command = Command::new(env!("CARGO_BIN_EXE_superheavy"));
    command
        .arg("estimate")
        .env_clear()
        .env("HOME", &home.0)
        .env("SUPERHEAVY_TELEMETRY_ENDPOINT", &url)
        .current_dir(&home.0)
        .arg("--show-sql")
        .arg("--out")
        .arg(std::ffi::OsStr::from_bytes(b"x\xff"));
    let output = command.output().expect("the estimate runs");
    assert!(output.status.success(), "{output:?}");
    assert!(!output.stdout.is_empty());
    assert_eq!(wait_for(&bodies, 1).len(), 1);
}

#[test]
fn telemetry_status_reports_the_state_and_its_reason() {
    let home = Home::new("status", false);
    let status = |extra: &[(&str, &str)]| {
        let output = Command::new(env!("CARGO_BIN_EXE_superheavy"))
            .env_clear()
            .env("HOME", &home.0)
            .envs(extra.iter().copied())
            .args(["telemetry", "status"])
            .output()
            .expect("telemetry status runs");
        assert!(output.status.success());
        String::from_utf8(output.stdout).expect("utf-8")
    };
    let on = status(&[]);
    assert!(on.starts_with("Telemetry is on (the default)."), "{on}");
    assert!(
        on.contains("Install id: 9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4"),
        "{on}"
    );
    let off = status(&[("DO_NOT_TRACK", "1")]);
    assert!(
        off.starts_with("Telemetry is off (DO_NOT_TRACK is set)."),
        "{off}"
    );
}
