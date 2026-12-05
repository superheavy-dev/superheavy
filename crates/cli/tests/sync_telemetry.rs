//! superheavy sync's telemetry from the outside: one batch per command, nothing when opted out.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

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

fn sync(home: &std::path::Path, url: &str, extra: &[(&str, &str)], args: &[&str]) {
    let output = Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .arg("sync")
        .env_clear()
        .env("HOME", home)
        .env("SUPERHEAVY_TELEMETRY_ENDPOINT", url)
        .env("SNOWFLAKE_ACCOUNT", "acmesentinel-prod7")
        .envs(extra.iter().copied())
        .current_dir(home)
        .args(args)
        .output()
        .expect("superheavy sync runs");
    assert!(!output.status.success());
}

#[test]
fn a_command_sends_one_batch_and_an_opt_out_sends_none() {
    let home = tempfile::tempdir().expect("home");
    std::fs::create_dir_all(home.path().join(".config/superheavy")).expect("settings dir");
    std::fs::write(
        home.path().join(".config/superheavy/telemetry.toml"),
        "install_id = \"9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4\"\nnotice_shown = true\n",
    )
    .expect("settings");
    let (url, bodies) = collector();

    sync(
        home.path(),
        &url,
        &[("DO_NOT_TRACK", "1")],
        &["plan", "--days", "3"],
    );
    sync(
        home.path(),
        &url,
        &[("SUPERHEAVY_TELEMETRY", "off")],
        &["plan", "--days", "3"],
    );
    thread::sleep(Duration::from_secs(2));
    assert!(bodies.lock().expect("bodies").is_empty());

    sync(
        home.path(),
        &url,
        &[],
        &["plan", "--days", "3", "--include", "ACME.SECRET.ORDERS"],
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while bodies.lock().expect("bodies").is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    let bodies = bodies.lock().expect("bodies").clone();
    assert_eq!(bodies.len(), 1);
    assert!(
        !bodies[0].contains("ACME") && !bodies[0].contains("acmesentinel"),
        "{}",
        bodies[0]
    );
    let batch: Value = serde_json::from_str(&bodies[0]).expect("json");
    superheavy_telemetry::validate(&batch).expect("schema");
    assert_eq!(batch["product"], "sync");
    let event = &batch["events"][0];
    assert_eq!(event["command"], "sync_plan");
    assert_eq!(event["exit"], "usage_error");
    assert_eq!(event["flags"], serde_json::json!(["days", "include"]));
}

const ROOT_ID: &str = "4f0c2a51-8e7d-4c3b-9a1f-2d6e5b7c8a90";

fn sync_run(home: Option<&Path>, root: &Path, url: &str, extra: &[(&str, &str)]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_superheavy"));
    command
        .args(["sync", "run", "--root"])
        .arg(root)
        .env_clear()
        .env("SUPERHEAVY_TELEMETRY_ENDPOINT", url)
        .envs(extra.iter().copied())
        .current_dir(root.parent().expect("parent"));
    if let Some(home) = home {
        command.env("HOME", home);
    }
    let output = command.output().expect("superheavy sync run runs");
    assert!(!output.status.success());
    output
}

fn wait_for(bodies: &Mutex<Vec<String>>, count: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while bodies.lock().expect("bodies").len() < count && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    bodies.lock().expect("bodies").clone()
}

fn install_id(body: &str) -> String {
    let batch: Value = serde_json::from_str(body).expect("json");
    superheavy_telemetry::validate(&batch).expect("schema");
    assert_eq!(batch["events"][0]["command"], "sync_run");
    batch["install_id"]
        .as_str()
        .expect("install id")
        .to_string()
}

#[test]
fn sync_run_keeps_one_install_id_in_its_root_without_a_home_directory() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().join("mirror");
    let (url, bodies) = collector();

    let missing = sync_run(None, &root, &url, &[]);
    assert!(!String::from_utf8_lossy(&missing.stderr).contains("Nothing is sent"));
    assert!(!root.exists());
    std::fs::create_dir_all(&root).expect("root");

    let first = sync_run(None, &root, &url, &[]);
    let stderr = String::from_utf8_lossy(&first.stderr);
    assert!(stderr.contains("Nothing is sent from this run"), "{stderr}");
    let kept = std::fs::read_to_string(root.join("telemetry.toml")).expect("root settings");
    thread::sleep(Duration::from_secs(2));
    assert!(bodies.lock().expect("bodies").is_empty());

    sync_run(None, &root, &url, &[]);
    let sent = wait_for(&bodies, 1);
    assert_eq!(sent.len(), 1);
    let id = install_id(&sent[0]);
    assert!(kept.contains(&id), "{kept} does not hold {id}");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !root.join("telemetry-sent.jsonl").exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    assert!(root.join("telemetry-sent.jsonl").exists());

    let home = dir.path().join("fresh-home");
    std::fs::create_dir_all(&home).expect("home");
    sync_run(Some(&home), &root, &url, &[]);
    let sent = wait_for(&bodies, 2);
    assert_eq!(sent.len(), 2);
    assert_eq!(install_id(&sent[1]), id);
    assert!(!home.join(".config/superheavy/telemetry.toml").exists());

    std::fs::write(
        root.join("telemetry.toml"),
        format!("enabled = false\n{kept}"),
    )
    .expect("off");
    sync_run(None, &root, &url, &[]);
    thread::sleep(Duration::from_secs(2));
    assert_eq!(bodies.lock().expect("bodies").len(), 2);
}

#[test]
fn sync_run_in_a_new_root_reuses_the_install_id_of_a_user_who_saw_the_notice() {
    let home = tempfile::tempdir().expect("home");
    std::fs::create_dir_all(home.path().join(".config/superheavy")).expect("settings dir");
    std::fs::write(
        home.path().join(".config/superheavy/telemetry.toml"),
        format!("install_id = \"{ROOT_ID}\"\nnotice_shown = true\n"),
    )
    .expect("settings");
    let root = home.path().join("mirror");
    std::fs::create_dir_all(&root).expect("root");
    let (url, bodies) = collector();
    let output = sync_run(Some(home.path()), &root, &url, &[]);
    assert!(!String::from_utf8_lossy(&output.stderr).contains("Nothing is sent"));
    let sent = wait_for(&bodies, 1);
    assert_eq!(sent.len(), 1);
    assert_eq!(install_id(&sent[0]), ROOT_ID);
    let kept = std::fs::read_to_string(root.join("telemetry.toml")).expect("root settings");
    assert!(kept.contains(ROOT_ID), "{kept}");
}

/// A collector that accepts connections, counts them and never answers.
fn black_hole() -> (String, Arc<Mutex<usize>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!(
        "http://{}/v1/batch",
        listener.local_addr().expect("address")
    );
    let accepted = Arc::new(Mutex::new(0));
    let count = Arc::clone(&accepted);
    thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming().flatten() {
            *count.lock().expect("count") += 1;
            held.push(stream);
        }
    });
    (url, accepted)
}

#[test]
fn sync_run_ends_without_waiting_for_a_collector_that_never_answers() {
    let dir = tempfile::tempdir().expect("dir");
    let root = dir.path().join("mirror");
    std::fs::create_dir_all(&root).expect("root");
    std::fs::write(
        root.join("telemetry.toml"),
        format!("install_id = \"{ROOT_ID}\"\nnotice_shown = true\n"),
    )
    .expect("root settings");
    let run = |url: &str, extra: &[(&str, &str)]| {
        let started = Instant::now();
        let output = sync_run(None, &root, url, extra);
        (output, started.elapsed())
    };
    let (baseline, baseline_time) = run(
        "http://127.0.0.1:9/v1/batch",
        &[("SUPERHEAVY_TELEMETRY", "off")],
    );
    let (hole, accepted) = black_hole();
    for url in [
        hole,
        "http://127.0.0.1:9/v1/batch".to_string(),
        "https://telemetry.invalid/v1/batch".to_string(),
        "https://superheavy-telemetry-test.local/v1/batch".to_string(),
    ] {
        let (output, elapsed) = run(&url, &[]);
        assert_eq!(output.status.code(), baseline.status.code(), "{url}");
        assert!(
            elapsed < baseline_time + Duration::from_millis(1500),
            "{url}: {elapsed:?} against {baseline_time:?} with telemetry off"
        );
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while *accepted.lock().expect("count") == 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        *accepted.lock().expect("count"),
        1,
        "the batch never reached the collector that holds it"
    );
}

#[cfg(unix)]
#[test]
fn a_fifo_at_a_settings_path_neither_blocks_nor_sends() {
    let dir = tempfile::tempdir().expect("dir");
    let home = dir.path().join("home");
    let settings = home.join(".config/superheavy/telemetry.toml");
    std::fs::create_dir_all(settings.parent().expect("parent")).expect("settings dir");
    let root = dir.path().join("mirror");
    std::fs::create_dir_all(&root).expect("root");
    for fifo in [&settings, &root.join("telemetry.toml")] {
        let made = Command::new("mkfifo").arg(fifo).status().expect("mkfifo");
        assert!(made.success());
    }
    let (url, bodies) = collector();
    let finish = |mut child: std::process::Child, what: &str| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while child.try_wait().expect("wait").is_none() {
            if Instant::now() > deadline {
                let _ = child.kill();
                panic!("{what} waited on the FIFO");
            }
            thread::sleep(Duration::from_millis(20));
        }
    };
    let spawn = |args: &[&str], home: Option<&Path>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_superheavy"));
        command
            .args(args)
            .env_clear()
            .env("SUPERHEAVY_TELEMETRY_ENDPOINT", &url)
            .current_dir(dir.path())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        if let Some(home) = home {
            command.env("HOME", home);
        }
        command.spawn().expect("superheavy runs")
    };
    finish(
        spawn(&["sync", "plan", "--days", "3"], Some(&home)),
        "sync plan",
    );
    finish(
        spawn(&["telemetry", "status"], Some(&home)),
        "telemetry status",
    );
    let root_arg = root.to_str().expect("utf-8");
    finish(
        spawn(&["sync", "run", "--root", root_arg], None),
        "sync run",
    );
    thread::sleep(Duration::from_secs(2));
    assert!(bodies.lock().expect("bodies").is_empty());
}
