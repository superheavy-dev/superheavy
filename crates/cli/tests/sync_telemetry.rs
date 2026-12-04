//! superheavy sync's telemetry from the outside: one batch per command, nothing when opted out.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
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
