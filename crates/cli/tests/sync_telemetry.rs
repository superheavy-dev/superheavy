//! The sync daemon's telemetry from the outside: a FIFO where its settings live neither blocks
//! `superheavy serve --role sync` nor sends anything.
#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn collector() -> (String, Arc<Mutex<usize>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!(
        "http://{}/v1/batch",
        listener.local_addr().expect("address")
    );
    let requests = Arc::new(Mutex::new(0));
    let record = Arc::clone(&requests);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut line = String::new();
            let _ = BufReader::new(stream).read_line(&mut line);
            *record.lock().expect("record") += 1;
        }
    });
    (url, requests)
}

#[test]
fn a_fifo_at_a_settings_path_neither_blocks_nor_sends() {
    let dir = tempfile::tempdir().expect("dir");
    let work_dir = dir.path().join("worker");
    std::fs::create_dir_all(&work_dir).expect("work_dir");
    let made = Command::new("mkfifo")
        .arg(work_dir.join("telemetry.toml"))
        .status()
        .expect("mkfifo");
    assert!(made.success());
    std::fs::create_dir_all(dir.path().join("store")).expect("store");
    std::fs::write(
        dir.path().join("superheavy.toml"),
        "[copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n\
         [sync]\ndatabases = [\"SALES\"]\nmax_usd_per_day = 5.0\ncredit_price = 3.0\n\
         account = \"acme\"\nuser = \"SYNC\"\nrole = \"SYNC\"\nwarehouse = \"WH\"\n\
         database = \"SUPERHEAVY\"\nschema = \"SYNC\"\nprivate_key_path = \"missing.p8\"\n",
    )
    .expect("config");
    let (url, requests) = collector();
    let mut child = Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .args(["serve", "--role", "sync", "superheavy.toml"])
        .env_clear()
        .env("SUPERHEAVY_TELEMETRY_ENDPOINT", &url)
        .current_dir(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("superheavy runs");
    let deadline = Instant::now() + Duration::from_secs(10);
    while child.try_wait().expect("wait").is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("serve --role sync waited on the FIFO");
        }
        thread::sleep(Duration::from_millis(20));
    }
    thread::sleep(Duration::from_secs(2));
    assert_eq!(*requests.lock().expect("requests"), 0);
}
