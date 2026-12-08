//! superheavy front-door's dashboard from the outside: what `/api/status` counts once a driver
//! statement has gone through the front door, with a mirror and without one.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;

use serde_json::{Value, json};

fn read_request(stream: &TcpStream) -> (String, Vec<u8>) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    let mut first = String::new();
    let _ = reader.read_line(&mut first);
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
    (first.split(' ').nth(1).unwrap_or_default().to_owned(), body)
}

fn snowflake() -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    let statements = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&statements);
    thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let (path, body) = read_request(&stream);
            let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let data = if path.starts_with("/session/v1/login-request") {
                json!({
                    "token": "token-1", "masterToken": "master-1", "sessionId": 41,
                    "parameters": [],
                    "sessionInfo": {"databaseName": "DB", "schemaName": "PUBLIC",
                        "warehouseName": "WH", "roleName": "ANALYST"},
                })
            } else {
                if let Some(sql) = body["sqlText"].as_str() {
                    record.lock().expect("statements").push(sql.to_owned());
                }
                json!({
                    "queryId": "q", "rowtype": [], "rowset": [], "queryResultFormat": "json",
                    "finalDatabaseName": "DB", "finalSchemaName": "PUBLIC",
                    "finalWarehouseName": "WH", "finalRoleName": "ANALYST",
                })
            };
            let answer = json!({"success": true, "code": null, "data": data}).to_string();
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                    answer.len()
                )
                .as_bytes(),
            );
        }
    });
    (addr, statements)
}

fn exchange(addr: &str, request: &str) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream.write_all(request.as_bytes()).expect("write");
    let mut answer = String::new();
    let _ = stream.read_to_string(&mut answer);
    let status = answer
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = answer.split("\r\n\r\n").nth(1).unwrap_or_default();
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

fn post(addr: &str, path: &str, body: &Value) -> u16 {
    let body = body.to_string();
    exchange(
        addr,
        &format!(
            "POST {path} HTTP/1.1\r\nhost: {addr}\r\ncontent-type: application/json\r\nauthorization: Snowflake Token=\"token-1\"\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        ),
    )
    .0
}

const LOCAL_UI: &str = "listen = \"127.0.0.1:0\"\n";

struct Door(Child);

impl Drop for Door {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn status_after_one_query(home: &Path, mirror: bool, ui: &str) -> (Value, Vec<String>) {
    let (upstream, statements) = snowflake();
    let mut config = format!(
        "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"audit.jsonl\"\n\
         [clients]\nallow = [\"127.0.0.1/32\"]\n[ui]\n{ui}"
    );
    if mirror {
        std::fs::create_dir_all(home.join("store")).expect("store");
        std::fs::create_dir_all(home.join("worker")).expect("worker");
        config.insert_str(0, "bypass = true\n");
        config.push_str("[copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n");
    }
    std::fs::write(home.join("superheavy.toml"), config).expect("config");
    let mut child = Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .arg("serve")
        .arg(home.join("superheavy.toml"))
        .current_dir(home)
        .env_clear()
        .env("PATH", std::env::var("PATH").expect("PATH is set"))
        .env("HOME", home)
        .env("SUPERHEAVY_TELEMETRY", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("superheavy starts");
    let mut lines = BufReader::new(child.stdout.take().expect("stdout")).lines();
    let _door = Door(child);
    let mut line = || lines.next().expect("a line").expect("stdout");
    let (door, ui) = (line(), line());
    let door = door
        .strip_prefix("superheavy listening on ")
        .unwrap_or_else(|| panic!("{door}"))
        .to_owned();
    let ui = ui
        .strip_prefix("dashboard on http://")
        .unwrap_or_else(|| panic!("{ui}"))
        .to_owned();
    assert_eq!(
        post(
            &door,
            "/session/v1/login-request",
            &json!({"data": {"LOGIN_NAME": "ALICE", "ACCOUNT_NAME": "ACME"}})
        ),
        200
    );
    assert_eq!(
        post(
            &door,
            "/queries/v1/query-request",
            &json!({"sqlText": "SELECT 1"})
        ),
        200
    );
    let (code, status) = exchange(
        &ui,
        &format!("GET /api/status HTTP/1.1\r\nhost: {ui}\r\nconnection: close\r\n\r\n"),
    );
    assert_eq!(code, 200);
    let forwarded = statements.lock().expect("statements").clone();
    (status, forwarded)
}

#[test]
fn a_bypassed_mirror_counts_the_statement_it_sent_to_snowflake() {
    let home = tempfile::tempdir().expect("home");
    let (status, forwarded) = status_after_one_query(home.path(), true, LOCAL_UI);
    assert_eq!(forwarded, ["SELECT 1"]);
    assert_eq!(
        status["statements"],
        json!({"superheavy": 0, "snowflake": 1, "hit_rate": 0.0})
    );
    assert_eq!(
        status["fallbacks"],
        json!([{"reason": "bypass", "count": 1}])
    );
    assert_eq!(status["bypass"], json!(true));
}

#[test]
fn without_a_mirror_the_dashboard_shows_no_count_rather_than_zero() {
    let home = tempfile::tempdir().expect("home");
    let (status, forwarded) = status_after_one_query(home.path(), false, LOCAL_UI);
    assert_eq!(forwarded, ["SELECT 1"]);
    assert_eq!(status["statements"], Value::Null);
    assert_eq!(status["fallbacks"], Value::Null);
    assert_eq!(status["bypass"], Value::Null);
}

#[test]
fn a_dashboard_with_peers_counts_the_servers_its_dns_name_resolves_to() {
    let home = tempfile::tempdir().expect("home");
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("address")
        .port();
    let ui = format!("listen = \"127.0.0.1:{port}\"\npeers_dns = \"localhost:{port}\"\n");
    let (status, _) = status_after_one_query(home.path(), true, &ui);
    assert_eq!(status["servers"], json!({"reporting": 1, "total": 1}));
    assert_eq!(
        status["statements"],
        json!({"superheavy": 0, "snowflake": 1, "hit_rate": 0.0})
    );
}

#[test]
fn a_peers_dns_that_is_not_a_dns_name_and_port_stops_startup() {
    let home = tempfile::tempdir().expect("home");
    std::fs::write(
        home.path().join("superheavy.toml"),
        "listen = \"127.0.0.1:0\"\nsnowflake = \"http://127.0.0.1:9\"\naudit_log = \"audit.jsonl\"\n\
         [clients]\nallow = [\"127.0.0.1/32\"]\n[ui]\nlisten = \"127.0.0.1:0\"\n\
         peers_dns = \"http://169.254.169.254:80\"\n",
    )
    .expect("config");
    let output = Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .arg("serve")
        .arg(home.path().join("superheavy.toml"))
        .current_dir(home.path())
        .env_clear()
        .env("PATH", std::env::var("PATH").expect("PATH is set"))
        .env("HOME", home.path())
        .env("SUPERHEAVY_TELEMETRY", "off")
        .output()
        .expect("superheavy runs");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("peers_dns"), "{stderr}");
    assert!(
        String::from_utf8_lossy(&output.stdout).is_empty(),
        "nothing is served"
    );
}
