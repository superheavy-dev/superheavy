//! superheavy front-door's fallback counts from the outside: what its stop report carries, and
//! that an opt-out or a query it refuses before forwarding adds nothing.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// The file size limit of a front door whose audit log is full, in the blocks of `ulimit -f`,
/// which are 512 or 1024 bytes depending on the shell.
const AUDIT_BLOCKS: u64 = 2048;

#[derive(Default)]
struct Seen {
    statements: Vec<String>,
    batches: Vec<Value>,
}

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
    let path = first.split(' ').nth(1).unwrap_or_default().to_owned();
    (path, body)
}

fn respond(mut stream: TcpStream, status: &str, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(body);
}

/// A stand-in for both Snowflake and the telemetry collector.
fn upstream() -> (SocketAddr, Arc<Mutex<Seen>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    let seen = Arc::new(Mutex::new(Seen::default()));
    let record = Arc::clone(&seen);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let (path, body) = read_request(&stream);
            let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            if path == "/v1/batch" {
                record.lock().expect("seen").batches.push(body);
                respond(stream, "204 No Content", b"");
                continue;
            }
            let data = if path.starts_with("/session/v1/login-request") {
                json!({
                    "token": "token-1", "masterToken": "master-1", "sessionId": 41,
                    "parameters": [],
                    "sessionInfo": {"databaseName": "DB", "schemaName": "PUBLIC",
                        "warehouseName": "WH", "roleName": "ANALYST"},
                })
            } else {
                if let Some(sql) = body["sqlText"].as_str() {
                    record.lock().expect("seen").statements.push(sql.to_owned());
                }
                json!({
                    "queryId": "q", "rowtype": [], "rowset": [], "queryResultFormat": "json",
                    "finalDatabaseName": "DB", "finalSchemaName": "PUBLIC",
                    "finalWarehouseName": "WH", "finalRoleName": "ANALYST",
                })
            };
            let answer = json!({"success": true, "code": null, "data": data});
            respond(stream, "200 OK", answer.to_string().as_bytes());
        }
    });
    (addr, seen)
}

fn post(addr: &str, path: &str, body: &Value, token: bool) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    let body = body.to_string();
    let auth = if token {
        "authorization: Snowflake Token=\"token-1\"\r\n"
    } else {
        ""
    };
    let request = format!(
        "POST {path} HTTP/1.1\r\nhost: {addr}\r\ncontent-type: application/json\r\n{auth}content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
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

struct Door {
    child: Child,
    addr: String,
}

impl Drop for Door {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Door {
    fn start(home: &Path, upstream: SocketAddr, extra: &[(&str, &str)], limited: bool) -> Door {
        Door::start_with(home, upstream, extra, limited, true, "")
    }

    fn start_with(
        home: &Path,
        upstream: SocketAddr,
        extra: &[(&str, &str)],
        limited: bool,
        with_home: bool,
        top: &str,
    ) -> Door {
        let config = home.join("superheavy.toml");
        std::fs::create_dir_all(home.join("store")).expect("store");
        std::fs::create_dir_all(home.join("worker")).expect("worker");
        std::fs::write(
            &config,
            format!(
                "{top}bypass = true\nlisten = \"127.0.0.1:0\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"audit.jsonl\"\n\
                 [clients]\nallow = [\"127.0.0.1/32\"]\n\
                 [copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n"
            ),
        )
        .expect("config");
        let binary = env!("CARGO_BIN_EXE_superheavy");
        let mut command = if limited {
            let mut shell = Command::new("sh");
            shell.args([
                "-c",
                "trap '' XFSZ; ulimit -f \"$1\"; shift; exec \"$@\"",
                "sh",
                &AUDIT_BLOCKS.to_string(),
                binary,
            ]);
            shell
        } else {
            Command::new(binary)
        };
        command
            .arg("serve")
            .arg(&config)
            .current_dir(home)
            .env_clear()
            .env("PATH", std::env::var("PATH").expect("PATH is set"))
            .envs(with_home.then_some(("HOME", home)))
            .env(
                "SUPERHEAVY_TELEMETRY_ENDPOINT",
                format!("http://{upstream}/v1/batch"),
            )
            .envs(extra.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = command.spawn().expect("superheavy starts");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("stdout"))
            .read_line(&mut line)
            .expect("listening line");
        let addr = line
            .trim()
            .strip_prefix("superheavy listening on ")
            .unwrap_or_else(|| panic!("{line}"))
            .to_owned();
        let door = Door { child, addr };
        let (status, _) = post(
            &door.addr,
            "/session/v1/login-request",
            &json!({"data": {"LOGIN_NAME": "ALICE", "ACCOUNT_NAME": "ACME"}}),
            false,
        );
        assert_eq!(status, 200);
        door
    }

    fn query(&self, sql: &str) -> (u16, Value) {
        post(
            &self.addr,
            "/queries/v1/query-request",
            &json!({"sqlText": sql}),
            true,
        )
    }

    fn stop(mut self) {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .expect("kill")
                .success()
        );
        let status = self.child.wait().expect("wait");
        assert!(status.success(), "{status:?}");
    }
}

fn home() -> tempfile::TempDir {
    let home = tempfile::tempdir().expect("home");
    std::fs::create_dir_all(home.path().join(".config/superheavy")).expect("settings dir");
    std::fs::write(
        home.path().join(".config/superheavy/telemetry.toml"),
        "install_id = \"9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4\"\nnotice_shown = true\n",
    )
    .expect("settings");
    home
}

fn batches_after(seen: &Mutex<Seen>, wait: Duration) -> Vec<Value> {
    batches_when(seen, 1, wait)
}

fn batches_when(seen: &Mutex<Seen>, count: usize, wait: Duration) -> Vec<Value> {
    let deadline = Instant::now() + wait;
    while seen.lock().expect("seen").batches.len() < count && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    seen.lock().expect("seen").batches.clone()
}

#[test]
fn a_stopping_front_door_reports_its_fallbacks_and_an_opt_out_sends_nothing() {
    let (addr, seen) = upstream();
    for (name, value) in [("DO_NOT_TRACK", "1"), ("SUPERHEAVY_TELEMETRY", "off")] {
        let home = home();
        let door = Door::start(home.path(), addr, &[(name, value)], false);
        assert_eq!(door.query("select ssn from acme_secret.orders").0, 200);
        door.stop();
    }
    assert!(batches_after(&seen, Duration::from_secs(2)).is_empty());

    let home = home();
    let door = Door::start(home.path(), addr, &[], false);
    assert_eq!(door.query("select ssn from acme_secret.orders").0, 200);
    door.stop();
    let batches = batches_after(&seen, Duration::from_secs(10));
    assert_eq!(batches.len(), 1, "{batches:?}");
    assert_eq!(batches[0]["product"], "serve");
    let event = &batches[0]["events"][0];
    assert_eq!(event["event"], "serve_statements");
    assert_eq!((&event["served"], &event["live"]), (&json!(0), &json!(1)));
    assert_eq!(event["fallbacks"], json!({"bypass": 1}));
    assert!(
        !batches[0]
            .to_string()
            .to_ascii_lowercase()
            .contains("acme_secret")
    );
}

#[test]
fn telemetry_false_in_the_configuration_sends_nothing() {
    let (addr, seen) = upstream();
    let home = home();
    let door = Door::start_with(home.path(), addr, &[], false, true, "telemetry = false\n");
    assert_eq!(door.query("select 1").0, 200);
    door.stop();
    assert!(batches_after(&seen, Duration::from_secs(3)).is_empty());

    let door = Door::start_with(home.path(), addr, &[], false, true, "telemetry = true\n");
    assert_eq!(door.query("select 1").0, 200);
    door.stop();
    assert_eq!(batches_after(&seen, Duration::from_secs(10)).len(), 1);
}

#[test]
fn a_query_refused_before_it_is_forwarded_is_not_counted() {
    let (addr, seen) = upstream();
    let home = home();
    let door = Door::start(home.path(), addr, &[], true);
    assert_eq!(door.query("select 1").0, 200);
    std::fs::OpenOptions::new()
        .write(true)
        .open(home.path().join("audit.jsonl"))
        .expect("audit log")
        .set_len(AUDIT_BLOCKS * 1024)
        .expect("fill the audit log");
    let mut refused = None;
    for _ in 0..3 {
        let (status, body) = door.query("select 1");
        if status == 503 {
            refused = Some(body);
            break;
        }
    }
    assert_eq!(refused.expect("the audit log refuses")["code"], "390503");
    let forwarded = seen.lock().expect("seen").statements.len();
    door.stop();
    let batches = batches_after(&seen, Duration::from_secs(10));
    assert_eq!(batches.len(), 1, "{batches:?}");
    assert!(forwarded >= 1);
    assert_eq!(
        batches[0]["events"][0]["live"],
        json!(forwarded),
        "{batches:?}"
    );
}

#[test]
fn a_front_door_without_a_home_directory_keeps_its_install_id_in_the_mirror_work_dir() {
    let (addr, seen) = upstream();
    let dir = tempfile::tempdir().expect("dir");
    let door = Door::start_with(dir.path(), addr, &[], false, false, "");
    assert_eq!(door.query("select 1").0, 200);
    door.stop();
    assert!(batches_after(&seen, Duration::from_secs(2)).is_empty());
    let kept = std::fs::read_to_string(dir.path().join("worker/telemetry.toml"))
        .expect("the work dir keeps the settings");
    for _ in 0..2 {
        let door = Door::start_with(dir.path(), addr, &[], false, false, "");
        assert_eq!(door.query("select 1").0, 200);
        door.stop();
    }
    let batches = batches_when(&seen, 2, Duration::from_secs(10));
    assert_eq!(batches.len(), 2, "{batches:?}");
    assert_eq!(batches[0]["install_id"], batches[1]["install_id"]);
    let install_id = batches[0]["install_id"].as_str().expect("install id");
    assert!(kept.contains(install_id), "{kept}");
}
