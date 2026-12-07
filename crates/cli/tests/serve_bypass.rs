//! `bypass` in superheavy.toml switches a running `superheavy serve` with no restart and no
//! dropped connection.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

fn snowflake() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("address");
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().expect("clone"));
                while let Some((path, _, _)) = read_message(&mut reader) {
                    let data = if path.starts_with("/session/v1/login-request") {
                        json!({
                            "token": "token-1", "masterToken": "master-1", "sessionId": 41,
                            "parameters": [],
                            "sessionInfo": {"databaseName": "DB", "schemaName": "PUBLIC",
                                "warehouseName": "WH", "roleName": "ANALYST"},
                        })
                    } else {
                        json!({
                            "queryId": "q", "rowtype": [], "rowset": [], "queryResultFormat": "json",
                            "finalDatabaseName": "DB", "finalSchemaName": "PUBLIC",
                            "finalWarehouseName": "WH", "finalRoleName": "ANALYST",
                        })
                    };
                    let body = json!({"success": true, "code": null, "data": data}).to_string();
                    let head = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                        body.len()
                    );
                    let mut out = &stream;
                    if out.write_all(head.as_bytes()).is_err()
                        || out.write_all(body.as_bytes()).is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    addr
}

/// The request path or status code, the headers in lower case, and the body of one message.
type Message = (String, Vec<(String, String)>, Vec<u8>);

/// One HTTP/1.1 message from READER: its request path or status line, its headers in lower
/// case, and its body, read by content-length or chunked transfer coding.
fn read_message(reader: &mut impl BufRead) -> Option<Message> {
    let mut first = String::new();
    if reader.read_line(&mut first).ok()? == 0 {
        return None;
    }
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':')?;
        headers.push((name.to_ascii_lowercase(), value.trim().to_owned()));
    }
    let header = |name: &str| {
        headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    };
    let mut body = Vec::new();
    if header("transfer-encoding").is_some_and(|v| v.eq_ignore_ascii_case("chunked")) {
        loop {
            let mut size = String::new();
            reader.read_line(&mut size).ok()?;
            let size = usize::from_str_radix(size.trim(), 16).ok()?;
            let mut chunk = vec![0; size + 2];
            reader.read_exact(&mut chunk).ok()?;
            if size == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..size]);
        }
    } else if let Some(length) = header("content-length") {
        body = vec![0; length.parse().ok()?];
        reader.read_exact(&mut body).ok()?;
    }
    let first = first.split(' ').nth(1).unwrap_or_default().to_owned();
    Some((first, headers, body))
}

/// One keep-alive connection to the server, reused by every request.
struct Connection {
    addr: String,
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Connection {
    fn open(addr: &str) -> Self {
        let stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("timeout");
        let reader = BufReader::new(stream.try_clone().expect("clone"));
        let mut connection = Self {
            addr: addr.to_owned(),
            stream,
            reader,
        };
        let (status, _) = connection.post(
            "/session/v1/login-request",
            &json!({"data": {"LOGIN_NAME": "ALICE", "ACCOUNT_NAME": "ACME"}}),
        );
        assert_eq!(status, "200");
        connection
    }

    fn post(&mut self, path: &str, body: &Value) -> (String, Option<String>) {
        let body = body.to_string();
        let request = format!(
            "POST {path} HTTP/1.1\r\nhost: {}\r\ncontent-type: application/json\r\n\
             authorization: Snowflake Token=\"token-1\"\r\ncontent-length: {}\r\n\r\n{body}",
            self.addr,
            body.len()
        );
        (&self.stream)
            .write_all(request.as_bytes())
            .expect("the connection stays open");
        let (status, headers, _) =
            read_message(&mut self.reader).expect("the connection stays open and answers");
        let source = headers
            .into_iter()
            .find(|(n, _)| n == "x-superheavy-source")
            .map(|(_, v)| v);
        (status, source)
    }

    fn source(&mut self) -> Option<String> {
        let (status, source) = self.post(
            "/queries/v1/query-request",
            &json!({"sqlText": "select region, sum(amount) from orders group by region"}),
        );
        assert_eq!(status, "200");
        source
    }
}

struct Server {
    child: Child,
    lines: mpsc::Receiver<String>,
    errors: mpsc::Receiver<String>,
}

fn forward(output: impl std::io::Read + Send + 'static) -> mpsc::Receiver<String> {
    let (send, lines) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            let _ = send.send(line);
        }
    });
    lines
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn start(home: &Path, config: &Path) -> (Self, String) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_superheavy"))
            .arg("serve")
            .arg(config)
            .current_dir(home)
            .env_clear()
            .env("PATH", std::env::var("PATH").expect("PATH is set"))
            .env("HOME", home)
            .env("SUPERHEAVY_TELEMETRY", "off")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("superheavy starts");
        let lines = forward(child.stdout.take().expect("stdout"));
        let errors = forward(child.stderr.take().expect("stderr"));
        let server = Self {
            child,
            lines,
            errors,
        };
        let first = server.line();
        let addr = first
            .strip_prefix("superheavy listening on ")
            .unwrap_or_else(|| panic!("{first}"))
            .to_owned();
        (server, addr)
    }

    fn line(&self) -> String {
        self.lines
            .recv_timeout(Duration::from_secs(10))
            .expect("a line on stdout")
    }

    fn signal(&self, name: &str) {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args([name, &pid])
                .status()
                .expect("kill")
                .success()
        );
    }

    fn running(&mut self) -> bool {
        self.child.try_wait().expect("wait").is_none()
    }
}

fn bypassed(source: Option<&str>) -> bool {
    source == Some("live; reason=bypass")
}

fn until(within: Duration, mut done: impl FnMut() -> bool) -> Option<Duration> {
    let started = Instant::now();
    while started.elapsed() < within {
        if done() {
            return Some(started.elapsed());
        }
        thread::sleep(Duration::from_millis(50));
    }
    None
}

#[test]
fn bypass_in_the_configuration_switches_a_running_server_without_dropping_its_connections() {
    let dir = tempfile::tempdir().expect("dir");
    let home = dir.path();
    std::fs::create_dir_all(home.join("store")).expect("store");
    let upstream = snowflake();
    let config = home.join("superheavy.toml");
    let write = |bypass: &str| {
        let staged = home.join("superheavy.toml.new");
        std::fs::write(
            &staged,
            format!(
                "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"audit.jsonl\"\n\
                 {bypass}\n[clients]\nallow = [\"127.0.0.1/32\"]\n\
                 [copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n"
            ),
        )
        .expect("config");
        std::fs::rename(&staged, &config).expect("swap the config");
    };
    write("bypass = false");
    let (mut server, addr) = Server::start(home, &config);
    let mut connection = Connection::open(&addr);
    let before = connection.source();
    assert!(
        before.is_some() && !bypassed(before.as_deref()),
        "{before:?}"
    );

    write("bypass = true");
    assert_eq!(
        server.line(),
        "bypass on: every Snowflake query goes live to Snowflake"
    );
    let on = until(Duration::from_secs(3), || {
        bypassed(connection.source().as_deref())
    });
    assert!(on.is_some(), "the bypass did not reach the open connection");

    write("bypass = [unclosed");
    thread::sleep(Duration::from_millis(2500));
    assert!(bypassed(connection.source().as_deref()));

    write("");
    server.signal("-HUP");
    assert_eq!(
        server.line(),
        "bypass off: Superheavy answers eligible queries from the copy"
    );
    let after = connection.source();
    assert!(!bypassed(after.as_deref()), "{after:?}");

    write("bypass = true");
    server.signal("-HUP");
    assert_eq!(
        server.line(),
        "bypass on: every Snowflake query goes live to Snowflake"
    );
    assert!(bypassed(connection.source().as_deref()));
    assert!(server.running());
}

#[test]
fn a_server_started_with_the_bypass_on_says_so() {
    let dir = tempfile::tempdir().expect("dir");
    let home = dir.path();
    std::fs::create_dir_all(home.join("store")).expect("store");
    let upstream = snowflake();
    let config = home.join("superheavy.toml");
    std::fs::write(
        &config,
        format!(
            "bypass = true\nlisten = \"127.0.0.1:0\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"audit.jsonl\"\n\
             [clients]\nallow = [\"127.0.0.1/32\"]\n\
             [copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n"
        ),
    )
    .expect("config");
    let (server, addr) = Server::start(home, &config);
    assert_eq!(
        server.line(),
        "bypass on: every Snowflake query goes live to Snowflake"
    );
    assert!(bypassed(Connection::open(&addr).source().as_deref()));
}

fn body(upstream: SocketAddr, bypass: &str, extra: &str) -> String {
    format!(
        "{bypass}\nlisten = \"127.0.0.1:0\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"audit.jsonl\"\n\
         [clients]\nallow = [\"127.0.0.1/32\"]\n\
         [copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n{extra}"
    )
}

#[test]
fn an_empty_or_partly_written_configuration_leaves_the_bypass_on() {
    let dir = tempfile::tempdir().expect("dir");
    let home = dir.path();
    std::fs::create_dir_all(home.join("store")).expect("store");
    let upstream = snowflake();
    let config = home.join("superheavy.toml");
    let full = body(upstream, "bypass = true", "");
    std::fs::write(&config, &full).expect("config");
    let (server, addr) = Server::start(home, &config);
    assert_eq!(
        server.line(),
        "bypass on: every Snowflake query goes live to Snowflake"
    );
    let mut connection = Connection::open(&addr);
    assert!(bypassed(connection.source().as_deref()));

    let mut file = std::fs::File::create(&config).expect("truncate in place");
    thread::sleep(Duration::from_millis(1500));
    let flipped = server.lines.recv_timeout(Duration::from_millis(100)).ok();
    let during = connection.source();
    file.write_all(full.as_bytes()).expect("write");
    drop(file);

    let mid = body(upstream, "", "").replacen("[clients]", "bypass = true\n[clients]", 1);
    let cut = mid.find("bypass = true").expect("key");
    std::fs::write(&config, &mid).expect("bypass key mid-file");
    thread::sleep(Duration::from_millis(1500));
    while server.lines.try_recv().is_ok() {}
    assert!(
        bypassed(connection.source().as_deref()),
        "back on before the prefix case"
    );
    let mut file = std::fs::File::create(&config).expect("truncate in place");
    file.write_all(&mid.as_bytes()[..cut]).expect("first lines");
    file.flush().expect("flush");
    thread::sleep(Duration::from_millis(1500));
    let flipped_prefix = server.lines.recv_timeout(Duration::from_millis(100)).ok();
    let during_prefix = connection.source();
    file.write_all(&mid.as_bytes()[cut..]).expect("rest");
    drop(file);
    assert!(
        flipped.is_none() && bypassed(during.as_deref()),
        "an empty file turned the bypass off: {flipped:?} {during:?}"
    );
    assert!(
        flipped_prefix.is_none() && bypassed(during_prefix.as_deref()),
        "a partially written file turned the bypass off: {flipped_prefix:?} {during_prefix:?}"
    );
}

fn exits_within(child: &mut Child, within: Duration) -> Option<std::process::ExitStatus> {
    let started = Instant::now();
    while started.elapsed() < within {
        if let Some(status) = child.try_wait().expect("wait") {
            return Some(status);
        }
        thread::sleep(Duration::from_millis(100));
    }
    None
}

#[cfg(unix)]
#[test]
fn with_the_bypass_on_every_listener_starts_when_the_copy_cannot_be_read() {
    use std::io::Read;
    use std::os::unix::fs::PermissionsExt;
    let upstream = snowflake();
    for (name, extra) in [
        ("snowflake only", ""),
        ("with [pgwire]", "[pgwire]\nlisten = \"127.0.0.1:0\"\n"),
    ] {
        let dir = tempfile::tempdir().expect("dir");
        let home = dir.path();
        let store = home.join("store");
        std::fs::create_dir_all(&store).expect("store");
        std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o000)).unwrap();
        let config = home.join("superheavy.toml");
        std::fs::write(&config, body(upstream, "bypass = true", extra)).expect("config");
        let mut child = Command::new(env!("CARGO_BIN_EXE_superheavy"))
            .arg("serve")
            .arg(&config)
            .current_dir(home)
            .env_clear()
            .env("PATH", std::env::var("PATH").expect("PATH is set"))
            .env("HOME", home)
            .env("SUPERHEAVY_TELEMETRY", "off")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("superheavy starts");
        let status = exits_within(&mut child, Duration::from_secs(5));
        let _ = child.kill();
        let _ = child.wait();
        let mut out = String::new();
        let mut err = String::new();
        child.stdout.take().unwrap().read_to_string(&mut out).ok();
        child.stderr.take().unwrap().read_to_string(&mut err).ok();
        std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            status.is_none(),
            "{name}: the server exited with the bypass on: {err}"
        );
    }
}

#[test]
fn sighup_does_not_stop_a_postgres_only_process() {
    let dir = tempfile::tempdir().expect("dir");
    let home = dir.path();
    std::fs::create_dir_all(home.join("store")).expect("store");
    let config = home.join("superheavy.toml");
    std::fs::write(
        &config,
        "bypass = true\n[copy]\nsource = \"ACME\"\nstore = \"store\"\nwork_dir = \"worker\"\n[pgwire]\nlisten = \"127.0.0.1:0\"\n",
    )
    .expect("config");
    let mut child = Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .arg("serve")
        .arg(&config)
        .current_dir(home)
        .env_clear()
        .env("PATH", std::env::var("PATH").expect("PATH is set"))
        .env("HOME", home)
        .env("SUPERHEAVY_TELEMETRY", "off")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("superheavy starts");
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut first = String::new();
    stdout.read_line(&mut first).unwrap();
    assert!(first.starts_with("postgres listening on "), "{first}");
    for _ in 0..3 {
        assert!(
            Command::new("kill")
                .args(["-HUP", &child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        thread::sleep(Duration::from_millis(300));
    }
    let alive = child.try_wait().unwrap().is_none();
    let _ = child.kill();
    let _ = child.wait();
    assert!(alive, "SIGHUP killed a pgwire-only process");
}

#[test]
fn a_bypass_appended_inside_a_table_is_reported_and_changes_nothing() {
    let dir = tempfile::tempdir().expect("dir");
    let home = dir.path();
    std::fs::create_dir_all(home.join("store")).expect("store");
    let upstream = snowflake();
    let config = home.join("superheavy.toml");
    std::fs::write(&config, body(upstream, "", "")).expect("config");
    let (server, addr) = Server::start(home, &config);
    let mut connection = Connection::open(&addr);
    let mut text = std::fs::read_to_string(&config).unwrap();
    text.push_str("bypass = true\n");
    let staged = home.join("staged.toml");
    std::fs::write(&staged, &text).unwrap();
    std::fs::rename(&staged, &config).unwrap();
    server.signal("-HUP");
    let reported = server
        .errors
        .recv_timeout(Duration::from_secs(5))
        .expect("a line on stderr");
    assert!(reported.starts_with("bypass unchanged: "), "{reported}");
    assert!(reported.contains("bypass"), "{reported}");
    assert!(!bypassed(connection.source().as_deref()));
    assert!(server.lines.try_recv().is_err());
}
