use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::thread;

use rsa::PrivateKey;
use rsa::pkcs8::{EncodePrivateKey, LineEnding};

/// An HTTP proxy that records the target of every CONNECT. With TUNNEL it connects the client
/// to the target; without, it refuses every tunnel.
fn proxy(tunnel: bool) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let record = Arc::clone(&record);
            thread::spawn(move || serve(client, tunnel, &record));
        }
    });
    (port, seen)
}

fn serve(client: TcpStream, tunnel: bool, record: &Mutex<Vec<String>>) {
    let mut reader = BufReader::new(client.try_clone().expect("clone"));
    let mut request = String::new();
    if reader.read_line(&mut request).is_err() {
        return;
    }
    let mut line = String::new();
    while reader.read_line(&mut line).is_ok_and(|n| n > 2) {
        line.clear();
    }
    let request = request.trim().to_string();
    record.lock().expect("record").push(request.clone());
    let mut client = client;
    let target = request
        .strip_prefix("CONNECT ")
        .and_then(|rest| rest.split_whitespace().next());
    let upstream = match (tunnel, target) {
        (true, Some(target)) => TcpStream::connect(target).ok(),
        _ => None,
    };
    let Some(upstream) = upstream else {
        let _ = client.write_all(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n");
        return;
    };
    let _ = client.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n");
    let (mut up_read, mut up_write) = (upstream.try_clone().expect("clone"), upstream);
    let mut client_write = client.try_clone().expect("clone");
    let buffered = reader.buffer().to_vec();
    let _ = up_write.write_all(&buffered);
    let mut client_read = reader.into_inner();
    let upload = thread::spawn(move || std::io::copy(&mut client_read, &mut up_write));
    let _ = std::io::copy(&mut up_read, &mut client_write);
    let _ = upload.join();
}

fn run(port: u16, env: &[(&str, String)], out: &Path) -> Output {
    let proxy = format!("http://127.0.0.1:{port}");
    let mut command = Command::new(env!("CARGO_BIN_EXE_superheavy"));
    command.env_clear().arg("estimate").arg("--out").arg(out);
    for name in [
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "ALL_PROXY",
        "https_proxy",
        "http_proxy",
        "all_proxy",
    ] {
        command.env(name, &proxy);
    }
    command.envs(env.iter().map(|(k, v)| (*k, v.as_str())));
    command.output().expect("the estimate runs")
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("superheavy-egress-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn key(dir: &Path) -> PathBuf {
    let key = dir.join("key.p8");
    let pem = PrivateKey::new(&mut rand::rng(), 2048)
        .expect("key")
        .to_pkcs8_pem(LineEnding::LF)
        .expect("pem");
    std::fs::write(&key, pem.as_bytes()).expect("write key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    }
    key
}

fn account_env(key: &Path) -> Vec<(&'static str, String)> {
    vec![
        ("SNOWFLAKE_ACCOUNT", "exampleorg-acct1".into()),
        ("SNOWFLAKE_USER", "ESTIMATE".into()),
        ("SNOWFLAKE_ROLE", "ESTIMATE".into()),
        ("SNOWFLAKE_WAREHOUSE", "ESTIMATE_WH".into()),
        ("SNOWFLAKE_PRIVATE_KEY_PATH", key.display().to_string()),
    ]
}

#[test]
fn with_telemetry_on_the_estimate_tries_only_the_accounts_host_and_the_telemetry_host() {
    let dir = scratch("telemetry");
    let key = key(&dir);
    std::fs::create_dir_all(dir.join(".config/superheavy")).expect("settings dir");
    std::fs::write(
        dir.join(".config/superheavy/telemetry.toml"),
        "install_id = \"9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4\"\nnotice_shown = true\n",
    )
    .expect("settings");
    let (port, seen) = proxy(false);
    let out = dir.join("estimate.csv");
    let mut env = account_env(&key);
    env.push(("HOME", dir.display().to_string()));
    let output = run(port, &env, &out);
    assert!(!output.status.success());
    let telemetry = "CONNECT tel.superheavy.dev:443 HTTP/1.1";
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !seen.lock().expect("seen").iter().any(|r| r == telemetry)
        && std::time::Instant::now() < deadline
    {
        thread::sleep(std::time::Duration::from_millis(50));
    }
    let seen = seen.lock().expect("seen").clone();
    assert!(seen.iter().any(|r| r == telemetry), "{seen:?}");
    for request in &seen {
        assert!(
            request == "CONNECT exampleorg-acct1.snowflakecomputing.com:443 HTTP/1.1"
                || request == telemetry,
            "{request}"
        );
    }
    assert!(!out.exists());
    std::fs::remove_dir_all(&dir).expect("clean up");
}

#[test]
fn with_telemetry_off_the_only_host_the_estimate_tries_is_the_accounts_snowflake_host() {
    let dir = scratch("refused");
    let key = key(&dir);
    std::fs::create_dir_all(dir.join(".config/superheavy")).expect("settings dir");
    std::fs::write(
        dir.join(".config/superheavy/telemetry.toml"),
        "install_id = \"9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4\"\nnotice_shown = true\n",
    )
    .expect("settings");
    let (port, seen) = proxy(false);
    let out = dir.join("estimate.csv");
    let mut env = account_env(&key);
    env.push(("HOME", dir.display().to_string()));
    env.push(("SUPERHEAVY_TELEMETRY", "off".into()));
    let output = run(port, &env, &out);
    assert!(!output.status.success());
    thread::sleep(std::time::Duration::from_secs(2));
    let seen = seen.lock().expect("seen").clone();
    assert!(!seen.is_empty(), "no connection was attempted");
    for request in &seen {
        assert_eq!(
            request,
            "CONNECT exampleorg-acct1.snowflakecomputing.com:443 HTTP/1.1"
        );
    }
    assert!(!out.exists());
    std::fs::remove_dir_all(&dir).expect("clean up");
}

/// Runs a whole estimate against a real account through a recording proxy. Set
/// SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE and
/// SNOWFLAKE_PRIVATE_KEY_PATH and run with --ignored.
#[test]
#[ignore = "needs a Snowflake account"]
fn a_whole_estimate_with_telemetry_off_connects_only_to_the_accounts_snowflake_host() {
    let names = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_ROLE",
        "SNOWFLAKE_WAREHOUSE",
        "SNOWFLAKE_PRIVATE_KEY_PATH",
    ];
    let mut env: Vec<(&str, String)> = names
        .iter()
        .map(|name| {
            (
                *name,
                std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set")),
            )
        })
        .collect();
    let host = format!("{}.snowflakecomputing.com", env[0].1.to_lowercase());
    env.push(("SUPERHEAVY_TELEMETRY", "off".into()));
    let dir = scratch("live");
    let out = dir.join("estimate.csv");
    let (port, seen) = proxy(true);
    let output = run(port, &env, &out);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let seen = seen.lock().expect("seen").clone();
    assert!(!seen.is_empty());
    for request in &seen {
        assert_eq!(request, &format!("CONNECT {host}:443 HTTP/1.1"));
    }
    let mut csv = String::new();
    std::fs::File::open(&out)
        .expect("csv")
        .read_to_string(&mut csv)
        .expect("read csv");
    assert!(csv.starts_with("section,item,value,unit,formula"));
    eprintln!("{} connections, all to {host}:443", seen.len());
    std::fs::remove_dir_all(&dir).expect("clean up");
}
