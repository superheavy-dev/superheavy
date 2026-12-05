use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use superheavy_core::{ObjectPath, ObjectStore as _, PutMode};
use superheavy_store::S3Store;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

struct Response {
    status: &'static str,
    body: String,
}

type Handler = Arc<dyn Fn() -> Option<Response> + Send + Sync>;

async fn serve(handler: Handler) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut socket = BufReader::new(socket);
                loop {
                    let mut line = String::new();
                    if socket.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut length = 0;
                    loop {
                        let mut header = String::new();
                        if socket.read_line(&mut header).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let header = header.trim_end();
                        if header.is_empty() {
                            break;
                        }
                        if let Some((name, value)) = header.split_once(':')
                            && name.eq_ignore_ascii_case("content-length")
                        {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; length];
                    if socket.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let Some(response) = handler() else {
                        std::future::pending::<()>().await;
                        return;
                    };
                    let head = format!(
                        "HTTP/1.1 {}\r\nETag: \"1\"\r\nContent-Type: text/xml\r\nContent-Length: {}\r\n\r\n",
                        response.status,
                        response.body.len()
                    );
                    let socket = socket.get_mut();
                    if socket.write_all(head.as_bytes()).await.is_err()
                        || socket.write_all(response.body.as_bytes()).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    endpoint
}

fn iso8601(t: SystemTime) -> String {
    let secs = i64::try_from(t.duration_since(UNIX_EPOCH).unwrap().as_secs()).unwrap();
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn soon_stale() -> String {
    iso8601(SystemTime::now() + Duration::from_secs(302))
}

fn assume_role(key: &str) -> Response {
    Response {
        status: "200 OK",
        body: format!(
            "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><AssumeRoleResult><Credentials><AccessKeyId>{key}</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken><Expiration>{}</Expiration></Credentials><AssumedRoleUser><AssumedRoleId>AROAEXAMPLE:s</AssumedRoleId><Arn>arn:aws:sts::123456789012:assumed-role/mirror/s</Arn></AssumedRoleUser></AssumeRoleResult><ResponseMetadata><RequestId>r</RequestId></ResponseMetadata></AssumeRoleResponse>",
            soon_stale()
        ),
    }
}

async fn put(store: &S3Store, key: usize) -> Result<Duration, String> {
    let started = Instant::now();
    let path = ObjectPath(format!("k{key}"));
    tokio::time::timeout(
        Duration::from_secs(20),
        store.put(&path, vec![1], PutMode::Overwrite),
    )
    .await
    .map_err(|_| "still waiting after 20 s".to_owned())?
    .map_err(|e| e.to_string())?;
    Ok(started.elapsed())
}

#[tokio::test]
#[ignore = "runs inside a child process started by the chain tests"]
async fn child() {
    let case = std::env::var("CHAIN_CASE").unwrap();
    if case == "signal" {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).unwrap();
        let mut interrupt = signal(SignalKind::interrupt()).unwrap();
        tokio::select! {
            put = async {
                let store = S3Store::new("b", "mirror").await.unwrap();
                put(&store, 0).await
            } => panic!("the put ended before the signal: {put:?}"),
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        std::process::exit(0);
    }
    let store = Arc::new(S3Store::new("b", "mirror").await.unwrap());
    put(&store, 0).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    match case.as_str() {
        "hang" => {
            for key in 1..4 {
                let waited = put(&store, key).await.unwrap();
                assert!(waited < Duration::from_secs(2), "{waited:?}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        "shutdown" => {
            put(&store, 1).await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            return;
        }
        "failure" => {
            for round in 0..2 {
                for key in 1..5 {
                    put(&store, round * 12 + key).await.unwrap();
                }
                let mut puts = tokio::task::JoinSet::new();
                for key in 5..13 {
                    let store = Arc::clone(&store);
                    puts.spawn(async move { put(&store, round * 12 + key).await.unwrap() });
                }
                puts.join_all().await;
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
        }
        other => panic!("unknown case {other}"),
    }
    std::process::exit(0);
}

struct Chain {
    _dir: tempfile::TempDir,
    sts_calls: Arc<AtomicUsize>,
    s3_requests: Arc<AtomicUsize>,
    command: Command,
}

impl Chain {
    async fn new(case: &str, profile: &str, config: &str, sts: Option<Handler>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("config"), config).unwrap();
        std::fs::write(
            dir.path().join("credentials"),
            "[base]\naws_access_key_id = BASEKEY\naws_secret_access_key = secret\n",
        )
        .unwrap();
        let s3_requests = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&s3_requests);
        let s3 = serve(Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            Some(Response {
                status: "200 OK",
                body: String::new(),
            })
        }))
        .await;
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["child", "--exact", "--ignored", "--test-threads", "1"])
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap())
            .env("HOME", dir.path())
            .env("AWS_CONFIG_FILE", dir.path().join("config"))
            .env(
                "AWS_SHARED_CREDENTIALS_FILE",
                dir.path().join("credentials"),
            )
            .env("AWS_PROFILE", profile)
            .env("AWS_REGION", "us-east-1")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_ENDPOINT", s3)
            .env("AWS_ALLOW_HTTP", "true")
            .env("CHAIN_CASE", case);
        let sts_calls = Arc::new(AtomicUsize::new(0));
        if let Some(sts) = sts {
            let calls = Arc::clone(&sts_calls);
            let endpoint = serve(Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                sts()
            }))
            .await;
            command.env("AWS_ENDPOINT_URL_STS", endpoint);
        }
        Self {
            _dir: dir,
            sts_calls,
            s3_requests,
            command,
        }
    }

    async fn run(mut self) -> Self {
        let mut command = std::mem::replace(&mut self.command, Command::new("true"));
        let output = tokio::task::spawn_blocking(move || command.output().unwrap())
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains("panicked"), "{stderr}");
        self
    }
}

const CHAINED: &str = "[profile chained]\nrole_arn = arn:aws:iam::123456789012:role/mirror\nsource_profile = base\n\n[profile base]\n";

fn sts_once_then(later: fn() -> Option<Response>) -> Handler {
    let calls = Arc::new(AtomicUsize::new(0));
    Arc::new(move || {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Some(assume_role("STSKEY0"))
        } else {
            later()
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_role_refresh_that_never_answers_does_not_hold_up_puts() {
    let chain = Chain::new("hang", "chained", CHAINED, Some(sts_once_then(|| None)))
        .await
        .run()
        .await;
    assert_eq!(chain.s3_requests.load(Ordering::SeqCst), 4);
    assert_eq!(chain.sts_calls.load(Ordering::SeqCst), 2);
}

struct Process {
    dir: tempfile::TempDir,
    config: String,
}

impl Process {
    fn answering_once() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("credentials.sh");
        let expiration = dir.path().join("expiration");
        let calls = dir.path().join("calls");
        let pids = dir.path().join("pids");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho $$ >> '{pids}'\necho x >> '{calls}'\nif [ \"$(wc -l < '{calls}')\" -gt 1 ]; then exec sleep 30; fi\nprintf '{{\"Version\":1,\"AccessKeyId\":\"PROC0\",\"SecretAccessKey\":\"s\",\"SessionToken\":\"t\",\"Expiration\":\"%s\"}}' \"$(cat '{expiration}')\"\n",
                calls = calls.display(),
                pids = pids.display(),
                expiration = expiration.display(),
            ),
        )
        .unwrap();
        assert!(
            Command::new("chmod")
                .arg("+x")
                .arg(&script)
                .status()
                .unwrap()
                .success()
        );
        std::fs::write(&expiration, soon_stale()).unwrap();
        let config = format!(
            "[profile process]\ncredential_process = {}\n",
            script.display()
        );
        Self { dir, config }
    }

    fn lines(&self, name: &str) -> Vec<String> {
        std::fs::read_to_string(self.dir.path().join(name))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

fn alive(pid: &str) -> bool {
    let output = Command::new("ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .unwrap();
    let state = String::from_utf8_lossy(&output.stdout);
    !state.trim().is_empty() && !state.trim().starts_with('Z')
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_credential_process_that_never_answers_does_not_hold_up_puts() {
    let process = Process::answering_once();
    let chain = Chain::new("hang", "process", &process.config, None)
        .await
        .run()
        .await;
    assert_eq!(chain.s3_requests.load(Ordering::SeqCst), 4);
    assert_eq!(process.lines("calls").len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_credential_process_still_running_at_shutdown_is_killed() {
    let process = Process::answering_once();
    Chain::new("shutdown", "process", &process.config, None)
        .await
        .run()
        .await;
    let pids = process.lines("pids");
    assert_eq!(pids.len(), 2);
    let deadline = Instant::now() + Duration::from_secs(5);
    while pids.iter().any(|pid| alive(pid)) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let running: Vec<_> = pids.iter().filter(|pid| alive(pid)).collect();
    assert!(running.is_empty(), "still running: {running:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_credential_process_a_role_is_assumed_from_is_killed_at_shutdown() {
    let process = Process::answering_once();
    let config = format!("{}{ASSUMES_PROCESS}", process.config);
    let chain = Chain::new(
        "shutdown",
        "assumes-process",
        &config,
        Some(Arc::new(|| Some(assume_role("STSKEY0")))),
    )
    .await
    .run()
    .await;
    assert_eq!(chain.sts_calls.load(Ordering::SeqCst), 1);
    let pids = process.lines("pids");
    assert_eq!(pids.len(), 2);
    let left = left_over(&pids).await;
    assert!(left.is_empty(), "left over: {left:?}");
}

const ASSUMES_PROCESS: &str = "[profile assumes-process]\nrole_arn = arn:aws:iam::123456789012:role/mirror\nsource_profile = process\n";

fn present(pid: &str) -> bool {
    let output = Command::new("ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .unwrap();
    !String::from_utf8_lossy(&output.stdout).trim().is_empty()
}

async fn left_over(pids: &[String]) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    while pids.iter().any(|pid| present(pid)) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pids.iter().filter(|pid| present(pid)).cloned().collect()
}

struct Hung {
    dir: tempfile::TempDir,
    config: String,
}

impl Hung {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("credentials.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho $$ >> '{pids}'\nsh -c \"echo \\$\\$ >> '{pids}'; exec sleep 120\"\n",
                pids = dir.path().join("pids").display()
            ),
        )
        .unwrap();
        assert!(
            Command::new("chmod")
                .arg("+x")
                .arg(&script)
                .status()
                .unwrap()
                .success()
        );
        let config = format!(
            "[profile process]\ncredential_process = {}\n{ASSUMES_PROCESS}",
            script.display()
        );
        Self { dir, config }
    }

    fn pids(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.path().join("pids"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

impl Drop for Hung {
    fn drop(&mut self) {
        for pid in self.pids() {
            let _ = Command::new("kill")
                .args(["-KILL", &pid])
                .stderr(std::process::Stdio::null())
                .status();
        }
    }
}

fn signal(pid: u32, name: &str) {
    assert!(
        Command::new("kill")
            .args([name, &pid.to_string()])
            .status()
            .unwrap()
            .success()
    );
}

async fn signalled_while_waiting_on_a_credential_process(profile: &str) {
    for signals in [&["-INT"][..], &["-TERM"], &["-INT", "-TERM"]] {
        let hung = Hung::new();
        let mut chain = Chain::new("signal", profile, &hung.config, Some(Arc::new(|| None))).await;
        let child = chain
            .command
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let started = Instant::now();
        while hung.pids().len() < 2 {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "the credential_process never started"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let pid = child.id();
        if signals.len() > 1 {
            signal(pid, "-STOP");
        }
        for name in signals {
            signal(pid, name);
        }
        if signals.len() > 1 {
            signal(pid, "-CONT");
        }
        let output = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap())
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{signals:?}: {:?}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        let left = left_over(&hung.pids()).await;
        assert!(left.is_empty(), "{profile} {signals:?}: left over {left:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_while_a_credential_process_runs_kills_it() {
    signalled_while_waiting_on_a_credential_process("process").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_while_a_role_waits_on_its_credential_process_kills_it() {
    signalled_while_waiting_on_a_credential_process("assumes-process").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_role_refresh_still_running_at_shutdown_ends_quietly() {
    let chain = Chain::new("shutdown", "chained", CHAINED, Some(sts_once_then(|| None)))
        .await
        .run()
        .await;
    assert_eq!(chain.s3_requests.load(Ordering::SeqCst), 2);
    assert_eq!(chain.sts_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn environment_keys_take_precedence_over_a_credential_process() {
    let process = Process::answering_once();
    let mut chain = Chain::new("hang", "process", &process.config, None).await;
    chain
        .command
        .env("AWS_ACCESS_KEY_ID", "ENVKEY")
        .env("AWS_SECRET_ACCESS_KEY", "secret");
    let chain = chain.run().await;
    assert_eq!(chain.s3_requests.load(Ordering::SeqCst), 4);
    assert!(process.lines("calls").is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_role_refresh_is_shared_by_concurrent_puts() {
    let failing = || {
        Some(Response {
            status: "500 Internal Server Error",
            body: "<ErrorResponse><Error><Type>Receiver</Type><Code>InternalFailure</Code><Message>unavailable</Message></Error><RequestId>r</RequestId></ErrorResponse>".to_owned(),
        })
    };
    let chain = Chain::new("failure", "chained", CHAINED, Some(sts_once_then(failing)))
        .await
        .run()
        .await;
    assert_eq!(chain.s3_requests.load(Ordering::SeqCst), 25);
    let sts_calls = chain.sts_calls.load(Ordering::SeqCst);
    assert!(
        (2..=4).contains(&sts_calls),
        "{sts_calls} STS calls for 25 puts"
    );
}
