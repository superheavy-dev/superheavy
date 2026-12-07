use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use serde_json::{Value as Json, json};
use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::Instant;

const SNOWFLAKE_THINKS: Duration = Duration::from_secs(300);

const DIRECT: &str = "[clients]\nallow = [\"127.0.0.1/32\"]\n";

const BEHIND_A_PROXY: &str =
    "[clients]\nallow = [\"10.0.0.0/8\"]\ntrusted_proxies = [\"127.0.0.1/32\"]\n";

struct Snowflake {
    addr: SocketAddr,
    thinking: Arc<Notify>,
}

async fn snowflake() -> Snowflake {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let thinking = Arc::new(Notify::new());
    let notify = thinking.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let notify = notify.clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(
                    move |request: http::Request<hyper::body::Incoming>| {
                        let notify = notify.clone();
                        async move { Ok::<_, std::convert::Infallible>(answer(request, &notify).await) }
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Snowflake { addr, thinking }
}

async fn answer(
    request: http::Request<hyper::body::Incoming>,
    thinking: &Notify,
) -> http::Response<Full<Bytes>> {
    let query = request.uri().path() == "/queries/v1/query-request";
    request.into_body().collect().await.unwrap();
    let body = if query {
        thinking.notify_one();
        tokio::time::sleep(SNOWFLAKE_THINKS).await;
        json!({
            "data": {
                "queryId": "q1", "rowtype": [], "rowset": [], "queryResultFormat": "json",
                "parameters": [], "finalDatabaseName": "DB", "finalSchemaName": "PUBLIC",
                "finalWarehouseName": "WH", "finalRoleName": "ANALYST"
            },
            "code": null, "success": true
        })
    } else {
        json!({
            "data": {
                "token": "t1", "masterToken": "master", "sessionId": 7, "parameters": [],
                "sessionInfo": {
                    "databaseName": "DB", "schemaName": "PUBLIC",
                    "warehouseName": "WH", "roleName": "ANALYST"
                }
            },
            "code": null, "message": null, "success": true
        })
    };
    let mut response = http::Response::new(Full::new(Bytes::from(body.to_string())));
    response.headers_mut().insert(
        "content-type",
        http::HeaderValue::from_static("application/json"),
    );
    response
}

async fn door(dir: &Path, upstream: SocketAddr, extra: &str) -> SocketAddr {
    let config = dir.join("door.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"audit.jsonl\"\n\
             session_store = \"sessions\"\n{extra}"
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let addr = door.local_addr();
    tokio::spawn(door.serve());
    SocketAddr::from(([127, 0, 0, 1], addr.port()))
}

async fn closed_after(mut stream: impl AsyncRead + Unpin) -> Duration {
    let start = Instant::now();
    let mut buf = [0; 1024];
    while let Ok(1..) = stream.read(&mut buf).await {}
    start.elapsed()
}

async fn settle_then_pause() {
    tokio::time::sleep(Duration::from_millis(100)).await;
    tokio::time::pause();
}

fn assert_between(elapsed: Duration, from_secs: u64) {
    assert!(
        (Duration::from_secs(from_secs - 1)..Duration::from_secs(from_secs + 1)).contains(&elapsed),
        "closed after {elapsed:?}, expected {from_secs} s"
    );
}

async fn exchange(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    target: &str,
    token: Option<&str>,
    body: &Json,
) -> (u16, Json) {
    let body = body.to_string();
    let mut head = format!(
        "POST {target} HTTP/1.1\r\nhost: front-door\r\ncontent-type: application/json\r\n\
         x-forwarded-for: 10.1.2.3\r\ncontent-length: {}\r\n",
        body.len()
    );
    if let Some(token) = token {
        head.push_str(&format!("authorization: Snowflake Token=\"{token}\"\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body.as_bytes()).await.unwrap();
    let mut received = Vec::new();
    let mut buf = [0; 4096];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "connection closed before the answer");
        received.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&received);
        let Some((head, rest)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let length: usize = head
            .lines()
            .find_map(|l| {
                l.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .map(|v| v.trim().parse().unwrap())
            })
            .expect("a content-length");
        if rest.len() < length {
            continue;
        }
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        return (status, serde_json::from_str(&rest[..length]).unwrap());
    }
}

async fn login(stream: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    let (status, answer) = exchange(
        stream,
        "/session/v1/login-request",
        None,
        &json!({"data": {"LOGIN_NAME": "ALICE"}}),
    )
    .await;
    assert_eq!(
        (status, &answer["success"]),
        (200, &json!(true)),
        "{answer}"
    );
}

#[tokio::test]
async fn a_tls_handshake_that_stalls_is_closed_after_ten_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(dir.path().join("door.pem"), certified.cert.pem()).unwrap();
    std::fs::write(
        dir.path().join("door.key"),
        certified.signing_key.serialize_pem(),
    )
    .unwrap();
    let tls = "[tls]\ncertificate = \"door.pem\"\nprivate_key = \"door.key\"\n";
    let addr = door(
        dir.path(),
        snowflake().await.addr,
        &format!("{DIRECT}{tls}"),
    )
    .await;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certified.cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let mut finished = tokio_rustls::TlsConnector::from(Arc::new(client))
        .connect(
            "localhost".try_into().unwrap(),
            TcpStream::connect(addr).await.unwrap(),
        )
        .await
        .unwrap();
    login(&mut finished).await;

    let silent = TcpStream::connect(addr).await.unwrap();
    let mut partial_hello = TcpStream::connect(addr).await.unwrap();
    partial_hello
        .write_all(&[0x16, 0x03, 0x01, 0x02, 0x00, 0x01])
        .await
        .unwrap();
    settle_then_pause().await;
    let (silent, partial_hello) = tokio::join!(closed_after(silent), closed_after(partial_hello));
    assert_between(silent, 10);
    assert_between(partial_hello, 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_outside_the_allowlist_cannot_hold_the_slots_clients_need() {
    let dir = tempfile::tempdir().unwrap();
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(dir.path().join("door.pem"), certified.cert.pem()).unwrap();
    std::fs::write(
        dir.path().join("door.key"),
        certified.signing_key.serialize_pem(),
    )
    .unwrap();
    let config = dir.path().join("door.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"[::]:0\"\nsnowflake = \"http://{}\"\naudit_log = \"audit.jsonl\"\n\
             session_store = \"sessions\"\n{DIRECT}\
             [tls]\ncertificate = \"door.pem\"\nprivate_key = \"door.key\"\n",
            snowflake().await.addr
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let port = door.local_addr().port();
    tokio::spawn(door.serve());
    let allowed = SocketAddr::from(([127, 0, 0, 1], port));
    let refused = SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port));

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certified.cert.der().clone()).unwrap();
    let client = tokio_rustls::TlsConnector::from(Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth(),
    ));
    let handshake = |addr: SocketAddr| {
        let client = client.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                client
                    .connect(
                        "localhost".try_into().unwrap(),
                        TcpStream::connect(addr).await?,
                    )
                    .await
            })
            .await
        }
    };

    assert!(
        matches!(handshake(refused).await, Ok(Err(_))),
        "a peer outside the allowlist got a TLS handshake"
    );
    let mut idle = Vec::new();
    for _ in 0..1100 {
        idle.push(TcpStream::connect(refused).await.unwrap());
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let start = Instant::now();
    let mut admitted = handshake(allowed)
        .await
        .expect("an allowed client waited behind peers outside the allowlist")
        .unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    login(&mut admitted).await;
    drop(idle);
}

#[tokio::test]
async fn headers_dripped_one_byte_at_a_time_are_cut_off_after_thirty_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, DIRECT).await;
    let (read, mut write) = TcpStream::connect(addr).await.unwrap().into_split();
    write
        .write_all(b"POST /session/v1/login-request HTTP/1.1\r\nhost: front-door\r\nx-drip: ")
        .await
        .unwrap();
    settle_then_pause().await;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if write.write_all(b"a").await.is_err() {
                return;
            }
        }
    });
    assert_between(closed_after(read).await, 30);
}

#[tokio::test]
async fn an_idle_client_connection_is_closed_after_thirty_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, DIRECT).await;
    let silent = TcpStream::connect(addr).await.unwrap();
    let mut reused = TcpStream::connect(addr).await.unwrap();
    login(&mut reused).await;
    settle_then_pause().await;
    let (silent, reused) = tokio::join!(closed_after(silent), closed_after(reused));
    assert_between(silent, 30);
    assert_between(reused, 30);
}

#[tokio::test]
async fn a_trusted_proxy_can_reuse_a_connection_idle_longer_than_load_balancers_keep_one() {
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, BEHIND_A_PROXY).await;
    let mut proxy = TcpStream::connect(addr).await.unwrap();
    login(&mut proxy).await;
    settle_then_pause().await;
    assert!(
        tokio::time::timeout(Duration::from_secs(90), proxy.read(&mut [0; 1]))
            .await
            .is_err()
    );
    tokio::time::resume();
    login(&mut proxy).await;
    settle_then_pause().await;
    assert_between(closed_after(proxy).await, 120);
}

#[tokio::test]
async fn a_query_snowflake_answers_after_minutes_is_not_cut_off() {
    for clients in [DIRECT, BEHIND_A_PROXY] {
        let dir = tempfile::tempdir().unwrap();
        let snowflake = snowflake().await;
        let addr = door(dir.path(), snowflake.addr, clients).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        login(&mut stream).await;

        let statement = json!({"sqlText": "select 1", "asyncExec": false, "sequenceId": 1});
        let query = exchange(
            &mut stream,
            "/queries/v1/query-request?requestId=r1",
            Some("t1"),
            &statement,
        );
        let ((status, answer), asked) = tokio::join!(query, async {
            snowflake.thinking.notified().await;
            tokio::time::pause();
            Instant::now()
        });
        let waited = asked.elapsed();
        tokio::time::resume();
        assert_eq!(
            (status, &answer["data"]["queryId"]),
            (200, &json!("q1")),
            "{answer}"
        );
        assert!(waited >= SNOWFLAKE_THINKS, "{waited:?}");
    }
}

const NOT_ALLOWED: &str = "[clients]\nallow = [\"10.0.0.0/8\"]\n";

fn full_sweep() -> bool {
    std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some()
}

struct Unread {
    read: tokio::net::tcp::OwnedReadHalf,
    refused: tokio::sync::oneshot::Receiver<Instant>,
}

async fn pipeline_without_reading(addr: SocketAddr) -> Unread {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let (read, mut write) = socket.connect(addr).await.unwrap().into_split();
    let written = Arc::new(AtomicUsize::new(0));
    let progress = written.clone();
    let (refused_at, refused) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let batch = b"GET /x HTTP/1.1\r\nhost: front-door\r\n\r\n".repeat(1000);
        while write.write_all(&batch).await.is_ok() {
            progress.fetch_add(1, Ordering::SeqCst);
        }
        let _ = refused_at.send(Instant::now());
    });
    let mut last = usize::MAX;
    while written.load(Ordering::SeqCst) != last {
        last = written.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    Unread { read, refused }
}

#[tokio::test]
async fn a_client_that_stops_reading_is_closed_after_thirty_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, DIRECT).await;
    let unread = pipeline_without_reading(addr).await;
    settle_then_pause().await;
    let stalled = Instant::now();
    let refused = unread.refused.await.unwrap();
    assert_between(refused - stalled, 30);
}

#[tokio::test]
async fn a_client_that_reads_slowly_is_not_cut_off() {
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, DIRECT).await;
    let mut unread = pipeline_without_reading(addr).await;
    let mut buf = vec![0; 64 << 10];
    for _ in 0..4 {
        settle_then_pause().await;
        tokio::time::sleep(Duration::from_secs(20)).await;
        tokio::time::resume();
        let mut drained = 0;
        while drained < 256 << 10 {
            let n = unread.read.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed while the client was still reading");
            drained += n;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(unread.refused.try_recv().is_err());
}

#[tokio::test]
async fn a_client_off_the_allowlist_gets_one_refusal_and_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, NOT_ALLOWED).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(&b"GET /x HTTP/1.1\r\nhost: front-door\r\n\r\n".repeat(3))
        .await
        .unwrap();
    let mut answers = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut answers))
        .await
        .expect("the connection stays open")
        .unwrap();
    let answers = String::from_utf8_lossy(&answers);
    assert_eq!(answers.matches("HTTP/1.1 403").count(), 1, "{answers}");
}

#[tokio::test]
async fn a_client_off_the_allowlist_that_trickles_a_body_is_closed_within_thirty_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, NOT_ALLOWED).await;
    let (read, mut write) = TcpStream::connect(addr).await.unwrap().into_split();
    write
        .write_all(b"POST /session/v1/login-request HTTP/1.1\r\nhost: front-door\r\ncontent-length: 100000\r\n\r\n{")
        .await
        .unwrap();
    settle_then_pause().await;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if write.write_all(b" ").await.is_err() {
                return;
            }
        }
    });
    let elapsed = closed_after(read).await;
    assert!(
        elapsed < Duration::from_secs(31),
        "closed after {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_past_the_cap_wait_for_a_slot_that_a_reset_frees() {
    if !full_sweep() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let addr = door(dir.path(), snowflake().await.addr, DIRECT).await;
    let mut held = Vec::new();
    for _ in 0..1024 {
        held.push(TcpStream::connect(addr).await.unwrap());
    }
    let waiting = tokio::spawn(async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        login(&mut stream).await;
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!waiting.is_finished(), "served past the cap");
    for stream in held.drain(..) {
        stream.set_zero_linger().unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();

    for i in 0..1024 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let part: &[u8] = match i % 3 {
            0 => b"POST /session/v1/login-request HTTP/1.1\r\nhost: d\r\nx-a: ",
            1 => b"POST /session/v1/login-request HTTP/1.1\r\nhost: d\r\ncontent-length: 100\r\n\r\n{",
            _ => b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
        };
        stream.write_all(part).await.unwrap();
        held.push(stream);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    for stream in held.drain(..) {
        stream.set_zero_linger().unwrap();
    }
    let backlog = Arc::new(tokio::sync::Semaphore::new(64));
    let mut logins = tokio::task::JoinSet::new();
    for _ in 0..1024 {
        let backlog = backlog.clone();
        logins.spawn(async move {
            let _turn = backlog.acquire_owned().await.unwrap();
            let mut stream = TcpStream::connect(addr).await.unwrap();
            tokio::time::timeout(Duration::from_secs(30), login(&mut stream)).await
        });
    }
    let mut served = 0;
    while let Some(result) = logins.join_next().await {
        served += usize::from(matches!(result, Ok(Ok(()))));
    }
    assert_eq!(served, 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_five_minute_query_on_the_real_clock_is_answered() {
    if !full_sweep() {
        return;
    }
    let mut queries = tokio::task::JoinSet::new();
    for clients in [DIRECT, BEHIND_A_PROXY] {
        queries.spawn(async move {
            let dir = tempfile::tempdir().unwrap();
            let addr = door(dir.path(), snowflake().await.addr, clients).await;
            let mut stream = TcpStream::connect(addr).await.unwrap();
            login(&mut stream).await;
            let statement = json!({"sqlText": "select 1", "asyncExec": false, "sequenceId": 1});
            let start = std::time::Instant::now();
            let (status, answer) = exchange(
                &mut stream,
                "/queries/v1/query-request?requestId=r1",
                Some("t1"),
                &statement,
            )
            .await;
            assert_eq!((status, &answer["data"]["queryId"]), (200, &json!("q1")));
            assert!(start.elapsed() >= SNOWFLAKE_THINKS);
        });
    }
    while let Some(query) = queries.join_next().await {
        query.unwrap();
    }
}
