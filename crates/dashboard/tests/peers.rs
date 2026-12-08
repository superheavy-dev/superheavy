use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use superheavy_core::{Bypass, FileCatalog, SourceId};
use superheavy_dashboard::{Dashboard, Mirror, PEER_DEADLINE, Peers, serve};
use superheavy_store::DirectoryStore;
use superheavy_telemetry::Fallbacks;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

struct Server {
    addr: SocketAddr,
    _root: tempfile::TempDir,
}

async fn bind() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn start(
    listener: TcpListener,
    served: u64,
    reasons: &[(&str, u64)],
    bypass: bool,
    peers: Option<Peers>,
) -> Server {
    let root = tempfile::tempdir().unwrap();
    let store = DirectoryStore::open(&root.path().join("copy")).unwrap();
    let fallbacks = Arc::new(Fallbacks::default());
    for _ in 0..served {
        fallbacks.served();
    }
    for (reason, count) in reasons {
        for _ in 0..*count {
            fallbacks.live(reason);
        }
    }
    let dashboard = Dashboard::new(
        fallbacks,
        Vec::new(),
        Some(Mirror {
            catalog: FileCatalog::new(store),
            source: SourceId("ACME-PROD".into()),
            bypass: Bypass::new(bypass),
        }),
        None,
    );
    let dashboard = match peers {
        Some(peers) => dashboard.with_peers(peers),
        None => dashboard,
    };
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Arc::new(dashboard)));
    Server { addr, _root: root }
}

async fn get(addr: SocketAddr, path: &str) -> Value {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8(raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("a full response");
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    serde_json::from_str(body).unwrap()
}

/// A listener that counts the connections it accepts and answers none of them.
async fn silent() -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = bind().await;
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            held.push(stream);
        }
    });
    (addr, accepted)
}

/// A listener that answers every request with BODY as a 200 JSON response.
async fn answering(body: Value) -> SocketAddr {
    let listener = bind().await;
    let addr = listener.local_addr().unwrap();
    let body = body.to_string();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buffer = [0u8; 4096];
            let _ = stream.read(&mut buffer).await;
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(reply.as_bytes()).await;
        }
    });
    addr
}

async fn closed() -> SocketAddr {
    bind().await.local_addr().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn three_servers_add_up_once_each() {
    let (a, b, c) = (bind().await, bind().await, bind().await);
    let all = vec![
        a.local_addr().unwrap(),
        b.local_addr().unwrap(),
        c.local_addr().unwrap(),
    ];
    let peers = || Some(Peers::addresses(all.clone()));
    let a = start(
        a,
        10,
        &[
            ("not_copied:SALES.PUBLIC.X", 3),
            ("unsupported:function:MY_UDF", 1),
        ],
        false,
        peers(),
    );
    let _b = start(b, 20, &[("not_copied:SALES.PUBLIC.Y", 5)], false, peers());
    let _c = start(
        c,
        30,
        &[("bypass", 2), ("unsupported:function:MY_UDF", 4)],
        true,
        peers(),
    );

    let status = get(a.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 3, "total": 3 }));
    assert_eq!(
        status["statements"],
        json!({ "superheavy": 60, "snowflake": 15, "hit_rate": 0.8 })
    );
    assert_eq!(
        status["fallbacks"],
        json!([
            { "reason": "not_copied", "count": 8 },
            { "reason": "udf", "count": 5 },
            { "reason": "bypass", "count": 2 },
        ])
    );
    assert_eq!(
        status["bypass"],
        json!(true),
        "the bypass is on at one server"
    );
    assert!(status.get("instance").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_local_status_asks_no_peer() {
    let (spy, accepted) = silent().await;
    let listener = bind().await;
    let me = listener.local_addr().unwrap();
    let server = start(
        listener,
        7,
        &[("unsupported:function:MY_UDF", 2)],
        false,
        Some(Peers::addresses(vec![me, spy])),
    );

    let local = get(server.addr, "/api/status?local=1").await;
    assert_eq!(
        local["statements"],
        json!({ "superheavy": 7, "snowflake": 2, "hit_rate": 7.0 / 9.0 })
    );
    assert!(local["instance"].is_string());
    assert!(local.get("servers").is_none());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "?local=1 never fans out"
    );

    let combined = get(server.addr, "/api/status").await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    assert_eq!(combined["servers"], json!({ "reporting": 1, "total": 2 }));
}

#[tokio::test(flavor = "multi_thread")]
async fn two_servers_that_name_each_other_ask_each_other_once() {
    let (a, b) = (bind().await, bind().await);
    let both = vec![a.local_addr().unwrap(), b.local_addr().unwrap()];
    let a = start(a, 1, &[], false, Some(Peers::addresses(both.clone())));
    let b = start(b, 2, &[], false, Some(Peers::addresses(both)));
    for server in [&a, &b] {
        let status = get(server.addr, "/api/status").await;
        assert_eq!(status["servers"], json!({ "reporting": 2, "total": 2 }));
        assert_eq!(status["statements"]["superheavy"], json!(3));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_or_stalled_server_is_left_out_within_the_deadline() {
    let (a, b) = (bind().await, bind().await);
    let (stalled, _) = silent().await;
    let addresses = vec![
        a.local_addr().unwrap(),
        b.local_addr().unwrap(),
        stalled,
        closed().await,
    ];
    let a = start(
        a,
        4,
        &[("unsupported:function:MY_UDF", 1)],
        false,
        Some(Peers::addresses(addresses)),
    );
    let _b = start(b, 5, &[("unsupported:function:MY_UDF", 2)], false, None);

    let asked = Instant::now();
    let status = get(a.addr, "/api/status").await;
    let took = asked.elapsed();
    assert!(
        took >= PEER_DEADLINE,
        "the stalled server was waited for: {took:?}"
    );
    assert!(
        took < PEER_DEADLINE + Duration::from_millis(700),
        "{took:?}"
    );
    assert_eq!(status["servers"], json!({ "reporting": 2, "total": 4 }));
    assert_eq!(
        status["statements"],
        json!({ "superheavy": 9, "snowflake": 3, "hit_rate": 0.75 })
    );
    assert_eq!(
        status["fallbacks"],
        json!([{ "reason": "udf", "count": 3 }])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_missing_from_its_own_peers_still_counts_itself() {
    let (a, b) = (bind().await, bind().await);
    let a_addr = a.local_addr().unwrap();
    let only_b = Peers::addresses(vec![b.local_addr().unwrap()]);
    start(a, 1, &[], false, Some(only_b));
    let _b = start(b, 2, &[], false, None);
    let status = get(a_addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 2, "total": 2 }));
    assert_eq!(status["statements"]["superheavy"], json!(3));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_answer_with_a_name_outside_the_fallback_keys_is_not_counted() {
    let forged = |reason: &str| {
        json!({
            "version": "0.0.0",
            "uptime_seconds": 1,
            "statements": { "superheavy": 1000, "snowflake": 1, "hit_rate": 0.999 },
            "fallbacks": [{ "reason": reason, "count": 1 }],
            "bypass": false,
            "instance": format!("forged-{reason}"),
        })
    };
    let bad = answering(forged("SELECT * FROM SECRET_PAYROLL")).await;
    let good = answering(forged("udf")).await;
    let listener = bind().await;
    let me = start(
        listener,
        1,
        &[],
        false,
        Some(Peers::addresses(vec![bad, good])),
    );
    let status = get(me.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 2, "total": 3 }));
    assert_eq!(status["statements"]["superheavy"], json!(1001));
    assert!(!status.to_string().contains("SECRET_PAYROLL"));
}

#[tokio::test(flavor = "multi_thread")]
async fn without_peers_the_status_is_unchanged() {
    let listener = bind().await;
    let server = start(
        listener,
        3,
        &[("unsupported:function:MY_UDF", 1)],
        false,
        None,
    );
    let status = get(server.addr, "/api/status").await;
    let keys: Vec<&str> = status
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        [
            "bypass",
            "fallbacks",
            "savings",
            "statements",
            "tables",
            "tables_error",
            "uptime_seconds",
            "version",
        ]
    );
    assert_eq!(
        status["statements"],
        json!({ "superheavy": 3, "snowflake": 1, "hit_rate": 0.75 })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dns_name_resolving_to_this_server_alone_reports_one_server() {
    let listener = bind().await;
    let port = listener.local_addr().unwrap().port();
    let peers: Peers = format!("localhost:{port}").parse().unwrap();
    let server = start(listener, 5, &[], false, Some(peers));
    let status = get(server.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 1, "total": 1 }));
    assert_eq!(status["statements"]["superheavy"], json!(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_that_does_not_resolve_reports_no_total() {
    let listener = bind().await;
    let peers: Peers = "superheavy-peers.invalid:8086".parse().unwrap();
    let server = start(listener, 5, &[], false, Some(peers));
    let status = get(server.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 1, "total": null }));
    assert_eq!(status["statements"]["superheavy"], json!(5));
}

#[test]
fn only_a_dns_name_and_a_port_are_accepted_as_peers() {
    for good in [
        "superheavy-peers.default.svc:8086",
        "superheavy-peers.default.svc.cluster.local.:8086",
        "localhost:1",
        "a-b.c:65535",
    ] {
        assert!(good.parse::<Peers>().is_ok(), "{good}");
    }
    for bad in [
        "",
        "superheavy-peers",
        "superheavy-peers:",
        "superheavy-peers:0",
        "superheavy-peers:65536",
        "superheavy-peers:+80",
        "http://superheavy-peers:8086",
        "superheavy-peers:8086/api",
        "user@superheavy-peers:8086",
        "10.0.0.1:8086",
        "[::1]:8086",
        "-peers.default:8086",
        "peers-.default:8086",
        "peers..default:8086",
        "peers default:8086",
        ":8086",
        ".:8086",
    ] {
        assert!(bad.parse::<Peers>().is_err(), "{bad}");
    }
    let long = format!("{}:8086", vec!["a".repeat(63); 4].join("."));
    assert!(long.parse::<Peers>().is_err(), "a name over 253 characters");
    let label = format!("{}.svc:8086", "a".repeat(64));
    assert!(
        label.parse::<Peers>().is_err(),
        "a label over 63 characters"
    );
}
