use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use superheavy_core::{
    Bypass, ETag, FileCatalog, Object, ObjectPath, ObjectStore, PutMode, SourceId, StoreError,
};
use superheavy_dashboard::{Dashboard, Mirror, Peers, serve};
use superheavy_telemetry::Fallbacks;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone)]
struct Catalog(Duration);

impl ObjectStore for Catalog {
    async fn list(&self, _: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        tokio::time::sleep(self.0).await;
        Ok(Vec::new())
    }

    async fn get(&self, _: &ObjectPath) -> Result<Object, StoreError> {
        unreachable!()
    }

    async fn put(&self, _: &ObjectPath, _: Vec<u8>, _: PutMode) -> Result<ETag, StoreError> {
        unreachable!()
    }

    async fn delete(&self, _: &ObjectPath) -> Result<(), StoreError> {
        unreachable!()
    }
}

async fn bind() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn start(
    listener: TcpListener,
    served: u32,
    catalog_delay: Duration,
    peers: Option<Peers>,
) -> SocketAddr {
    let addr = listener.local_addr().unwrap();
    let counts = Arc::new(Fallbacks::default());
    for _ in 0..served {
        counts.served();
    }
    let dashboard = Dashboard::new(
        counts,
        Vec::new(),
        Some(Mirror {
            catalog: FileCatalog::new(Catalog(catalog_delay)),
            source: SourceId("ACME".into()),
            bypass: Bypass::default(),
        }),
        None,
    );
    let dashboard = match peers {
        Some(peers) => dashboard.with_peers(peers),
        None => dashboard,
    };
    tokio::spawn(serve(listener, Arc::new(dashboard)));
    addr
}

async fn status(addr: SocketAddr, path: &str) -> Value {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
    .unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(4), s.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    let response = String::from_utf8(response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[tokio::test]
async fn healthy_peer_counts_do_not_depend_on_its_catalog_latency() {
    let a = bind().await;
    let b = bind().await;
    let peers = Peers::addresses(vec![a.local_addr().unwrap(), b.local_addr().unwrap()]);
    let a = start(a, 7, Duration::ZERO, Some(peers));
    let b = start(b, 11, Duration::from_millis(1200), None);
    let cold = status(a, "/api/status").await;

    let local_b = status(b, "/api/status?local=1").await;
    assert_eq!(local_b["statements"]["superheavy"], 11);
    let warm = status(a, "/api/status").await;
    assert_eq!(warm["servers"], json!({"reporting": 2, "total": 2}));
    assert_eq!(warm["statements"]["superheavy"], 18);

    assert_eq!(
        (
            cold["servers"].clone(),
            cold["statements"]["superheavy"].clone()
        ),
        (json!({"reporting": 2, "total": 2}), json!(18)),
        "the same two healthy servers must count on the first poll"
    );
}

#[tokio::test]
async fn cold_single_server_does_not_appear_as_its_own_missing_peer() {
    let a = bind().await;
    let peers: Peers = format!("localhost:{}", a.local_addr().unwrap().port())
        .parse()
        .unwrap();
    let a = start(a, 7, Duration::from_millis(1200), Some(peers));
    let result = status(a, "/api/status").await;
    assert_eq!(result["tables_error"], Value::Null);
    assert_eq!(result["statements"]["superheavy"], 7);
    assert_eq!(result["servers"], json!({"reporting": 1, "total": 1}));
}

#[tokio::test]
async fn total_discovered_does_not_shrink_to_the_polling_limit() {
    let a = bind().await;
    let mut listeners = Vec::new();
    for _ in 0..64 {
        listeners.push(bind().await);
    }
    let peers = Peers::addresses(
        std::iter::once(&a)
            .chain(&listeners)
            .map(|listener| listener.local_addr().unwrap())
            .collect(),
    );
    let a = start(a, 7, Duration::ZERO, Some(peers));
    for listener in listeners {
        start(listener, 1, Duration::ZERO, None);
    }
    let result = status(a, "/api/status").await;
    assert_eq!(result["servers"], json!({"reporting": 65, "total": 65}));
}

#[tokio::test]
async fn mixed_address_families_poll_only_ipv4() {
    let a = bind().await;
    let b = bind().await;
    let c = TcpListener::bind("[::1]:0").await.unwrap();
    let peers = Peers::addresses(vec![
        c.local_addr().unwrap(),
        a.local_addr().unwrap(),
        b.local_addr().unwrap(),
    ]);
    let a = start(a, 7, Duration::ZERO, Some(peers));
    let _b = start(b, 11, Duration::ZERO, None);
    let _c = start(c, 21, Duration::ZERO, None);
    let result = status(a, "/api/status").await;
    assert_eq!(result["servers"], json!({"reporting": 2, "total": 2}));
    assert_eq!(result["statements"]["superheavy"], 18);
}

async fn peer_fixture(size: usize, id: &str, uptime: u64) -> SocketAddr {
    let b = bind().await;
    let addr = b.local_addr().unwrap();
    let mut value = json!({
        "instance": id,
        "uptime_seconds": uptime,
        "statements": {"superheavy": 11, "snowflake": 0},
        "fallbacks": [],
        "bypass": false,
        "unused": "",
    });
    value["unused"] = json!("x".repeat(size - value.to_string().len()));
    let body = value.to_string();
    assert_eq!(body.len(), size);
    tokio::spawn(async move {
        let (mut stream, _) = b.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        assert!(request.starts_with(b"GET /api/status?local=1 "));
        let header =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n");
        stream.write_all(header.as_bytes()).await.unwrap();
        let _ = stream.write_all(body.as_bytes()).await;
    });
    addr
}

#[tokio::test]
async fn only_responses_up_to_one_mib_contribute_counts_and_uptime() {
    let a = bind().await;
    let at_limit = peer_fixture(1 << 20, "fixture-a", 120).await;
    let above_limit = peer_fixture((1 << 20) + 1, "fixture-b", 200).await;
    let peers = Peers::addresses(vec![a.local_addr().unwrap(), at_limit, above_limit]);
    let a = start(a, 7, Duration::ZERO, Some(peers));
    let result = status(a, "/api/status").await;
    assert_eq!(result["servers"], json!({"reporting": 2, "total": 3}));
    assert_eq!(result["statements"]["superheavy"], 18);
    assert_eq!(result["uptime_seconds"], 120);
}

#[tokio::test]
async fn ipv4_mapped_listener_does_not_invent_a_missing_server() {
    let listener = TcpListener::bind("[::]:0").await.unwrap();
    let address = SocketAddr::from(([127, 0, 0, 1], listener.local_addr().unwrap().port()));
    let peers: Peers = format!("localhost:{}", address.port()).parse().unwrap();
    start(listener, 7, Duration::ZERO, Some(peers));

    let result = status(address, "/api/status").await;
    assert_eq!(result["statements"]["superheavy"], 7);
    assert_eq!(result["servers"], json!({"reporting": 1, "total": 1}));
}

#[tokio::test]
async fn own_address_after_fan_out_cap_does_not_invent_a_missing_server() {
    let listener = TcpListener::bind("[::]:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let browse = SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port));
    let discovered_self = SocketAddr::from(([127, 0, 0, 1], port));
    let mut other_listeners = Vec::new();
    for _ in 0..64 {
        other_listeners.push(bind().await);
    }
    let peers = Peers::addresses(
        other_listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .chain(std::iter::once(discovered_self))
            .collect(),
    );
    start(listener, 7, Duration::ZERO, Some(peers));
    for listener in other_listeners {
        start(listener, 1, Duration::ZERO, None);
    }

    let result = status(browse, "/api/status").await;
    assert_eq!(result["statements"]["superheavy"], 71);
    assert_eq!(result["servers"], json!({"reporting": 65, "total": 65}));
}

#[tokio::test]
async fn addresses_beyond_the_fan_out_cap_count_toward_total() {
    let listener = bind().await;
    let mut other_listeners = Vec::new();
    for _ in 0..65 {
        other_listeners.push(bind().await);
    }
    let peers = Peers::addresses(
        std::iter::once(&listener)
            .chain(&other_listeners)
            .map(|listener| listener.local_addr().unwrap())
            .collect(),
    );
    let address = start(listener, 7, Duration::ZERO, Some(peers));
    for listener in other_listeners {
        start(listener, 1, Duration::ZERO, None);
    }

    let result = status(address, "/api/status").await;
    assert_eq!(result["servers"], json!({"reporting": 65, "total": 66}));
}
