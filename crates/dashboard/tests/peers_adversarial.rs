use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use superheavy_core::{
    Bypass, ETag, FileCatalog, Object, ObjectPath, ObjectStore, PutMode, SourceId, StoreError,
};
use superheavy_dashboard::{Dashboard, Mirror, Peers, serve};
use superheavy_store::DirectoryStore;
use superheavy_telemetry::Fallbacks;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

struct Slow {
    inner: DirectoryStore,
    delay: Duration,
}

impl ObjectStore for Slow {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        tokio::time::sleep(self.delay).await;
        self.inner.get(path).await
    }
    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        self.inner.put(path, bytes, mode).await
    }
    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        tokio::time::sleep(self.delay).await;
        self.inner.list(prefix).await
    }
    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

struct Server {
    addr: SocketAddr,
    _root: tempfile::TempDir,
}

fn start(listener: TcpListener, served: u64, delay: Duration, peers: Option<Peers>) -> Server {
    let root = tempfile::tempdir().unwrap();
    let inner = DirectoryStore::open(&root.path().join("copy")).unwrap();
    let fallbacks = Arc::new(Fallbacks::default());
    for _ in 0..served {
        fallbacks.served();
    }
    let dashboard = Dashboard::new(
        fallbacks,
        Vec::new(),
        Some(Mirror {
            catalog: FileCatalog::new(Slow { inner, delay }),
            source: SourceId("ACME-PROD".into()),
            bypass: Bypass::default(),
        }),
        None,
    );
    let dashboard = match peers {
        Some(p) => dashboard.with_peers(p),
        None => dashboard,
    };
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Arc::new(dashboard)));
    Server { addr, _root: root }
}

async fn try_get(addr: SocketAddr, path: &str) -> Option<Value> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    stream
        .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
        .await
        .ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.ok()?;
    let raw = String::from_utf8(raw).ok()?;
    let (head, body) = raw.split_once("\r\n\r\n")?;
    head.starts_with("HTTP/1.1 200").then_some(())?;
    serde_json::from_str(body).ok()
}

async fn get(addr: SocketAddr, path: &str) -> Value {
    try_get(addr, path).await.expect("a 200 JSON answer")
}

async fn bind() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

async fn fake(
    reply: Vec<u8>,
    drip: Option<Duration>,
) -> (SocketAddr, Arc<std::sync::Mutex<Vec<String>>>) {
    let listener = bind().await;
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let reply = reply.clone();
            let log = log.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                log.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..n]).into_owned());
                match drip {
                    None => {
                        let _ = stream.write_all(&reply).await;
                    }
                    Some(every) => {
                        let _ = stream.write_all(&reply).await;
                        loop {
                            if stream.write_all(b" ").await.is_err() {
                                break;
                            }
                            tokio::time::sleep(every).await;
                        }
                    }
                }
            });
        }
    });
    (addr, seen)
}

fn ok_json(body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_catalog_keeps_every_server_in_the_first_answer() {
    let (a, b) = (bind().await, bind().await);
    let all = vec![a.local_addr().unwrap(), b.local_addr().unwrap()];
    let delay = Duration::from_millis(900);
    let a = start(a, 10, delay, Some(Peers::addresses(all.clone())));
    let _b = start(b, 20, delay, Some(Peers::addresses(all)));
    let status = get(a.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 2, "total": 2 }));
    assert_eq!(status["statements"]["superheavy"], json!(30));
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_clients_never_count_a_server_twice() {
    let (a, b, c) = (bind().await, bind().await, bind().await);
    let all = vec![
        a.local_addr().unwrap(),
        b.local_addr().unwrap(),
        c.local_addr().unwrap(),
    ];
    let a = start(a, 1, Duration::ZERO, Some(Peers::addresses(all.clone())));
    let _b = start(b, 1, Duration::ZERO, Some(Peers::addresses(all.clone())));
    let _c = start(c, 1, Duration::ZERO, Some(Peers::addresses(all)));
    let mut clients = tokio::task::JoinSet::new();
    for _ in 0..64 {
        let addr = a.addr;
        clients.spawn(async move { try_get(addr, "/api/status").await });
    }
    while let Some(answer) = clients.join_next().await {
        if let Some(status) = answer.unwrap() {
            assert_eq!(status["servers"]["total"], json!(3), "{status}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_names_that_resolve_as_addresses_are_refused() {
    for name in [
        "127.1:8086",
        "2130706433:8086",
        "0x7f000001:8086",
        "169.254.43518:8086",
        "0177.0.0.1:8086",
    ] {
        assert!(name.parse::<Peers>().is_err(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ipv6_servers_add_up_and_a_server_on_ipv6_still_counts_itself() {
    let Ok(a) = TcpListener::bind("[::1]:0").await else {
        return;
    };
    let b = TcpListener::bind("[::1]:0").await.unwrap();
    let all = vec![a.local_addr().unwrap(), b.local_addr().unwrap()];
    let a = start(a, 3, Duration::ZERO, Some(Peers::addresses(all.clone())));
    let _b = start(b, 4, Duration::ZERO, Some(Peers::addresses(all)));
    let status = get(a.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 2, "total": 2 }));
    assert_eq!(status["statements"]["superheavy"], json!(7));

    let (spy, seen) = fake(ok_json("{}"), None).await;
    let v6 = TcpListener::bind("[::1]:0").await.unwrap();
    let me = v6.local_addr().unwrap();
    let server = start(v6, 1, Duration::ZERO, Some(Peers::addresses(vec![me, spy])));
    let status = get(server.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 1, "total": 2 }));
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn hostile_answers_are_bounded_and_counted_only_when_well_formed() {
    let l = bind().await;
    let me = l.local_addr().unwrap();
    let head = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 100000000\r\n\r\n{\"x\":\"";
    let (drip, _) = fake(head.as_bytes().to_vec(), Some(Duration::from_millis(50))).await;
    let mut big = String::from(
        "{\"instance\":\"big\",\"uptime_seconds\":1,\"statements\":{\"superheavy\":1000,\"snowflake\":0},\"fallbacks\":[],\"bypass\":false,\"pad\":\"",
    );
    big.push_str(&"a".repeat(2 << 20));
    big.push_str("\"}");
    let (huge, _) = fake(ok_json(&big), None).await;
    let max = json!({
        "instance": "m1",
        "uptime_seconds": u64::MAX,
        "statements": { "superheavy": u64::MAX, "snowflake": u64::MAX },
        "fallbacks": [{ "reason": "udf", "count": u64::MAX }],
        "bypass": false,
    })
    .to_string();
    let (m1, _) = fake(ok_json(&max), None).await;
    let (m2, _) = fake(ok_json(&max.replace("m1", "m2")), None).await;
    let negative = r#"{"instance":"neg","uptime_seconds":1,"statements":{"superheavy":-5,"snowflake":0},"fallbacks":[],"bypass":false}"#;
    let (n, _) = fake(ok_json(negative), None).await;
    let float = r#"{"instance":"flt","uptime_seconds":1,"statements":{"superheavy":1e30,"snowflake":0},"fallbacks":[],"bypass":false}"#;
    let (f, _) = fake(ok_json(float), None).await;
    let redirect = b"HTTP/1.1 302 Found\r\nlocation: http://169.254.169.254/latest/meta-data/\r\ncontent-length: 0\r\n\r\n".to_vec();
    let (r, _) = fake(redirect, None).await;
    let server = start(
        l,
        1,
        Duration::ZERO,
        Some(Peers::addresses(vec![me, drip, huge, m1, m2, n, f, r])),
    );
    let asked = Instant::now();
    let status = get(server.addr, "/api/status").await;
    assert!(
        asked.elapsed() < Duration::from_millis(1500),
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(status["servers"], json!({ "reporting": 3, "total": 8 }));
    assert_eq!(
        status["statements"],
        json!({ "superheavy": u64::MAX, "snowflake": u64::MAX, "hit_rate": 0.5 })
    );
    assert_eq!(
        status["fallbacks"],
        json!([{ "reason": "udf", "count": u64::MAX }])
    );
    assert_eq!(status["uptime_seconds"], json!(u64::MAX));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_past_the_polling_limit_still_counts_itself_once() {
    let l = bind().await;
    let me = l.local_addr().unwrap();
    let mut held = Vec::new();
    for _ in 0..99 {
        held.push(bind().await);
    }
    let mut list: Vec<SocketAddr> = held.iter().map(|l| l.local_addr().unwrap()).collect();
    list.push(me);
    let server = start(l, 1, Duration::ZERO, Some(Peers::addresses(list)));
    let status = get(server.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 1, "total": 100 }));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_without_an_instance_id_is_asked_once_and_not_counted() {
    let l = bind().await;
    let me = l.local_addr().unwrap();
    let old = r#"{"version":"0.1.0","uptime_seconds":5,"statements":{"superheavy":9,"snowflake":0,"hit_rate":1.0},"fallbacks":[],"bypass":false}"#;
    let (o, seen) = fake(ok_json(old), None).await;
    let server = start(l, 1, Duration::ZERO, Some(Peers::addresses(vec![me, o])));
    let status = get(server.addr, "/api/status").await;
    assert_eq!(status["servers"], json!({ "reporting": 1, "total": 2 }));
    assert_eq!(status["statements"]["superheavy"], json!(1));
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(
        seen[0].starts_with("GET /api/status?local=1 "),
        "{}",
        seen[0]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dual_stack_listener_counts_itself_once() {
    let Ok(a) = TcpListener::bind("[::]:0").await else {
        return;
    };
    let port = a.local_addr().unwrap().port();
    let a_v4 = SocketAddr::from(([127, 0, 0, 1], port));
    let b = bind().await;
    let all = vec![a_v4, b.local_addr().unwrap()];
    let _a = start(a, 10, Duration::ZERO, Some(Peers::addresses(all.clone())));
    let _b = start(b, 20, Duration::ZERO, Some(Peers::addresses(all)));
    for _ in 0..3 {
        let status = get(a_v4, "/api/status").await;
        assert_eq!(status["servers"], json!({ "reporting": 2, "total": 2 }));
        assert_eq!(status["statements"]["superheavy"], json!(30));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dual_stack_peer_counts_once_from_either_side() {
    let a = bind().await;
    let Ok(b) = TcpListener::bind("[::]:0").await else {
        return;
    };
    let b_v4 = SocketAddr::from(([127, 0, 0, 1], b.local_addr().unwrap().port()));
    let all = vec![a.local_addr().unwrap(), b_v4];
    let a = start(a, 10, Duration::ZERO, Some(Peers::addresses(all.clone())));
    let _b = start(b, 20, Duration::ZERO, Some(Peers::addresses(all)));
    for addr in [a.addr, b_v4] {
        let status = get(addr, "/api/status").await;
        assert_eq!(status["servers"], json!({ "reporting": 2, "total": 2 }));
        assert_eq!(status["statements"]["superheavy"], json!(30));
    }
}
