use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use superheavy_core::{
    Bypass, Catalog, CommittedCopy, ETag, FileCatalog, IcebergLocation, Ident, MirrorTable, Object,
    ObjectPath, ObjectStore, PutMode, SnapshotId, SourceId, SourceInstant, SourceVersion,
    StoreError, TableRef, TableState, Watermark,
};
use superheavy_dashboard::{
    DEADLINE, Dashboard, Mirror, estimate_savings, freshness, names_this_host, serve,
};
use superheavy_estimate::report::{Row, csv};
use superheavy_store::DirectoryStore;
use superheavy_telemetry::Fallbacks;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SECRET: &str = "4111-1111-1111-1111";
const NOV_2: i64 = 1_793_577_600;

fn table(source: &str, name: &str) -> TableRef {
    TableRef {
        source: SourceId(source.into()),
        path: ["SALES", "PUBLIC", name].map(|p| Ident(p.into())).to_vec(),
    }
}

fn copied(table: TableRef, rows: u64, read_at_s: i64) -> TableState {
    let mut state = TableState::new(table.clone(), SourceInstant(0));
    state.revision = 1;
    state.copy = Some(CommittedCopy {
        equal_at_read: true,
        mirror: MirrorTable {
            table,
            iceberg: IcebergLocation("s3://acme-private-bucket/mirror/orders".into()),
            snapshot: SnapshotId(7),
        },
        metadata: ObjectPath("mirror/orders/metadata/v1.json".into()),
        columns: Vec::new(),
        rows,
        source_version: Some(SourceVersion::new(vec![1, 2, 3])),
        opened_at: SourceInstant(read_at_s * 1_000_000_000 - 1),
        read_at: SourceInstant(read_at_s * 1_000_000_000),
        confirmed_at: None,
    });
    state
}

fn estimate_csv() -> String {
    let row = |section: &'static str, item: &str, value: f64, formula: &str| Row {
        section,
        item: item.into(),
        value,
        unit: "USD/month",
        formula: formula.into(),
    };
    csv(&[
        row("input", "lookback_days", 30.0, "2026-11-01 to 2026-12-01"),
        row(
            "by_role_user",
            &format!("ANALYST/jane@acme.com {SECRET}"),
            3.0,
            "QUERY_ATTRIBUTION_HISTORY",
        ),
        row(
            "savings",
            "net_low_usd_per_month",
            1234.5,
            "snowflake_saved_low x credit_price, - infrastructure",
        ),
        row(
            "savings",
            "net_high_usd_per_month",
            5678.25,
            "snowflake_saved_high x credit_price - infrastructure",
        ),
    ])
}

struct Running {
    addr: SocketAddr,
    root: tempfile::TempDir,
    fallbacks: Arc<Fallbacks>,
    bypass: Bypass,
}

async fn start() -> Running {
    let root = tempfile::tempdir().unwrap();
    let store = DirectoryStore::open(&root.path().join("mirror")).unwrap();
    let catalog = FileCatalog::new(store.clone());
    catalog
        .commit(&copied(table("ACME-PROD", "ORDERS"), 42, NOV_2), None)
        .await
        .unwrap();
    catalog
        .commit(
            &TableState::new(table("ACME-PROD", "CUSTOMERS_PII"), SourceInstant(0)),
            None,
        )
        .await
        .unwrap();
    catalog
        .commit(&copied(table("OTHER-ACCOUNT", "PAYROLL"), 9, NOV_2), None)
        .await
        .unwrap();
    std::fs::write(root.path().join("estimate.csv"), estimate_csv()).unwrap();
    let fallbacks = Arc::new(Fallbacks::default());
    fallbacks.set_counting(false);
    fallbacks.served();
    fallbacks.served();
    fallbacks.live(&format!("unsupported:function:ACME_SECRET_UDF('{SECRET}')"));
    fallbacks.live("not_copied:SALES.PUBLIC.SECRET_PAYROLL");
    fallbacks.live("not_copied:SALES.PUBLIC.SECRET_PAYROLL");
    let bypass = Bypass::default();
    let dashboard = Dashboard::new(
        fallbacks.clone(),
        Vec::new(),
        Some(Mirror {
            catalog: FileCatalog::new(store),
            source: SourceId("ACME-PROD".into()),
            bypass: bypass.clone(),
        }),
        Some(root.path().join("estimate.csv")),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, Arc::new(dashboard)));
    Running {
        addr,
        root,
        fallbacks,
        bypass,
    }
}

struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

async fn request(addr: SocketAddr, method: &str, path: &str) -> Answer {
    raw(
        addr,
        &format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n\r\n"),
    )
    .await
}

async fn raw(addr: SocketAddr, text: &str) -> Answer {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(text.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8(raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("a full response");
    let mut lines = head.lines();
    let status = lines.next().unwrap()[9..12].parse().unwrap();
    let headers = lines
        .map(|l| {
            let (n, v) = l.split_once(':').unwrap();
            (n.to_string(), v.trim().to_string())
        })
        .collect();
    Answer {
        status,
        headers,
        body: body.to_string(),
    }
}

#[tokio::test]
async fn the_page_loads_only_its_own_script_and_style() {
    let running = start().await;
    let page = request(running.addr, "GET", "/").await;
    assert_eq!(page.status, 200);
    assert_eq!(
        page.header("content-type"),
        Some("text/html; charset=utf-8")
    );
    let policy = page.header("content-security-policy").expect("a policy");
    assert!(policy.starts_with(
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self';"
    ));
    assert!(policy.contains("frame-ancestors 'none'"));
    assert_eq!(page.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(page.header("cache-control"), Some("no-store"));
    assert!(
        page.body
            .contains("<script src=\"/app.js\" defer></script>")
    );
    assert!(
        page.body
            .contains("<link rel=\"stylesheet\" href=\"/app.css\">")
    );
    assert_eq!(page.body.matches("<script").count(), 1);
    assert_eq!(page.body.matches("<link").count(), 1);
    assert_eq!(page.body.matches("src=").count(), 1);
    assert_eq!(page.body.matches("href=").count(), 1);

    let script = request(running.addr, "GET", "/app.js").await;
    assert_eq!(script.status, 200);
    assert_eq!(
        script.header("content-type"),
        Some("text/javascript; charset=utf-8")
    );
    assert!(script.body.contains("fetch(\"/api/status\""));
    for unsafe_sink in [
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
        "Function(",
    ] {
        assert!(!script.body.contains(unsafe_sink), "{unsafe_sink}");
    }
    let style = request(running.addr, "GET", "/app.css").await;
    assert_eq!(style.status, 200);
    assert_eq!(
        style.header("content-type"),
        Some("text/css; charset=utf-8")
    );

    for body in [&page.body, &script.body, &style.body] {
        let lower = body.to_lowercase();
        for external in [
            "http:",
            "https:",
            "//",
            "@import",
            "url(",
            "fetch(\"http",
            "websocket",
        ] {
            assert!(!lower.contains(external), "{external}");
        }
        assert_eq!(
            lower.matches("fetch(").count(),
            lower.matches("fetch(\"/api/status\"").count()
        );
    }
}

#[tokio::test]
async fn anything_but_a_get_of_a_known_path_is_refused() {
    let running = start().await;
    let post = request(running.addr, "POST", "/api/status").await;
    assert_eq!(post.status, 405);
    assert_eq!(post.header("allow"), Some("GET"));
    assert_eq!(request(running.addr, "PUT", "/").await.status, 405);
    assert_eq!(request(running.addr, "DELETE", "/").await.status, 405);
    assert_eq!(
        request(running.addr, "GET", "/api/status/../../etc")
            .await
            .status,
        404
    );
    assert_eq!(
        request(running.addr, "GET", "/index.html").await.status,
        404
    );
}

#[tokio::test]
async fn status_reports_counts_reasons_bypass_freshness_and_savings() {
    let running = start().await;
    let answer = request(running.addr, "GET", "/api/status").await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.header("content-type"), Some("application/json"));
    let status: Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(
        status["statements"],
        json!({ "superheavy": 2, "snowflake": 3, "hit_rate": 0.4 })
    );
    assert_eq!(
        status["fallbacks"],
        json!([{ "reason": "not_copied", "count": 2 }, { "reason": "udf", "count": 1 }])
    );
    assert_eq!(status["bypass"], json!(false));
    assert_eq!(
        status["savings"],
        json!({
            "net_low_usd_per_month": 1234.5,
            "net_high_usd_per_month": 5678.25,
            "lookback_days": 30.0,
        })
    );
    assert_eq!(
        status["tables"],
        json!([
            {
                "table": "SALES.PUBLIC.CUSTOMERS_PII",
                "state": "not_copied",
                "rows": null,
                "copied_at": null,
                "confirmed_at": null,
                "changed_at": null,
            },
            {
                "table": "SALES.PUBLIC.ORDERS",
                "state": "confirmed",
                "rows": 42,
                "copied_at": "2026-11-02T00:00:00Z",
                "confirmed_at": "2026-11-02T00:00:00Z",
                "changed_at": null,
            },
        ])
    );
    assert_eq!(status["tables_error"], Value::Null);

    running.bypass.set(true);
    running.fallbacks.live("bypass");
    let status: Value =
        serde_json::from_str(&request(running.addr, "GET", "/api/status").await.body).unwrap();
    assert_eq!(status["bypass"], json!(true));
    assert_eq!(status["statements"]["snowflake"], json!(4));
}

#[tokio::test]
async fn status_carries_no_sql_literals_names_paths_or_locations() {
    let running = start().await;
    let body = request(running.addr, "GET", "/api/status").await.body;
    let root = running.root.path().to_string_lossy().into_owned();
    for leak in [
        SECRET,
        "4111",
        "ACME_SECRET_UDF",
        "SECRET_PAYROLL",
        "PAYROLL",
        "OTHER-ACCOUNT",
        "ACME-PROD",
        "jane@acme.com",
        "acme-private-bucket",
        "metadata/v1.json",
        "s3://",
        "estimate.csv",
        "credit_price",
        root.as_str(),
    ] {
        assert!(!body.contains(leak), "{leak} in {body}");
    }
    let status: Value = serde_json::from_str(&body).unwrap();
    let keys: BTreeSet<&str> = status
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        BTreeSet::from([
            "version",
            "uptime_seconds",
            "statements",
            "fallbacks",
            "bypass",
            "savings",
            "tables",
            "tables_error",
        ])
    );
}

#[derive(Clone)]
struct Broken {
    stalls: bool,
}

impl Broken {
    async fn fail<T>(&self) -> Result<T, StoreError> {
        if self.stalls {
            std::future::pending::<()>().await;
        }
        Err(StoreError::Other(
            format!("s3://acme-private-bucket/mirror denied for AKIAEXAMPLE {SECRET}").into(),
        ))
    }
}

impl ObjectStore for Broken {
    async fn get(&self, _: &ObjectPath) -> Result<Object, StoreError> {
        self.fail().await
    }

    async fn put(&self, _: &ObjectPath, _: Vec<u8>, _: PutMode) -> Result<ETag, StoreError> {
        self.fail().await
    }

    async fn list(&self, _: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.fail().await
    }

    async fn delete(&self, _: &ObjectPath) -> Result<(), StoreError> {
        self.fail().await
    }
}

fn broken(stalls: bool) -> Dashboard<Broken> {
    Dashboard::new(
        Arc::new(Fallbacks::default()),
        Vec::new(),
        Some(Mirror {
            catalog: FileCatalog::new(Broken { stalls }),
            source: SourceId("ACME-PROD".into()),
            bypass: Bypass::default(),
        }),
        Some("/nonexistent/acme/estimate.csv".into()),
    )
}

#[tokio::test]
async fn an_unreadable_catalog_is_reported_without_its_error_text() {
    let status = broken(false).status().await;
    let text = status.to_string();
    for leak in ["acme", "AKIA", "4111", "s3://"] {
        assert!(!text.contains(leak), "{leak} in {text}");
    }
    assert_eq!(status["tables"], Value::Null);
    assert_eq!(
        status["tables_error"],
        json!("the copy's catalog cannot be read")
    );
    assert_eq!(status["savings"], Value::Null);
    assert_eq!(status["bypass"], json!(false));
    assert_eq!(status["statements"]["hit_rate"], Value::Null);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_catalog_holds_the_status_for_at_most_five_seconds() {
    let dashboard = broken(true);
    let started = tokio::time::Instant::now();
    let status = dashboard.status().await;
    assert_eq!(started.elapsed(), Duration::from_secs(5));
    assert_eq!(
        status["tables_error"],
        json!("reading the copy's catalog took longer than 5 s")
    );
    let again = tokio::time::Instant::now();
    dashboard.status().await;
    assert_eq!(again.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_client_that_never_finishes_its_headers_is_cut_off_at_the_deadline() {
    let running = start().await;
    for partial in [&b"GET / HTTP/1.1\r\nHost: localhost\r\n"[..], b"G", b""] {
        let mut stream = TcpStream::connect(running.addr).await.unwrap();
        stream.write_all(partial).await.unwrap();
        let started = tokio::time::Instant::now();
        let mut buffer = [0u8; 1024];
        let mut read = Vec::new();
        loop {
            match stream.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(n) => read.extend_from_slice(&buffer[..n]),
            }
        }
        let waited = started.elapsed();
        assert!(waited >= DEADLINE, "{waited:?} for {partial:?}");
        assert!(
            waited < DEADLINE + Duration::from_secs(1),
            "{waited:?} for {partial:?}"
        );
        let read = String::from_utf8_lossy(&read);
        assert!(!read.contains("200 OK"), "{read}");
    }
    assert_eq!(request(running.addr, "GET", "/").await.status, 200);
}

#[test]
fn loopback_and_allowed_networks_are_admitted_and_nothing_else() {
    let dashboard = Dashboard::<DirectoryStore>::new(
        Arc::new(Fallbacks::default()),
        vec!["10.0.0.0/8".parse().unwrap()],
        None,
        None,
    );
    for admitted in [
        "127.0.0.1",
        "::1",
        "::ffff:127.0.0.1",
        "10.1.2.3",
        "::ffff:10.1.2.3",
    ] {
        assert!(dashboard.admits(admitted.parse().unwrap()), "{admitted}");
    }
    for refused in ["192.168.1.1", "11.0.0.1", "2001:db8::1", "0.0.0.0"] {
        assert!(!dashboard.admits(refused.parse().unwrap()), "{refused}");
    }
}

#[test]
fn a_table_changed_or_written_through_since_its_copy_says_so() {
    let mut state = copied(table("ACME-PROD", "ORDERS"), 42, NOV_2);
    state.changed_at = Some(SourceInstant((NOV_2 + 90) * 1_000_000_000));
    let watermark = Watermark::Copied {
        source_version: None,
        equal_at: BTreeSet::from([
            SourceInstant(NOV_2 * 1_000_000_000),
            SourceInstant((NOV_2 + 60) * 1_000_000_000),
        ]),
    };
    let shown = freshness(&state, &watermark);
    assert_eq!(shown["state"], json!("changed"));
    assert_eq!(shown["confirmed_at"], json!("2026-11-02T00:01:00Z"));
    assert_eq!(shown["changed_at"], json!("2026-11-02T00:01:30Z"));

    let mut fenced = copied(table("ACME-PROD", "ORDERS"), 42, NOV_2);
    fenced.write_fence = Some(SourceInstant((NOV_2 + 30) * 1_000_000_000));
    let shown = freshness(&fenced, &watermark);
    assert_eq!(shown["state"], json!("changed"));
    assert_eq!(shown["changed_at"], json!("2026-11-02T00:00:30Z"));
}

#[test]
fn only_the_savings_numbers_are_read_from_the_estimate() {
    assert_eq!(
        estimate_savings(&estimate_csv()),
        json!({
            "net_low_usd_per_month": 1234.5,
            "net_high_usd_per_month": 5678.25,
            "lookback_days": 30.0,
        })
    );
    assert_eq!(
        estimate_savings("section,item,value,unit,formula\n"),
        Value::Null
    );
    assert_eq!(
        estimate_savings(
            "savings,net_low_usd_per_month,NaN,USD/month,x\nsavings,net_high_usd_per_month,1,USD/month,x\n"
        ),
        Value::Null
    );
}

#[tokio::test]
async fn a_request_naming_another_host_is_refused() {
    let running = start().await;
    let port = running.addr.port();
    for (host, status) in [
        (format!("127.0.0.1:{port}"), 200),
        ("localhost".to_string(), 200),
        (format!("LOCALHOST:{port}"), 200),
        ("[::1]:8086".to_string(), 200),
        ("rebind.example.com".to_string(), 421),
        (format!("rebind.example.com:{port}"), 421),
        ("127.0.0.1.nip.io".to_string(), 421),
        ("localhost.example.com".to_string(), 421),
        ("127.0.0.1:".to_string(), 421),
        ("127.0.0.1:80:80".to_string(), 421),
    ] {
        let answer = raw(
            running.addr,
            &format!("GET /api/status HTTP/1.1\r\nHost: {host}\r\n\r\n"),
        )
        .await;
        assert_eq!(answer.status, status, "{host}");
        if status != 200 {
            assert!(!answer.body.contains("statements"), "{host}");
        }
    }
    for text in [
        "GET /api/status HTTP/1.0\r\n\r\n".to_string(),
        "GET /api/status HTTP/1.1\r\nHost: localhost\r\nHost: rebind.example.com\r\n\r\n"
            .to_string(),
        format!(
            "GET http://rebind.example.com:{port}/api/status HTTP/1.1\r\nHost: localhost\r\n\r\n"
        ),
    ] {
        let answer = raw(running.addr, &text).await;
        assert!(
            answer.status == 421 || answer.status == 400,
            "{text:?}: {}",
            answer.status
        );
        assert!(!answer.body.contains("statements"), "{text:?}");
    }
}

#[test]
fn only_ip_literals_and_localhost_name_this_host() {
    for named in [
        "127.0.0.1",
        "10.1.2.3:8086",
        "localhost",
        "Localhost:1",
        "[::1]",
        "[fe80::1]:65535",
    ] {
        assert!(names_this_host(named), "{named}");
    }
    for other in [
        "",
        ":8086",
        "example.com",
        "localhost.",
        "127.0.0.1.example.com",
        "[::1",
        "[example]:80",
        "[::1]x",
        "127.0.0.1:",
        "127.0.0.1:123456",
        "127.0.0.1:8o",
        "::1",
        "1.2.3.4:5:6",
    ] {
        assert!(!names_this_host(other), "{other:?}");
    }
}

#[tokio::test]
async fn without_a_mirror_nothing_is_counted_or_shown_as_counted() {
    let fallbacks = Arc::new(Fallbacks::default());
    fallbacks.live("bypass");
    let dashboard = Dashboard::<DirectoryStore>::new(fallbacks, Vec::new(), None, None);
    let status = dashboard.status().await;
    assert_eq!(status["statements"], Value::Null);
    assert_eq!(status["fallbacks"], Value::Null);
    assert_eq!(status["bypass"], Value::Null);
    assert_eq!(status["tables"], json!([]));
}
