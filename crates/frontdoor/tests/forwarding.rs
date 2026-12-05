use std::collections::VecDeque;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use serde_json::{Value as Json, json};
use sha2::Digest;
use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;

type Reply = (Vec<(&'static str, &'static str)>, Bytes);

const DROP: (&str, &str) = ("x-test", "drop");

const SLOW: (&str, &str) = ("x-test", "slow");

const GATE: (&str, &str) = ("x-test", "gate");

#[derive(Clone, Debug)]
struct Received {
    method: String,
    path_and_query: String,
    headers: http::HeaderMap,
    body: Bytes,
}

#[derive(Clone, Default)]
struct Upstream {
    received: Arc<Mutex<Vec<Received>>>,
    replies: Arc<Mutex<VecDeque<Reply>>>,
    gate: Arc<tokio::sync::Notify>,
}

impl Upstream {
    async fn start(&self) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let this = this.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(
                        move |request: http::Request<hyper::body::Incoming>| {
                            let this = this.clone();
                            async move {
                                let (parts, body) = request.into_parts();
                                let body = body.collect().await.unwrap().to_bytes();
                                this.received.lock().unwrap().push(Received {
                                    method: parts.method.to_string(),
                                    path_and_query: parts.uri.path_and_query().unwrap().to_string(),
                                    headers: parts.headers,
                                    body,
                                });
                                let (headers, body) = this
                                    .replies
                                    .lock()
                                    .unwrap()
                                    .pop_front()
                                    .expect("a scripted reply for every request");
                                if headers.contains(&GATE) {
                                    this.gate.notified().await;
                                }
                                if headers.contains(&DROP) {
                                    return Err(std::io::Error::other("connection dropped"));
                                }
                                if headers.contains(&HANG) {
                                    std::future::pending::<()>().await;
                                }
                                if headers.contains(&SLOW) {
                                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                                }
                                let mut response = http::Response::new(Full::new(body));
                                for (k, v) in headers {
                                    if k == "x-test" {
                                        continue;
                                    }
                                    if k == "x-test-status" {
                                        *response.status_mut() = v.parse().unwrap();
                                    } else {
                                        response.headers_mut().insert(k, v.parse().unwrap());
                                    }
                                }
                                Ok(response)
                            }
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        addr
    }

    fn reply(&self, body: Json) {
        self.reply_raw(
            vec![("content-type", "application/json")],
            serde_json::to_vec(&body).unwrap().into(),
        );
    }

    fn reply_raw(&self, headers: Vec<(&'static str, &'static str)>, body: Bytes) {
        self.replies.lock().unwrap().push_back((headers, body));
    }

    fn received(&self) -> Vec<Received> {
        self.received.lock().unwrap().clone()
    }

    async fn all_replies_taken(&self) {
        while !self.replies.lock().unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    fn open_gate(&self) {
        self.gate.notify_one();
    }
}

struct Door {
    addr: SocketAddr,
    audit: PathBuf,
}

async fn front_door(dir: &Path, name: &str, upstream: SocketAddr, allow: &str) -> Door {
    door_with(
        dir,
        name,
        upstream,
        "127.0.0.1:0",
        &format!("allow = [\"{allow}\"]"),
    )
    .await
}

async fn door_with(
    dir: &Path,
    name: &str,
    upstream: SocketAddr,
    listen: &str,
    clients: &str,
) -> Door {
    let config = dir.join(format!("{name}.toml"));
    std::fs::write(
        &config,
        format!(
            "listen = \"{listen}\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"{name}.jsonl\"\n\
             session_store = \"sessions\"\n[clients]\n{clients}\n"
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let addr = door.local_addr();
    tokio::spawn(door.serve());
    Door {
        addr: SocketAddr::from(([127, 0, 0, 1], addr.port())),
        audit: dir.join(format!("{name}.jsonl")),
    }
}

async fn raw(
    door: &Door,
    method: &str,
    target: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let mut head = format!(
        "{method} {target} HTTP/1.1\r\nhost: {}\r\nconnection: close\r\ncontent-length: {}\r\n",
        door.addr,
        body.len()
    );
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8_lossy(&response).into_owned();
    let status = response
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, response)
}

fn statements(door: &Door) -> usize {
    audit(door)
        .iter()
        .filter(|r| r["event"] == "statement")
        .count()
}

fn client() -> reqwest::Client {
    reqwest::Client::builder().no_gzip().build().unwrap()
}

async fn post(door: &Door, path: &str, token: Option<&str>, body: Json) -> Json {
    let mut request = client()
        .post(format!("http://{}{path}", door.addr))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&body).unwrap());
    if let Some(token) = token {
        request = request.header("authorization", format!("Snowflake Token=\"{token}\""));
    }
    request.send().await.unwrap().json().await.unwrap()
}

fn audit(door: &Door) -> Vec<Json> {
    std::fs::read_to_string(&door.audit)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn audited_text(door: &Door) -> Vec<(String, String)> {
    audit(door)
        .iter()
        .flat_map(|record| record.as_object().unwrap())
        .filter(|(name, _)| {
            !matches!(name.as_str(), "time" | "front_door") && !name.ends_with("_sha256")
        })
        .map(|(name, value)| (name.clone(), value.to_string()))
        .collect()
}

fn session(dir: &Path, id: &str) -> Option<Json> {
    let path = dir.join(format!("sessions/objects/front-door/sessions/{id}.json"));
    std::fs::read(path)
        .ok()
        .map(|b| serde_json::from_slice(&b).unwrap())
}

fn login_reply(session: u64, token: &str) -> Json {
    json!({
        "data": {
            "token": token, "masterToken": "master", "sessionId": session,
            "parameters": [{"name": "AUTOCOMMIT", "value": true}, {"name": "TIMEZONE", "value": "UTC"}],
            "sessionInfo": {"databaseName": "DB", "schemaName": "PUBLIC", "warehouseName": "WH", "roleName": "ANALYST"}
        },
        "code": null, "message": null, "success": true
    })
}

fn query_reply(query_id: &str, schema: &str) -> Json {
    json!({
        "data": {
            "queryId": query_id, "rowtype": [], "rowset": [], "queryResultFormat": "json",
            "parameters": [{"name": "TIMEZONE", "value": "UTC"}],
            "finalDatabaseName": "DB", "finalSchemaName": schema,
            "finalWarehouseName": "WH", "finalRoleName": "ANALYST"
        },
        "code": null, "success": true
    })
}

fn query(sql: &str) -> Json {
    json!({"sqlText": sql, "asyncExec": false, "sequenceId": 1, "querySubmissionTime": 0})
}

async fn login(door: &Door, upstream: &Upstream, session: u64, token: &str) {
    upstream.reply(login_reply(session, token));
    let answer = post(
        door,
        "/session/v1/login-request?databaseName=DB&roleName=ANALYST",
        None,
        json!({"data": {"LOGIN_NAME": "ALICE", "ACCOUNT_NAME": "ACME"}}),
    )
    .await;
    assert_eq!(answer["success"], json!(true));
}

#[tokio::test]
async fn requests_and_responses_pass_through_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let snowflake = upstream.start().await;
    let door = front_door(dir.path(), "a", snowflake, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;

    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&serde_json::to_vec(&query("select 1")).unwrap())
        .unwrap();
    let sent = gz.finish().unwrap();
    let mut reply = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    reply
        .write_all(&serde_json::to_vec(&query_reply("q1", "PUBLIC")).unwrap())
        .unwrap();
    let reply = Bytes::from(reply.finish().unwrap());
    upstream.reply_raw(
        vec![
            ("content-encoding", "gzip"),
            ("content-type", "application/json"),
            ("x-snowflake-test", "kept"),
        ],
        reply.clone(),
    );
    let response = client()
        .post(format!(
            "http://{}/queries/v1/query-request?requestId=r-1&request_guid=g",
            door.addr
        ))
        .header("authorization", "Snowflake Token=\"t1\"")
        .header("content-encoding", "gzip")
        .header("accept", "application/snowflake")
        .header("user-agent", "PythonConnector/5.2.0")
        .body(sent.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.headers()["x-snowflake-test"], "kept");
    assert_eq!(response.headers()["content-encoding"], "gzip");
    assert_eq!(response.bytes().await.unwrap(), reply);

    upstream.reply_raw(vec![], Bytes::from_static(b"\x00\x01opaque"));
    let response = client()
        .get(format!("http://{}/monitoring/queries/q1?x=1", door.addr))
        .header("authorization", "Snowflake Token=\"t1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.bytes().await.unwrap(),
        Bytes::from_static(b"\x00\x01opaque")
    );

    let received = upstream.received();
    assert_eq!(
        received[0].path_and_query,
        "/session/v1/login-request?databaseName=DB&roleName=ANALYST"
    );
    let statement = &received[1];
    assert_eq!(statement.method, "POST");
    assert_eq!(
        statement.path_and_query,
        "/queries/v1/query-request?requestId=r-1&request_guid=g"
    );
    assert_eq!(statement.body, Bytes::from(sent));
    for (name, value) in [
        ("authorization", "Snowflake Token=\"t1\""),
        ("content-encoding", "gzip"),
        ("accept", "application/snowflake"),
        ("user-agent", "PythonConnector/5.2.0"),
    ] {
        assert_eq!(statement.headers[name], value, "{name}");
    }
    assert_eq!(statement.headers["host"], snowflake.to_string());
    assert_eq!(received[2].method, "GET");
    assert_eq!(received[2].path_and_query, "/monitoring/queries/q1?x=1");
}

#[tokio::test]
async fn clients_outside_the_allowlist_never_reach_snowflake() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "10.0.0.0/8").await;
    let response = client()
        .post(format!("http://{}/session/v1/login-request", door.addr))
        .body("{\"data\":{\"LOGIN_NAME\":\"ALICE\"}}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    let body: Json = response.json().await.unwrap();
    assert_eq!(body["success"], json!(false));
    assert!(upstream.received().is_empty());
    let records = audit(&door);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["event"], "refused");
    assert_eq!(records[0]["client_ip"], "127.0.0.1");
}

#[tokio::test]
async fn one_session_moves_between_front_doors() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let snowflake = upstream.start().await;
    let a = front_door(dir.path(), "a", snowflake, "127.0.0.1/32").await;
    let b = front_door(dir.path(), "b", snowflake, "127.0.0.1/32").await;

    login(&a, &upstream, 42, "t1").await;
    upstream.reply(query_reply("q1", "STAGING"));
    post(
        &b,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("use schema STAGING"),
    )
    .await;
    upstream.reply(query_reply("q2", "STAGING"));
    post(
        &a,
        "/queries/v1/query-request?requestId=r2",
        Some("t1"),
        query("create temp table t (a int)"),
    )
    .await;
    upstream.reply(query_reply("q3", "STAGING"));
    post(
        &b,
        "/queries/v1/query-request?requestId=r3",
        Some("t1"),
        query("begin"),
    )
    .await;

    let s = session(dir.path(), "42").unwrap();
    assert_eq!(s["user"], "ALICE");
    assert_eq!(s["context"]["schema"], "STAGING");
    assert_eq!(s["transaction"], "open");
    assert_eq!(s["pins"], json!(["temporary_object"]));

    upstream.reply(json!({"data": {"sessionToken": "t2", "masterToken": "m2"}, "success": true}));
    post(
        &b,
        "/session/token-request?requestId=r4",
        Some("master"),
        json!({"oldSessionToken": "t1", "requestType": "RENEW"}),
    )
    .await;
    upstream.reply(query_reply("q5", "STAGING"));
    post(
        &a,
        "/queries/v1/query-request?requestId=r5",
        Some("t2"),
        query("commit"),
    )
    .await;
    let s = session(dir.path(), "42").unwrap();
    assert_eq!(s["transaction"], "closed");
    assert_eq!(s["tokens"].as_array().unwrap().len(), 2);

    let schema_seen_by_a = audit(&a)
        .into_iter()
        .find(|r| r["request_id"] == "r2" && r["event"] == "statement")
        .unwrap()["schema"]
        .clone();
    assert_eq!(schema_seen_by_a, "STAGING");

    upstream.reply(json!({"data": null, "success": true}));
    post(&b, "/session?delete=true", Some("t2"), json!({})).await;
    assert!(session(dir.path(), "42").is_none());
    assert_eq!(
        std::fs::read_dir(dir.path().join("sessions/objects/front-door/tokens"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn every_statement_is_audited_by_hash_with_its_result() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let snowflake = upstream.start().await;
    let a = front_door(dir.path(), "a", snowflake, "127.0.0.1/32").await;
    login(&a, &upstream, 9, "t").await;
    let secret = "select * from orders where card = '4111111111111111'";
    upstream.reply(query_reply("q1", "PUBLIC"));
    post(
        &a,
        "/queries/v1/query-request?requestId=r1",
        Some("t"),
        query(secret),
    )
    .await;
    upstream.reply(json!({"data": {"queryId": "q2"}, "code": "002003", "message": "does not exist", "success": false}));
    post(
        &a,
        "/queries/v1/query-request?requestId=r2",
        Some("t"),
        query("select * from nope"),
    )
    .await;

    let text = std::fs::read_to_string(&a.audit).unwrap();
    assert!(!text.contains("4111111111111111"));
    let records = audit(&a);
    let events: Vec<_> = records
        .iter()
        .map(|r| (r["event"].as_str().unwrap(), r["request_id"].as_str()))
        .collect();
    assert_eq!(
        events,
        [
            ("login_request", None),
            ("login", None),
            ("statement", Some("r1")),
            ("result", Some("r1")),
            ("statement", Some("r2")),
            ("result", Some("r2"))
        ]
    );
    assert_eq!(
        records[2]["statement_sha256"],
        "bba7c2fcfbe73b32b60836a05f084a07dec79c480cca723c35f0e55592b90d9c"
    );
    assert_eq!(records[2]["user"], "ALICE");
    assert_eq!(records[2]["role"], "ANALYST");
    assert_eq!(records[3]["query_id"], "q1");
    assert_eq!(records[5]["outcome"], "failed");
    assert_eq!(records[5]["code"], "002003");
}

#[tokio::test]
async fn statements_that_finish_later_change_state_when_polled() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let a = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&a, &upstream, 5, "t").await;
    upstream.reply(json!({
        "data": {"queryId": "q1", "getResultUrl": "/queries/q1/result"},
        "code": "333334", "message": "in progress", "success": true
    }));
    post(
        &a,
        "/queries/v1/query-request?requestId=r1",
        Some("t"),
        query("begin"),
    )
    .await;
    assert_eq!(session(dir.path(), "5").unwrap()["transaction"], "closed");

    upstream.reply(query_reply("q1", "PUBLIC"));
    let response = client()
        .get(format!("http://{}/queries/q1/result", a.addr))
        .header("authorization", "Snowflake Token=\"t\"")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let s = session(dir.path(), "5").unwrap();
    assert_eq!(s["transaction"], "open");
    assert_eq!(s["pending"], json!({}));
    let outcomes: Vec<_> = audit(&a)
        .into_iter()
        .filter(|r| r["event"] == "result")
        .map(|r| (r["query_id"].clone(), r["outcome"].clone()))
        .collect();
    assert_eq!(
        outcomes,
        [
            (json!("q1"), json!("running")),
            (json!("q1"), json!("succeeded"))
        ]
    );
}

#[tokio::test]
async fn a_session_no_front_door_saw_log_in_is_pinned() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let a = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    upstream.reply(query_reply("q1", "PUBLIC"));
    post(
        &a,
        "/queries/v1/query-request?requestId=r1",
        Some("unseen"),
        query("select 1"),
    )
    .await;
    let sessions: Vec<_> =
        std::fs::read_dir(dir.path().join("sessions/objects/front-door/sessions"))
            .unwrap()
            .map(|e| {
                serde_json::from_slice::<Json>(&std::fs::read(e.unwrap().path()).unwrap()).unwrap()
            })
            .collect();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0]["pins"], json!(["state_lost"]));
    assert_eq!(sessions[0]["context"]["schema"], "PUBLIC");
}

#[tokio::test]
async fn a_statement_whose_answer_is_not_json_is_audited_as_failed() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let a = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&a, &upstream, 3, "t").await;
    upstream.reply_raw(
        vec![("content-type", "text/html")],
        Bytes::from_static(b"<html>bad gateway</html>"),
    );
    let response = client()
        .post(format!(
            "http://{}/queries/v1/query-request?requestId=r1",
            a.addr
        ))
        .header("authorization", "Snowflake Token=\"t\"")
        .body(serde_json::to_vec(&query("select 1")).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.bytes().await.unwrap(),
        Bytes::from_static(b"<html>bad gateway</html>")
    );
    let records = audit(&a);
    let result = records.iter().find(|r| r["event"] == "result").unwrap();
    assert_eq!(result["request_id"], "r1");
    assert_eq!(result["outcome"], "unknown");
}

#[tokio::test]
async fn plain_http_is_refused_off_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("open.toml");
    std::fs::write(
        &config,
        "listen = \"0.0.0.0:0\"\nsnowflake = \"https://a-b.snowflakecomputing.com\"\naudit_log = \"a.jsonl\"\n[clients]\nallow = [\"10.0.0.0/8\"]\n",
    )
    .unwrap();
    let error = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("plain HTTP"), "{error}");
}

const BEARER: (&str, &str) = ("authorization", "Snowflake Token=\"t1\"");
const JSON_TYPE: (&str, &str) = ("content-type", "application/json");

#[tokio::test]
async fn paths_that_are_not_plain_never_reach_snowflake() {
    for target in [
        "/queries/v1/./query-request?requestId=r1",
        "/queries/v1/%2e/query-request?requestId=r1",
        "/queries/x/../v1/query-request?requestId=r1",
        "/queries//v1/query-request?requestId=r1",
        "/queries/v1/query%2Drequest?requestId=r1",
        "/queries/v1/query-request/?requestId=r1",
        "/api/v2/statements/?requestId=r1",
        "/api/v2/statements//?requestId=r1",
        "/api/v2//statements?requestId=r1",
        "/monitoring/queries//q1/../../../queries/v1/query-request?requestId=r1",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        login(&door, &upstream, 7, "t1").await;
        let body = serde_json::to_vec(&query("begin")).unwrap();
        let (status, _) = raw(&door, "POST", target, &[BEARER, JSON_TYPE], &body).await;
        assert_eq!(status, 403, "{target}");
        assert_eq!(upstream.received().len(), 1, "{target} reached Snowflake");
        let refused = audit(&door)
            .into_iter()
            .find(|r| r["event"] == "refused")
            .unwrap();
        assert_eq!(
            refused["reason"],
            "path is not in the form Snowflake drivers send"
        );
    }
}

#[tokio::test]
async fn endpoints_are_recognised_whatever_their_case() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply(query_reply("q1", "PUBLIC"));
    let body = serde_json::to_vec(&query("begin")).unwrap();
    raw(
        &door,
        "POST",
        "/Queries/V1/Query-Request?requestId=r1",
        &[BEARER, JSON_TYPE],
        &body,
    )
    .await;
    assert_eq!(
        upstream.received()[1].path_and_query,
        "/Queries/V1/Query-Request?requestId=r1"
    );
    assert_eq!(statements(&door), 1);
    assert_eq!(session(dir.path(), "7").unwrap()["transaction"], "open");
}

#[tokio::test]
async fn query_strings_and_end_to_end_headers_pass_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    upstream.reply_raw(
        vec![
            ("x-kept", "1"),
            ("x-private", "hop"),
            ("connection", "x-private"),
        ],
        Bytes::from_static(b"ok"),
    );
    let (status, response) = raw(
        &door,
        "GET",
        "/hello?requestId=r%2F&requestId=second&flag",
        &[
            ("connection", "close, x-secret"),
            ("x-secret", "hop"),
            ("x-end", "kept"),
        ],
        b"",
    )
    .await;
    assert_eq!(status, 200);
    let received = &upstream.received()[0];
    assert_eq!(
        received.path_and_query,
        "/hello?requestId=r%2F&requestId=second&flag"
    );
    assert_eq!(received.headers["x-end"], "kept");
    assert!(received.headers.get("x-secret").is_none());
    assert!(received.headers.get("accept").is_none());
    let response = response.to_ascii_lowercase();
    assert!(response.contains("x-kept: 1"));
    assert!(!response.contains("x-private"));
}

#[tokio::test]
async fn sql_api_statements_are_audited_until_they_finish() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    upstream.reply_raw(
        vec![("x-test-status", "202"), JSON_TYPE],
        serde_json::to_vec(&json!({"statementHandle": "h1", "code": "333334"}))
            .unwrap()
            .into(),
    );
    let body = serde_json::to_vec(
        &json!({"statement": "delete from orders where card = '4111'", "role": "ANALYST"}),
    )
    .unwrap();
    raw(
        &door,
        "POST",
        "/api/v2/statements?requestId=r1",
        &[("authorization", "Bearer jwt"), JSON_TYPE],
        &body,
    )
    .await;
    upstream.reply(json!({"statementHandle": "h1", "code": "090001", "message": "Statement executed successfully."}));
    raw(
        &door,
        "GET",
        "/api/v2/statements/h1",
        &[("authorization", "Bearer jwt")],
        b"",
    )
    .await;

    let records = audit(&door);
    let leaked: Vec<_> = audited_text(&door)
        .into_iter()
        .filter(|(_, text)| text.contains("4111"))
        .collect();
    assert!(leaked.is_empty(), "{leaked:?}");
    let statement = &records[0];
    assert_eq!(statement["event"], "statement");
    assert_eq!(statement["interface"], "sql_api");
    assert_eq!(statement["request_id"], "r1");
    assert_eq!(statement["kind"], "dml");
    assert_eq!(
        statement["statement_sha256"],
        "d54532621af0648348d33bb1137b8f79342eea663c7c47718271744ba4b9a346"
    );
    let results: Vec<_> = records.iter().filter(|r| r["event"] == "result").collect();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["query_id"], "h1");
    assert_eq!(results[0]["outcome"], "running");
    assert_eq!(results[1]["query_id"], "h1");
    assert_eq!(results[1]["outcome"], "succeeded");
    assert_eq!(results[1]["code"], "090001");
}

#[tokio::test]
async fn forwarded_for_entries_that_do_not_parse_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = door_with(
        dir.path(),
        "a",
        upstream.start().await,
        "127.0.0.1:0",
        "allow = [\"127.0.0.1/32\"]\ntrusted_proxies = [\"127.0.0.0/8\"]",
    )
    .await;
    for xff in [
        "203.0.113.9",
        "bogus, 203.0.113.9",
        "203.0.113.9:51234",
        "[2001:db8::9]:443",
        "127.0.0.2",
    ] {
        let (status, _) = raw(
            &door,
            "POST",
            "/session/heartbeat",
            &[("x-forwarded-for", xff)],
            b"{}",
        )
        .await;
        assert_eq!(status, 403, "{xff}");
    }
    assert!(upstream.received().is_empty());
    let reasons: Vec<_> = audit(&door)
        .iter()
        .map(|r| r["reason"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(reasons[0], "client is not on the allowlist");
    assert_eq!(
        reasons[1],
        "trusted proxy named no client in X-Forwarded-For"
    );
}

#[tokio::test]
async fn plain_http_listeners_off_loopback_accept_only_their_proxies() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let snowflake = upstream.start().await;
    let direct = door_with(
        dir.path(),
        "a",
        snowflake,
        "0.0.0.0:0",
        "allow = [\"0.0.0.0/0\"]\ntrusted_proxies = [\"192.0.2.0/24\"]",
    )
    .await;
    let (status, _) = raw(
        &direct,
        "POST",
        "/session/heartbeat",
        &[("x-forwarded-for", "10.0.0.1")],
        b"{}",
    )
    .await;
    assert_eq!(status, 403);
    let proxied = door_with(
        dir.path(),
        "b",
        snowflake,
        "0.0.0.0:0",
        "allow = [\"10.0.0.0/8\"]\ntrusted_proxies = [\"127.0.0.0/8\"]",
    )
    .await;
    let (status, _) = raw(&proxied, "POST", "/session/heartbeat", &[], b"{}").await;
    assert_eq!(status, 403);
    upstream.reply(json!({"success": true}));
    let (status, _) = raw(
        &proxied,
        "POST",
        "/session/heartbeat",
        &[("x-forwarded-for", "10.0.0.1")],
        b"{}",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(upstream.received().len(), 1);
}

#[tokio::test]
async fn token_variants_snowflake_accepts_reach_the_same_session() {
    for header in [
        "snowflake Token=\"t1\"",
        "Snowflake token=\"t1\"",
        "Snowflake Token=\"t1\", x=\"y\"",
        "Snowflake Token=\"t1\" Token=\"t2\"",
        "Snowflake Token=\"t1\";",
        "Snowflake Token=\"t1\"x",
        "Snowflake Token=\"t1\", masterToken=\"t2\"",
        "Snowflake TOKEN=\"t1\", Token=\"t2\"",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        login(&door, &upstream, 7, "t1").await;
        upstream.reply(query_reply("q1", "PUBLIC"));
        let body = serde_json::to_vec(&query("begin")).unwrap();
        raw(
            &door,
            "POST",
            "/queries/v1/query-request?requestId=r1",
            &[("authorization", header), JSON_TYPE],
            &body,
        )
        .await;
        let statement = audit(&door)
            .into_iter()
            .find(|r| r["event"] == "statement")
            .unwrap();
        assert_eq!(statement["session"], "7", "{header}");
        assert_eq!(
            session(dir.path(), "7").unwrap()["transaction"],
            "open",
            "{header}"
        );
    }
}

#[tokio::test]
async fn requests_whose_token_cannot_be_read_are_refused() {
    for header in [
        None,
        Some("Bearer t1"),
        Some("Snowflake Token=\"\""),
        Some("Snowflake Token=t1"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        let body = serde_json::to_vec(&query("select 1")).unwrap();
        for (method, target) in [
            ("POST", "/queries/v1/query-request?requestId=r1"),
            ("GET", "/queries/q1/result"),
            ("POST", "/session?delete=true"),
        ] {
            let headers: Vec<_> = header
                .map(|h| ("authorization", h))
                .into_iter()
                .chain([JSON_TYPE])
                .collect();
            let (status, _) = raw(&door, method, target, &headers, &body).await;
            assert_eq!(status, 401, "{header:?} {target}");
        }
        assert!(upstream.received().is_empty(), "{header:?}");
    }
}

#[tokio::test]
async fn statements_after_use_role_are_audited_with_names_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply(json!({
        "data": {"queryId": "q1", "parameters": [], "finalDatabaseName": null, "finalSchemaName": null,
                 "finalWarehouseName": null, "finalRoleName": "OTHER"},
        "code": null, "success": true
    }));
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("use role other"),
    )
    .await;
    upstream.reply(query_reply("q2", "PUBLIC"));
    post(
        &door,
        "/queries/v1/query-request?requestId=r2",
        Some("t1"),
        query("select 1"),
    )
    .await;
    upstream.reply(query_reply("q3", "PUBLIC"));
    post(
        &door,
        "/queries/v1/query-request?requestId=r3",
        Some("t1"),
        query("select 2"),
    )
    .await;

    let statements: Vec<_> = audit(&door)
        .into_iter()
        .filter(|r| r["event"] == "statement")
        .collect();
    assert_eq!(statements[1]["role"], "OTHER");
    assert_eq!(statements[1]["names_unknown"], json!(true));
    assert_eq!(statements[1]["database"], Json::Null);
    assert_eq!(statements[2]["names_unknown"], json!(false));
    assert_eq!(statements[2]["database"], "DB");
}

#[tokio::test]
async fn fetching_a_finished_result_again_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply(query_reply("q1", "OTHER"));
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("use schema OTHER"),
    )
    .await;
    upstream.reply(query_reply("q0", "PUBLIC"));
    let response = client()
        .get(format!("http://{}/queries/q0/result", door.addr))
        .header("authorization", "Snowflake Token=\"t1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        session(dir.path(), "7").unwrap()["context"]["schema"],
        "OTHER"
    );
    assert_eq!(
        audit(&door)
            .iter()
            .filter(|r| r["event"] == "result")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_lost_answer_leaves_the_transaction_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(vec![DROP], Bytes::new());
    let response = client()
        .post(format!(
            "http://{}/queries/v1/query-request?requestId=r1",
            door.addr
        ))
        .header("authorization", "Snowflake Token=\"t1\"")
        .body(serde_json::to_vec(&query("begin")).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);
    assert_eq!(upstream.received().len(), 2);
    let s = session(dir.path(), "7").unwrap();
    assert_eq!(s["transaction"], "unknown");
    assert_eq!(s["pins"], json!(["answer_lost"]));
    let result = audit(&door)
        .into_iter()
        .find(|r| r["event"] == "result")
        .unwrap();
    assert_eq!(result["request_id"], "r1");
    assert_eq!(result["outcome"], "unknown");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn nothing_is_forwarded_when_the_audit_log_cannot_be_written() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let config = dir.path().join("full.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{}\"\naudit_log = \"/dev/full\"\n[clients]\nallow = [\"127.0.0.1/32\"]\n",
            upstream.start().await
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let addr = door.local_addr();
    tokio::spawn(door.serve());
    let door = Door {
        addr,
        audit: "/dev/full".into(),
    };
    let (status, _) = raw(
        &door,
        "POST",
        "/session/v1/login-request",
        &[JSON_TYPE],
        b"{\"data\":{\"LOGIN_NAME\":\"ALICE\"}}",
    )
    .await;
    assert_eq!(status, 503);
    let (status, _) = raw(
        &door,
        "POST",
        "/api/v2/statements",
        &[JSON_TYPE],
        b"{\"statement\":\"select 1\"}",
    )
    .await;
    assert_eq!(status, 503);
    assert!(upstream.received().is_empty());
}

fn results(door: &Door) -> Vec<(Json, Json)> {
    audit(door)
        .into_iter()
        .filter(|r| r["event"] == "result")
        .map(|r| (r["query_id"].clone(), r["outcome"].clone()))
        .collect()
}

async fn get(door: &Door, path: &str, token: &str) -> u16 {
    client()
        .get(format!("http://{}{path}", door.addr))
        .header("authorization", format!("Snowflake Token=\"{token}\""))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

#[tokio::test]
async fn a_poll_refused_for_an_expired_token_leaves_the_statement_running() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 5, "t").await;
    upstream.reply(json!({
        "data": {"queryId": "q1", "getResultUrl": "/queries/q1/result"},
        "code": "333334", "message": "in progress", "success": true
    }));
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t"),
        query("begin"),
    )
    .await;
    upstream.reply(json!({
        "data": null, "code": "390112",
        "message": "Your session has expired. Please login again.", "success": false
    }));
    assert_eq!(get(&door, "/queries/q1/result", "t").await, 200);
    upstream.reply(json!({
        "data": {"sessionToken": "t2", "validityInSecondsST": 3600},
        "code": null, "message": null, "success": true
    }));
    post(
        &door,
        "/session/token-request?requestId=r2",
        Some("t"),
        json!({"oldSessionToken": "t", "requestType": "RENEW"}),
    )
    .await;
    upstream.reply(query_reply("q1", "PUBLIC"));
    assert_eq!(get(&door, "/queries/q1/result", "t2").await, 200);

    let s = session(dir.path(), "5").unwrap();
    assert_eq!(s["transaction"], "open");
    assert_eq!(s["pending"], json!({}));
    assert_eq!(
        results(&door),
        [
            (json!("q1"), json!("running")),
            (json!("q1"), json!("succeeded"))
        ]
    );
}

#[tokio::test]
async fn an_answer_is_recorded_after_its_client_disconnects() {
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(
        vec![SLOW, JSON_TYPE],
        serde_json::to_vec(&query_reply("q1", "PUBLIC"))
            .unwrap()
            .into(),
    );
    let body = serde_json::to_vec(&query("begin")).unwrap();
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    stream
        .write_all(
            format!(
                "POST /queries/v1/query-request?requestId=r1 HTTP/1.1\r\nhost: {}\r\n\
                 authorization: Snowflake Token=\"t1\"\r\ncontent-type: application/json\r\n\
                 content-length: {}\r\n\r\n",
                door.addr,
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    stream.write_all(&body).await.unwrap();
    while upstream.received().len() < 2 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    drop(stream);
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    assert_eq!(session(dir.path(), "7").unwrap()["transaction"], "open");
    assert_eq!(results(&door), [(json!("q1"), json!("succeeded"))]);
}

#[tokio::test]
async fn a_sql_api_statement_is_finished_once_whatever_its_polls_answer() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let running = || {
        Bytes::from(
            serde_json::to_vec(&json!({"statementHandle": "h1", "code": "333334"})).unwrap(),
        )
    };
    upstream.reply_raw(vec![("x-test-status", "202"), JSON_TYPE], running());
    let body = serde_json::to_vec(&json!({"statement": "insert into t values (1)"})).unwrap();
    raw(
        &door,
        "POST",
        "/api/v2/statements?requestId=r1",
        &[("authorization", "Bearer jwt"), JSON_TYPE],
        &body,
    )
    .await;
    upstream.reply_raw(vec![("x-test-status", "429"), JSON_TYPE], running());
    upstream.reply(json!({"statementHandle": "h1", "code": "090001"}));
    upstream.reply(json!({"statementHandle": "h1", "code": "090001"}));
    for expected in [429, 200, 200] {
        let (status, _) = raw(
            &door,
            "GET",
            "/api/v2/statements/h1",
            &[("authorization", "Bearer jwt")],
            b"",
        )
        .await;
        assert_eq!(status, expected);
    }

    assert_eq!(
        results(&door),
        [
            (json!("h1"), json!("running")),
            (json!("h1"), json!("succeeded"))
        ]
    );
}

#[tokio::test]
async fn the_role_is_unknown_after_a_use_role_whose_answer_was_lost() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(vec![DROP], Bytes::new());
    let lost = client()
        .post(format!(
            "http://{}/queries/v1/query-request?requestId=r1",
            door.addr
        ))
        .header("authorization", "Snowflake Token=\"t1\"")
        .body(serde_json::to_vec(&query("use role other")).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(lost.status(), 502);
    for (id, sql) in [("q2", "select 1"), ("q3", "select 2")] {
        upstream.reply(query_reply(id, "PUBLIC"));
        post(
            &door,
            &format!("/queries/v1/query-request?requestId={id}"),
            Some("t1"),
            query(sql),
        )
        .await;
    }

    let statements: Vec<_> = audit(&door)
        .into_iter()
        .filter(|r| r["event"] == "statement")
        .collect();
    assert_eq!(statements[0]["role"], "ANALYST");
    assert_eq!(statements[0]["role_unknown"], json!(false));
    assert_eq!(statements[1]["role"], Json::Null);
    assert_eq!(statements[1]["role_unknown"], json!(true));
    assert_eq!(statements[1]["secondary_roles_unknown"], json!(true));
    assert_eq!(statements[2]["role"], "ANALYST");
    assert_eq!(statements[2]["role_unknown"], json!(false));
    assert_eq!(statements[2]["secondary_roles_unknown"], json!(true));
}

#[tokio::test]
async fn a_sql_api_statement_cancelled_at_its_timeout_is_audited_as_failed() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    upstream.reply_raw(
        vec![("x-test-status", "408"), JSON_TYPE],
        serde_json::to_vec(&json!({"statementHandle": "h1", "code": "000630"}))
            .unwrap()
            .into(),
    );
    let body = serde_json::to_vec(&json!({"statement": "insert into t values (1)", "timeout": 1}))
        .unwrap();
    let (status, _) = raw(
        &door,
        "POST",
        "/api/v2/statements?requestId=r1",
        &[("authorization", "Bearer jwt"), JSON_TYPE],
        &body,
    )
    .await;
    assert_eq!(status, 408);
    assert_eq!(results(&door), [(json!("h1"), json!("failed"))]);
}

#[tokio::test]
async fn query_status_at_the_python_connectors_double_slash_path_reaches_snowflake() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    let reply = br#"{"data":{"queries":[]},"success":true}"#;
    upstream.reply_raw(vec![], Bytes::from_static(reply));
    let target = "/monitoring/queries//01c8d35e-0002-78eb-0001-b7c2001088de";
    let (status, response) = raw(&door, "GET", target, &[BEARER], b"").await;
    assert_eq!(status, 200);
    assert!(response.ends_with(std::str::from_utf8(reply).unwrap()));
    assert_eq!(upstream.received()[1].path_and_query, target);
}

#[tokio::test]
async fn rest_api_requests_are_audited_in_the_session_that_runs_them() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply(query_reply("q1", "PUBLIC"));
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("begin"),
    )
    .await;

    let databases = br#"[{"name":"DB"}]"#;
    upstream.reply_raw(vec![], Bytes::from_static(databases));
    let (status, response) = raw(&door, "GET", "/api/v2/databases/", &[BEARER], b"").await;
    assert_eq!(status, 200);
    assert!(response.ends_with(std::str::from_utf8(databases).unwrap()));
    let state = session(dir.path(), "7").unwrap();
    assert_eq!(state["transaction"], "open");
    assert!(
        state["pins"]
            .as_array()
            .unwrap()
            .contains(&json!("rest_api"))
    );

    upstream.reply_raw(
        vec![("x-test-status", "409")],
        Bytes::from_static(br#"{"code":"390409"}"#),
    );
    let create = br#"{"name":"DB2"}"#;
    let (status, _) = raw(
        &door,
        "POST",
        "/api/v2/databases?requestId=r2",
        &[BEARER, JSON_TYPE],
        create,
    )
    .await;
    assert_eq!(status, 409);
    let state = session(dir.path(), "7").unwrap();
    assert_eq!(state["transaction"], "unknown");
    assert_eq!(state["names_unknown"], true);
    assert_eq!(state["role_unknown"], true);

    upstream.reply_raw(vec![], Bytes::from_static(databases));
    raw(
        &door,
        "GET",
        "/api/v2/databases",
        &[("authorization", "Bearer jwt")],
        b"",
    )
    .await;

    let records: Vec<Json> = audit(&door)
        .into_iter()
        .filter(|r| r["event"] == "rest_api" || r["event"] == "result")
        .skip(1)
        .collect();
    let sha = |bytes: &[u8]| {
        sha2::Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    let expected = [
        (
            "rest_api",
            json!("7"),
            "GET",
            "/api/v2/databases/",
            sha(b""),
        ),
        (
            "rest_api",
            json!("7"),
            "POST",
            "/api/v2/databases",
            sha(create),
        ),
        ("rest_api", Json::Null, "GET", "/api/v2/databases", sha(b"")),
    ];
    let requests: Vec<&Json> = records
        .iter()
        .filter(|r| r["event"] == "rest_api")
        .collect();
    assert_eq!(requests.len(), expected.len());
    for (record, (_, session, method, path, body)) in requests.iter().zip(expected) {
        assert_eq!(record["session"], session);
        assert_eq!(record["method"], method);
        assert_eq!(record["path"], path);
        assert_eq!(record["body_sha256"], body);
    }
    assert_eq!(requests[1]["request_id"], "r2");
    let outcomes: Vec<(&Json, &Json)> = records
        .iter()
        .filter(|r| r["event"] == "result")
        .map(|r| (&r["outcome"], &r["code"]))
        .collect();
    assert_eq!(
        outcomes,
        [
            (&json!("succeeded"), &Json::Null),
            (&json!("failed"), &Json::Null),
            (&json!("succeeded"), &Json::Null),
        ]
    );
}

#[tokio::test]
async fn a_statement_carrying_a_128_mb_value_is_forwarded_whole() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    let value = "x".repeat(128 << 20);
    let body = Bytes::from(
        serde_json::to_vec(&json!({
            "sqlText": "insert into t values (?)", "asyncExec": false, "sequenceId": 1,
            "bindings": {"1": {"type": "TEXT", "value": value}}
        }))
        .unwrap(),
    );
    drop(value);
    upstream.reply(query_reply("q1", "PUBLIC"));
    let response = client()
        .post(format!(
            "http://{}/queries/v1/query-request?requestId=r1",
            door.addr
        ))
        .header("authorization", "Snowflake Token=\"t1\"")
        .header("content-type", "application/json")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(upstream.received()[1].body == body);
    assert_eq!(statements(&door), 1);
}

async fn head_only(door: &Door, target: &str, length: u64) -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST {target} HTTP/1.1\r\nhost: {}\r\nauthorization: Snowflake Token=\"t1\"\r\ncontent-length: {length}\r\n\r\n",
        door.addr
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut response = [0; 12];
    match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        stream.read_exact(&mut response),
    )
    .await
    {
        Ok(Ok(_)) => std::str::from_utf8(&response[9..12])
            .unwrap()
            .parse()
            .unwrap(),
        _ => 0,
    }
}

#[tokio::test]
async fn a_body_larger_than_snowflake_accepts_is_refused_before_it_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let status = head_only(&door, "/queries/v1/query-request", (256 << 20) + 1).await;
    assert_eq!(status, 413);
    assert!(upstream.received().is_empty());
}

#[tokio::test]
async fn a_client_outside_the_allowlist_is_refused_before_its_body_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "10.0.0.0/8").await;
    let status = head_only(&door, "/queries/v1/query-request", 1 << 20).await;
    assert_eq!(status, 403);
    assert!(upstream.received().is_empty());
}

#[tokio::test]
async fn a_rest_api_change_leaves_the_session_unknown_after_statements_that_finished_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(vec![SLOW], Bytes::from_static(br#"{"status":"ok"}"#));
    upstream.reply(query_reply("q1", "PUBLIC"));
    let rest = {
        let addr = door.addr;
        tokio::spawn(async move {
            client()
                .post(format!("http://{addr}/api/v2/databases"))
                .header("authorization", "Snowflake Token=\"t1\"")
                .header("content-type", "application/json")
                .body(r#"{"name":"DB2"}"#)
                .send()
                .await
                .unwrap()
                .status()
        })
    };
    while upstream.received().len() < 2 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("commit"),
    )
    .await;
    assert_eq!(session(dir.path(), "7").unwrap()["transaction"], "unknown");
    assert_eq!(rest.await.unwrap(), 200);
    let state = session(dir.path(), "7").unwrap();
    assert_eq!(state["transaction"], "unknown");
    assert_eq!(state["names_unknown"], true);
}

#[tokio::test(start_paused = true)]
async fn a_body_that_never_finishes_arriving_is_refused() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\ncontent-length: 100\r\n\r\n{{\"sqlText\"",
        door.addr
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut response = [0; 12];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(&response[9..12], b"408");
    assert!(upstream.received().is_empty());
}

#[tokio::test]
async fn a_refused_client_receives_the_refusal_after_sending_a_large_body() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "10.0.0.0/8").await;
    let body = vec![b' '; 4 << 20];
    let (status, _) = raw(
        &door,
        "POST",
        "/queries/v1/query-request",
        &[BEARER, JSON_TYPE],
        &body,
    )
    .await;
    assert_eq!(status, 403);
    assert!(upstream.received().is_empty());
}

#[tokio::test]
async fn requests_that_send_only_their_headers_hold_back_no_one() {
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    let mut held = Vec::new();
    for i in 0..8 {
        let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
        let length = if i % 2 == 0 {
            format!("content-length: {}", 256 << 20)
        } else {
            "transfer-encoding: chunked".to_owned()
        };
        let head = format!(
            "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\n{length}\r\n\r\n",
            door.addr
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        held.push(stream);
    }
    upstream.reply(query_reply("q1", "PUBLIC"));
    let answer = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        post(
            &door,
            "/queries/v1/query-request?requestId=r1",
            Some("t1"),
            query("select 1"),
        ),
    )
    .await
    .expect("a statement is answered while other requests hold their bodies back");
    assert_eq!(answer["success"], true);
}

const HANG: (&str, &str) = ("x-test", "hang");

#[tokio::test]
async fn a_statement_answered_before_a_rest_api_change_cannot_make_the_session_known_again() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(
        vec![SLOW, ("content-type", "application/json")],
        serde_json::to_vec(&query_reply("q1", "PUBLIC"))
            .unwrap()
            .into(),
    );
    upstream.reply_raw(vec![], Bytes::from_static(br#"{"status":"ok"}"#));
    let commit = {
        let addr = door.addr;
        tokio::spawn(async move {
            client()
                .post(format!(
                    "http://{addr}/queries/v1/query-request?requestId=r1"
                ))
                .header("authorization", "Snowflake Token=\"t1\"")
                .header("content-type", "application/json")
                .body(serde_json::to_vec(&query("commit")).unwrap())
                .send()
                .await
                .unwrap()
                .status()
        })
    };
    while upstream.received().len() < 2 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let (status, _) = raw(
        &door,
        "POST",
        "/api/v2/databases",
        &[BEARER, JSON_TYPE],
        br#"{"name":"DB2"}"#,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(commit.await.unwrap(), 200);
    let state = session(dir.path(), "7").unwrap();
    assert_eq!(state["transaction"], "unknown");
    assert_eq!(state["names_unknown"], true);
}

#[tokio::test]
async fn a_rest_api_answer_the_session_cannot_record_is_audited_and_refused() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(vec![SLOW], Bytes::from_static(br#"{"status":"ok"}"#));
    let rest = {
        let addr = door.addr;
        tokio::spawn(async move {
            client()
                .post(format!("http://{addr}/api/v2/databases"))
                .header("authorization", "Snowflake Token=\"t1\"")
                .header("content-type", "application/json")
                .body(r#"{"name":"DB2"}"#)
                .send()
                .await
                .unwrap()
                .status()
        })
    };
    while upstream.received().len() < 2 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let sessions = dir.path().join("sessions/objects/front-door/sessions");
    std::fs::set_permissions(&sessions, std::fs::Permissions::from_mode(0o555)).unwrap();
    let status = rest.await.unwrap();
    std::fs::set_permissions(&sessions, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(status, 503);
    let results: Vec<Json> = audit(&door)
        .into_iter()
        .filter(|r| r["event"] == "result" && r["session"] == "7")
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["outcome"], "succeeded");
}

#[tokio::test]
async fn a_statement_snowflake_never_answers_is_given_up_and_left_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(vec![HANG], Bytes::new());
    tokio::time::pause();
    let body = serde_json::to_vec(&query("begin")).unwrap();
    let (status, _) = raw(
        &door,
        "POST",
        "/queries/v1/query-request?requestId=r1",
        &[BEARER, JSON_TYPE],
        &body,
    )
    .await;
    assert_eq!(status, 504);
    let result = audit(&door)
        .into_iter()
        .rfind(|r| r["event"] == "result")
        .unwrap();
    assert_eq!(result["outcome"], "unknown");
    assert_eq!(session(dir.path(), "7").unwrap()["transaction"], "unknown");
}

#[tokio::test]
async fn a_body_that_grows_past_the_limit_is_refused_without_a_reset() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\nconnection: close\r\ntransfer-encoding: chunked\r\n\r\n",
        door.addr
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let chunk = vec![b' '; 1 << 20];
    for _ in 0..257 {
        stream
            .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
            .await
            .unwrap();
        stream.write_all(&chunk).await.unwrap();
        stream.write_all(b"\r\n").await.unwrap();
    }
    stream.write_all(b"0\r\n\r\n").await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    assert!(
        response.starts_with(b"HTTP/1.1 413"),
        "{}",
        String::from_utf8_lossy(&response[..response.len().min(64)])
    );
    assert!(upstream.received().is_empty());
}

async fn unfinished_body(door: &Door, client: &str, mib: usize) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\nx-forwarded-for: {client}\r\ntransfer-encoding: chunked\r\n\r\n",
        door.addr
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let chunk = vec![b' '; 1 << 20];
    for _ in 0..mib {
        stream
            .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
            .await
            .unwrap();
        stream.write_all(&chunk).await.unwrap();
        stream.write_all(b"\r\n").await.unwrap();
    }
    stream
}

#[tokio::test]
async fn one_client_cannot_hold_more_than_its_share_of_the_body_budget() {
    use tokio::io::AsyncReadExt;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = door_with(
        dir.path(),
        "a",
        upstream.start().await,
        "127.0.0.1:0",
        "allow = [\"10.0.0.0/8\"]\ntrusted_proxies = [\"127.0.0.0/8\"]",
    )
    .await;
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(unfinished_body(&door, "10.0.0.1", 60).await);
    }
    let mut over = unfinished_body(&door, "10.0.0.1", 60).await;
    let mut response = [0; 12];
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        over.read_exact(&mut response),
    )
    .await
    .expect("the request over the client's share is answered")
    .unwrap();
    assert_eq!(&response[9..12], b"503");

    upstream.reply(query_reply("q1", "PUBLIC"));
    let body = serde_json::to_vec(&query("select 1")).unwrap();
    let (status, _) = raw(
        &door,
        "POST",
        "/queries/v1/query-request?requestId=r1",
        &[BEARER, JSON_TYPE, ("x-forwarded-for", "10.0.0.2")],
        &body,
    )
    .await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn a_body_that_trickles_in_below_the_minimum_rate_is_refused() {
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\ncontent-length: 1000\r\n\r\n",
        door.addr
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    tokio::time::pause();
    let mut response = [0; 12];
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_secs(8)).await;
        if let Ok(12) = stream.try_read(&mut response) {
            break;
        }
        stream.write_all(b" ").await.unwrap();
    }
    assert_eq!(&response[9..12], b"408");
    assert!(upstream.received().is_empty());
}

async fn declared_body(door: &Door, client: &str, length: u64) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\nx-forwarded-for: {client}\r\ncontent-length: {length}\r\n\r\n",
        door.addr
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream
}

async fn answered(stream: &mut tokio::net::TcpStream) -> u16 {
    use tokio::io::AsyncReadExt;
    let mut response = [0; 12];
    match tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stream.read_exact(&mut response),
    )
    .await
    {
        Ok(Ok(_)) => std::str::from_utf8(&response[9..12])
            .unwrap()
            .parse()
            .unwrap(),
        _ => 0,
    }
}

#[tokio::test]
async fn large_bodies_wait_for_none_of_three_slots_one_per_client() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = door_with(
        dir.path(),
        "a",
        upstream.start().await,
        "127.0.0.1:0",
        "allow = [\"10.0.0.0/8\", \"2001:db8::/32\"]\ntrusted_proxies = [\"127.0.0.0/8\"]",
    )
    .await;
    let first = declared_body(&door, "10.0.0.1", 100 << 20).await;
    let mut again = declared_body(&door, "10.0.0.1", 9 << 20).await;
    assert_eq!(answered(&mut again).await, 503);
    let v6 = declared_body(&door, "2001:db8::1", 100 << 20).await;
    let mut same_64 = declared_body(&door, "2001:db8::2", 100 << 20).await;
    assert_eq!(answered(&mut same_64).await, 503);
    let third = declared_body(&door, "10.0.0.3", 100 << 20).await;
    let mut fourth = declared_body(&door, "10.0.0.4", 100 << 20).await;
    assert_eq!(answered(&mut fourth).await, 503);

    upstream.reply(query_reply("q1", "PUBLIC"));
    let body = serde_json::to_vec(&query("select 1")).unwrap();
    let (status, _) = raw(
        &door,
        "POST",
        "/queries/v1/query-request?requestId=r1",
        &[BEARER, JSON_TYPE, ("x-forwarded-for", "10.0.0.4")],
        &body,
    )
    .await;
    assert_eq!(status, 200);
    drop((first, v6, third));
}

#[tokio::test]
async fn a_body_sent_mostly_at_once_must_keep_arriving_at_the_minimum_rate() {
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\ncontent-length: {}\r\n\r\n",
        door.addr,
        32 << 20
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&vec![b' '; 16 << 20]).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    tokio::time::pause();
    let mut response = [0; 12];
    for _ in 0..9 {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        if let Ok(12) = stream.try_read(&mut response) {
            break;
        }
        stream.write_all(b" ").await.unwrap();
    }
    assert_eq!(&response[9..12], b"408");
    assert!(upstream.received().is_empty());
}

#[tokio::test]
async fn a_large_body_is_given_up_at_its_deadline_however_steadily_it_arrives() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let head = format!(
        "POST /queries/v1/query-request HTTP/1.1\r\nhost: {}\r\ncontent-length: {}\r\n\r\n",
        door.addr,
        64 << 20
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let mut response = [0; 12];
    let mut answered = false;
    for _ in 0..7 {
        if stream.write_all(&vec![b' '; 8 << 20]).await.is_err() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(20)).await;
        if let Ok(12) = stream.try_read(&mut response) {
            answered = true;
            break;
        }
    }
    if !answered {
        stream.read_exact(&mut response).await.unwrap();
    }
    assert!(start.elapsed() < std::time::Duration::from_secs(150));
    assert_eq!(&response[9..12], b"408");
    assert!(upstream.received().is_empty());
}

fn rest_change(door: &Door) -> tokio::task::JoinHandle<reqwest::StatusCode> {
    let addr = door.addr;
    tokio::spawn(async move {
        client()
            .post(format!("http://{addr}/api/v2/databases"))
            .header("authorization", "Snowflake Token=\"t1\"")
            .header("content-type", "application/json")
            .body(r#"{"name":"DB2"}"#)
            .send()
            .await
            .unwrap()
            .status()
    })
}

#[tokio::test]
async fn a_statement_answered_while_two_rest_api_changes_are_in_flight_leaves_the_session_unknown()
{
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(vec![SLOW], Bytes::from_static(br#"{"status":"ok"}"#));
    upstream.reply_raw(vec![SLOW], Bytes::from_static(br#"{"status":"ok"}"#));
    upstream.reply(query_reply("q1", "PUBLIC"));
    let first = rest_change(&door);
    while upstream.received().len() < 2 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let second = rest_change(&door);
    while upstream.received().len() < 3 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("select 1"),
    )
    .await;
    let state = session(dir.path(), "7").unwrap();
    assert_eq!(state["names_unknown"], true);
    assert_eq!(state["role_unknown"], true);
    assert_eq!(first.await.unwrap(), 200);
    assert_eq!(second.await.unwrap(), 200);
}

#[tokio::test]
async fn a_poll_answered_after_a_rest_api_change_leaves_the_session_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply(json!({
        "data": {"queryId": "q1", "getResultUrl": "/queries/q1/result"},
        "code": "333334", "message": "in progress", "success": true
    }));
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("begin"),
    )
    .await;
    upstream.reply_raw(vec![], Bytes::from_static(br#"{"status":"ok"}"#));
    assert_eq!(rest_change(&door).await.unwrap(), 200);
    upstream.reply(query_reply("q1", "PUBLIC"));
    assert_eq!(get(&door, "/queries/q1/result", "t1").await, 200);
    let state = session(dir.path(), "7").unwrap();
    assert_eq!(state["transaction"], "unknown");
    assert_eq!(state["names_unknown"], true);
}

#[tokio::test]
async fn a_statement_whose_effect_the_session_cannot_record_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(
        vec![SLOW, JSON_TYPE],
        serde_json::to_vec(&query_reply("q1", "PUBLIC"))
            .unwrap()
            .into(),
    );
    let commit = {
        let addr = door.addr;
        tokio::spawn(async move {
            client()
                .post(format!(
                    "http://{addr}/queries/v1/query-request?requestId=r1"
                ))
                .header("authorization", "Snowflake Token=\"t1\"")
                .header("content-type", "application/json")
                .body(serde_json::to_vec(&query("commit")).unwrap())
                .send()
                .await
                .unwrap()
                .status()
        })
    };
    while upstream.received().len() < 2 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let sessions = dir.path().join("sessions/objects/front-door/sessions");
    std::fs::set_permissions(&sessions, std::fs::Permissions::from_mode(0o555)).unwrap();
    let status = commit.await.unwrap();
    std::fs::set_permissions(&sessions, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(status, 503);
    let result = audit(&door)
        .into_iter()
        .rfind(|r| r["event"] == "result")
        .unwrap();
    assert_eq!(result["outcome"], "succeeded");
}

#[tokio::test]
async fn an_answer_overtaken_by_a_rest_api_change_cannot_set_autocommit_for_later_statements() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    upstream.reply_raw(vec![SLOW], Bytes::from_static(br#"{"status":"ok"}"#));
    let mut stale = query_reply("q1", "PUBLIC");
    stale["data"]["parameters"] = json!([{"name": "AUTOCOMMIT", "value": false}]);
    upstream.reply(stale);
    let rest = rest_change(&door);
    while upstream.received().len() < 2 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("select 1"),
    )
    .await;
    assert_eq!(rest.await.unwrap(), 200);
    upstream.reply(query_reply("q2", "PUBLIC"));
    post(
        &door,
        "/queries/v1/query-request?requestId=r2",
        Some("t1"),
        query("insert into t values (1)"),
    )
    .await;
    let state = session(dir.path(), "7").unwrap();
    assert_ne!(state["parameters"]["AUTOCOMMIT"], false);
    assert_eq!(state["transaction"], "unknown");
}

#[tokio::test]
async fn a_slot_holds_the_body_and_its_decoded_json_within_256_mib_together() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    login(&door, &upstream, 7, "t1").await;
    let value = "x".repeat(130 << 20);
    let json = serde_json::to_vec(&json!({
        "sqlText": "insert into t values (?)", "asyncExec": false, "sequenceId": 1,
        "bindings": {"1": {"type": "TEXT", "value": value}}
    }))
    .unwrap();
    drop(value);
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::none());
    gz.write_all(&json).unwrap();
    let body = gz.finish().unwrap();
    drop(json);
    upstream.reply(query_reply("q1", "PUBLIC"));
    let (status, _) = raw(
        &door,
        "POST",
        "/queries/v1/query-request?requestId=r1",
        &[BEARER, JSON_TYPE, ("content-encoding", "gzip")],
        &body,
    )
    .await;
    assert_eq!(status, 413);
    assert_eq!(upstream.received().len(), 1);
}

#[tokio::test]
async fn an_upload_snowflake_stops_reading_is_cut_off_at_its_deadline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let snowflake = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let door = front_door(
        dir.path(),
        "a",
        snowflake.local_addr().unwrap(),
        "127.0.0.1/32",
    )
    .await;
    let mut stream = tokio::net::TcpStream::connect(door.addr).await.unwrap();
    let length = 64 << 20;
    let head = format!(
        "POST /api/v2/databases HTTP/1.1\r\nhost: {}\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n",
        door.addr
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&vec![b' '; length]).await.unwrap();
    let (mut upload, _) = snowflake.accept().await.unwrap();
    let mut start = vec![0; 64 << 10];
    upload.read_exact(&mut start).await.unwrap();
    tokio::time::pause();
    let mut response = [0; 12];
    let mut waited = 0;
    while waited < 300 {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        waited += 10;
        if let Ok(12) = stream.try_read(&mut response) {
            break;
        }
    }
    assert!(waited <= 150, "answered after {waited} s");
    assert_eq!(&response[9..12], b"502");
    drop(upload);
}

#[tokio::test]
async fn small_bodies_that_never_arrive_hold_back_no_one() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = door_with(
        dir.path(),
        "a",
        upstream.start().await,
        "127.0.0.1:0",
        "allow = [\"10.0.0.0/8\"]\ntrusted_proxies = [\"127.0.0.0/8\"]",
    )
    .await;
    let mut held = Vec::new();
    for client in ["10.0.0.66", "10.0.0.67", "10.0.0.68", "10.0.0.69"] {
        for _ in 0..16 {
            held.push(declared_body(&door, client, 8 << 20).await);
        }
    }
    upstream.reply(query_reply("q1", "PUBLIC"));
    let body = serde_json::to_vec(&query("select 1")).unwrap();
    let (status, _) = raw(
        &door,
        "POST",
        "/queries/v1/query-request?requestId=r1",
        &[BEARER, JSON_TYPE, ("x-forwarded-for", "10.0.0.2")],
        &body,
    )
    .await;
    assert_eq!(status, 200);
    drop(held);
}

fn refusal(upstream: &Upstream, code: &'static str) {
    upstream.reply_raw(
        vec![JSON_TYPE, ("x-test-status", "401")],
        serde_json::to_vec(&json!({
            "data": null, "code": code, "message": "Invalid session token.", "success": false
        }))
        .unwrap()
        .into(),
    );
}

#[tokio::test]
async fn headers_snowflake_reads_no_token_from_are_refused_without_a_statement_record() {
    let body = serde_json::to_vec(&query("select 1")).unwrap();
    for header in [
        "Snowflake masterToken=\"t2\", Token=\"t1\"",
        "Snowflake xtoken=\"t2\", Token=\"t1\"",
        "Snowflake x=\"Token=\\\"t2\\\"\", Token=\"t1\"",
        "Snowflake\tToken=\"t1\"",
        "Snowflake Token =\"t1\"",
        "Snowflake Token= \"t1\"",
        "Snowflake,Token=\"t1\"",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        login(&door, &upstream, 7, "t1").await;
        login(&door, &upstream, 8, "t2").await;
        refusal(&upstream, "390103");
        let (status, _) = raw(
            &door,
            "POST",
            "/queries/v1/query-request?requestId=r1",
            &[("authorization", header), JSON_TYPE],
            &body,
        )
        .await;
        assert_eq!(status, 401, "{header}");
        assert_eq!(upstream.received().len(), 2, "{header}");
        assert_eq!(statements(&door), 0, "{header}");
        let refused: Vec<_> = audit(&door)
            .into_iter()
            .filter(|r| r["event"] == "refused")
            .collect();
        assert_eq!(refused.len(), 1, "{header}");
        assert_eq!(refused[0]["reason"], "session token cannot be read");
        assert_eq!(refused[0]["path"], "/queries/v1/query-request");
    }
}

#[tokio::test]
async fn rest_api_requests_whose_snowflake_token_cannot_be_read_are_refused() {
    for header in [
        "Snowflake x=\"y\", Token=\"t1\"",
        "Snowflake\tToken=\"t1\"",
        "Snowflake Token=\"t1\", x=\"\u{ff}\"",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        login(&door, &upstream, 7, "t1").await;
        let (status, _) = raw(
            &door,
            "POST",
            "/api/v2/databases",
            &[("authorization", header), JSON_TYPE],
            br#"{"name":"DB2"}"#,
        )
        .await;
        assert_eq!(status, 401, "{header}");
        assert_eq!(upstream.received().len(), 1, "{header}");
        let records = audit(&door);
        assert!(records.iter().all(|r| r["event"] != "rest_api"), "{header}");
        let refused: Vec<_> = records.iter().filter(|r| r["event"] == "refused").collect();
        assert_eq!(refused.len(), 1, "{header}");
        assert_eq!(refused[0]["reason"], "session token cannot be read");
        assert_eq!(session(dir.path(), "7").unwrap()["pins"], json!([]));
    }
}

#[tokio::test]
async fn rest_api_requests_with_another_scheme_pass_through() {
    for header in ["Snowflake-Example credential", "Bearer credential"] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        upstream.reply_raw(vec![JSON_TYPE], Bytes::from_static(br#"{"status":"ok"}"#));
        let (status, _) = raw(
            &door,
            "POST",
            "/api/v2/databases",
            &[("authorization", header), JSON_TYPE],
            br#"{"name":"DB2"}"#,
        )
        .await;
        assert_eq!(status, 200, "{header}");
        assert_eq!(upstream.received().len(), 1, "{header}");
        assert_eq!(
            upstream.received()[0].headers["authorization"],
            header,
            "{header}"
        );
    }
}

fn stored(dir: &Path) -> Vec<String> {
    fn walk(path: &Path, root: &Path, found: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, root, found);
            } else {
                found.push(path.strip_prefix(root).unwrap().display().to_string());
            }
        }
    }
    let root = dir.join("sessions/objects/front-door");
    let mut found = Vec::new();
    walk(&root, &root, &mut found);
    found.sort();
    found
}

fn send_statement(door: &Door, token: &'static str) -> tokio::task::JoinHandle<u16> {
    let addr = door.addr;
    tokio::spawn(async move {
        client()
            .post(format!(
                "http://{addr}/queries/v1/query-request?requestId=r1"
            ))
            .header("authorization", format!("Snowflake Token=\"{token}\""))
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&query("select 1")).unwrap())
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    })
}

fn invalid_token_reply(upstream: &Upstream, extra: Option<(&'static str, &'static str)>) {
    let mut headers = vec![JSON_TYPE, ("x-test-status", "401")];
    headers.extend(extra);
    upstream.reply_raw(
        headers,
        Bytes::from_static(
            br#"{"data":null,"code":"390104","message":"Invalid session token.","success":false}"#,
        ),
    );
}

fn close_reply(upstream: &Upstream) {
    upstream.reply(json!({"data": null, "success": true}));
}

#[tokio::test]
async fn a_token_snowflake_refuses_leaves_nothing_in_the_session_store() {
    for (method, target, body) in [
        (
            "POST",
            "/queries/v1/query-request?requestId=r1",
            serde_json::to_vec(&query("select 1")).unwrap(),
        ),
        ("POST", "/api/v2/databases", br#"{"name":"DB2"}"#.to_vec()),
        ("GET", "/api/v2/databases", Vec::new()),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        invalid_token_reply(&upstream, None);
        let (status, _) = raw(
            &door,
            method,
            target,
            &[("authorization", "Snowflake Token=\"forged\""), JSON_TYPE],
            &body,
        )
        .await;
        assert_eq!(status, 401, "{method} {target}");
        assert_eq!(upstream.received().len(), 1, "{method} {target}");
        assert_eq!(
            stored(dir.path()),
            Vec::<String>::new(),
            "{method} {target}"
        );
    }
}

#[tokio::test]
async fn a_forged_token_request_whose_answer_is_lost_leaves_nothing() {
    for (method, target, body) in [
        (
            "POST",
            "/queries/v1/query-request?requestId=r1",
            serde_json::to_vec(&query("select 1")).unwrap(),
        ),
        ("POST", "/api/v2/databases", br#"{"name":"DB2"}"#.to_vec()),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        upstream.reply_raw(vec![DROP], Bytes::new());
        let (status, _) = raw(
            &door,
            method,
            target,
            &[("authorization", "Snowflake Token=\"forged\""), JSON_TYPE],
            &body,
        )
        .await;
        assert_eq!(status, 502, "{method} {target}");
        assert_eq!(upstream.received().len(), 1, "{method} {target}");
        assert_eq!(
            stored(dir.path()),
            Vec::<String>::new(),
            "{method} {target}"
        );
    }
}

#[tokio::test]
async fn a_close_while_the_first_statement_answer_is_in_transit_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    upstream.reply_raw(
        vec![JSON_TYPE, GATE],
        serde_json::to_vec(&query_reply("q1", "PUBLIC"))
            .unwrap()
            .into(),
    );
    let first = send_statement(&door, "t9");
    upstream.all_replies_taken().await;
    close_reply(&upstream);
    let closed = post(&door, "/session?delete=true", Some("t9"), json!({})).await;
    assert_eq!(closed["success"], true);
    upstream.open_gate();
    assert_eq!(first.await.unwrap(), 200);
    assert_eq!(stored(dir.path()), Vec::<String>::new());
}

#[tokio::test]
async fn a_close_between_two_first_statement_answers_on_other_doors_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let snowflake = upstream.start().await;
    let a = front_door(dir.path(), "a", snowflake, "127.0.0.1/32").await;
    let b = front_door(dir.path(), "b", snowflake, "127.0.0.1/32").await;
    upstream.reply_raw(
        vec![JSON_TYPE, GATE],
        serde_json::to_vec(&query_reply("q1", "PUBLIC"))
            .unwrap()
            .into(),
    );
    let held = send_statement(&a, "t9");
    upstream.all_replies_taken().await;
    upstream.reply(query_reply("q2", "PUBLIC"));
    assert_eq!(send_statement(&b, "t9").await.unwrap(), 200);
    assert_eq!(stored(dir.path()).len(), 2);
    close_reply(&upstream);
    let closed = post(&b, "/session?delete=true", Some("t9"), json!({})).await;
    assert_eq!(closed["success"], true);
    upstream.open_gate();
    assert_eq!(held.await.unwrap(), 200);
    assert_eq!(stored(dir.path()), Vec::<String>::new());
}

#[tokio::test]
async fn a_successful_close_without_requests_in_flight_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    close_reply(&upstream);
    post(&door, "/session?delete=true", Some("t9"), json!({})).await;
    assert_eq!(stored(dir.path()), Vec::<String>::new());

    login(&door, &upstream, 7, "t1").await;
    upstream.reply(query_reply("q1", "PUBLIC"));
    post(
        &door,
        "/queries/v1/query-request?requestId=r1",
        Some("t1"),
        query("select 1"),
    )
    .await;
    close_reply(&upstream);
    post(&door, "/session?delete=true", Some("t1"), json!({})).await;
    assert_eq!(stored(dir.path()), Vec::<String>::new());
}

#[tokio::test]
async fn an_unseen_session_is_kept_once_snowflake_accepts_any_of_its_first_requests() {
    for held_back in ["refused", "lost"] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::default();
        let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
        match held_back {
            "refused" => invalid_token_reply(&upstream, Some(GATE)),
            _ => upstream.reply_raw(vec![GATE, DROP], Bytes::new()),
        }
        let held = send_statement(&door, "t9");
        upstream.all_replies_taken().await;
        upstream.reply(query_reply("q2", "STAGING"));
        assert_eq!(send_statement(&door, "t9").await.unwrap(), 200);
        upstream.open_gate();
        held.await.unwrap();
        let sessions: Vec<_> = stored(dir.path())
            .into_iter()
            .filter(|p| p.starts_with("sessions/"))
            .collect();
        assert_eq!(sessions.len(), 1, "{held_back}");
        let s = session(
            dir.path(),
            sessions[0]
                .trim_start_matches("sessions/")
                .trim_end_matches(".json"),
        )
        .unwrap();
        assert!(
            s["pins"].as_array().unwrap().contains(&json!("state_lost")),
            "{held_back}"
        );
        assert_eq!(s["unconfirmed"], Json::Null, "{held_back}");

        upstream.reply(query_reply("q3", "STAGING"));
        assert_eq!(send_statement(&door, "t9").await.unwrap(), 200);
        assert_eq!(stored(dir.path()).len(), 2, "{held_back}");
    }
}

#[tokio::test]
async fn a_token_whose_session_record_is_gone_still_reaches_snowflake_and_closes_cleanly() {
    use superheavy_core::{ObjectPath, ObjectStore, PutMode};
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::default();
    let door = front_door(dir.path(), "a", upstream.start().await, "127.0.0.1/32").await;
    let store = superheavy_store::DirectoryStore::open(&dir.path().join("sessions")).unwrap();
    let hash: String = sha2::Sha256::digest(b"t9")
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    store
        .put(
            &ObjectPath(format!("front-door/tokens/{hash}")),
            b"42".to_vec(),
            PutMode::Overwrite,
        )
        .await
        .unwrap();
    for n in 0..3 {
        upstream.reply(query_reply(&format!("q{n}"), "PUBLIC"));
        assert_eq!(send_statement(&door, "t9").await.unwrap(), 200);
    }
    assert_eq!(upstream.received().len(), 3);
    close_reply(&upstream);
    let closed = post(&door, "/session?delete=true", Some("t9"), json!({})).await;
    assert_eq!(closed["success"], true);
    assert_eq!(stored(dir.path()), Vec::<String>::new());
}
