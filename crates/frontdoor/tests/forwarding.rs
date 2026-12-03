//! Drives front doors against a scripted stand-in for Snowflake. Every expected value is a
//! constant of the script or a byte the client sent, never something the front door computed.

use std::collections::VecDeque;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use serde_json::{Value as Json, json};
use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;

type Reply = (Vec<(&'static str, &'static str)>, Bytes);

#[derive(Clone, Debug)]
struct Received {
    method: String,
    path_and_query: String,
    headers: http::HeaderMap,
    body: Bytes,
}

/// A stand-in for Snowflake that records every request and answers from a queue of scripted
/// response bodies.
#[derive(Clone, Default)]
struct Upstream {
    received: Arc<Mutex<Vec<Received>>>,
    replies: Arc<Mutex<VecDeque<Reply>>>,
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
                                let mut response = http::Response::new(Full::new(body));
                                for (k, v) in headers {
                                    response.headers_mut().insert(k, v.parse().unwrap());
                                }
                                Ok::<_, std::convert::Infallible>(response)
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
}

struct Door {
    addr: SocketAddr,
    audit: PathBuf,
}

async fn front_door(dir: &Path, name: &str, upstream: SocketAddr, allow: &str) -> Door {
    let config = dir.join(format!("{name}.toml"));
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{upstream}\"\naudit_log = \"{name}.jsonl\"\n\
             session_store = \"sessions\"\n[clients]\nallow = [\"{allow}\"]\n"
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let addr = door.local_addr();
    tokio::spawn(door.serve());
    Door {
        addr,
        audit: dir.join(format!("{name}.jsonl")),
    }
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
            ("login", None),
            ("statement", Some("r1")),
            ("result", Some("r1")),
            ("statement", Some("r2")),
            ("result", Some("r2"))
        ]
    );
    assert_eq!(
        records[1]["statement_sha256"],
        "bba7c2fcfbe73b32b60836a05f084a07dec79c480cca723c35f0e55592b90d9c"
    );
    assert_eq!(records[1]["user"], "ALICE");
    assert_eq!(records[1]["role"], "ANALYST");
    assert_eq!(records[2]["query_id"], "q1");
    assert_eq!(records[4]["success"], json!(false));
    assert_eq!(records[4]["code"], "002003");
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
    assert_eq!(result["success"], json!(false));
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
