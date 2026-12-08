//! A local stand-in for the Snowflake SQL API, for tests.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use rsa::pkcs8::{EncodePrivateKey, LineEnding};
use serde_json::{Value as Json, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::{Client, Connection, KeyPair, Rows};

type Answer = dyn Fn(&str, &str) -> Result<Rows, String> + Send + Sync;
type Before = dyn Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync;

/// Every statement a fake account received, in order, with its bindings inlined.
pub type Requests = Arc<Mutex<Vec<String>>>;

/// Every request a fake account received, in order, as its statement text and the timeout in
/// seconds it asked Snowflake to cancel it at.
pub type Timeouts = Arc<Mutex<Vec<(String, u64)>>>;

/// Every statement a fake account received, in order, as the time it arrived and its text
/// without bindings.
pub type Arrivals = Arc<Mutex<Vec<(SystemTime, String)>>>;

/// A client for a fake account and what the account received.
pub struct FakeAccount {
    pub client: Client,
    pub requests: Requests,
    pub timeouts: Timeouts,
    pub arrivals: Arrivals,
    /// The handle of every statement the client asked the account to cancel, in order.
    pub cancels: Requests,
}

struct State {
    answer: Box<Answer>,
    before: Box<Before>,
    requests: Requests,
    timeouts: Timeouts,
    arrivals: Arrivals,
    cancels: Requests,
    results: Mutex<HashMap<String, (&'static str, Json)>>,
    running: Mutex<HashMap<String, tokio::task::AbortHandle>>,
}

/// A client for a local stand-in for the SQL API that answers each statement with `answer`.
/// An `Err` fails the statement with the Snowflake error code it starts with and the message
/// after the first space, if any.
pub async fn fake_account(
    answer: impl Fn(&str) -> Result<Rows, String> + Send + Sync + 'static,
) -> (Client, Requests) {
    let (client, requests, _) = fake_account_timed(answer).await;
    (client, requests)
}

/// Like [`fake_account`], and also passes `answer` the handle the fake returns for the
/// statement, so it can answer later statements that read tables at that statement.
pub async fn fake_account_handled(
    answer: impl Fn(&str, &str) -> Result<Rows, String> + Send + Sync + 'static,
) -> (Client, Requests) {
    let account = fake_account_before(answer, |_| Box::pin(std::future::ready(()))).await;
    (account.client, account.requests)
}

/// Like [`fake_account`], and also returns the timeout of every request.
pub async fn fake_account_timed(
    answer: impl Fn(&str) -> Result<Rows, String> + Send + Sync + 'static,
) -> (Client, Requests, Timeouts) {
    let account = fake_account_before(
        move |statement, _| answer(statement),
        |_| Box::pin(std::future::ready(())),
    )
    .await;
    (account.client, account.requests, account.timeouts)
}

/// Like [`fake_account_handled`], and awaits `before` with each statement's text before
/// answering it, and with `cancel <handle>` before answering a request to cancel a statement.
/// A statement submitted asynchronously runs until it is answered or cancelled.
pub async fn fake_account_before(
    answer: impl Fn(&str, &str) -> Result<Rows, String> + Send + Sync + 'static,
    before: impl Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
) -> FakeAccount {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(State {
        answer: Box::new(answer),
        before: Box::new(before),
        requests: Requests::default(),
        timeouts: Timeouts::default(),
        arrivals: Arrivals::default(),
        cancels: Requests::default(),
        results: Mutex::default(),
        running: Mutex::default(),
    });
    let account = (
        state.requests.clone(),
        state.timeouts.clone(),
        state.arrivals.clone(),
        state.cancels.clone(),
    );
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let state = state.clone();
            tokio::spawn(async move {
                let _closed = serve(stream, state).await;
            });
        }
    });
    let private = rsa::PrivateKey::new(&mut rand::rng(), 1024).unwrap();
    let key = KeyPair::from_pkcs8_pem(&private.to_pkcs8_pem(LineEnding::LF).unwrap()).unwrap();
    let connection = Connection {
        account: "fake".into(),
        user: "U".into(),
        role: "R".into(),
        warehouse: "W".into(),
        database: "D".into(),
        schema: None,
    };
    let client = Client::new(connection, key)
        .unwrap()
        .with_query_tag("test")
        .with_base_url(url);
    let (requests, timeouts, arrivals, cancels) = account;
    FakeAccount {
        client,
        requests,
        timeouts,
        arrivals,
        cancels,
    }
}

/// A client for an account that accepts each connection and never answers on it, so the TLS
/// handshake never completes, as with a network path that silently stops carrying packets.
pub fn stalled_account() -> Client {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        let held: Vec<_> = listener.incoming().collect();
        drop(held);
    });
    let private = rsa::PrivateKey::new(&mut rand::rng(), 1024).unwrap();
    let key = KeyPair::from_pkcs8_pem(&private.to_pkcs8_pem(LineEnding::LF).unwrap()).unwrap();
    let connection = Connection {
        account: "fake".into(),
        user: "U".into(),
        role: "R".into(),
        warehouse: "W".into(),
        database: "D".into(),
        schema: None,
    };
    Client::new(connection, key)
        .unwrap()
        .with_query_tag("test")
        .with_base_url(url)
}

async fn serve(stream: TcpStream, state: Arc<State>) -> std::io::Result<()> {
    let mut stream = BufReader::new(stream);
    loop {
        let mut request_line = String::new();
        if stream.read_line(&mut request_line).await? == 0 {
            return Ok(());
        }
        let mut length = 0;
        loop {
            let mut header = String::new();
            if stream.read_line(&mut header).await? == 0 {
                return Ok(());
            }
            if header == "\r\n" {
                break;
            }
            if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await?;
        let (status, reply) = reply(&state, &request_line, &body).await;
        let reply = reply.to_string();
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{reply}",
            reply.len()
        );
        stream.get_mut().write_all(response.as_bytes()).await?;
    }
}

async fn reply(state: &Arc<State>, request_line: &str, body: &[u8]) -> (&'static str, Json) {
    let target = request_line.split(' ').nth(1).unwrap();
    if let Some(handle) = target
        .strip_prefix("/api/v2/statements/")
        .and_then(|path| path.strip_suffix("/cancel"))
    {
        state.cancels.lock().unwrap().push(handle.to_owned());
        (state.before)(format!("cancel {handle}")).await;
        if let Some(running) = state.running.lock().unwrap().remove(handle) {
            running.abort();
        }
        state.results.lock().unwrap().insert(
            handle.to_owned(),
            (
                "422 Unprocessable Entity",
                json!({ "code": "000604", "message": "SQL execution canceled", "sqlState": "57014", "statementHandle": handle }),
            ),
        );
        return (
            "200 OK",
            json!({ "code": "000000", "message": "successfully canceled", "sqlState": "00000", "statementHandle": handle }),
        );
    }
    if let Some(handle) = target.strip_prefix("/api/v2/statements/") {
        assert!(request_line.starts_with("GET "), "{request_line}");
        if let Some(result) = state.results.lock().unwrap().get(handle) {
            return result.clone();
        }
        assert!(
            state.running.lock().unwrap().contains_key(handle),
            "{handle}"
        );
        return (
            "202 Accepted",
            json!({ "code": "333334", "message": "Asynchronous execution in progress.", "statementHandle": handle }),
        );
    }
    assert!(request_line.starts_with("POST "), "{request_line}");
    let request: Json = serde_json::from_slice(body).unwrap();
    let statement = request["statement"].as_str().unwrap().to_owned();
    state
        .arrivals
        .lock()
        .unwrap()
        .push((SystemTime::now(), statement.clone()));
    if !target.contains("async=true") {
        (state.before)(statement).await;
        return respond(state, body, &uuid::Uuid::new_v4().to_string());
    }
    let handle = uuid::Uuid::new_v4().to_string();
    let running = tokio::spawn({
        let (state, body, handle) = (state.clone(), body.to_vec(), handle.clone());
        async move {
            (state.before)(statement).await;
            let result = respond(&state, &body, &handle);
            state.results.lock().unwrap().insert(handle.clone(), result);
            state.running.lock().unwrap().remove(&handle);
        }
    });
    if !running.is_finished() {
        state
            .running
            .lock()
            .unwrap()
            .insert(handle.clone(), running.abort_handle());
    }
    (
        "202 Accepted",
        json!({ "code": "333334", "message": "Asynchronous execution in progress.", "statementHandle": handle }),
    )
}

fn respond(state: &State, body: &[u8], handle: &str) -> (&'static str, Json) {
    let body: Json = serde_json::from_slice(body).unwrap();
    let mut statement = body["statement"].as_str().unwrap().to_string();
    state
        .timeouts
        .lock()
        .unwrap()
        .push((statement.clone(), body["timeout"].as_u64().unwrap()));
    let bindings = body["bindings"].as_object().unwrap();
    for i in 1..=bindings.len() {
        let value = bindings[&i.to_string()]["value"].as_str().unwrap();
        statement = statement.replacen('?', &format!("'{value}'"), 1);
    }
    let answer = |statement: &str, handle: &str| {
        state.requests.lock().unwrap().push(statement.to_string());
        (state.answer)(statement, handle).map(|rows| {
            let row_type: Vec<Json> = rows.columns.iter().map(|c| json!({ "name": c })).collect();
            json!({
                "resultSetMetaData": { "rowType": row_type },
                "data": rows.rows,
                "statementHandle": handle,
            })
        })
    };
    let failed = |error: String| {
        let (code, message) = error.split_once(' ').unwrap_or((&error, "failed"));
        (
            "422 Unprocessable Entity",
            json!({ "code": code, "message": message, "sqlState": "02000" }),
        )
    };
    if body["parameters"].get("MULTI_STATEMENT_COUNT").is_none() {
        return match answer(&statement, handle) {
            Ok(result) => ("200 OK", result),
            Err(code) => failed(code),
        };
    }
    let mut handles = Vec::new();
    for statement in statement.split(";\n") {
        let handle = uuid::Uuid::new_v4().to_string();
        match answer(statement, &handle) {
            Ok(result) => {
                state
                    .results
                    .lock()
                    .unwrap()
                    .insert(handle.clone(), ("200 OK", result));
                handles.push(handle);
            }
            Err(code) => return failed(code),
        }
    }
    (
        "200 OK",
        json!({ "resultSetMetaData": { "rowType": [] }, "data": [], "statementHandles": handles, "statementHandle": handle }),
    )
}
