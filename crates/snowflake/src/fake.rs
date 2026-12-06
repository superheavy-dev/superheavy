//! A local stand-in for the Snowflake SQL API, for tests.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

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

struct State {
    answer: Box<Answer>,
    before: Box<Before>,
    requests: Requests,
    timeouts: Timeouts,
    results: Mutex<HashMap<String, Json>>,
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
    let (client, requests, _) =
        fake_account_before(answer, |_| Box::pin(std::future::ready(()))).await;
    (client, requests)
}

/// Like [`fake_account`], and also returns the timeout of every request.
pub async fn fake_account_timed(
    answer: impl Fn(&str) -> Result<Rows, String> + Send + Sync + 'static,
) -> (Client, Requests, Timeouts) {
    fake_account_before(
        move |statement, _| answer(statement),
        |_| Box::pin(std::future::ready(())),
    )
    .await
}

pub(crate) async fn fake_account_before(
    answer: impl Fn(&str, &str) -> Result<Rows, String> + Send + Sync + 'static,
    before: impl Fn(String) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
) -> (Client, Requests, Timeouts) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Requests::default();
    let timeouts = Timeouts::default();
    let state = Arc::new(State {
        answer: Box::new(answer),
        before: Box::new(before),
        requests: requests.clone(),
        timeouts: timeouts.clone(),
        results: Mutex::default(),
    });
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(serve(stream, state.clone()));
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
    (client, requests, timeouts)
}

async fn serve(stream: TcpStream, state: Arc<State>) {
    let mut stream = BufReader::new(stream);
    loop {
        let mut request_line = String::new();
        if stream.read_line(&mut request_line).await.unwrap() == 0 {
            return;
        }
        let mut length = 0;
        loop {
            let mut header = String::new();
            stream.read_line(&mut header).await.unwrap();
            if header == "\r\n" {
                break;
            }
            if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        if request_line.starts_with("POST ") {
            let request: Json = serde_json::from_slice(&body).unwrap();
            (state.before)(request["statement"].as_str().unwrap().to_owned()).await;
        }
        let (status, reply) = respond(&state, &request_line, &body);
        let reply = reply.to_string();
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{reply}",
            reply.len()
        );
        stream
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
    }
}

fn respond(state: &State, request_line: &str, body: &[u8]) -> (&'static str, Json) {
    if let Some(path) = request_line.strip_prefix("GET /api/v2/statements/") {
        let handle = path.split(' ').next().unwrap();
        return ("200 OK", state.results.lock().unwrap()[handle].clone());
    }
    assert!(request_line.starts_with("POST "), "{request_line}");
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
        return match answer(&statement, &uuid::Uuid::new_v4().to_string()) {
            Ok(result) => ("200 OK", result),
            Err(code) => failed(code),
        };
    }
    let mut handles = Vec::new();
    for statement in statement.split(";\n") {
        let handle = uuid::Uuid::new_v4().to_string();
        match answer(statement, &handle) {
            Ok(result) => {
                state.results.lock().unwrap().insert(handle.clone(), result);
                handles.push(handle);
            }
            Err(code) => return failed(code),
        }
    }
    (
        "200 OK",
        json!({ "resultSetMetaData": { "rowType": [] }, "data": [], "statementHandles": handles }),
    )
}
