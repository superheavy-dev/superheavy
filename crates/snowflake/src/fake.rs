use std::sync::{Arc, Mutex};

use rsa::pkcs8::{EncodePrivateKey, LineEnding};
use serde_json::{Value as Json, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::{Client, Connection, KeyPair, Rows};

type Answer = dyn Fn(&str) -> Result<Rows, String> + Send + Sync;

/// Every statement a fake account received, in order, with its bindings inlined.
pub(crate) type Requests = Arc<Mutex<Vec<String>>>;

struct State {
    answer: Box<Answer>,
    requests: Requests,
}

/// A client for a local stand-in for the SQL API that answers each statement with `answer`.
/// An `Err` fails the statement with that Snowflake error code.
pub(crate) async fn fake_account(
    answer: impl Fn(&str) -> Result<Rows, String> + Send + Sync + 'static,
) -> (Client, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Requests::default();
    let state = Arc::new(State {
        answer: Box::new(answer),
        requests: requests.clone(),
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
    (client, requests)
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
    assert!(request_line.starts_with("POST "), "{request_line}");
    let body: Json = serde_json::from_slice(body).unwrap();
    let mut statement = body["statement"].as_str().unwrap().to_string();
    let bindings = body["bindings"].as_object().unwrap();
    for i in 1..=bindings.len() {
        let value = bindings[&i.to_string()]["value"].as_str().unwrap();
        statement = statement.replacen('?', &format!("'{value}'"), 1);
    }
    state.requests.lock().unwrap().push(statement.clone());
    match (state.answer)(&statement) {
        Ok(rows) => {
            let row_type: Vec<Json> = rows.columns.iter().map(|c| json!({ "name": c })).collect();
            (
                "200 OK",
                json!({ "resultSetMetaData": { "rowType": row_type }, "data": rows.rows }),
            )
        }
        Err(code) => (
            "422 Unprocessable Entity",
            json!({ "code": code, "message": "failed", "sqlState": "02000" }),
        ),
    }
}
