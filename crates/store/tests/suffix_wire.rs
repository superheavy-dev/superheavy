use object_store::{
    StaticCredentialProvider,
    aws::{AmazonS3Builder, AwsCredential},
};
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use superheavy_core::{ObjectPath, ObjectStore, PutMode, StoreError, Suffix};
use superheavy_store::{DirectoryStore, MemoryStore, S3Store};

fn respond(mut stream: TcpStream, method: &str, n: Option<u64>, response: &[u8]) {
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut first = String::new();
    reader.read_line(&mut first).unwrap();
    assert_eq!(first.split_whitespace().next(), Some(method));
    let mut actual = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("range")
        {
            actual = Some(value.trim().to_owned());
        }
    }
    assert_eq!(actual, n.map(|n| format!("bytes=-{n}")));
    stream.write_all(response).unwrap();
}

async fn request(
    n: u64,
    status: &str,
    content_range: &str,
    body: &[u8],
) -> Result<Suffix, StoreError> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let range = if content_range.is_empty() {
        String::new()
    } else {
        format!("Content-Range: {content_range}\r\n")
    };
    let response = format!(
        "HTTP/1.1 {status}\r\n{range}Content-Length: {}\r\nETag: \"test\"\r\nLast-Modified: Fri, 04 Dec 2026 00:00:00 GMT\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let response = [response.as_bytes(), body].concat();
    let empty = content_range == "bytes */0" || (status == "200 OK" && body.is_empty());
    let head_length = if empty { 0 } else { 10 };
    let finished = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&finished);
    let server = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        if n == 0 {
            respond(stream, "HEAD", None, &response);
            return;
        }
        respond(stream, "GET", Some(n), &response);
        listener.set_nonblocking(true).unwrap();
        while !done.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {head_length}\r\nETag: \"test\"\r\nLast-Modified: Fri, 04 Dec 2026 00:00:00 GMT\r\nConnection: close\r\n\r\n"
                    );
                    respond(stream, "HEAD", None, head.as_bytes());
                    return;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("accept: {e}"),
            }
        }
    });
    let provider = StaticCredentialProvider::new(AwsCredential {
        key_id: "test-key".to_owned(),
        secret_key: "test-secret".to_owned(),
        token: None,
    });
    let client = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_bucket_name("probe")
        .with_credentials(Arc::new(provider))
        .build()
        .unwrap();
    let store = S3Store::with_client(Arc::new(client), "probe", "mirror").unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(8),
        store.get_suffix(&ObjectPath("object".to_owned()), n),
    )
    .await;
    finished.store(true, Ordering::Release);
    server.join().unwrap();
    result.unwrap()
}

#[tokio::test]
async fn existing_empty_s3_objects_read_as_empty_when_the_server_ignores_range() {
    let suffix = request(1, "200 OK", "", b"")
        .await
        .expect("an existing empty S3 object should return zero bytes and whole length zero");
    assert_eq!(
        suffix,
        Suffix {
            bytes: vec![],
            length: 0
        }
    );
}

#[tokio::test]
async fn standard_ranges_return_the_exact_suffix() {
    for (n, range, bytes) in [
        (4, "bytes 6-9/10", &b"6789"[..]),
        (10, "bytes 0-9/10", &b"0123456789"[..]),
        (65536, "bytes 0-9/10", &b"0123456789"[..]),
    ] {
        assert_eq!(
            request(n, "206 Partial Content", range, bytes)
                .await
                .unwrap(),
            Suffix {
                bytes: bytes.to_vec(),
                length: 10
            }
        );
    }
    assert_eq!(
        request(0, "200 OK", "", b"").await.unwrap(),
        Suffix {
            bytes: vec![],
            length: 0
        }
    );
}

#[tokio::test]
async fn bad_ranges_and_short_reads_fail_closed() {
    for (status, range, bytes) in [
        ("200 OK", "", &b"0123456789"[..]),
        ("206 Partial Content", "", &b"6789"[..]),
        ("206 Partial Content", "bytes 5-8/10", &b"5678"[..]),
        ("206 Partial Content", "bytes 6-9/10", &b"678"[..]),
    ] {
        let error = request(4, status, range, bytes).await.unwrap_err();
        assert!(matches!(error, StoreError::Other(_)), "{error}");
    }
    assert!(matches!(
        request(
            4,
            "404 Not Found",
            "",
            b"<Error><Code>NoSuchKey</Code></Error>"
        )
        .await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        request(
            65536,
            "416 Range Not Satisfiable",
            "bytes */10",
            b"<Error><Code>InvalidRange</Code></Error>"
        )
        .await,
        Err(StoreError::Other(_))
    ));
}

async fn an_empty_local_object<S: ObjectStore + Sync>(store: S) {
    let path = ObjectPath("empty".to_owned());
    store.put(&path, vec![], PutMode::Create).await.unwrap();
    for n in [0, 1, 65536] {
        assert_eq!(
            store.get_suffix(&path, n).await.unwrap(),
            Suffix {
                bytes: vec![],
                length: 0
            }
        );
    }
}

#[tokio::test]
async fn existing_empty_objects_match_the_contract_on_all_backends() {
    let dir = tempfile::tempdir().unwrap();
    an_empty_local_object(DirectoryStore::open(dir.path()).unwrap()).await;
    an_empty_local_object(MemoryStore::default()).await;
    let suffix = request(
        1,
        "416 Range Not Satisfiable",
        "bytes */0",
        b"<Error><Code>InvalidRange</Code></Error>",
    )
    .await
    .expect("an existing empty S3 object should return zero bytes and whole length zero");
    assert_eq!(
        suffix,
        Suffix {
            bytes: vec![],
            length: 0
        }
    );
}
