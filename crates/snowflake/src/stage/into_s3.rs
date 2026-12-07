use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_util::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

#[derive(Debug)]
struct Null {
    inner: object_store::memory::InMemory,
    hold: Duration,
    parts: Arc<Parts>,
}

#[derive(Debug, Default)]
struct Parts {
    open: AtomicUsize,
    held: AtomicUsize,
    most: AtomicUsize,
}

impl std::fmt::Display for Null {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Null")
    }
}

#[derive(Debug)]
struct NullUpload {
    inner: Arc<object_store::memory::InMemory>,
    hold: Duration,
    parts: Arc<Parts>,
}

#[async_trait::async_trait]
impl MultipartUpload for NullUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let (hold, parts, size) = (self.hold, self.parts.clone(), data.content_length());
        let held = parts.held.fetch_add(size, Ordering::SeqCst) + size;
        parts.most.fetch_max(held, Ordering::SeqCst);
        Box::pin(async move {
            tokio::time::sleep(hold).await;
            drop(data);
            parts.held.fetch_sub(size, Ordering::SeqCst);
            Ok(())
        })
    }
    async fn complete(&mut self) -> Result<PutResult> {
        self.parts.open.fetch_sub(1, Ordering::SeqCst);
        object_store::ObjectStore::put_opts(
            &*self.inner,
            &Path::from("done"),
            PutPayload::new(),
            PutOptions::default(),
        )
        .await
    }
    async fn abort(&mut self) -> Result<()> {
        self.parts.open.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for Null {
    async fn put_opts(&self, _: &Path, _: PutPayload, o: PutOptions) -> Result<PutResult> {
        tokio::time::sleep(self.hold).await;
        self.inner
            .put_opts(&Path::from("done"), PutPayload::new(), o)
            .await
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.parts.open.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(NullUpload {
            inner: Arc::new(object_store::memory::InMemory::new()),
            hold: self.hold,
            parts: self.parts.clone(),
        }))
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        l: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(l)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

async fn read_head(stream: &mut tokio::net::TcpStream) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let mut byte = [0u8; 1];
        if stream.read_exact(&mut byte).await.is_err() {
            break;
        }
        request.push(byte[0]);
    }
}

#[tokio::test]
async fn a_landing_into_s3_holds_a_bounded_number_of_parts_whatever_the_file_size() {
    let mb: u64 = std::env::var("PROBE_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(40);
    let files: usize = std::env::var("PROBE_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let hold = Duration::from_millis(
        std::env::var("PROBE_HOLD_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(20),
    );
    let chunk = Arc::new(vec![7u8; 1 << 20]);
    let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", http.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = http.accept().await.unwrap();
            let chunk = chunk.clone();
            tokio::spawn(async move {
                read_head(&mut stream).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    mb << 20
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                for _ in 0..mb {
                    if stream.write_all(&chunk).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let (client, _) = crate::fake::fake_account(move |sql| {
        let path = sql.split('\'').nth(1).unwrap_or_default().to_string();
        Ok(Rows {
            columns: vec!["URL".into()],
            rows: vec![vec![Some(format!("{base}/{path}"))]],
        })
    })
    .await;
    let stage = Stage {
        database: Ident("D".into()),
        schema: Ident("S".into()),
        name: Ident("X".into()),
        kind: StageKind::Internal,
    };
    let unloaded: Vec<Unloaded> = (0..files)
        .map(|i| Unloaded {
            name: format!("data_{i}.parquet"),
            size: mb << 20,
            rows: 1,
        })
        .collect();
    let memory = superheavy_store::MemoryStore::default();
    let landing = stage
        .locate(&memory, "p", &unloaded, &ObjectPath("staging/t".into()))
        .await
        .unwrap()
        .1
        .unwrap();
    let parts = Arc::new(Parts::default());
    let s3 = superheavy_store::S3Store::with_client(
        Arc::new(Null {
            inner: object_store::memory::InMemory::new(),
            hold,
            parts: parts.clone(),
        }),
        "b",
        "x",
    )
    .unwrap();
    let started = Instant::now();
    stage
        .land(&client, &download_client(DOWNLOAD_STALL), &s3, &landing)
        .await
        .unwrap();
    let most = parts.most.load(Ordering::SeqCst);
    println!(
        "{files} files x {mb} MiB, part held {hold:?}: landed in {:?}, at most {} MiB of parts held",
        started.elapsed(),
        most >> 20
    );
    assert!(most > 0);
    assert!(most <= PARALLEL_DOWNLOADS * 3 * (8 << 20), "{most}");
}

#[tokio::test]
async fn a_failed_sibling_download_aborts_the_uploads_already_running() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let parts = Arc::new(Parts::default());
    let server = tokio::spawn({
        let parts = parts.clone();
        async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let parts = parts.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(stream.read_u8().await.unwrap());
                    }
                    if String::from_utf8_lossy(&request)
                        .starts_with("GET /superheavy/u/large.parquet ")
                    {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 9437184\r\n\r\n")
                            .await
                            .unwrap();
                        let mib = vec![7; 1 << 20];
                        for _ in 0..8 {
                            stream.write_all(&mib).await.unwrap();
                        }
                        std::future::pending::<()>().await;
                    } else {
                        while parts.held.load(Ordering::SeqCst) < 8 << 20 {
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                        stream
                            .write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                            .await
                            .unwrap();
                    }
                });
            }
        }
    });
    let (client, _) = crate::fake::fake_account(move |sql| {
        let path = sql.split('\'').nth(1).unwrap_or_default().to_string();
        Ok(Rows {
            columns: vec!["URL".into()],
            rows: vec![vec![Some(format!("{base}/{path}"))]],
        })
    })
    .await;
    let stage = Stage {
        database: Ident("D".into()),
        schema: Ident("S".into()),
        name: Ident("X".into()),
        kind: StageKind::Internal,
    };
    let files = [
        Unloaded {
            name: "large.parquet".into(),
            size: 9 << 20,
            rows: 1,
        },
        Unloaded {
            name: "missing.parquet".into(),
            size: 1,
            rows: 1,
        },
    ];
    let s3 = superheavy_store::S3Store::with_client(
        Arc::new(Null {
            inner: object_store::memory::InMemory::new(),
            hold: Duration::from_millis(500),
            parts: parts.clone(),
        }),
        "b",
        "x",
    )
    .unwrap();
    let landing = stage
        .locate(&s3, "u", &files, &ObjectPath("staging/t".into()))
        .await
        .unwrap()
        .1
        .unwrap();
    let landed = tokio::time::timeout(
        Duration::from_secs(5),
        stage.land(
            &client,
            &download_client(Duration::from_secs(4)),
            &s3,
            &landing,
        ),
    )
    .await
    .unwrap();
    assert!(landed.unwrap_err().to_string().contains("404"));
    assert_eq!(
        s3.list(&ObjectPath("staging/".into())).await.unwrap(),
        vec![]
    );
    assert!(parts.most.load(Ordering::SeqCst) >= 8 << 20);
    assert_eq!(parts.open.load(Ordering::SeqCst), 0);
    server.abort();
}
