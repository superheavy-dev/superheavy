use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt as _;
use superheavy_core::{Ident, ObjectPath, ObjectStore, StoreError};

use crate::source::{SourceError, literal, quote};
use crate::{Client, Rows};

const PARALLEL_DOWNLOADS: usize = 4;
const UNLOADS: &str = "superheavy";

pub(crate) const DOWNLOAD_STALL: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stage {
    pub database: Ident,
    pub schema: Ident,
    pub name: Ident,
    pub kind: StageKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageKind {
    /// A stage in Snowflake's own storage. The unloaded files are downloaded through pre-signed
    /// URLs into the store, which needs server-side encryption: files on a client-side
    /// encrypted stage download as ciphertext.
    Internal,
    /// A stage on the store's own bucket through a storage integration, so files land in the
    /// store directly. `url` must be the store's root, such as `s3://bucket/prefix/`.
    External { url: String, integration: Ident },
}

pub(crate) struct Unloaded {
    pub name: String,
    pub size: u64,
    pub rows: u64,
}

pub(crate) struct Landing {
    pub(crate) prefix: String,
    downloads: Vec<Download>,
}

struct Download {
    name: String,
    size: u64,
    path: ObjectPath,
}

pub(crate) fn download_client(stall: Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(stall)
        .read_timeout(stall)
        .build()
        .expect("an HTTP client with timeouts")
}

fn stopped(file: &Download) -> SourceError {
    SourceError::Unexpected(format!(
        "download of {} stopped after another failed",
        file.name
    ))
}

fn store_error(e: reqwest::Error) -> StoreError {
    StoreError::Other(Box::new(e.without_url()))
}

impl Stage {
    /// The statement an administrator runs once to create the stage.
    pub fn create_statement(&self) -> String {
        let stage = self.qualified();
        match &self.kind {
            StageKind::Internal => {
                format!("CREATE STAGE IF NOT EXISTS {stage} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')")
            }
            StageKind::External { url, integration } => format!(
                "CREATE STAGE IF NOT EXISTS {stage} URL = {} STORAGE_INTEGRATION = {}",
                literal(url),
                quote(integration)
            ),
        }
    }

    fn qualified(&self) -> String {
        [&self.database, &self.schema, &self.name]
            .map(quote)
            .join(".")
    }

    pub(crate) fn target(&self, prefix: &str, staging: &ObjectPath) -> Result<String, SourceError> {
        Ok(match &self.kind {
            StageKind::Internal => format!("@{}/{UNLOADS}/{prefix}/", self.qualified()),
            StageKind::External { .. } => {
                let staging = staging.0.trim_matches('/');
                let plain = !staging.is_empty()
                    && staging.bytes().all(|b| {
                        b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'/' | b'.')
                    })
                    && staging
                        .split('/')
                        .all(|part| !part.is_empty() && !part.starts_with('.'));
                if !plain {
                    return Err(SourceError::Unexpected(format!(
                        "staging path {:?} is not a plain object key",
                        staging
                    )));
                }
                format!("@{}/{staging}/{prefix}/", self.qualified())
            }
        })
    }

    pub(crate) async fn locate<S: ObjectStore + Sync>(
        &self,
        store: &S,
        prefix: &str,
        files: &[Unloaded],
        staging: &ObjectPath,
    ) -> Result<(Vec<ObjectPath>, Option<Landing>), SourceError> {
        let paths: Vec<ObjectPath> = files
            .iter()
            .map(|f| {
                ObjectPath(format!(
                    "{}/{prefix}/{}",
                    staging.0.trim_matches('/'),
                    f.name
                ))
            })
            .collect();
        if files.is_empty() {
            return Ok((paths, None));
        }
        if let StageKind::External { .. } = self.kind {
            let mut expected = paths.clone();
            expected.sort();
            let listed = store
                .list(&ObjectPath(format!(
                    "{}/{prefix}/",
                    staging.0.trim_matches('/')
                )))
                .await?;
            if listed != expected {
                return Err(SourceError::Unexpected(format!(
                    "the store holds {listed:?} after an unload that reported {expected:?}"
                )));
            }
            return Ok((paths, None));
        }
        let downloads = files
            .iter()
            .zip(&paths)
            .map(|(file, path)| Download {
                name: file.name.clone(),
                size: file.size,
                path: path.clone(),
            })
            .collect();
        Ok((
            paths,
            Some(Landing {
                prefix: prefix.to_string(),
                downloads,
            }),
        ))
    }

    pub(crate) async fn land<S: ObjectStore + Sync>(
        &self,
        client: &Client,
        http: &reqwest::Client,
        store: &S,
        landing: &Landing,
    ) -> Result<(), SourceError> {
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let fetch = |file| {
            self.fetch(
                client,
                http,
                store,
                &landing.prefix,
                file,
                cancelled.clone(),
            )
        };
        let mut pending = landing.downloads.iter();
        let mut running = futures_util::stream::FuturesUnordered::new();
        for file in pending.by_ref().take(PARALLEL_DOWNLOADS) {
            running.push(fetch(file));
        }
        let mut failed = None;
        while let Some(fetched) = running.next().await {
            match fetched {
                Ok(()) => {
                    if let Some(file) = pending.next().filter(|_| failed.is_none()) {
                        running.push(fetch(file));
                    }
                }
                Err(e) => {
                    cancel.send_replace(true);
                    failed.get_or_insert(e);
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }

    async fn fetch<S: ObjectStore + Sync>(
        &self,
        client: &Client,
        http: &reqwest::Client,
        store: &S,
        prefix: &str,
        file: &Download,
        mut cancelled: tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), SourceError> {
        let requested = async {
            let response = self.request(client, http, prefix, file).await?;
            if response.status() == reqwest::StatusCode::FORBIDDEN {
                return self.request(client, http, prefix, file).await;
            }
            Ok(response)
        };
        let response = tokio::select! {
            response = requested => response?,
            _ = cancelled.wait_for(|cancelled| *cancelled) => return Err(stopped(file)),
        };
        if !response.status().is_success() {
            return Err(SourceError::Unexpected(format!(
                "downloading {} returned HTTP {}",
                file.name,
                response.status()
            )));
        }
        let name = file.name.clone();
        let chunks = futures_util::stream::try_unfold(
            (response, cancelled),
            move |(mut response, mut cancelled)| {
                let name = name.clone();
                async move {
                    let chunk = tokio::select! {
                        chunk = response.chunk() => chunk.map_err(store_error)?,
                        _ = cancelled.wait_for(|cancelled| *cancelled) => {
                            return Err(StoreError::Other(
                                format!("download of {name} stopped after another failed").into(),
                            ));
                        }
                    };
                    Ok(chunk.map(|chunk| (Vec::from(chunk), (response, cancelled))))
                }
            },
        );
        store.put_chunks(&file.path, file.size, chunks).await?;
        Ok(())
    }

    async fn request(
        &self,
        client: &Client,
        http: &reqwest::Client,
        prefix: &str,
        file: &Download,
    ) -> Result<reqwest::Response, SourceError> {
        let rows = client
            .query(
                &format!(
                    "SELECT GET_PRESIGNED_URL(@{}, {})",
                    self.qualified(),
                    literal(&format!("{UNLOADS}/{prefix}/{}", file.name))
                ),
                &[],
            )
            .await?;
        let Some(Some(url)) = rows.first().and_then(|row| row.first()) else {
            return Err(SourceError::Unexpected(format!(
                "GET_PRESIGNED_URL returned no URL for {}",
                file.name
            )));
        };
        Ok(http
            .get(url)
            .send()
            .await
            .map_err(|e| crate::Error::from(e.without_url()))?)
    }

    pub(crate) async fn sweep(
        &self,
        client: &Client,
        older_than: Duration,
    ) -> Result<(), SourceError> {
        if let StageKind::External { .. } = self.kind {
            return Ok(());
        }
        let listed = client
            .query_rows(&format!("LIST @{}/{UNLOADS}/", self.qualified()), &[])
            .await?;
        let index = |name: &str| {
            listed
                .columns
                .iter()
                .position(|c| c == name)
                .ok_or_else(|| SourceError::Unexpected(format!("LIST returned no {name}")))
        };
        let (name, modified) = (index("name")?, index("last_modified")?);
        let cutoff = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |now| now.as_secs())
            .saturating_sub(older_than.as_secs());
        let mut newest = std::collections::BTreeMap::<String, u64>::new();
        for row in &listed.rows {
            let cell = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
            let name = cell(name);
            let mut segments = name.split('/').skip(1);
            let (Some(UNLOADS), Some(prefix)) = (segments.next(), segments.next()) else {
                continue;
            };
            let prefix = prefix.to_string();
            let owned = uuid::Uuid::try_parse(&prefix).is_ok_and(|id| {
                id.get_version() == Some(uuid::Version::Random) && id.to_string() == prefix
            });
            if !owned {
                continue;
            }
            let Some(at) = http_date(&cell(modified)) else {
                return Err(SourceError::Unexpected(format!(
                    "LIST returned last_modified {:?}",
                    cell(modified)
                )));
            };
            let entry = newest.entry(prefix).or_insert(at);
            *entry = (*entry).max(at);
        }
        for (prefix, at) in newest {
            if at < cutoff {
                self.clear(client, &prefix).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn clear(&self, client: &Client, prefix: &str) -> Result<(), SourceError> {
        if let StageKind::Internal = self.kind {
            client
                .query(
                    &format!("REMOVE @{}/{UNLOADS}/{prefix}/", self.qualified()),
                    &[],
                )
                .await?;
        }
        Ok(())
    }
}

fn http_date(text: &str) -> Option<u64> {
    let [_, day, month, year, time, "GMT"] = text.split_whitespace().collect::<Vec<_>>()[..] else {
        return None;
    };
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|m| *m == month)? as i64
        + 1;
    let (day, year): (i64, i64) = (day.parse().ok()?, year.parse().ok()?);
    let mut clock = time.split(':').map(|part| part.parse::<i64>().ok());
    let (hour, minute, second) = (clock.next()??, clock.next()??, clock.next()??);
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    u64::try_from(days * 86_400 + hour * 3600 + minute * 60 + second).ok()
}

pub(crate) fn parse_unloaded(result: &Rows) -> Result<Vec<Unloaded>, String> {
    let index = |name: &str| {
        result
            .columns
            .iter()
            .position(|c| c == name)
            .ok_or_else(|| format!("COPY INTO result has no {name}"))
    };
    let (name, size, rows) = (
        index("FILE_NAME")?,
        index("FILE_SIZE")?,
        index("ROW_COUNT")?,
    );
    result
        .rows
        .iter()
        .map(|row| {
            let cell = |i: usize| {
                row.get(i)
                    .cloned()
                    .flatten()
                    .ok_or("NULL in COPY INTO result")
            };
            let file = cell(name)?;
            if file.is_empty()
                || !file
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
                || file.starts_with('.')
            {
                return Err(format!("unexpected file name {file:?}"));
            }
            Ok(Unloaded {
                name: file,
                size: crate::metadata::parse_number(&cell(size)?)?,
                rows: crate::metadata::parse_number(&cell(rows)?)?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(rows: &[[&str; 3]]) -> Rows {
        Rows {
            columns: ["FILE_NAME", "FILE_SIZE", "ROW_COUNT"]
                .map(String::from)
                .to_vec(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|c| Some(c.to_string())).collect())
                .collect(),
        }
    }

    #[test]
    fn reads_detailed_copy_output() {
        let files = parse_unloaded(&result(&[
            ["data_0_0_0.snappy.parquet", "539", "2"],
            ["data_0_1_0.snappy.parquet", "1024", "7"],
        ]))
        .unwrap();
        let summary: Vec<(&str, u64, u64)> = files
            .iter()
            .map(|f| (f.name.as_str(), f.size, f.rows))
            .collect();
        assert_eq!(
            summary,
            [
                ("data_0_0_0.snappy.parquet", 539, 2),
                ("data_0_1_0.snappy.parquet", 1024, 7)
            ]
        );
        assert!(parse_unloaded(&result(&[])).unwrap().is_empty());
    }

    #[test]
    fn rejects_file_names_that_leave_the_prefix() {
        for bad in ["../x.parquet", "a/b.parquet", "", ".hidden", "a'b"] {
            assert!(
                parse_unloaded(&result(&[[bad, "1", "1"]])).is_err(),
                "{bad:?}"
            );
        }
        assert!(parse_unloaded(&result(&[["a.parquet", "-1", "1"]])).is_err());
    }

    #[tokio::test]
    async fn an_external_unload_lands_exactly_the_files_it_reported() {
        let stage = Stage {
            database: Ident("D".into()),
            schema: Ident("S".into()),
            name: Ident("X".into()),
            kind: StageKind::External {
                url: "s3://bucket/root/".into(),
                integration: Ident("I".into()),
            },
        };
        let staging = ObjectPath("staging/t".into());
        assert_eq!(
            stage.target("p1", &staging).unwrap(),
            "@\"D\".\"S\".\"X\"/staging/t/p1/"
        );
        let store = superheavy_store::MemoryStore::default();
        let put = |path: &'static str, bytes: &'static [u8]| {
            let store = &store;
            async move {
                store
                    .put(&ObjectPath(path.into()), bytes.to_vec(), PutMode::Overwrite)
                    .await
            }
        };
        put("staging/t/p0/data_0.parquet", b"other copy")
            .await
            .unwrap();
        put("staging/t/p1/data_0.parquet", b"abc").await.unwrap();
        let file = |name: &str, size: u64| Unloaded {
            name: name.into(),
            size,
            rows: 1,
        };
        let locate = |files: Vec<Unloaded>| {
            let (store, stage, staging) = (&store, &stage, &staging);
            async move {
                stage
                    .locate(store, "p1", &files, staging)
                    .await
                    .map(|(paths, landing)| {
                        assert!(landing.is_none());
                        paths
                    })
            }
        };
        assert_eq!(
            locate(vec![file("data_0.parquet", 3)]).await.unwrap(),
            [ObjectPath("staging/t/p1/data_0.parquet".into())]
        );
        assert!(
            locate(vec![file("data_0.parquet", 3), file("data_1.parquet", 3)])
                .await
                .is_err()
        );
        put("staging/t/p1/stray.parquet", b"x").await.unwrap();
        assert!(locate(vec![file("data_0.parquet", 3)]).await.is_err());
    }

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use superheavy_core::PutMode;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn internal() -> Stage {
        Stage {
            database: Ident("D".into()),
            schema: Ident("S".into()),
            name: Ident("X".into()),
            kind: StageKind::Internal,
        }
    }

    fn reply(status: &str, body: &[u8]) -> Vec<u8> {
        let mut reply = format!(
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        reply.extend_from_slice(body);
        reply
    }

    async fn read_path(stream: &mut tokio::net::TcpStream) -> String {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            if stream.read_exact(&mut byte).await.is_err() {
                break;
            }
            request.push(byte[0]);
        }
        String::from_utf8_lossy(&request)
            .split(' ')
            .nth(1)
            .unwrap_or_default()
            .to_string()
    }

    async fn serve<F, R>(respond: F) -> String
    where
        F: Fn(String) -> R + Send + Sync + 'static,
        R: Future<Output = Vec<u8>> + Send + 'static,
    {
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        let respond = Arc::new(respond);
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = http.accept().await.unwrap();
                let respond = respond.clone();
                tokio::spawn(async move {
                    let path = read_path(&mut stream).await;
                    let _ = stream.write_all(&respond(path).await).await;
                });
            }
        });
        base
    }

    fn signed_at(path: &str) -> u128 {
        path.split('/').nth(1).unwrap().parse().unwrap()
    }

    fn file_name(path: &str) -> String {
        path.rsplit('/').next().unwrap().to_string()
    }

    async fn signing_account(base: String, epoch: Instant) -> (Client, crate::fake::Requests) {
        crate::fake::fake_account(move |sql| {
            if let Some(call) = sql.strip_prefix("SELECT GET_PRESIGNED_URL(") {
                let path = call.split('\'').nth(1).unwrap();
                Ok(Rows {
                    columns: vec!["URL".into()],
                    rows: vec![vec![Some(format!(
                        "{base}/{}/{path}",
                        epoch.elapsed().as_millis()
                    ))]],
                })
            } else if sql.starts_with("REMOVE @") {
                Ok(Rows {
                    columns: Vec::new(),
                    rows: Vec::new(),
                })
            } else {
                Err(format!("unexpected {sql}"))
            }
        })
        .await
    }

    fn signed(requests: &crate::fake::Requests, name: &str) -> usize {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.starts_with("SELECT GET_PRESIGNED_URL(") && sql.contains(name))
            .count()
    }

    async fn locate(
        stage: &Stage,
        store: &superheavy_store::MemoryStore,
        prefix: &str,
        files: &[(String, u64)],
    ) -> Landing {
        let files: Vec<Unloaded> = files
            .iter()
            .map(|(name, size)| Unloaded {
                name: name.clone(),
                size: *size,
                rows: 1,
            })
            .collect();
        stage
            .locate(store, prefix, &files, &ObjectPath("staging/t".into()))
            .await
            .unwrap()
            .1
            .unwrap()
    }

    async fn stored(store: &superheavy_store::MemoryStore, prefix: &str) -> Vec<ObjectPath> {
        store
            .list(&ObjectPath(format!("staging/t/{prefix}/")))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn an_internal_landing_downloads_a_bounded_number_of_files_at_once() {
        let (active, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let base = serve({
            let (active, most) = (active.clone(), most.clone());
            move |path| {
                let (active, most) = (active.clone(), most.clone());
                async move {
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    if path.contains("/bad/") && path.ends_with("data_1.parquet") {
                        return reply("500 Internal Server Error", b"");
                    }
                    reply("200 OK", file_name(&path).as_bytes())
                }
            }
        })
        .await;
        let (client, requests) = signing_account(base, Instant::now()).await;
        let stage = internal();
        let store = superheavy_store::MemoryStore::default();
        let files: Vec<(String, u64)> = (0..PARALLEL_DOWNLOADS + 3)
            .map(|i| (format!("data_{i}.parquet"), 14))
            .collect();
        let landing = locate(&stage, &store, "good", &files).await;
        stage
            .land(&client, &reqwest::Client::new(), &store, &landing)
            .await
            .unwrap();
        for (name, _) in &files {
            let path = ObjectPath(format!("staging/t/good/{name}"));
            assert_eq!(store.get(&path).await.unwrap().bytes, name.as_bytes());
            assert_eq!(signed(&requests, &format!("good/{name}")), 1);
        }
        assert_eq!(most.load(Ordering::SeqCst), PARALLEL_DOWNLOADS);

        let landing = locate(&stage, &store, "bad", &files).await;
        assert!(
            stage
                .land(&client, &reqwest::Client::new(), &store, &landing)
                .await
                .is_err()
        );
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|sql| sql.starts_with("REMOVE @"))
        );
    }

    #[tokio::test]
    async fn a_landing_longer_than_a_url_lives_signs_each_file_when_it_starts() {
        let (ttl, each) = (Duration::from_millis(500), Duration::from_millis(300));
        let epoch = Instant::now();
        let refused = Arc::new(AtomicUsize::new(0));
        let base = serve({
            let refused = refused.clone();
            move |path| {
                let refused = refused.clone();
                async move {
                    if epoch.elapsed().as_millis() - signed_at(&path) > ttl.as_millis() {
                        refused.fetch_add(1, Ordering::SeqCst);
                        return reply("403 Forbidden", b"");
                    }
                    tokio::time::sleep(each).await;
                    reply("200 OK", b"abc")
                }
            }
        })
        .await;
        let (client, requests) = signing_account(base, epoch).await;
        let stage = internal();
        let store = superheavy_store::MemoryStore::default();
        let files: Vec<(String, u64)> = (0..12).map(|i| (format!("data_{i}.parquet"), 3)).collect();
        let landing = locate(&stage, &store, "p", &files).await;
        let started = Instant::now();
        stage
            .land(&client, &reqwest::Client::new(), &store, &landing)
            .await
            .unwrap();
        assert!(started.elapsed() > ttl, "{:?}", started.elapsed());
        assert_eq!(stored(&store, "p").await.len(), 12);
        assert_eq!(refused.load(Ordering::SeqCst), 0);
        for (name, _) in &files {
            assert_eq!(signed(&requests, name), 1, "{name}");
        }
    }

    #[tokio::test]
    async fn a_refused_url_is_signed_again_once_for_the_same_unload() {
        let refusals = Arc::new(AtomicUsize::new(0));
        let base = serve({
            let refusals = refusals.clone();
            move |path| {
                let refusals = refusals.clone();
                async move {
                    let refuse = path.contains("/deny/")
                        || (path.ends_with("data_2.parquet")
                            && refusals.fetch_add(1, Ordering::SeqCst) == 0);
                    if refuse {
                        return reply("403 Forbidden", b"");
                    }
                    reply("200 OK", b"abc")
                }
            }
        })
        .await;
        let (client, requests) = signing_account(base, Instant::now()).await;
        let stage = internal();
        let store = superheavy_store::MemoryStore::default();
        let files: Vec<(String, u64)> = (0..4).map(|i| (format!("data_{i}.parquet"), 3)).collect();
        let landing = locate(&stage, &store, "p", &files).await;
        stage
            .land(&client, &reqwest::Client::new(), &store, &landing)
            .await
            .unwrap();
        assert_eq!(stored(&store, "p").await.len(), 4);
        assert_eq!(signed(&requests, "p/data_2.parquet"), 2);
        assert_eq!(signed(&requests, "p/data_1.parquet"), 1);
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|sql| sql.starts_with("COPY INTO"))
        );

        let landing = locate(&stage, &store, "deny", &files[..1]).await;
        let error = stage
            .land(&client, &reqwest::Client::new(), &store, &landing)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("403"), "{error}");
        assert!(!error.contains("http://"), "{error}");
        assert_eq!(signed(&requests, "deny/data_0.parquet"), 2);
        assert!(stored(&store, "deny").await.is_empty());
    }

    #[tokio::test]
    async fn the_first_failed_download_cancels_the_rest_and_leaves_only_whole_files() {
        let base = serve(|path| async move {
            if path.ends_with("data_0.parquet") {
                return reply("500 Internal Server Error", b"");
            }
            let mut partial = reply("200 OK", b"abcdef");
            partial.truncate(partial.len() - 3);
            tokio::time::sleep(Duration::from_secs(2)).await;
            partial
        })
        .await;
        let (client, _) = signing_account(base, Instant::now()).await;
        let stage = internal();
        let store = superheavy_store::MemoryStore::default();
        let files: Vec<(String, u64)> = (0..7).map(|i| (format!("data_{i}.parquet"), 6)).collect();
        let landing = locate(&stage, &store, "p", &files).await;
        let started = Instant::now();
        let landed = stage
            .land(&client, &reqwest::Client::new(), &store, &landing)
            .await;
        assert!(landed.is_err());
        assert!(started.elapsed() < Duration::from_secs(1));
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(stored(&store, "p").await.is_empty());
    }

    #[tokio::test]
    async fn a_file_whose_bytes_differ_from_the_unload_report_is_not_stored() {
        let base = serve(|path| async move {
            if path.ends_with("long.parquet") {
                reply("200 OK", &[42; 8192])
            } else {
                reply("200 OK", b"abc")
            }
        })
        .await;
        let (client, _) = signing_account(base, Instant::now()).await;
        let stage = internal();
        let store = superheavy_store::MemoryStore::default();
        for (name, reported) in [("long.parquet", 1), ("short.parquet", 10)] {
            let landing = locate(&stage, &store, "p", &[(name.to_string(), reported)]).await;
            let error = stage
                .land(&client, &reqwest::Client::new(), &store, &landing)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("{reported} it should have")),
                "{error}"
            );
        }
        assert!(stored(&store, "p").await.is_empty());
    }

    #[tokio::test]
    async fn a_download_that_stalls_fails_within_the_stall_timeout() {
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = http.accept().await.unwrap();
                tokio::spawn(async move {
                    read_path(&mut stream).await;
                    let mut partial = reply("200 OK", b"abcdef");
                    partial.truncate(partial.len() - 3);
                    let _ = stream.write_all(&partial).await;
                    tokio::time::sleep(Duration::from_secs(30)).await;
                });
            }
        });
        let held = serve(|_| async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Vec::new()
        })
        .await;
        let stage = internal();
        let store = superheavy_store::MemoryStore::default();
        let landing = locate(&stage, &store, "p", &[("data_0.parquet".into(), 6)]).await;
        for base in [base, held] {
            let (client, _) = signing_account(base, Instant::now()).await;
            let started = Instant::now();
            let landed = stage
                .land(
                    &client,
                    &download_client(Duration::from_millis(300)),
                    &store,
                    &landing,
                )
                .await;
            assert!(landed.is_err());
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "{:?}",
                started.elapsed()
            );
        }
        assert!(stored(&store, "p").await.is_empty());
    }

    #[tokio::test]
    async fn a_sweep_removes_only_its_own_unloads_whose_newest_file_is_older_than_the_cutoff() {
        let listed = [
            (OLD, "Sat, 5 Dec 2026 00:00:00 GMT"),
            (
                "x/superheavy/0b6f8c55-7a63-4c41-9a5e-3f1d2b8e4c10/data_1.parquet",
                "Sat, 5 Dec 2026 01:00:00 GMT",
            ),
            (
                "x/superheavy/5d2e9a40-1c7b-4f88-b3a6-0e9c4d7f2a51/data_0.parquet",
                "Sat, 5 Dec 2026 00:00:00 GMT",
            ),
            (
                "x/superheavy/5d2e9a40-1c7b-4f88-b3a6-0e9c4d7f2a51/data_1.parquet",
                "Mon, 7 Dec 2026 00:00:00 GMT",
            ),
            (
                "x/superheavy/c3a1f7e2-8d4b-4e6a-9f0c-2b5d7e9a1c34/data_0.parquet",
                "Mon, 7 Dec 2026 00:00:00 GMT",
            ),
            (
                "x/superheavy/seed-data/seed.csv",
                "Sat, 15 Jun 2019 00:00:00 GMT",
            ),
            (
                "x/9ef4cb5e-1da5-4d70-9ff2-691755206041/seed.csv",
                "Sat, 15 Jun 2019 00:00:00 GMT",
            ),
            ("x/seed-data/seed.csv", "Sat, 15 Jun 2019 00:00:00 GMT"),
            (
                "x/superheavy/6ba7b810-9dad-11d1-80b4-00c04fd430c8/data_0.parquet",
                "Sat, 5 Dec 2026 00:00:00 GMT",
            ),
            (
                "x/superheavy/0B6F8C55-7A63-4C41-9A5E-3F1D2B8E4C10/data_0.parquet",
                "Sat, 5 Dec 2026 00:00:00 GMT",
            ),
            (
                "x/superheavy/0b6f8c557a634c419a5e3f1d2b8e4c10/data_0.parquet",
                "Sat, 5 Dec 2026 00:00:00 GMT",
            ),
            ("x/not plain/data_0.parquet", "Sat, 5 Dec 2026 00:00:00 GMT"),
        ];
        const OLD: &str = "x/superheavy/0b6f8c55-7a63-4c41-9a5e-3f1d2b8e4c10/data_0.parquet";
        let (client, requests) = crate::fake::fake_account(move |sql| {
            if sql == "LIST @\"D\".\"S\".\"X\"/superheavy/" {
                Ok(Rows {
                    columns: ["name", "size", "md5", "last_modified"]
                        .map(String::from)
                        .to_vec(),
                    rows: listed
                        .iter()
                        .map(|(name, at)| {
                            vec![
                                Some(name.to_string()),
                                Some("3".into()),
                                Some("m".into()),
                                Some(at.to_string()),
                            ]
                        })
                        .collect(),
                })
            } else if sql.starts_with("REMOVE @") {
                Ok(Rows {
                    columns: Vec::new(),
                    rows: Vec::new(),
                })
            } else {
                Err(format!("unexpected {sql}"))
            }
        })
        .await;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let cutoff = Duration::from_secs(1_796_515_200);
        internal().sweep(&client, now - cutoff).await.unwrap();
        let removed: Vec<String> = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.starts_with("REMOVE @"))
            .cloned()
            .collect();
        assert_eq!(
            removed,
            ["REMOVE @\"D\".\"S\".\"X\"/superheavy/0b6f8c55-7a63-4c41-9a5e-3f1d2b8e4c10/"]
        );
    }

    #[test]
    fn reads_the_dates_snowflake_lists_stage_files_with() {
        assert_eq!(
            http_date("Sun, 6 Dec 2026 13:44:16 GMT"),
            Some(1_796_564_656)
        );
        assert_eq!(
            http_date("Tue, 29 Feb 2028 00:00:01 GMT"),
            Some(1_835_395_201)
        );
        assert_eq!(http_date("Thu, 1 Jan 1970 00:00:00 GMT"), Some(0));
        for bad in [
            "",
            "Sun, 6 Dec 2026 13:44:16 UTC",
            "Sun, 6 Dez 2026 13:44:16 GMT",
        ] {
            assert_eq!(http_date(bad), None, "{bad}");
        }
    }

    #[tokio::test]
    async fn an_internal_unload_downloads_only_when_landed_and_clears_the_stage_after() {
        let downloads = Arc::new(AtomicUsize::new(0));
        let base = serve({
            let downloads = downloads.clone();
            move |_| {
                downloads.fetch_add(1, Ordering::SeqCst);
                async { reply("200 OK", b"abc") }
            }
        })
        .await;
        let (client, requests) = signing_account(base, Instant::now()).await;
        let stage = internal();
        let store = superheavy_store::MemoryStore::default();
        let path = ObjectPath("staging/t/p1/data_0.parquet".into());
        let removed = || {
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|sql| sql.starts_with("REMOVE @"))
                .count()
        };

        let landing = locate(&stage, &store, "p1", &[("data_0.parquet".into(), 3)]).await;
        assert_eq!(downloads.load(Ordering::SeqCst), 0);
        assert!(store.get(&path).await.is_err());
        stage
            .land(&client, &reqwest::Client::new(), &store, &landing)
            .await
            .unwrap();
        assert_eq!(store.get(&path).await.unwrap().bytes, b"abc");
        assert_eq!(removed(), 0);
        stage.clear(&client, &landing.prefix).await.unwrap();
        assert_eq!(removed(), 1);

        let landing = locate(&stage, &store, "p2", &[("data_0.parquet".into(), 3)]).await;
        stage.clear(&client, &landing.prefix).await.unwrap();
        assert_eq!(downloads.load(Ordering::SeqCst), 1);
        assert!(
            store
                .get(&ObjectPath("staging/t/p2/data_0.parquet".into()))
                .await
                .is_err()
        );
        assert_eq!(removed(), 2);
    }
}

#[cfg(test)]
mod into_s3;
