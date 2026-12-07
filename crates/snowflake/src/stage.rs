use futures_util::StreamExt as _;
use superheavy_core::{Ident, ObjectPath, ObjectStore, PutMode};

use crate::source::{SourceError, literal, quote};
use crate::{Client, Rows};

const PARALLEL_DOWNLOADS: usize = 4;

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
    prefix: String,
    downloads: Vec<Download>,
}

struct Download {
    name: String,
    url: String,
    path: ObjectPath,
}

async fn download<S: ObjectStore + Sync>(
    http: &reqwest::Client,
    store: &S,
    downloads: &[Download],
) -> Result<(), SourceError> {
    let mut pending = downloads.iter();
    let mut running = futures_util::stream::FuturesUnordered::new();
    for file in pending.by_ref().take(PARALLEL_DOWNLOADS) {
        running.push(fetch(http, store, file));
    }
    while let Some(fetched) = running.next().await {
        fetched?;
        if let Some(file) = pending.next() {
            running.push(fetch(http, store, file));
        }
    }
    Ok(())
}

async fn fetch<S: ObjectStore + Sync>(
    http: &reqwest::Client,
    store: &S,
    file: &Download,
) -> Result<(), SourceError> {
    let response = http
        .get(&file.url)
        .send()
        .await
        .map_err(crate::Error::from)?;
    if !response.status().is_success() {
        return Err(SourceError::Unexpected(format!(
            "downloading {} returned HTTP {}",
            file.name,
            response.status()
        )));
    }
    let bytes = response.bytes().await.map_err(crate::Error::from)?;
    store
        .put(&file.path, Vec::from(bytes), PutMode::Overwrite)
        .await?;
    Ok(())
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
            StageKind::Internal => format!("@{}/{prefix}/", self.qualified()),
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
        client: &Client,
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
        let stage = format!("@{}", self.qualified());
        let urls: Vec<String> = files
            .iter()
            .map(|f| {
                format!(
                    "GET_PRESIGNED_URL({stage}, {})",
                    literal(&format!("{prefix}/{}", f.name))
                )
            })
            .collect();
        let rows = client
            .query(&format!("SELECT {}", urls.join(", ")), &[])
            .await?;
        let urls = match rows.as_slice() {
            [row] if row.len() == files.len() => row,
            _ => {
                return Err(SourceError::Unexpected(format!(
                    "GET_PRESIGNED_URL for {} files returned {} rows",
                    files.len(),
                    rows.len()
                )));
            }
        };
        let mut downloads = Vec::with_capacity(files.len());
        for ((file, url), path) in files.iter().zip(urls).zip(&paths) {
            let Some(url) = url else {
                return Err(SourceError::Unexpected(format!("no URL for {}", file.name)));
            };
            downloads.push(Download {
                name: file.name.clone(),
                url: url.clone(),
                path: path.clone(),
            });
        }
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
        landing: Landing,
        keep: bool,
    ) -> Result<(), SourceError> {
        let landed = if keep {
            download(http, store, &landing.downloads).await
        } else {
            Ok(())
        };
        let cleared = self.clear(client, &landing.prefix).await;
        landed.and(cleared)
    }

    pub(crate) async fn clear(&self, client: &Client, prefix: &str) -> Result<(), SourceError> {
        if let StageKind::Internal = self.kind {
            client
                .query(&format!("REMOVE @{}/{prefix}/", self.qualified()), &[])
                .await?;
        }
        Ok(())
    }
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
        let (client, _) = crate::fake::fake_account(|sql| panic!("unexpected {sql}")).await;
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
            let (client, store, stage, staging) = (&client, &store, &stage, &staging);
            async move {
                stage
                    .locate(client, store, "p1", &files, staging)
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

    #[tokio::test]
    async fn an_internal_landing_downloads_a_bounded_number_of_files_at_once() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        let (active, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        tokio::spawn({
            let (active, most) = (active.clone(), most.clone());
            async move {
                loop {
                    let (mut stream, _) = http.accept().await.unwrap();
                    let (active, most) = (active.clone(), most.clone());
                    tokio::spawn(async move {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(now, Ordering::SeqCst);
                        let mut request = [0u8; 1024];
                        let read = stream.read(&mut request).await.unwrap();
                        let path = String::from_utf8_lossy(&request[..read])
                            .split(' ')
                            .nth(1)
                            .unwrap()
                            .to_string();
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        active.fetch_sub(1, Ordering::SeqCst);
                        let response = format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{path}",
                            path.len()
                        );
                        stream.write_all(response.as_bytes()).await.unwrap();
                    });
                }
            }
        });
        let downloads: Vec<Download> = (0..PARALLEL_DOWNLOADS + 3)
            .map(|i| Download {
                name: format!("data_{i}.parquet"),
                url: format!("{base}/data_{i}.parquet"),
                path: ObjectPath(format!("staging/t/p/data_{i}.parquet")),
            })
            .collect();
        let store = superheavy_store::MemoryStore::default();
        download(&reqwest::Client::new(), &store, &downloads)
            .await
            .unwrap();
        for file in &downloads {
            assert_eq!(
                store.get(&file.path).await.unwrap().bytes,
                format!("/{}", file.name).into_bytes()
            );
        }
        assert_eq!(most.load(Ordering::SeqCst), PARALLEL_DOWNLOADS);

        let mut failing = downloads;
        failing[1].url = "http://127.0.0.1:9/refused".into();
        assert!(
            download(&reqwest::Client::new(), &store, &failing)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn an_internal_unload_downloads_only_when_landed_and_clears_the_stage_after() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        let downloads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn({
            let downloads = downloads.clone();
            async move {
                loop {
                    let (mut stream, _) = http.accept().await.unwrap();
                    downloads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut request = [0u8; 1024];
                    let _ = stream.read(&mut request).await.unwrap();
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\nconnection: close\r\n\r\nabc",
                        )
                        .await
                        .unwrap();
                }
            }
        });
        let (client, requests) = crate::fake::fake_account(move |sql| {
            if sql.starts_with("SELECT GET_PRESIGNED_URL(") {
                Ok(Rows {
                    columns: vec!["URL".into()],
                    rows: vec![vec![Some(format!("{base}/data_0.parquet"))]],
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
        let stage = Stage {
            database: Ident("D".into()),
            schema: Ident("S".into()),
            name: Ident("X".into()),
            kind: StageKind::Internal,
        };
        let store = superheavy_store::MemoryStore::default();
        let staging = ObjectPath("staging/t".into());
        let files = [Unloaded {
            name: "data_0.parquet".into(),
            size: 3,
            rows: 1,
        }];
        let path = ObjectPath("staging/t/p1/data_0.parquet".into());
        let removed = || {
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|sql| sql.starts_with("REMOVE @"))
                .count()
        };

        let (paths, landing) = stage
            .locate(&client, &store, "p1", &files, &staging)
            .await
            .unwrap();
        assert_eq!(paths, std::slice::from_ref(&path));
        assert_eq!(downloads.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(store.get(&path).await.is_err());
        assert_eq!(removed(), 0);
        stage
            .land(
                &client,
                &reqwest::Client::new(),
                &store,
                landing.unwrap(),
                true,
            )
            .await
            .unwrap();
        assert_eq!(store.get(&path).await.unwrap().bytes, b"abc");
        assert_eq!(removed(), 1);

        let (_, landing) = stage
            .locate(&client, &store, "p2", &files, &staging)
            .await
            .unwrap();
        stage
            .land(
                &client,
                &reqwest::Client::new(),
                &store,
                landing.unwrap(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(downloads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(
            store
                .get(&ObjectPath("staging/t/p2/data_0.parquet".into()))
                .await
                .is_err()
        );
        assert_eq!(removed(), 2);
    }
}
