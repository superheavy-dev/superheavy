use superheavy_core::{Ident, ObjectPath, ObjectStore, PutMode};

use crate::source::{SourceError, literal, quote};
use crate::{Client, Rows};

/// The Snowflake stage a full copy unloads to.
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

/// One file an unload wrote, as COPY INTO reports it.
pub(crate) struct Unloaded {
    pub name: String,
    pub size: u64,
    pub rows: u64,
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

    /// Where an unload writes, as the target of COPY INTO: the copy's own `prefix`, under
    /// `staging` on an external stage.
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

    /// Makes the unloaded files available in `store` under `staging`, in the copy's own
    /// `prefix`, and returns their paths.
    pub(crate) async fn land<S: ObjectStore + Sync>(
        &self,
        client: &Client,
        http: &reqwest::Client,
        store: &S,
        prefix: &str,
        files: &[Unloaded],
        staging: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, SourceError> {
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
            return Ok(paths);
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
            for (file, path) in files.iter().zip(&paths) {
                let size = store.get(path).await?.bytes.len() as u64;
                if size != file.size {
                    return Err(SourceError::Unexpected(format!(
                        "{} has {size} bytes, COPY INTO reported {}",
                        file.name, file.size
                    )));
                }
            }
            return Ok(paths);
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
        for ((file, url), path) in files.iter().zip(urls).zip(&paths) {
            let Some(url) = url else {
                return Err(SourceError::Unexpected(format!("no URL for {}", file.name)));
            };
            let response = http.get(url).send().await.map_err(crate::Error::from)?;
            if !response.status().is_success() {
                return Err(SourceError::Unexpected(format!(
                    "downloading {} returned HTTP {}",
                    file.name,
                    response.status()
                )));
            }
            let bytes = response.bytes().await.map_err(crate::Error::from)?;
            if bytes.len() as u64 != file.size {
                return Err(SourceError::Unexpected(format!(
                    "{} has {} bytes, COPY INTO reported {}",
                    file.name,
                    bytes.len(),
                    file.size
                )));
            }
            store.put(path, bytes.to_vec(), PutMode::Overwrite).await?;
        }
        Ok(paths)
    }

    /// Removes what the unload left on the stage outside the store.
    pub(crate) async fn clear(&self, client: &Client, prefix: &str) -> Result<(), SourceError> {
        if let StageKind::Internal = self.kind {
            client
                .query(&format!("REMOVE @{}/{prefix}/", self.qualified()), &[])
                .await?;
        }
        Ok(())
    }
}

/// Reads the files COPY INTO ... DETAILED_OUTPUT = TRUE reports.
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
    async fn an_external_unload_lands_only_its_own_files_at_their_reported_sizes() {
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
        let land = |files: Vec<Unloaded>| {
            let (client, store, stage, staging) = (&client, &store, &stage, &staging);
            async move {
                stage
                    .land(
                        client,
                        &reqwest::Client::new(),
                        store,
                        "p1",
                        &files,
                        staging,
                    )
                    .await
            }
        };
        assert_eq!(
            land(vec![file("data_0.parquet", 3)]).await.unwrap(),
            [ObjectPath("staging/t/p1/data_0.parquet".into())]
        );
        for files in [
            vec![file("data_0.parquet", 4)],
            vec![file("data_0.parquet", 3), file("data_1.parquet", 3)],
        ] {
            assert!(land(files).await.is_err());
        }
        put("staging/t/p1/stray.parquet", b"x").await.unwrap();
        assert!(land(vec![file("data_0.parquet", 3)]).await.is_err());
    }
}
