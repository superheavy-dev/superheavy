use std::collections::BTreeMap;
use std::future::Future;

use serde::{Deserialize, Serialize};

use crate::{
    ColumnSpec, CommittedCopy, ETag, IcebergLocation, Ident, MirrorColumn, MirrorTable, MirrorType,
    ObjectPath, ObjectStore, PollRecord, PolledTable, PutMode, SnapshotId, SourceId, SourceInstant,
    SourceType, SourceVersion, StoreError, TableRef, TableState,
};

/// Identifies the stored state a commit builds on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitToken(pub ETag);

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("another commit changed {0:?} first")]
    Conflict(TableRef),
    #[error("stored state at {path:?} is unreadable: {message}")]
    Corrupt { path: ObjectPath, message: String },
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Where each mirrored table's state and each source's latest poll are recorded.
pub trait Catalog {
    /// Returns the table's state and the token to commit against, or `None` if the table has
    /// never been committed.
    fn load(
        &self,
        table: &TableRef,
    ) -> impl Future<Output = Result<Option<(TableState, CommitToken)>, CatalogError>> + Send;

    /// Stores `state` if the table's stored state still matches `expected` (`None`: the table
    /// has no state yet). Otherwise returns [`CatalogError::Conflict`] and changes nothing.
    fn commit(
        &self,
        state: &TableState,
        expected: Option<&CommitToken>,
    ) -> impl Future<Output = Result<CommitToken, CatalogError>> + Send;

    /// Lists every table with stored state.
    fn tables(&self) -> impl Future<Output = Result<Vec<TableRef>, CatalogError>> + Send;

    fn latest_poll(
        &self,
        source: &SourceId,
    ) -> impl Future<Output = Result<Option<PollRecord>, CatalogError>> + Send;

    /// Replaces the source's latest poll record.
    fn publish_poll(
        &self,
        record: &PollRecord,
    ) -> impl Future<Output = Result<(), CatalogError>> + Send;
}

/// A catalog kept as JSON objects in an [`ObjectStore`], updated with conditional writes, so
/// there is no service to run.
pub struct FileCatalog<S> {
    store: S,
}

const TABLES: &str = "_superheavy/tables/";
const POLLS: &str = "_superheavy/polls/";

impl<S: ObjectStore + Sync> FileCatalog<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    fn state_path(table: &TableRef) -> ObjectPath {
        ObjectPath(format!("{TABLES}{}/state.json", table.key()))
    }

    fn poll_path(source: &SourceId) -> ObjectPath {
        ObjectPath(format!(
            "{POLLS}{}.json",
            TableRef {
                source: source.clone(),
                path: Vec::new()
            }
            .key()
        ))
    }

    async fn read<T: for<'de> Deserialize<'de>>(
        &self,
        path: &ObjectPath,
    ) -> Result<Option<(T, ETag)>, CatalogError> {
        match self.store.get(path).await {
            Ok(object) => serde_json::from_slice(&object.bytes)
                .map(|value| Some((value, object.etag)))
                .map_err(|e| CatalogError::Corrupt {
                    path: path.clone(),
                    message: e.to_string(),
                }),
            Err(StoreError::NotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

impl<S: ObjectStore + Sync> Catalog for FileCatalog<S> {
    async fn load(
        &self,
        table: &TableRef,
    ) -> Result<Option<(TableState, CommitToken)>, CatalogError> {
        let path = Self::state_path(table);
        let Some((stored, etag)) = self.read::<StoredState>(&path).await? else {
            return Ok(None);
        };
        let state = stored
            .into_state()
            .map_err(|message| CatalogError::Corrupt {
                path: path.clone(),
                message,
            })?;
        if state.table != *table {
            return Err(CatalogError::Corrupt {
                path,
                message: "state names a different table".into(),
            });
        }
        Ok(Some((state, CommitToken(etag))))
    }

    async fn commit(
        &self,
        state: &TableState,
        expected: Option<&CommitToken>,
    ) -> Result<CommitToken, CatalogError> {
        let bytes =
            serde_json::to_vec_pretty(&StoredState::from(state)).expect("state always serializes");
        let mode = expected.map_or(PutMode::Create, |t| PutMode::Update(t.0.clone()));
        match self
            .store
            .put(&Self::state_path(&state.table), bytes, mode)
            .await
        {
            Ok(etag) => Ok(CommitToken(etag)),
            Err(StoreError::PreconditionFailed(_)) => {
                Err(CatalogError::Conflict(state.table.clone()))
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn tables(&self) -> Result<Vec<TableRef>, CatalogError> {
        let mut tables = Vec::new();
        for path in self.store.list(&ObjectPath(TABLES.into())).await? {
            if !path.0.ends_with("/state.json") {
                continue;
            }
            if let Some((stored, _)) = self.read::<StoredState>(&path).await? {
                tables.push(stored.table.into_table());
            }
        }
        Ok(tables)
    }

    async fn latest_poll(&self, source: &SourceId) -> Result<Option<PollRecord>, CatalogError> {
        let path = Self::poll_path(source);
        let Some((stored, _)) = self.read::<StoredPoll>(&path).await? else {
            return Ok(None);
        };
        let record = stored
            .into_record()
            .map_err(|message| CatalogError::Corrupt {
                path: path.clone(),
                message,
            })?;
        if record.source != *source {
            return Err(CatalogError::Corrupt {
                path,
                message: "poll record names a different source".into(),
            });
        }
        Ok(Some(record))
    }

    async fn publish_poll(&self, record: &PollRecord) -> Result<(), CatalogError> {
        let bytes = serde_json::to_vec(&StoredPoll::from(record)).expect("poll always serializes");
        self.store
            .put(&Self::poll_path(&record.source), bytes, PutMode::Overwrite)
            .await?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct StoredTable {
    source: String,
    path: Vec<String>,
}

impl StoredTable {
    fn from(table: &TableRef) -> Self {
        Self {
            source: table.source.0.clone(),
            path: table.path.iter().map(|i| i.0.clone()).collect(),
        }
    }

    fn into_table(self) -> TableRef {
        TableRef {
            source: SourceId(self.source),
            path: self.path.into_iter().map(Ident).collect(),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct StoredState {
    table: StoredTable,
    tracked_since: i64,
    copy: Option<StoredCopy>,
    behind_since: Option<i64>,
    write_fence: Option<i64>,
}

#[derive(Serialize, Deserialize)]
struct StoredCopy {
    iceberg: String,
    snapshot: i64,
    metadata: String,
    columns: Vec<StoredColumn>,
    rows: u64,
    source_version: String,
    covered_from: i64,
    covered_to: i64,
}

#[derive(Serialize, Deserialize)]
struct StoredColumn {
    name: String,
    mirror_type: StoredType,
    source: Option<StoredSpec>,
}

#[derive(Serialize, Deserialize)]
struct StoredSpec {
    name: String,
    source_type: String,
    nullable: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StoredType {
    Boolean,
    Decimal { precision: u8, scale: u8 },
    Double,
    String,
    Binary,
    Date,
    Time,
    Timestamp,
    TimestampUtc,
    OffsetMinutes { of: String },
    Json,
}

impl From<&MirrorType> for StoredType {
    fn from(t: &MirrorType) -> Self {
        match t {
            MirrorType::Boolean => Self::Boolean,
            MirrorType::Decimal { precision, scale } => Self::Decimal {
                precision: *precision,
                scale: *scale,
            },
            MirrorType::Double => Self::Double,
            MirrorType::String => Self::String,
            MirrorType::Binary => Self::Binary,
            MirrorType::Date => Self::Date,
            MirrorType::Time => Self::Time,
            MirrorType::Timestamp => Self::Timestamp,
            MirrorType::TimestampUtc => Self::TimestampUtc,
            MirrorType::OffsetMinutes { of } => Self::OffsetMinutes { of: of.0.clone() },
            MirrorType::Json => Self::Json,
        }
    }
}

impl From<StoredType> for MirrorType {
    fn from(t: StoredType) -> Self {
        match t {
            StoredType::Boolean => Self::Boolean,
            StoredType::Decimal { precision, scale } => Self::Decimal { precision, scale },
            StoredType::Double => Self::Double,
            StoredType::String => Self::String,
            StoredType::Binary => Self::Binary,
            StoredType::Date => Self::Date,
            StoredType::Time => Self::Time,
            StoredType::Timestamp => Self::Timestamp,
            StoredType::TimestampUtc => Self::TimestampUtc,
            StoredType::OffsetMinutes { of } => Self::OffsetMinutes { of: Ident(of) },
            StoredType::Json => Self::Json,
        }
    }
}

impl From<&TableState> for StoredState {
    fn from(state: &TableState) -> Self {
        Self {
            table: StoredTable::from(&state.table),
            tracked_since: state.tracked_since.0,
            copy: state.copy.as_ref().map(|c| StoredCopy {
                iceberg: c.mirror.iceberg.0.clone(),
                snapshot: c.mirror.snapshot.0,
                metadata: c.metadata.0.clone(),
                columns: c
                    .columns
                    .iter()
                    .map(|col| StoredColumn {
                        name: col.name.0.clone(),
                        mirror_type: (&col.mirror_type).into(),
                        source: col.source.as_ref().map(|s| StoredSpec {
                            name: s.name.0.clone(),
                            source_type: s.source_type.0.clone(),
                            nullable: s.nullable,
                        }),
                    })
                    .collect(),
                rows: c.rows,
                source_version: hex(c.source_version.as_bytes()),
                covered_from: c.covered_from.0,
                covered_to: c.covered_to.0,
            }),
            behind_since: state.behind_since.map(|t| t.0),
            write_fence: state.write_fence.map(|t| t.0),
        }
    }
}

impl StoredState {
    fn into_state(self) -> Result<TableState, String> {
        let table = self.table.into_table();
        let copy = match self.copy {
            None => None,
            Some(c) => Some(CommittedCopy {
                mirror: MirrorTable {
                    table: table.clone(),
                    iceberg: IcebergLocation(c.iceberg),
                    snapshot: SnapshotId(c.snapshot),
                },
                metadata: ObjectPath(c.metadata),
                columns: c
                    .columns
                    .into_iter()
                    .map(|col| MirrorColumn {
                        name: Ident(col.name),
                        mirror_type: col.mirror_type.into(),
                        source: col.source.map(|s| ColumnSpec {
                            name: Ident(s.name),
                            source_type: SourceType(s.source_type),
                            nullable: s.nullable,
                        }),
                    })
                    .collect(),
                rows: c.rows,
                source_version: SourceVersion::new(unhex(&c.source_version)?),
                covered_from: SourceInstant(c.covered_from),
                covered_to: SourceInstant(c.covered_to),
            }),
        };
        Ok(TableState {
            table,
            tracked_since: SourceInstant(self.tracked_since),
            copy,
            behind_since: self.behind_since.map(SourceInstant),
            write_fence: self.write_fence.map(SourceInstant),
        })
    }
}

#[derive(Serialize, Deserialize)]
struct StoredPoll {
    source: String,
    requested_at: i64,
    tables: Vec<StoredPolledTable>,
}

#[derive(Serialize, Deserialize)]
struct StoredPolledTable {
    path: Vec<String>,
    version: Option<String>,
    state: Option<String>,
}

impl From<&PollRecord> for StoredPoll {
    fn from(record: &PollRecord) -> Self {
        Self {
            source: record.source.0.clone(),
            requested_at: record.requested_at.0,
            tables: record
                .tables
                .iter()
                .map(|(table, polled)| StoredPolledTable {
                    path: table.path.iter().map(|i| i.0.clone()).collect(),
                    version: polled.version.as_ref().map(|v| hex(v.as_bytes())),
                    state: polled.state.as_ref().map(|t| t.0.0.clone()),
                })
                .collect(),
        }
    }
}

impl StoredPoll {
    fn into_record(self) -> Result<PollRecord, String> {
        let source = SourceId(self.source);
        let mut tables = BTreeMap::new();
        for t in self.tables {
            let table = TableRef {
                source: source.clone(),
                path: t.path.into_iter().map(Ident).collect(),
            };
            let version = t
                .version
                .map(|v| unhex(&v))
                .transpose()?
                .map(SourceVersion::new);
            let state = t.state.map(|tag| CommitToken(ETag(tag)));
            tables.insert(table, PolledTable { version, state });
        }
        Ok(PollRecord {
            source,
            requested_at: SourceInstant(self.requested_at),
            tables,
        })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Result<Vec<u8>, String> {
    if !text.len().is_multiple_of(2) {
        return Err(format!("odd-length hex {text:?}"));
    }
    (0..text.len())
        .step_by(2)
        .map(|i| {
            text.get(i..i + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| format!("bad hex {text:?}"))
        })
        .collect()
}
