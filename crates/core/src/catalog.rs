use std::collections::BTreeMap;
use std::future::Future;

use serde::{Deserialize, Serialize};

use crate::{
    ColumnSpec, CommittedCopy, CopyInProgress, CopyOwner, ETag, IcebergLocation, Ident,
    MirrorColumn, MirrorTable, MirrorType, ObjectPath, ObjectStore, PollRecord, PutMode, Reading,
    RetiredCopy, Sighting, SnapshotId, SourceId, SourceInstant, SourceType, SourceVersion,
    StoreError, TableRef, TableState, Unanswered,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitToken(pub ETag);

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    /// The stored object changed since it was read. When a store retries a write whose
    /// response was lost, the caller's own write may be what changed it, so reload before
    /// acting on this.
    #[error("another writer changed {0:?} first")]
    Conflict(ObjectPath),
    #[error("stored state at {path:?} is unreadable: {message}")]
    Corrupt { path: ObjectPath, message: String },
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// A stored table state's table key, with the table it names or the error reading it.
pub type TableEntry = (String, Result<TableRef, CatalogError>);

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

    /// Lists every stored table state by table key, each with the table it names or the error
    /// that kept it from being read.
    fn tables(&self) -> impl Future<Output = Result<Vec<TableEntry>, CatalogError>> + Send;

    /// The source's latest poll record and the token a poller publishes the next one against.
    fn latest_poll(
        &self,
        source: &SourceId,
    ) -> impl Future<Output = Result<Option<(PollRecord, CommitToken)>, CatalogError>> + Send;

    /// Loads the source's latest poll record and then the table's state, the only order in
    /// which the two can be paired to name instants, or `None` if the table has no state.
    fn reading(
        &self,
        table: &TableRef,
    ) -> impl Future<Output = Result<Option<Reading>, CatalogError>> + Send
    where
        Self: Sync,
    {
        async move {
            let latest = self
                .latest_poll(&table.source)
                .await?
                .map(|(record, _)| record);
            Ok(self
                .load(table)
                .await?
                .map(|(state, _)| Reading { latest, state }))
        }
    }

    /// Replaces the source's latest poll record if it is still the one `expected` names
    /// (`None`: there is none yet), and returns the token for the next publish.
    ///
    /// This makes one poller per source a checked rule: a poller holds the token of the
    /// record it last published, so after another poller publishes, the first one's next
    /// publish fails with [`CatalogError::Conflict`] and it must reload the table states and
    /// the record before polling again.
    fn publish_poll(
        &self,
        record: &PollRecord,
        expected: Option<&CommitToken>,
    ) -> impl Future<Output = Result<CommitToken, CatalogError>> + Send;
}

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
        ObjectPath(format!("{TABLES}{}.json", table.key()))
    }

    fn poll_path(source: &SourceId) -> ObjectPath {
        let key = TableRef {
            source: source.clone(),
            path: Vec::new(),
        }
        .key();
        ObjectPath(format!("{POLLS}{key}.json"))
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

    async fn write(
        &self,
        path: ObjectPath,
        bytes: Vec<u8>,
        expected: Option<&CommitToken>,
    ) -> Result<CommitToken, CatalogError> {
        let mode = expected.map_or(PutMode::Create, |t| PutMode::Update(t.0.clone()));
        match self.store.put(&path, bytes, mode).await {
            Ok(etag) => Ok(CommitToken(etag)),
            Err(StoreError::PreconditionFailed(_)) => Err(CatalogError::Conflict(path)),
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
        self.write(Self::state_path(&state.table), bytes, expected)
            .await
    }

    async fn tables(&self) -> Result<Vec<TableEntry>, CatalogError> {
        let mut tables = Vec::new();
        for path in self.store.list(&ObjectPath(TABLES.into())).await? {
            let key = path.0[TABLES.len()..].trim_end_matches(".json").to_string();
            match self.read::<StoredState>(&path).await {
                Ok(Some((stored, _))) => tables.push((key, Ok(stored.table.into_table()))),
                Ok(None) => {}
                Err(e) => tables.push((key, Err(e))),
            }
        }
        Ok(tables)
    }

    async fn latest_poll(
        &self,
        source: &SourceId,
    ) -> Result<Option<(PollRecord, CommitToken)>, CatalogError> {
        let path = Self::poll_path(source);
        let Some((stored, etag)) = self.read::<StoredPoll>(&path).await? else {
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
        Ok(Some((record, CommitToken(etag))))
    }

    async fn publish_poll(
        &self,
        record: &PollRecord,
        expected: Option<&CommitToken>,
    ) -> Result<CommitToken, CatalogError> {
        let bytes = serde_json::to_vec(&StoredPoll::from(record)).expect("poll always serializes");
        self.write(Self::poll_path(&record.source), bytes, expected)
            .await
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
    revision: u64,
    copy: Option<StoredCopy>,
    copying: Option<StoredCopying>,
    changed_at: Option<i64>,
    write_fence: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unanswered: Option<StoredUnanswered>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unclaimed: Option<(i64, i64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retired: Option<StoredRetired>,
}

#[derive(Serialize, Deserialize)]
struct StoredRetired {
    copy: StoredCopy,
    until: i64,
    unclaimed: Option<(i64, i64)>,
}

#[derive(Serialize, Deserialize)]
struct StoredUnanswered {
    since: i64,
    ended_by: Option<i64>,
    #[serde(default)]
    poller: String,
}

#[derive(Serialize, Deserialize)]
struct StoredCopy {
    iceberg: String,
    snapshot: i64,
    metadata: String,
    columns: Vec<StoredColumn>,
    rows: u64,
    source_version: Option<String>,
    opened_at: i64,
    read_at: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    read_unproven: bool,
    confirmed_at: Option<i64>,
}

#[derive(Serialize, Deserialize)]
struct StoredCopying {
    begun_at: i64,
    opened: Option<StoredSighting>,
    seen: Vec<StoredSighting>,
    overflowed: bool,
    lost_since: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    owner: Option<StoredOwner>,
}

#[derive(Serialize, Deserialize)]
struct StoredOwner {
    attempt: String,
    publisher: String,
}

#[derive(Serialize, Deserialize)]
struct StoredSighting {
    at: i64,
    version: Option<String>,
    confirms: bool,
}

impl StoredSighting {
    fn from(sighting: &Sighting) -> Self {
        Self {
            at: sighting.at.0,
            version: sighting.version.as_ref().map(|v| hex(v.as_bytes())),
            confirms: sighting.confirms,
        }
    }

    fn into_sighting(self) -> Result<Sighting, String> {
        Ok(Sighting {
            at: SourceInstant(self.at),
            version: self
                .version
                .map(|v| unhex(&v))
                .transpose()?
                .map(SourceVersion::new),
            confirms: self.confirms,
        })
    }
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
            revision: state.revision,
            copy: state.copy.as_ref().map(StoredCopy::from),
            copying: state.copying.as_ref().map(|c| StoredCopying {
                begun_at: c.begun_at.0,
                opened: c.opened.as_ref().map(StoredSighting::from),
                seen: c.seen.iter().map(StoredSighting::from).collect(),
                overflowed: c.overflowed,
                lost_since: c.lost_since.map(|t| t.0),
                owner: c.owner.as_ref().map(|o| StoredOwner {
                    attempt: o.attempt.clone(),
                    publisher: o.publisher.clone(),
                }),
            }),
            changed_at: state.changed_at.map(|t| t.0),
            write_fence: state.write_fence.map(|t| t.0),
            unanswered: state.unanswered.as_ref().map(|u| StoredUnanswered {
                since: u.since.0,
                ended_by: u.ended_by.map(|t| t.0),
                poller: u.poller.clone(),
            }),
            unclaimed: state.unclaimed.map(|(from, to)| (from.0, to.0)),
            retired: state.retired.as_ref().map(|r| StoredRetired {
                copy: StoredCopy::from(&r.copy),
                until: r.until.0,
                unclaimed: r.unclaimed.map(|(from, to)| (from.0, to.0)),
            }),
        }
    }
}

impl From<&CommittedCopy> for StoredCopy {
    fn from(c: &CommittedCopy) -> Self {
        StoredCopy {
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
            source_version: c.source_version.as_ref().map(|v| hex(v.as_bytes())),
            opened_at: c.opened_at.0,
            read_at: c.read_at.0,
            read_unproven: !c.equal_at_read,
            confirmed_at: c.confirmed_at.map(|t| t.0),
        }
    }
}

impl StoredState {
    fn into_state(self) -> Result<TableState, String> {
        let table = self.table.into_table();
        let copy = self.copy.map(|c| c.into_copy(&table)).transpose()?;
        let retired = match self.retired {
            None => None,
            Some(r) => Some(RetiredCopy {
                copy: r.copy.into_copy(&table)?,
                until: SourceInstant(r.until),
                unclaimed: r
                    .unclaimed
                    .map(|(from, to)| (SourceInstant(from), SourceInstant(to))),
            }),
        };
        let copying = match self.copying {
            None => None,
            Some(c) => Some(CopyInProgress {
                begun_at: SourceInstant(c.begun_at),
                opened: c.opened.map(StoredSighting::into_sighting).transpose()?,
                seen: c
                    .seen
                    .into_iter()
                    .map(StoredSighting::into_sighting)
                    .collect::<Result<_, _>>()?,
                overflowed: c.overflowed,
                lost_since: c.lost_since.map(SourceInstant),
                owner: c.owner.map(|o| CopyOwner {
                    attempt: o.attempt,
                    publisher: o.publisher,
                }),
            }),
        };
        Ok(TableState {
            table,
            tracked_since: SourceInstant(self.tracked_since),
            revision: self.revision,
            copy,
            copying,
            changed_at: self.changed_at.map(SourceInstant),
            write_fence: self.write_fence.map(SourceInstant),
            unanswered: self.unanswered.map(|u| Unanswered {
                since: SourceInstant(u.since),
                ended_by: u.ended_by.map(SourceInstant),
                poller: u.poller,
            }),
            unclaimed: self
                .unclaimed
                .map(|(from, to)| (SourceInstant(from), SourceInstant(to))),
            retired,
        })
    }
}

impl StoredCopy {
    fn into_copy(self, table: &TableRef) -> Result<CommittedCopy, String> {
        let c = self;
        Ok(CommittedCopy {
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
            source_version: c
                .source_version
                .map(|v| unhex(&v))
                .transpose()?
                .map(SourceVersion::new),
            opened_at: SourceInstant(c.opened_at),
            read_at: SourceInstant(c.read_at),
            equal_at_read: !c.read_unproven,
            confirmed_at: c.confirmed_at.map(SourceInstant),
        })
    }
}

#[derive(Serialize, Deserialize)]
struct StoredPoll {
    source: String,
    requested_at: i64,
    in_flight_since: Option<i64>,
    tables: Vec<StoredPolledTable>,
    confirmed: Vec<StoredPolledTable>,
}

#[derive(Serialize, Deserialize)]
struct StoredPolledTable {
    path: Vec<String>,
    #[serde(flatten)]
    sighting: StoredSighting,
}

impl From<&PollRecord> for StoredPoll {
    fn from(record: &PollRecord) -> Self {
        Self {
            source: record.source.0.clone(),
            requested_at: record.requested_at.0,
            in_flight_since: record.in_flight_since.map(|t| t.0),
            tables: stored_tables(record.tables.iter()),
            confirmed: stored_tables(
                record
                    .confirmed
                    .iter()
                    .flat_map(|(table, reads)| reads.iter().map(move |s| (table, s))),
            ),
        }
    }
}

fn stored_tables<'a>(
    tables: impl Iterator<Item = (&'a TableRef, &'a Sighting)>,
) -> Vec<StoredPolledTable> {
    tables
        .map(|(table, sighting)| StoredPolledTable {
            path: table.path.iter().map(|i| i.0.clone()).collect(),
            sighting: StoredSighting::from(sighting),
        })
        .collect()
}

fn read_tables(
    source: &SourceId,
    tables: Vec<StoredPolledTable>,
) -> Result<Vec<(TableRef, Sighting)>, String> {
    tables
        .into_iter()
        .map(|t| {
            let table = TableRef {
                source: source.clone(),
                path: t.path.into_iter().map(Ident).collect(),
            };
            Ok((table, t.sighting.into_sighting()?))
        })
        .collect()
}

impl StoredPoll {
    fn into_record(self) -> Result<PollRecord, String> {
        let source = SourceId(self.source);
        let mut confirmed: BTreeMap<TableRef, Vec<Sighting>> = BTreeMap::new();
        for (table, sighting) in read_tables(&source, self.confirmed)? {
            confirmed.entry(table).or_default().push(sighting);
        }
        Ok(PollRecord {
            tables: read_tables(&source, self.tables)?.into_iter().collect(),
            confirmed,
            requested_at: SourceInstant(self.requested_at),
            in_flight_since: self.in_flight_since.map(SourceInstant),
            source,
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
