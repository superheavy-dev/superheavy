mod adopt;
mod iceberg;
mod local;
mod rewrite;
mod stats;

use std::path::Path;

pub use adopt::{AdoptError, Adopted, Verified, adopt};
pub use local::{LocalCopy, build_local_copy, local_copy, local_copy_holds, lock_local_copies};

use sha2::{Digest, Sha256};
use superheavy_core::{
    IcebergLocation, Ident, MirrorColumn, MirrorTable, ObjectPath, ObjectStore, PutMode,
    SnapshotId, StagedCopy, StoreError, TableRef,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Layout {
    /// Columns the data files are sorted by, ascending with nulls first.
    pub sort_by: Vec<Ident>,
    /// Columns the local copy indexes for point lookups.
    pub index_on: Vec<Ident>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Destination {
    pub table: TableRef,
    /// The table's root key in the store. Data files go under `<root>/data/`.
    pub root: ObjectPath,
    /// The URI of `root`, written into metadata so other readers can find the files.
    pub location: IcebergLocation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resources {
    pub threads: usize,
    /// Above this the rewrite spills to the work directory.
    pub memory_limit_bytes: u64,
}

impl Default for Resources {
    fn default() -> Self {
        Self {
            threads: std::thread::available_parallelism().map_or(1, |n| n.get().min(4)),
            memory_limit_bytes: 4 << 30,
        }
    }
}

/// A snapshot written to the store and ready to commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub mirror: MirrorTable,
    /// The snapshot's Iceberg metadata file, the one a catalog points at.
    pub metadata: ObjectPath,
    /// The Iceberg table's UUID, the same for every snapshot of one table lineage.
    pub table_uuid: uuid::Uuid,
    /// The snapshot's Iceberg sequence number: each later commit of the table has a larger one.
    pub sequence_number: i64,
    pub columns: Vec<MirrorColumn>,
    pub files: Vec<DataFile>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFile {
    pub path: ObjectPath,
    pub rows: u64,
    pub bytes: u64,
    /// One entry per column, in column order.
    pub columns: Vec<ColumnStats>,
}

/// One column's statistics in one data file, with bounds in Iceberg's single-value binary
/// form. A bound is absent when the file cannot prove it, and always for doubles, whose
/// NaNs a bound cannot describe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnStats {
    pub field_id: i32,
    pub bytes: u64,
    /// Values including nulls.
    pub values: u64,
    pub nulls: Option<u64>,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
}

/// What the appends since a table's last full rewrite added to its current snapshot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Appended {
    pub files: u64,
    pub rows: u64,
}

/// Reads [`Appended`] from a snapshot's Iceberg metadata file as [`write_snapshot`] and
/// [`append_snapshot`] write it: zero for a snapshot that rewrote the table in full.
pub fn appended(metadata: &[u8]) -> Result<Appended, Error> {
    let metadata: serde_json::Value =
        serde_json::from_slice(metadata).map_err(|e| Error::PreviousMetadata(e.to_string()))?;
    Ok(iceberg::appended(&metadata))
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("layout column {0:?} is not a column of the copy")]
    UnknownColumn(Ident),
    #[error("columns {0:?} and {1:?} differ only in case")]
    CaseCollision(Ident, Ident),
    #[error("staged file {file:?} has columns {found:?}, not the copy's columns in order")]
    StagedColumns {
        file: ObjectPath,
        found: Vec<String>,
    },
    /// The staged files must carry each column in exactly the type the declared type is staged
    /// as, so that no value is coerced before it is checked.
    #[error("staged file {file:?} has column {column:?} as {found}, not {expected}")]
    StagedType {
        file: ObjectPath,
        column: Ident,
        found: String,
        expected: String,
    },
    #[error("the source reports {reported} rows but the staged files hold {written}")]
    RowCount { reported: u64, written: u64 },
    #[error("the source reports {reported} bytes but the staged files hold {found}")]
    ByteCount { reported: u64, found: u64 },
    #[error("the local copy already holds snapshot {0:?}, which is not earlier")]
    Superseded(SnapshotId),
    #[error("snapshot {0:?} is no longer the table's committed copy")]
    Withdrawn(SnapshotId),
    #[error(
        "local copy pointer {path:?} holds {contents:?}, not a sequence number and snapshot id"
    )]
    LocalPointer {
        path: std::path::PathBuf,
        contents: String,
    },
    #[error("previous metadata {0}")]
    PreviousMetadata(String),
    #[error("cannot append to the previous snapshot: {0}")]
    NotAppendable(String),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    DuckDb(#[from] duckdb::Error),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Avro(#[from] apache_avro::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Rewrites `copy` into sorted data files under `<root>/data/` and writes Iceberg v2
/// metadata under `<root>/metadata/` with one new snapshot holding exactly those files.
///
/// Each call writes a new metadata file and leaves earlier ones in place. The table's Iceberg
/// UUID is derived from its location, so every snapshot of one table names the same table.
/// Staged files are downloaded into a fresh directory below `work_dir`, which is removed
/// afterwards. A staged temporal value that is not a whole microsecond, a decimal the declared
/// type cannot hold exactly, or a row or byte count other than the one the source reports fails
/// the call before anything is uploaded.
pub async fn write_snapshot<S: ObjectStore + Sync>(
    store: &S,
    copy: &StagedCopy,
    layout: &Layout,
    destination: &Destination,
    work_dir: &Path,
    previous: Option<&ObjectPath>,
    resources: Resources,
) -> Result<Snapshot, Error> {
    let previous = match previous {
        Some(path) => Some(load_previous(store, destination, path).await?),
        None => None,
    };
    let removed = match &previous {
        Some(previous) => live_files(store, destination, previous).await?,
        None => Vec::new(),
    };
    let field_ids = iceberg::field_ids(&copy.columns, previous.as_ref());
    check_layout(copy, layout)?;
    let files = rewrite(
        store,
        copy,
        destination,
        work_dir,
        &field_ids,
        layout,
        resources,
    )
    .await?;
    let table = TableParts {
        copy,
        layout,
        destination,
        previous: previous.as_ref(),
        field_ids: &field_ids,
    };
    let written = table.write(&files, &removed, &[], None)?;
    store_metadata(store, written, destination, copy, files).await
}

/// The snapshot an append adds rows to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Base<'a> {
    /// The snapshot's Iceberg metadata file.
    pub metadata: &'a ObjectPath,
    /// The rows the snapshot holds.
    pub rows: u64,
}

/// Rewrites `copy`, the rows added to the table since the snapshot `base` names, into sorted
/// data files under `<root>/data/` and writes Iceberg v2 metadata with one new snapshot holding
/// every data file of the base snapshot and the new ones.
///
/// The base snapshot must hold exactly `base.rows` rows, its current schema must be the copy's
/// columns and its sort order the layout's, or the call fails with [`Error::NotAppendable`]
/// before anything is uploaded. The copy's row and byte counts are checked as
/// [`write_snapshot`] checks them. The new snapshot records in [`Appended`] what appends added
/// since the table was last rewritten in full.
pub async fn append_snapshot<S: ObjectStore + Sync>(
    store: &S,
    copy: &StagedCopy,
    layout: &Layout,
    destination: &Destination,
    work_dir: &Path,
    base: Base<'_>,
    resources: Resources,
) -> Result<Snapshot, Error> {
    let previous = load_previous(store, destination, base.metadata).await?;
    let carried = live_files(store, destination, &previous).await?;
    let held: u64 = carried.iter().map(iceberg::LiveFile::rows).sum();
    if held != base.rows {
        return Err(Error::NotAppendable(format!(
            "the base snapshot holds {held} rows, not {}",
            base.rows
        )));
    }
    let field_ids = iceberg::field_ids(&copy.columns, Some(&previous));
    check_layout(copy, layout)?;
    let table = TableParts {
        copy,
        layout,
        destination,
        previous: Some(&previous),
        field_ids: &field_ids,
    };
    let carried_files = carried
        .iter()
        .map(|file| file.data_file(&field_ids, |uri| object(destination, uri)))
        .collect::<Result<Vec<_>, Error>>()?;
    table.write(&[], &[], &carried, Some(Appended::default()))?;
    let files = if copy.files.is_empty() && copy.rows == 0 && copy.bytes == 0 {
        Vec::new()
    } else {
        rewrite(
            store,
            copy,
            destination,
            work_dir,
            &field_ids,
            layout,
            resources,
        )
        .await?
    };
    let before = previous.appended();
    let appended = Appended {
        files: before.files + u64::try_from(files.len()).expect("file count fits in u64"),
        rows: before.rows + copy.rows,
    };
    let written = table.write(&files, &[], &carried, Some(appended))?;
    let mut all = carried_files;
    all.extend(files);
    store_metadata(store, written, destination, copy, all).await
}

/// Reads back the snapshot that [`write_snapshot`] or [`append_snapshot`] wrote below
/// `destination` with Iceberg metadata file `metadata`, for a process that did not write it,
/// such as one rebuilding the snapshot's local copy after a restart. `columns` are the
/// snapshot's columns as committed. Fails unless the metadata's current snapshot is `snapshot`.
pub async fn read_snapshot<S: ObjectStore + Sync>(
    store: &S,
    destination: &Destination,
    metadata: &ObjectPath,
    snapshot: SnapshotId,
    columns: Vec<MirrorColumn>,
) -> Result<Snapshot, Error> {
    let previous = load_previous(store, destination, metadata).await?;
    let Some((current, sequence_number)) = previous.current() else {
        return Err(Error::PreviousMetadata(format!(
            "{metadata:?} has no current snapshot"
        )));
    };
    if current != snapshot.0 {
        return Err(Error::PreviousMetadata(format!(
            "{metadata:?} holds snapshot {current}, not {}",
            snapshot.0
        )));
    }
    let field_ids = iceberg::field_ids(&columns, Some(&previous));
    let files = live_files(store, destination, &previous)
        .await?
        .iter()
        .map(|file| file.data_file(&field_ids, |uri| object(destination, uri)))
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(Snapshot {
        mirror: MirrorTable {
            table: destination.table.clone(),
            iceberg: destination.location.clone(),
            snapshot,
        },
        metadata: metadata.clone(),
        table_uuid: previous.table_uuid()?,
        sequence_number,
        columns,
        files,
    })
}

struct TableParts<'a> {
    copy: &'a StagedCopy,
    layout: &'a Layout,
    destination: &'a Destination,
    previous: Option<&'a iceberg::Previous>,
    field_ids: &'a [i32],
}

impl TableParts<'_> {
    fn write(
        &self,
        files: &[DataFile],
        removed: &[iceberg::LiveFile],
        carried: &[iceberg::LiveFile],
        appended: Option<Appended>,
    ) -> Result<iceberg::Written, Error> {
        let digest = Sha256::digest(self.destination.location.0.as_bytes());
        let snapshot_id =
            i64::try_from(uuid::Uuid::new_v4().as_u64_pair().0 >> 1).expect("63 bits");
        iceberg::Table {
            columns: &self.copy.columns,
            field_ids: self.field_ids,
            sort_by: &self.layout.sort_by,
            root: &self.destination.root,
            location: &self.destination.location.0,
            previous: self.previous,
            new_table_uuid: uuid::Uuid::new_v8(*digest.first_chunk().expect("32 bytes")),
            snapshot_id,
            now_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX)),
            files,
            removed,
            carried,
            appended,
        }
        .write()
    }
}

async fn load_previous<S: ObjectStore + Sync>(
    store: &S,
    destination: &Destination,
    path: &ObjectPath,
) -> Result<iceberg::Previous, Error> {
    let uri = format!(
        "{}{}",
        destination.location.0,
        path.0.strip_prefix(&destination.root.0).ok_or_else(|| {
            Error::PreviousMetadata(format!("{path:?} is not below {:?}", destination.root))
        })?
    );
    iceberg::Previous::parse(&store.get(path).await?.bytes, uri, &destination.location.0)
}

async fn live_files<S: ObjectStore + Sync>(
    store: &S,
    destination: &Destination,
    previous: &iceberg::Previous,
) -> Result<Vec<iceberg::LiveFile>, Error> {
    let mut live = Vec::new();
    if let Some(list) = previous.manifest_list() {
        let manifests =
            iceberg::manifests(&store.get(&object(destination, list)?).await?.bytes, list)?;
        for manifest in manifests {
            live.extend(iceberg::live_files(
                &store
                    .get(&object(destination, &manifest.path)?)
                    .await?
                    .bytes,
                &manifest,
            )?);
        }
    }
    Ok(live)
}

async fn store_metadata<S: ObjectStore + Sync>(
    store: &S,
    written: iceberg::Written,
    destination: &Destination,
    copy: &StagedCopy,
    files: Vec<DataFile>,
) -> Result<Snapshot, Error> {
    for (path, bytes) in written
        .manifests
        .into_iter()
        .chain([written.manifest_list, written.metadata.clone()])
    {
        store.put(&path, bytes, PutMode::Create).await?;
    }
    Ok(Snapshot {
        mirror: MirrorTable {
            table: destination.table.clone(),
            iceberg: destination.location.clone(),
            snapshot: SnapshotId(written.snapshot_id),
        },
        metadata: written.metadata.0,
        table_uuid: written.table_uuid,
        sequence_number: written.sequence_number,
        columns: copy.columns.clone(),
        files,
    })
}

fn object(destination: &Destination, uri: &str) -> Result<ObjectPath, Error> {
    uri.strip_prefix(&destination.location.0)
        .map(|rest| ObjectPath(format!("{}{rest}", destination.root.0)))
        .ok_or_else(|| {
            Error::PreviousMetadata(format!("{uri} is not below {}", destination.location.0))
        })
}

fn check_layout(copy: &StagedCopy, layout: &Layout) -> Result<(), Error> {
    for (i, a) in copy.columns.iter().enumerate() {
        if let Some(b) = copy.columns[i + 1..]
            .iter()
            .find(|b| b.name.0.to_lowercase() == a.name.0.to_lowercase())
        {
            return Err(Error::CaseCollision(a.name.clone(), b.name.clone()));
        }
    }
    for ident in layout.sort_by.iter().chain(&layout.index_on) {
        if !copy.columns.iter().any(|c| c.name == *ident) {
            return Err(Error::UnknownColumn(ident.clone()));
        }
    }
    Ok(())
}

async fn rewrite<S: ObjectStore + Sync>(
    store: &S,
    copy: &StagedCopy,
    destination: &Destination,
    work_dir: &Path,
    field_ids: &[i32],
    layout: &Layout,
    resources: Resources,
) -> Result<Vec<DataFile>, Error> {
    let work = tempfile::Builder::new()
        .prefix("rewrite-")
        .tempdir_in(work_dir)?;
    let staged_dir = work.path().join("staged");
    tokio::fs::create_dir_all(&staged_dir).await?;
    let mut staged = Vec::with_capacity(copy.files.len());
    let mut found = 0u64;
    for (i, file) in copy.files.iter().enumerate() {
        let local = staged_dir.join(format!("{i}.parquet"));
        let bytes = store.get(file).await?.bytes;
        found += u64::try_from(bytes.len()).expect("object size fits in u64");
        tokio::fs::write(&local, bytes).await?;
        staged.push((file.clone(), local));
    }
    if found != copy.bytes {
        return Err(Error::ByteCount {
            reported: copy.bytes,
            found,
        });
    }
    let job = rewrite::Job {
        columns: copy.columns.clone(),
        field_ids: field_ids.to_vec(),
        sort_by: layout.sort_by.clone(),
        staged,
        out: work.path().join("out"),
        spill: work.path().join("spill"),
        resources,
    };
    let written = tokio::task::spawn_blocking(move || job.run())
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))??;
    let rows = written.iter().map(|f| f.rows).sum::<u64>();
    if rows != copy.rows {
        return Err(Error::RowCount {
            reported: copy.rows,
            written: rows,
        });
    }
    let prefix = uuid::Uuid::new_v4();
    let mut files = Vec::with_capacity(written.len());
    for (i, file) in written.into_iter().enumerate() {
        let path = ObjectPath(format!(
            "{}/data/{prefix}-{i:05}.parquet",
            destination.root.0
        ));
        let bytes = tokio::fs::read(&file.local).await?;
        store.put(&path, bytes, PutMode::Create).await?;
        files.push(DataFile {
            path,
            rows: file.rows,
            bytes: file.bytes,
            columns: file.columns,
        });
    }
    Ok(files)
}
