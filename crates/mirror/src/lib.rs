//! Writes a table's mirror from a staged copy.
//!
//! [`write_snapshot`] rewrites the staged files of a [`StagedCopy`] into sorted Parquet data
//! files with the declared types, writes Iceberg v2 metadata for them as one new snapshot, and
//! returns what the caller needs to commit it.

mod iceberg;
mod local;
mod rewrite;
mod stats;

use std::path::Path;

pub use local::{LocalCopy, build_local_copy, local_copy};

use sha2::{Digest, Sha256};
use superheavy_core::{
    IcebergLocation, Ident, MirrorColumn, MirrorTable, ObjectPath, ObjectStore, PutMode,
    SnapshotId, StagedCopy, StoreError, TableRef,
};

/// How a table's data is laid out for the reads it serves.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Layout {
    /// Columns the data files are sorted by, ascending with nulls first.
    pub sort_by: Vec<Ident>,
    /// Columns the local copy indexes for point lookups.
    pub index_on: Vec<Ident>,
}

/// Where a table's mirror lives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Destination {
    pub table: TableRef,
    /// The table's root key in the store. Data files go under `<root>/data/`.
    pub root: ObjectPath,
    /// The URI of `root`, written into metadata so other readers can find the files.
    pub location: IcebergLocation,
}

/// The share of the machine the rewrite may use.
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

/// One data file of a snapshot.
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

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("layout column {0:?} is not a column of the copy")]
    UnknownColumn(Ident),
    /// The serving engine resolves names without regard to case, so it cannot tell these
    /// columns apart.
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
    #[error(
        "local copy pointer {path:?} holds {contents:?}, not a sequence number and snapshot id"
    )]
    LocalPointer {
        path: std::path::PathBuf,
        contents: String,
    },
    #[error("previous metadata {0}")]
    PreviousMetadata(String),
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
        Some(path) => {
            let uri = format!(
                "{}{}",
                destination.location.0,
                path.0.strip_prefix(&destination.root.0).ok_or_else(|| {
                    Error::PreviousMetadata(format!("{path:?} is not below {:?}", destination.root))
                })?
            );
            Some(iceberg::Previous::parse(
                &store.get(path).await?.bytes,
                uri,
                &destination.location.0,
            )?)
        }
        None => None,
    };
    let mut removed = Vec::new();
    if let Some(list) = previous.as_ref().and_then(iceberg::Previous::manifest_list) {
        let manifests =
            iceberg::manifests(&store.get(&object(destination, list)?).await?.bytes, list)?;
        for (manifest, sequence_number) in manifests {
            removed.extend(iceberg::live_files(
                &store.get(&object(destination, &manifest)?).await?.bytes,
                sequence_number,
                &manifest,
            )?);
        }
    }
    let field_ids = iceberg::field_ids(&copy.columns, previous.as_ref());
    let files = rewrite(
        store,
        copy,
        layout,
        destination,
        work_dir,
        &field_ids,
        resources,
    )
    .await?;
    let digest = Sha256::digest(destination.location.0.as_bytes());
    let snapshot_id = i64::try_from(uuid::Uuid::new_v4().as_u64_pair().0 >> 1).expect("63 bits");
    let written = iceberg::Table {
        columns: &copy.columns,
        field_ids: &field_ids,
        sort_by: &layout.sort_by,
        root: &destination.root,
        location: &destination.location.0,
        previous: previous.as_ref(),
        new_table_uuid: uuid::Uuid::new_v8(*digest.first_chunk().expect("32 bytes")),
        snapshot_id,
        now_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX)),
        files: &files,
        removed: &removed,
    }
    .write()?;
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
            snapshot: SnapshotId(snapshot_id),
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

async fn rewrite<S: ObjectStore + Sync>(
    store: &S,
    copy: &StagedCopy,
    layout: &Layout,
    destination: &Destination,
    work_dir: &Path,
    field_ids: &[i32],
    resources: Resources,
) -> Result<Vec<DataFile>, Error> {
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
