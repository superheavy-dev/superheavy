use std::io::Write;
use std::path::{Path, PathBuf};

use superheavy_core::{MirrorType, ObjectStore, SnapshotId};

use crate::rewrite::{connect, ident, literal};
use crate::{Error, Layout, Resources, Snapshot};

const POINTER: &str = "current";
const LOCK: &str = "lock";
// DuckDB: a database file opens with three 4 KiB headers ahead of its first block.
const HEADERS: u64 = 3 * 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalCopy {
    pub snapshot: SnapshotId,
    pub sequence_number: i64,
    /// The copy's database file, which never changes once installed.
    pub path: PathBuf,
}

/// Builds a DuckDB database holding `snapshot`'s rows below `root`, for a worker that serves
/// the table from local disk, and makes it the table's current copy.
///
/// The table is named after the last part of the mirrored table's path and keeps the data
/// files' row order, so it is sorted like them. Each `index_on` column gets an ART index. The
/// database records the snapshot it holds in `superheavy.snapshot(snapshot_id,
/// sequence_number)`. Each snapshot gets its own file, `<table uuid>/<sequence number>.duckdb`,
/// built under a name of its own and never changed once installed. Installing never replaces
/// a copy of the same or a later snapshot, so a slow or abandoned build cannot roll the table
/// back; it fails with [`Error::Superseded`] instead. Copies older than the one this call
/// replaces are removed. Data files are downloaded into a fresh directory below `work_dir`,
/// which is removed afterwards.
///
/// Once the database file is built, `still_committed` is awaited without any lock held, and the
/// check it yields is called while the table's copies are locked as by [`lock_local_copies`].
/// The copy is installed only if that check returns true; otherwise the build is discarded and
/// the call fails with [`Error::Withdrawn`].
pub async fn build_local_copy<S: ObjectStore + Sync>(
    store: &S,
    snapshot: &Snapshot,
    layout: &Layout,
    root: &Path,
    work_dir: &Path,
    resources: Resources,
    still_committed: impl Future<Output = impl FnOnce() -> bool + Send + 'static>,
) -> Result<LocalCopy, Error> {
    for column in &layout.index_on {
        if !snapshot.columns.iter().any(|c| c.name == *column) {
            return Err(Error::UnknownColumn(column.clone()));
        }
    }
    let work = tempfile::Builder::new()
        .prefix("local-copy-")
        .tempdir_in(work_dir)?;
    let mut files = Vec::with_capacity(snapshot.files.len());
    for (i, file) in snapshot.files.iter().enumerate() {
        let local = work.path().join(format!("{i}.parquet"));
        tokio::fs::write(&local, store.get(&file.path).await?.bytes).await?;
        files.push(local);
    }
    let root = root.to_path_buf();
    let dir = root.join(snapshot.table_uuid.to_string());
    tokio::fs::create_dir_all(&dir).await?;
    let copy = LocalCopy {
        snapshot: snapshot.mirror.snapshot,
        sequence_number: snapshot.sequence_number,
        path: dir.join(format!("{}.duckdb", snapshot.sequence_number)),
    };
    let building = dir.join(format!(
        "{}.duckdb.{}.building",
        snapshot.sequence_number,
        uuid::Uuid::new_v4()
    ));
    let table = format!(
        "building_copy.main.{}",
        snapshot
            .mirror
            .table
            .path
            .last()
            .map_or_else(|| ident(&superheavy_core::Ident("mirror".into())), ident)
    );
    let columns = snapshot
        .columns
        .iter()
        .map(|c| format!("{} {}", ident(&c.name), duckdb_type(&c.mirror_type)))
        .collect::<Vec<_>>()
        .join(", ");
    let indexes = layout
        .index_on
        .iter()
        .enumerate()
        .map(|(i, c)| format!("CREATE INDEX index_{i} ON {table} ({});", ident(c)))
        .collect::<String>();
    let insert = if files.is_empty() {
        String::new()
    } else {
        format!(
            "INSERT INTO {table} SELECT * FROM read_parquet([{}]);",
            files
                .iter()
                .map(|p| literal(&p.to_string_lossy()))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let spill = work.path().join("spill");
    let unfinished = Unfinished(building);
    let unfinished = tokio::task::spawn_blocking(move || -> Result<Unfinished, Error> {
        let conn = connect(&resources, &spill, None)?;
        conn.execute_batch(&format!(
            "ATTACH {} AS building_copy; CREATE TABLE {table} ({columns}); {insert} {indexes} \
             CREATE SCHEMA building_copy.superheavy; \
             CREATE TABLE building_copy.superheavy.snapshot AS SELECT CAST({} AS BIGINT) AS snapshot_id, \
             CAST({} AS BIGINT) AS sequence_number; \
             CHECKPOINT building_copy; DETACH building_copy;",
            literal(&unfinished.0.to_string_lossy()),
            copy.snapshot.0,
            copy.sequence_number,
        ))?;
        drop(conn);
        std::fs::File::open(&unfinished.0)?.sync_all()?;
        Ok(unfinished)
    })
    .await
    .map_err(|e| Error::Io(std::io::Error::other(e)))??;
    let still_committed = still_committed.await;
    tokio::task::spawn_blocking(move || {
        publish(&root, &dir, &unfinished.0, &copy, still_committed).map(|()| copy)
    })
    .await
    .map_err(|e| Error::Io(std::io::Error::other(e)))?
}

struct Unfinished(PathBuf);

impl Drop for Unfinished {
    fn drop(&mut self) {
        for path in [self.0.clone(), self.0.with_extension("building.wal")] {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub fn local_copy(root: &Path, table_uuid: uuid::Uuid) -> Result<Option<LocalCopy>, Error> {
    let dir = root.join(table_uuid.to_string());
    Ok(current(&dir)?.map(|(sequence_number, snapshot)| LocalCopy {
        snapshot,
        sequence_number,
        path: dir.join(format!("{sequence_number}.duckdb")),
    }))
}

/// Whether `copy`'s database file opens read-only, records `copy`'s snapshot and sequence
/// number, and is as long as DuckDB's file headers plus the blocks it records for it, as every
/// copy [`build_local_copy`] installs does.
pub fn local_copy_holds(copy: &LocalCopy) -> bool {
    let read = || -> Result<(i64, i64), Error> {
        let config = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)?
            .enable_autoload_extension(false)?;
        let conn = duckdb::Connection::open_with_flags(&copy.path, config)?;
        let held = conn.query_row(
            "SELECT snapshot_id, sequence_number FROM superheavy.snapshot",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let (block_size, blocks) = conn.query_row(
            "SELECT block_size, total_blocks FROM pragma_database_size() \
             WHERE database_name = current_database()",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )?;
        let len = std::fs::metadata(&copy.path)?.len();
        let recorded = u64::try_from(block_size * blocks).unwrap_or(u64::MAX);
        if len < HEADERS.saturating_add(recorded) {
            return Err(Error::Io(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof,
            )));
        }
        Ok(held)
    };
    read().is_ok_and(|held| held == (copy.snapshot.0, copy.sequence_number))
}

fn current(dir: &Path) -> Result<Option<(i64, SnapshotId)>, Error> {
    let path = dir.join(POINTER);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    text.trim()
        .split_once(' ')
        .and_then(|(sequence, snapshot)| {
            Some((sequence.parse().ok()?, SnapshotId(snapshot.parse().ok()?)))
        })
        .map(Some)
        .ok_or(Error::LocalPointer {
            path,
            contents: text,
        })
}

/// Locks every local copy of the table whose copies live below `root`: until the returned file
/// is dropped, no copy is installed there.
pub fn lock_local_copies(root: &Path) -> Result<std::fs::File, Error> {
    std::fs::create_dir_all(root)?;
    let lock = std::fs::File::create(root.join(LOCK))?;
    lock.lock()?;
    Ok(lock)
}

fn publish(
    root: &Path,
    dir: &Path,
    building: &Path,
    copy: &LocalCopy,
    still_committed: impl FnOnce() -> bool,
) -> Result<(), Error> {
    let _lock = lock_local_copies(root)?;
    if !still_committed() {
        return Err(Error::Withdrawn(copy.snapshot));
    }
    let previous = current(dir)?;
    if let Some((sequence, snapshot)) = previous
        && copy.sequence_number <= sequence
    {
        return Err(Error::Superseded(snapshot));
    }
    std::fs::rename(building, &copy.path)?;
    std::fs::File::open(dir)?.sync_all()?;
    let temp = dir.join(format!("{POINTER}.{}.tmp", uuid::Uuid::new_v4()));
    let written = (|| {
        let mut file = std::fs::File::create(&temp)?;
        writeln!(file, "{} {}", copy.sequence_number, copy.snapshot.0)?;
        file.sync_all()?;
        std::fs::rename(&temp, dir.join(POINTER))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    written?;
    std::fs::File::open(dir)?.sync_all()?;
    if let Some((replaced, _)) = previous {
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            let older = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(".duckdb"))
                .and_then(|n| n.parse::<i64>().ok())
                .is_some_and(|sequence| sequence < replaced);
            if older {
                std::fs::remove_file(path)?;
            }
        }
    }
    Ok(())
}

fn duckdb_type(ty: &MirrorType) -> String {
    match ty {
        MirrorType::Boolean => "BOOLEAN".into(),
        MirrorType::Decimal { precision, scale } => format!("DECIMAL({precision},{scale})"),
        MirrorType::Double => "DOUBLE".into(),
        MirrorType::String | MirrorType::Json => "VARCHAR".into(),
        MirrorType::Binary => "BLOB".into(),
        MirrorType::Date => "DATE".into(),
        MirrorType::Time => "TIME".into(),
        MirrorType::Timestamp => "TIMESTAMP".into(),
        MirrorType::TimestampUtc => "TIMESTAMPTZ".into(),
        MirrorType::OffsetMinutes { .. } => "INTEGER".into(),
    }
}
