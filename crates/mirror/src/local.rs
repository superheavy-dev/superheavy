use std::path::Path;

use duckdb::{AccessMode, Config, Connection};
use superheavy_core::{MirrorType, ObjectStore, SnapshotId};

use crate::rewrite::{connect, ident, literal};
use crate::{Error, Layout, Resources, Snapshot};

/// Builds a DuckDB database at `db` holding `snapshot`'s rows, for a worker that serves the
/// table from local disk.
///
/// The table is named after the last part of the mirrored table's path and keeps the data
/// files' row order, so it is sorted like them. Each `index_on` column gets an ART index. The
/// database is built at a path of its own beside `db` and renamed into place, replacing any
/// earlier copy, so a reader never opens a partial one and concurrent builds never share a
/// file. The database records the snapshot it holds in
/// `superheavy.snapshot(snapshot_id, sequence_number)`. A build never replaces a copy of a later
/// snapshot of the table, so a slow or abandoned build cannot roll the copy back; it fails with
/// [`Error::Superseded`] instead. Returns the id of the snapshot this call installed. Data
/// files are downloaded into a fresh directory below `work_dir`, which is removed afterwards.
pub async fn build_local_copy<S: ObjectStore + Sync>(
    store: &S,
    snapshot: &Snapshot,
    layout: &Layout,
    db: &Path,
    work_dir: &Path,
    resources: Resources,
) -> Result<SnapshotId, Error> {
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
    let building = db.with_file_name(format!(
        "{}.{}.building",
        db.file_name()
            .map_or_else(Default::default, |n| n.to_string_lossy()),
        uuid::Uuid::new_v4()
    ));
    let table = snapshot
        .mirror
        .table
        .path
        .last()
        .map_or_else(|| ident(&superheavy_core::Ident("mirror".into())), ident);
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
    let target = db.to_owned();
    let snapshot_id = snapshot.mirror.snapshot;
    let sequence_number = snapshot.sequence_number;
    tokio::task::spawn_blocking(move || -> Result<SnapshotId, Error> {
        let wal = building.with_extension("building.wal");
        let built = (|| {
            let conn = connect(&resources, &spill, Some(&building))?;
            conn.execute_batch(&format!(
                "CREATE TABLE {table} ({columns}); {insert} {indexes} \
                 CREATE SCHEMA superheavy; \
                 CREATE TABLE superheavy.snapshot AS SELECT CAST({} AS BIGINT) AS snapshot_id, \
                 CAST({sequence_number} AS BIGINT) AS sequence_number; \
                 CHECKPOINT;",
                snapshot_id.0
            ))?;
            drop(conn);
            let directory = std::fs::File::open(
                target
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new(".")),
            )?;
            directory.lock()?;
            let installed = Config::default()
                .access_mode(AccessMode::ReadOnly)
                .and_then(|config| Connection::open_with_flags(&target, config))
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT snapshot_id, sequence_number FROM superheavy.snapshot",
                        [],
                        |row| Ok((SnapshotId(row.get(0)?), row.get::<_, i64>(1)?)),
                    )
                });
            if let Ok((later, installed)) = installed
                && installed > sequence_number
            {
                return Err(Error::Superseded(later));
            }
            std::fs::rename(&building, &target)?;
            Ok(snapshot_id)
        })();
        if built.is_err() {
            for path in [&building, &wal] {
                let _ = std::fs::remove_file(path);
            }
        }
        built
    })
    .await
    .map_err(|e| Error::Io(std::io::Error::other(e)))?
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
