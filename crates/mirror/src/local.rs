use std::path::Path;

use superheavy_core::{MirrorType, ObjectStore};

use crate::rewrite::{connect, ident, literal};
use crate::{Error, Layout, Resources, Snapshot};

/// Builds a DuckDB database at `db` holding `snapshot`'s rows, for a worker that serves the
/// table from local disk.
///
/// The table is named after the last part of the mirrored table's path and keeps the data
/// files' row order, so it is sorted like them. Each `index_on` column gets an ART index. The
/// database is built beside `db` and renamed into place, replacing any earlier copy, so a
/// reader never opens a partial one. Data files are downloaded into a fresh directory below
/// `work_dir`, which is removed afterwards.
pub async fn build_local_copy<S: ObjectStore + Sync>(
    store: &S,
    snapshot: &Snapshot,
    layout: &Layout,
    db: &Path,
    work_dir: &Path,
    resources: Resources,
) -> Result<(), Error> {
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
        "{}.building",
        db.file_name()
            .map_or_else(Default::default, |n| n.to_string_lossy())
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
    tokio::task::spawn_blocking(move || -> Result<(), Error> {
        for stale in [building.clone(), building.with_extension("building.wal")] {
            match std::fs::remove_file(&stale) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        let conn = connect(&resources, &spill, Some(&building))?;
        conn.execute_batch(&format!(
            "CREATE TABLE {table} ({columns}); {insert} {indexes} CHECKPOINT;"
        ))?;
        drop(conn);
        std::fs::rename(&building, &target)?;
        Ok(())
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
