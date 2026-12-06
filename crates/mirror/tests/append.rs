mod common;

use arrow_array::RecordBatch;
use common::*;
use duckdb::Connection;
use superheavy_core::{Ident, ObjectPath, ObjectStore};
use superheavy_mirror::{
    Appended, Base, Error, Layout, Resources, Snapshot, append_snapshot, appended,
    build_local_copy, write_snapshot,
};
use superheavy_store::DirectoryStore;
use superheavy_testdata::Table;

fn duckdb() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("INSTALL iceberg; LOAD iceberg;").unwrap();
    db
}

fn scan(db: &Connection, root: &std::path::Path, snapshot: &Snapshot) -> Vec<RecordBatch> {
    let metadata = root.join("store/objects").join(&snapshot.metadata.0);
    db.prepare(&format!(
        "SELECT * FROM iceberg_scan('{}')",
        metadata.display()
    ))
    .unwrap()
    .query_arrow([])
    .unwrap()
    .collect()
}

fn rows_of(table: &Table, range: std::ops::Range<usize>) -> Table {
    Table {
        name: table.name.clone(),
        columns: table.columns.clone(),
        rows: table.rows[range].to_vec(),
    }
}

fn layout(sort_by: &[&str]) -> Layout {
    Layout {
        sort_by: sort_by.iter().map(|s| Ident((*s).into())).collect(),
        index_on: vec![Ident("ID".into())],
    }
}

fn resources() -> Resources {
    Resources {
        threads: 2,
        memory_limit_bytes: 1 << 30,
    }
}

async fn objects(store: &DirectoryStore) -> Vec<ObjectPath> {
    let mut listed = store.list(&ObjectPath("mirror/".into())).await.unwrap();
    listed.sort();
    listed
}

async fn summary(store: &DirectoryStore, snapshot: &Snapshot) -> serde_json::Value {
    let metadata: serde_json::Value =
        serde_json::from_slice(&store.get(&snapshot.metadata).await.unwrap().bytes).unwrap();
    let id = metadata["current-snapshot-id"].clone();
    metadata["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == id)
        .unwrap()["summary"]
        .clone()
}

#[tokio::test]
async fn appends_serve_the_base_rows_and_every_delta_row_exactly_once() {
    let full = eligible(&table("TYPE_MATRIX"));
    let n = full.rows.len();
    let cuts = [0, n * 3 / 5, n * 3 / 5, n * 4 / 5, n];
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let dest = destination(&root.join("store"), &full.name);
    let layout = layout(&["S", "ID"]);
    let db = duckdb();

    let base = rows_of(&full, cuts[0]..cuts[1]);
    let mut snapshot = write_snapshot(
        &store,
        &stage(&store, &base, 3).await,
        &layout,
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap();
    assert_eq!(
        appended(&store.get(&snapshot.metadata).await.unwrap().bytes).unwrap(),
        Appended::default()
    );
    let mut held = cuts[1];
    let mut appended_files = 0;
    for window in cuts[1..].windows(2) {
        let delta = rows_of(&full, window[0]..window[1]);
        let copy = if delta.rows.is_empty() {
            copy_of(&store, mirror_columns(&full), 0, Vec::new()).await
        } else {
            stage(&store, &delta, 2).await
        };
        let before = snapshot.clone();
        snapshot = append_snapshot(
            &store,
            &copy,
            &layout,
            &dest,
            &root,
            Base {
                metadata: &before.metadata,
                rows: u64::try_from(held).unwrap(),
            },
            resources(),
        )
        .await
        .unwrap();
        held = window[1];
        let added = snapshot.files.len() - before.files.len();
        appended_files += added;
        assert_eq!(snapshot.files[..before.files.len()], before.files[..]);
        assert_eq!(snapshot.table_uuid, before.table_uuid);
        assert_eq!(snapshot.sequence_number, before.sequence_number + 1);

        let expected = by_id(expected_rows(&rows_of(&full, 0..held)));
        let batches = scan(&db, &root, &snapshot);
        assert_eq!(by_id(canonical_rows(&full, &batches)), expected);
        let mut from_files = Vec::new();
        for file in &snapshot.files {
            from_files.extend(read_parquet(&store, &file.path).await);
        }
        assert_eq!(by_id(canonical_rows(&full, &from_files)), expected);

        let summary = summary(&store, &snapshot).await;
        assert_eq!(summary["operation"], "append");
        assert_eq!(summary["total-records"], held.to_string());
        assert_eq!(summary["added-records"], delta.rows.len().to_string());
        assert_eq!(
            summary["total-data-files"],
            snapshot.files.len().to_string()
        );
        assert_eq!(
            appended(&store.get(&snapshot.metadata).await.unwrap().bytes).unwrap(),
            Appended {
                files: u64::try_from(appended_files).unwrap(),
                rows: u64::try_from(held - cuts[1]).unwrap(),
            }
        );
    }
    assert!(appended_files > 0);

    let local = build_local_copy(
        &store,
        &snapshot,
        &layout,
        &root.join("local"),
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap();
    let count: i64 = Connection::open(&local.path)
        .unwrap()
        .query_row(
            &format!("SELECT COUNT(*) FROM \"{}\"", full.name),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, i64::try_from(n).unwrap());

    let rewritten = write_snapshot(
        &store,
        &stage(&store, &full, 2).await,
        &layout,
        &dest,
        &root,
        Some(&snapshot.metadata),
        resources(),
    )
    .await
    .unwrap();
    let summary = summary(&store, &rewritten).await;
    assert_eq!(summary["operation"], "overwrite");
    assert_eq!(
        summary["deleted-data-files"],
        snapshot.files.len().to_string()
    );
    assert_eq!(summary["deleted-records"], n.to_string());
    assert_eq!(
        appended(&store.get(&rewritten.metadata).await.unwrap().bytes).unwrap(),
        Appended::default()
    );
    assert_eq!(
        by_id(canonical_rows(&full, &scan(&db, &root, &rewritten))),
        by_id(expected_rows(&full))
    );
}

#[tokio::test]
async fn an_append_that_cannot_extend_the_base_uploads_nothing() {
    let full = eligible(&table("TYPE_MATRIX"));
    let n = full.rows.len();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let dest = destination(&root.join("store"), &full.name);
    let base_rows = n / 2;
    let base = write_snapshot(
        &store,
        &stage(&store, &rows_of(&full, 0..base_rows), 2).await,
        &layout(&["ID"]),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap();
    let delta = rows_of(&full, base_rows..n);
    let column = |name: &str| full.columns.iter().position(|c| c.name == name).unwrap();
    let narrow = project(&delta, &[column("ID"), column("S")]);
    let written = objects(&store).await;
    let held = u64::try_from(base_rows).unwrap();
    for (case, copy, layout, rows) in [
        (
            "rows",
            stage(&store, &delta, 1).await,
            layout(&["ID"]),
            held + 1,
        ),
        (
            "rows",
            stage(&store, &delta, 1).await,
            layout(&["ID"]),
            held - 1,
        ),
        (
            "sort order",
            stage(&store, &delta, 1).await,
            layout(&["S", "ID"]),
            held,
        ),
        (
            "schema",
            stage(&store, &narrow, 1).await,
            layout(&["ID"]),
            held,
        ),
    ] {
        let refused = append_snapshot(
            &store,
            &copy,
            &layout,
            &dest,
            &root,
            Base {
                metadata: &base.metadata,
                rows,
            },
            resources(),
        )
        .await;
        assert!(
            matches!(&refused, Err(Error::NotAppendable(why)) if why.contains(case)),
            "{case}: {refused:?}"
        );
        assert_eq!(objects(&store).await, written, "{case}");
    }

    let mut short = stage(&store, &delta, 1).await;
    short.rows -= 1;
    let refused = append_snapshot(
        &store,
        &short,
        &layout(&["ID"]),
        &dest,
        &root,
        Base {
            metadata: &base.metadata,
            rows: held,
        },
        resources(),
    )
    .await;
    assert!(
        matches!(refused, Err(Error::RowCount { .. })),
        "{refused:?}"
    );
    assert_eq!(objects(&store).await, written);
}
