mod common;

use std::sync::Arc;

use arrow_array::{Decimal128Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use common::*;
use duckdb::{AccessMode, Config, Connection};
use superheavy_core::{Ident, MirrorColumn, MirrorType};
use superheavy_mirror::{Error, Layout, Resources, build_local_copy, write_snapshot};
use superheavy_store::DirectoryStore;

fn layout(sort_by: &[&str], index_on: &[&str]) -> Layout {
    let idents = |names: &[&str]| names.iter().map(|s| Ident((*s).into())).collect();
    Layout {
        sort_by: idents(sort_by),
        index_on: idents(index_on),
    }
}

fn resources() -> Resources {
    Resources {
        threads: 2,
        memory_limit_bytes: 1 << 30,
    }
}

fn open(db: &std::path::Path) -> Connection {
    Connection::open_with_flags(
        db,
        Config::default().access_mode(AccessMode::ReadOnly).unwrap(),
    )
    .unwrap()
}

// DuckDB picks an index scan when the scan starts, so only EXPLAIN ANALYZE shows it; plain
// EXPLAIN prints "Sequential Scan" for the same query.
fn explain(db: &Connection, sql: &str) -> String {
    db.prepare(&format!("EXPLAIN ANALYZE {sql}"))
        .unwrap()
        .query_map([], |r| r.get::<_, String>(1))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n")
}

#[tokio::test]
async fn the_local_copy_holds_the_snapshot_sorted_with_index_scans_for_lookups() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = eligible(&table("TYPE_MATRIX"));
    let copy = stage(&store, &table, 3).await;
    let dest = destination(&root.join("store"), &table.name);
    let layout = layout(&["D", "ID"], &["ID", "S"]);
    let snapshot = write_snapshot(&store, &copy, &layout, &dest, &root, None, resources())
        .await
        .unwrap();
    let path = root.join("type_matrix.duckdb");
    build_local_copy(&store, &snapshot, &layout, &path, &root, resources())
        .await
        .unwrap();

    let db = open(&path);
    let batches: Vec<RecordBatch> = db
        .prepare("SELECT * FROM \"TYPE_MATRIX\" ORDER BY rowid")
        .unwrap()
        .query_arrow([])
        .unwrap()
        .collect();
    let rows = canonical_rows(&table, &batches);
    assert_eq!(by_id(rows.clone()), by_id(expected_rows(&table)));
    let sorted: Vec<(Option<i64>, i128)> = db
        .prepare(
            "SELECT D - DATE '1970-01-01', CAST(ID AS HUGEINT) FROM \"TYPE_MATRIX\" ORDER BY rowid",
        )
        .and_then(|mut s| {
            s.query_map([], |r| {
                Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, i128>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()
        })
        .unwrap();
    assert!(
        sorted.windows(2).all(|w| w[0] <= w[1]),
        "rows keep the data files' order"
    );

    let indexes: Vec<String> = db
        .prepare("SELECT expressions FROM duckdb_indexes() ORDER BY index_name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(indexes.len(), 2, "{indexes:?}");

    for (sql, expected) in [
        ("SELECT * FROM \"TYPE_MATRIX\" WHERE ID = 42", 1),
        (
            "SELECT * FROM \"TYPE_MATRIX\" WHERE S = 'Straße'",
            rows.iter()
                .filter(|r| r[6].as_deref() == Some("Straße"))
                .count(),
        ),
    ] {
        let plan = explain(&db, sql);
        assert!(plan.contains("Type: Index Scan"), "{sql}\n{plan}");
        let n: usize = db
            .prepare(sql)
            .unwrap()
            .query_map([], |_| Ok(()))
            .unwrap()
            .count();
        assert_eq!(n, expected, "{sql}");
    }
    let row: Vec<RecordBatch> = db
        .prepare("SELECT * FROM \"TYPE_MATRIX\" WHERE ID = 42")
        .unwrap()
        .query_arrow([])
        .unwrap()
        .collect();
    assert_eq!(
        canonical_rows(&table, &row),
        vec![expected_rows(&table)[42].clone()]
    );
}

#[tokio::test]
async fn a_large_local_copy_uses_its_index_for_point_lookups_and_replaces_the_old_copy() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let rows: i128 = 600_000;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("K", DataType::Decimal128(18, 0), true),
            Field::new("S", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(
                (0..rows)
                    .map(|i| Some(i * 7 % rows))
                    .collect::<Decimal128Array>()
                    .with_precision_and_scale(18, 0)
                    .unwrap(),
            ),
            Arc::new(
                (0..rows)
                    .map(|i| Some(format!("value {i}")))
                    .collect::<StringArray>(),
            ),
        ],
    )
    .unwrap();
    let copy = copy_of(
        &store,
        vec![
            MirrorColumn {
                name: Ident("K".into()),
                mirror_type: MirrorType::Decimal {
                    precision: 18,
                    scale: 0,
                },
                source: None,
            },
            MirrorColumn {
                name: Ident("S".into()),
                mirror_type: MirrorType::String,
                source: None,
            },
        ],
        u64::try_from(rows).unwrap(),
        vec![put_staged(&store, &batch).await],
    )
    .await;
    let dest = destination(&root.join("store"), "BIG");
    let layout = layout(&["K"], &["S"]);
    let path = root.join("big.duckdb");
    std::fs::write(&path, b"an older copy").unwrap();
    let snapshot = write_snapshot(&store, &copy, &layout, &dest, &root, None, resources())
        .await
        .unwrap();
    build_local_copy(&store, &snapshot, &layout, &path, &root, resources())
        .await
        .unwrap();
    let db = open(&path);
    let sql = "SELECT K FROM \"BIG\" WHERE S = 'value 12345'";
    let plan = explain(&db, sql);
    assert!(plan.contains("Type: Index Scan"), "{plan}");
    let k: i64 = db
        .query_row(
            &sql.replace("SELECT K", "SELECT CAST(K AS BIGINT)"),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(i128::from(k), 12_345 * 7 % rows);
    let n: i64 = db
        .query_row("SELECT count(*) FROM \"BIG\"", [], |r| r.get(0))
        .unwrap();
    assert_eq!(i128::from(n), rows);
    assert!(!root.join("big.duckdb.building").exists());
}

#[tokio::test]
async fn an_empty_snapshot_builds_an_empty_table() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let mut table = eligible(&table("TYPE_MATRIX"));
    table.rows.clear();
    let copy = stage(&store, &table, 1).await;
    let dest = destination(&root.join("store"), &table.name);
    let layout = layout(&["ID"], &["ID"]);
    let snapshot = write_snapshot(&store, &copy, &layout, &dest, &root, None, resources())
        .await
        .unwrap();
    let path = root.join("empty.duckdb");
    build_local_copy(&store, &snapshot, &layout, &path, &root, resources())
        .await
        .unwrap();
    let db = open(&path);
    let n: i64 = db
        .query_row("SELECT count(*) FROM \"TYPE_MATRIX\"", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
    let columns: i64 = db
        .query_row(
            "SELECT count(*) FROM duckdb_columns() WHERE table_name = 'TYPE_MATRIX'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(usize::try_from(columns).unwrap(), snapshot.columns.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_builders_install_one_whole_snapshot_and_report_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let full = eligible(&table("TYPE_MATRIX"));
    let mut fewer = full.clone();
    fewer.rows.retain(|r| {
        r[0].canonical_text()
            .is_some_and(|id| id.parse::<u32>().unwrap() % 2 == 0)
    });
    let dest = destination(&root.join("store"), &full.name);
    let layout = layout(&["ID"], &["ID"]);
    let mut snapshots = Vec::new();
    for table in [&full, &fewer] {
        let copy = stage(&store, table, 2).await;
        let previous = snapshots
            .last()
            .map(|s: &superheavy_mirror::Snapshot| s.metadata.clone());
        snapshots.push(
            write_snapshot(
                &store,
                &copy,
                &layout,
                &dest,
                &root,
                previous.as_ref(),
                resources(),
            )
            .await
            .unwrap(),
        );
    }
    let path = root.join("race.duckdb");
    for _ in 0..4 {
        let (a, b) = tokio::join!(
            build_local_copy(&store, &snapshots[0], &layout, &path, &root, resources()),
            build_local_copy(&store, &snapshots[1], &layout, &path, &root, resources()),
        );
        match a {
            Ok(id) => assert_eq!(id, snapshots[0].mirror.snapshot),
            Err(Error::Superseded(id)) => assert_eq!(id, snapshots[1].mirror.snapshot),
            Err(e) => panic!("{e}"),
        }
        assert_eq!(b.unwrap(), snapshots[1].mirror.snapshot);
        let db = open(&path);
        let installed: i64 = db
            .query_row("SELECT snapshot_id FROM superheavy.snapshot", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(installed, snapshots[1].mirror.snapshot.0);
        let table = &fewer;
        let batches: Vec<RecordBatch> = db
            .prepare("SELECT * FROM \"TYPE_MATRIX\"")
            .unwrap()
            .query_arrow([])
            .unwrap()
            .collect();
        assert_eq!(
            by_id(canonical_rows(table, &batches)),
            by_id(expected_rows(table))
        );
        drop(db);
        let leftovers: Vec<_> = std::fs::read_dir(&root)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("race.duckdb."))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }
}

#[tokio::test]
async fn an_abandoned_build_beside_the_copy_does_not_disturb_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = table("SEMI_STRUCTURED");
    let copy = stage(&store, &table, 1).await;
    let dest = destination(&root.join("store"), &table.name);
    let layout = layout(&["ID"], &["ID"]);
    let snapshot = write_snapshot(&store, &copy, &layout, &dest, &root, None, resources())
        .await
        .unwrap();
    let path = root.join("mirror.duckdb");
    let old = Connection::open(&path).unwrap();
    old.execute_batch("CREATE TABLE \"SEMI_STRUCTURED\" AS SELECT 'old' AS DOC; CHECKPOINT;")
        .unwrap();
    drop(old);
    for name in ["mirror.duckdb.building", "mirror.duckdb.0.building"] {
        let abandoned = Connection::open(root.join(name)).unwrap();
        abandoned
            .execute_batch("BEGIN; CREATE TABLE \"SEMI_STRUCTURED\" AS SELECT 'abandoned' AS DOC;")
            .unwrap();
        std::mem::forget(abandoned);
    }
    let installed = build_local_copy(&store, &snapshot, &layout, &path, &root, resources())
        .await
        .unwrap();
    assert_eq!(installed, snapshot.mirror.snapshot);
    let db = open(&path);
    let batches: Vec<RecordBatch> = db
        .prepare("SELECT * FROM \"SEMI_STRUCTURED\"")
        .unwrap()
        .query_arrow([])
        .unwrap()
        .collect();
    assert_eq!(
        by_id(canonical_rows(&table, &batches)),
        by_id(expected_rows(&table))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_build_of_an_older_snapshot_never_replaces_a_newer_copy() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let rows: i128 = 1_000_000;
    let batch = |rows: i128, prefix: &str| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("K", DataType::Decimal128(18, 0), true),
                Field::new("S", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(
                    (0..rows)
                        .map(Some)
                        .collect::<Decimal128Array>()
                        .with_precision_and_scale(18, 0)
                        .unwrap(),
                ),
                Arc::new(
                    (0..rows)
                        .map(|i| Some(format!("{prefix}-{i:08}")))
                        .collect::<StringArray>(),
                ),
            ],
        )
        .unwrap()
    };
    let columns = vec![
        MirrorColumn {
            name: Ident("K".into()),
            mirror_type: MirrorType::Decimal {
                precision: 18,
                scale: 0,
            },
            source: None,
        },
        MirrorColumn {
            name: Ident("S".into()),
            mirror_type: MirrorType::String,
            source: None,
        },
    ];
    let layout = layout(&["K"], &["K", "S"]);
    let dest = destination(&root.join("store"), "T");
    let older_copy = copy_of(
        &store,
        columns.clone(),
        u64::try_from(rows).unwrap(),
        vec![put_staged(&store, &batch(rows, "old")).await],
    )
    .await;
    let older = write_snapshot(
        &store,
        &older_copy,
        &layout,
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap();
    let newer_copy = copy_of(
        &store,
        columns,
        3,
        vec![put_staged(&store, &batch(3, "new")).await],
    )
    .await;
    let newer = write_snapshot(
        &store,
        &newer_copy,
        &layout,
        &dest,
        &root,
        Some(&older.metadata),
        resources(),
    )
    .await
    .unwrap();
    let path = root.join("served.duckdb");
    let cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(300),
        build_local_copy(&store, &older, &layout, &path, &root, resources()),
    )
    .await;
    assert!(
        cancelled.is_err(),
        "the older build finished before it was cancelled"
    );
    let installed = build_local_copy(&store, &newer, &layout, &path, &root, resources())
        .await
        .unwrap();
    assert_eq!(installed, newer.mirror.snapshot);
    let building = || {
        std::fs::read_dir(&root)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".building")
            })
            .count()
    };
    let mut waited = 0;
    while building() > 0 && waited < 600 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        waited += 1;
    }
    assert_eq!(building(), 0, "the cancelled build never finished");
    let db = open(&path);
    let held: i64 = db
        .query_row("SELECT snapshot_id FROM superheavy.snapshot", [], |r| {
            r.get(0)
        })
        .unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM \"T\"", [], |r| r.get(0))
        .unwrap();
    assert_eq!((held, count), (newer.mirror.snapshot.0, 3));
}
