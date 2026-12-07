mod common;

use std::sync::Arc;

use arrow_array::{Decimal128Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use common::*;
use duckdb::{AccessMode, Config, Connection};
use superheavy_core::{Ident, MirrorColumn, MirrorType};
use superheavy_mirror::{
    Error, Layout, Resources, build_local_copy, local_copy, local_copy_holds, write_snapshot,
};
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

// DuckDB: the index scan is picked when the scan starts, so only EXPLAIN ANALYZE shows it; plain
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
    let path = build_local_copy(
        &store,
        &snapshot,
        &layout,
        &root.join("local"),
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap()
    .path;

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
async fn a_large_local_copy_uses_its_index_for_point_lookups() {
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
    let snapshot = write_snapshot(&store, &copy, &layout, &dest, &root, None, resources())
        .await
        .unwrap();
    let path = build_local_copy(
        &store,
        &snapshot,
        &layout,
        &root.join("local"),
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap()
    .path;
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
    let leftovers: Vec<_> = std::fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".building"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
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
    let path = build_local_copy(
        &store,
        &snapshot,
        &layout,
        &root.join("local"),
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap()
    .path;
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

#[tokio::test]
async fn a_copy_missing_its_last_page_is_not_held() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = eligible(&table("TYPE_MATRIX"));
    let copy = stage(&store, &table, 1).await;
    let dest = destination(&root.join("store"), &table.name);
    let layout = layout(&["ID"], &["ID"]);
    let snapshot = write_snapshot(&store, &copy, &layout, &dest, &root, None, resources())
        .await
        .unwrap();
    let built = build_local_copy(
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
    assert!(local_copy_holds(&built));
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&built.path)
        .unwrap();
    let len = file.metadata().unwrap().len();
    file.set_len(len - 4096).unwrap();
    drop(file);
    assert!(!local_copy_holds(&built));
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
    for i in 0..4 {
        let local = root.join(format!("race-{i}"));
        let (a, b) = tokio::join!(
            build_local_copy(
                &store,
                &snapshots[0],
                &layout,
                &local,
                &root,
                resources(),
                async { || true }
            ),
            build_local_copy(
                &store,
                &snapshots[1],
                &layout,
                &local,
                &root,
                resources(),
                async { || true }
            ),
        );
        match a {
            Ok(copy) => assert_eq!(copy.snapshot, snapshots[0].mirror.snapshot),
            Err(Error::Superseded(id)) => assert_eq!(id, snapshots[1].mirror.snapshot),
            Err(e) => panic!("{e}"),
        }
        assert_eq!(b.unwrap().snapshot, snapshots[1].mirror.snapshot);
        let current = local_copy(&local, snapshots[1].table_uuid)
            .unwrap()
            .unwrap();
        let db = open(&current.path);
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
        let leftovers: Vec<_> = std::fs::read_dir(current.path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".building"))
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
    let local = root.join("local");
    let table_dir = local.join(snapshot.table_uuid.to_string());
    std::fs::create_dir_all(&table_dir).unwrap();
    let stale = table_dir.join(format!("{}.duckdb", snapshot.sequence_number));
    let old = Connection::open(&stale).unwrap();
    old.execute_batch("CREATE TABLE \"SEMI_STRUCTURED\" AS SELECT 'old' AS DOC; CHECKPOINT;")
        .unwrap();
    drop(old);
    for name in ["1.duckdb.building", "1.duckdb.0.building"] {
        let abandoned = Connection::open(table_dir.join(name)).unwrap();
        abandoned
            .execute_batch("BEGIN; CREATE TABLE \"SEMI_STRUCTURED\" AS SELECT 'abandoned' AS DOC;")
            .unwrap();
        std::mem::forget(abandoned);
    }
    let installed = build_local_copy(
        &store,
        &snapshot,
        &layout,
        &local,
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap();
    assert_eq!(installed.snapshot, snapshot.mirror.snapshot);
    assert_eq!(installed.path, stale);
    let db = open(&installed.path);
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
    let local = root.join("local");
    let cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(300),
        build_local_copy(&store, &older, &layout, &local, &root, resources(), async {
            || true
        }),
    )
    .await;
    assert!(
        cancelled.is_err(),
        "the older build finished before it was cancelled"
    );
    let installed = build_local_copy(&store, &newer, &layout, &local, &root, resources(), async {
        || true
    })
    .await
    .unwrap();
    assert_eq!(installed.snapshot, newer.mirror.snapshot);
    let building = || {
        std::fs::read_dir(installed.path.parent().unwrap())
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
    let current = local_copy(&local, newer.table_uuid).unwrap().unwrap();
    let db = open(&current.path);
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

async fn two_commits(
    store: &DirectoryStore,
    root: &std::path::Path,
    name: &str,
) -> (superheavy_mirror::Snapshot, superheavy_mirror::Snapshot) {
    let original = table("SEMI_STRUCTURED");
    let mut empty = original.clone();
    empty.rows.clear();
    let dest = destination(&root.join("store"), name);
    let older = write_snapshot(
        store,
        &stage(store, &original, 1).await,
        &Layout::default(),
        &dest,
        root,
        None,
        resources(),
    )
    .await
    .unwrap();
    let newer = write_snapshot(
        store,
        &stage(store, &empty, 1).await,
        &Layout::default(),
        &dest,
        root,
        Some(&older.metadata),
        resources(),
    )
    .await
    .unwrap();
    (older, newer)
}

fn installed_sequence(local: &std::path::Path, snapshot: &superheavy_mirror::Snapshot) -> i64 {
    let current = local_copy(local, snapshot.table_uuid).unwrap().unwrap();
    open(&current.path)
        .query_row("SELECT sequence_number FROM superheavy.snapshot", [], |r| {
            r.get(0)
        })
        .unwrap()
}

#[tokio::test]
async fn a_table_named_like_the_metadata_schema_installs_and_an_older_install_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let (older, newer) = two_commits(&store, &root, "superheavy").await;
    let local = root.join("local");
    let installed = build_local_copy(
        &store,
        &newer,
        &Layout::default(),
        &local,
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap();
    let rejected = build_local_copy(
        &store,
        &older,
        &Layout::default(),
        &local,
        &root,
        resources(),
        async { || true },
    )
    .await;
    assert!(
        matches!(rejected, Err(Error::Superseded(id)) if id == newer.mirror.snapshot),
        "{rejected:?}"
    );
    assert_eq!(installed_sequence(&local, &newer), newer.sequence_number);
    let rows: i64 = open(&installed.path)
        .query_row("SELECT count(*) FROM main.\"superheavy\"", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0);
}

#[tokio::test]
async fn a_process_holding_the_installed_copy_does_not_let_an_older_install_through() {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let (older, newer) = two_commits(&store, &root, "HELD").await;
    let local = root.join("local");
    let installed = build_local_copy(
        &store,
        &newer,
        &Layout::default(),
        &local,
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap();
    let mut holder = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "hold_a_local_copy_open", "--nocapture"])
        .env("MIRROR_TEST_HOLD", &installed.path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(holder.stdout.take().unwrap());
    assert!(
        (&mut stdout)
            .lines()
            .map_while(Result::ok)
            .any(|l| l == "HOLDING")
    );
    let rejected = build_local_copy(
        &store,
        &older,
        &Layout::default(),
        &local,
        &root,
        resources(),
        async { || true },
    )
    .await;
    drop(holder.stdin.take());
    std::io::copy(&mut stdout, &mut std::io::sink()).unwrap();
    assert!(holder.wait().unwrap().success());
    assert!(
        matches!(rejected, Err(Error::Superseded(id)) if id == newer.mirror.snapshot),
        "{rejected:?}"
    );
    assert_eq!(installed_sequence(&local, &newer), newer.sequence_number);
}

#[test]
fn hold_a_local_copy_open() {
    let Some(path) = std::env::var_os("MIRROR_TEST_HOLD") else {
        return;
    };
    let _holder = Connection::open(std::path::Path::new(&path)).unwrap();
    println!("HOLDING");
    std::io::stdin().read_line(&mut String::new()).unwrap();
}

#[tokio::test]
async fn table_lineages_keep_their_own_copies_and_old_copies_are_removed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let (first, second) = two_commits(&store, &root, "FIRST").await;
    let (other, _) = two_commits(&store, &root, "OTHER").await;
    assert_ne!(first.table_uuid, other.table_uuid);
    let local = root.join("local");
    for snapshot in [&first, &second] {
        build_local_copy(
            &store,
            snapshot,
            &Layout::default(),
            &local,
            &root,
            resources(),
            async { || true },
        )
        .await
        .unwrap();
    }
    let installed = build_local_copy(
        &store,
        &other,
        &Layout::default(),
        &local,
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap();
    assert_eq!((other.sequence_number, second.sequence_number), (1, 2));
    assert_eq!(installed.snapshot, other.mirror.snapshot);
    for (snapshot, sequence) in [(&second, 2), (&other, 1)] {
        let current = local_copy(&local, snapshot.table_uuid).unwrap().unwrap();
        assert_eq!(current.snapshot, snapshot.mirror.snapshot);
        assert_eq!(installed_sequence(&local, snapshot), sequence);
    }

    let third = write_snapshot(
        &store,
        &stage(&store, &table("SEMI_STRUCTURED"), 1).await,
        &Layout::default(),
        &destination(&root.join("store"), "FIRST"),
        &root,
        Some(&second.metadata),
        resources(),
    )
    .await
    .unwrap();
    build_local_copy(
        &store,
        &third,
        &Layout::default(),
        &local,
        &root,
        resources(),
        async { || true },
    )
    .await
    .unwrap();
    let mut copies: Vec<String> = std::fs::read_dir(local.join(first.table_uuid.to_string()))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".duckdb"))
        .collect();
    copies.sort();
    assert_eq!(copies, ["2.duckdb", "3.duckdb"]);
    assert_eq!(installed_sequence(&local, &third), 3);
}

#[test]
fn an_unreadable_pointer_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let table_uuid = uuid::Uuid::from_u128(7);
    let table_dir = dir.path().join(table_uuid.to_string());
    std::fs::create_dir_all(&table_dir).unwrap();
    std::fs::write(table_dir.join("current"), "not a pointer").unwrap();
    assert!(matches!(
        local_copy(dir.path(), table_uuid),
        Err(Error::LocalPointer { .. })
    ));
}
