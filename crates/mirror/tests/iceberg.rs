mod common;

use arrow_array::RecordBatch;
use common::*;
use duckdb::Connection;
use superheavy_core::{Ident, ObjectStore};
use superheavy_mirror::{Layout, Resources, Snapshot, write_snapshot};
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

async fn mirror(table: &Table, sort_by: &[&str], parts: usize) -> (tempfile::TempDir, Snapshot) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let copy = stage(&store, table, parts).await;
    let layout = Layout {
        sort_by: sort_by.iter().map(|s| Ident((*s).into())).collect(),
        index_on: Vec::new(),
    };
    let dest = destination(&root.join("store"), &table.name);
    let snapshot = write_snapshot(
        &store,
        &copy,
        &layout,
        &dest,
        &root,
        Resources {
            threads: 2,
            memory_limit_bytes: 1 << 30,
        },
    )
    .await
    .unwrap();
    assert_eq!(snapshot.mirror.iceberg, dest.location);
    assert!(
        snapshot
            .metadata
            .0
            .starts_with(&format!("{}/metadata/", dest.root.0))
    );
    assert!(snapshot.metadata.0.ends_with(".metadata.json"));
    (dir, snapshot)
}

#[tokio::test]
async fn iceberg_scan_reads_exactly_the_generator_rows() {
    let db = duckdb();
    for (table, sort_by) in [
        (eligible(&table("TYPE_MATRIX")), &["S", "ID"][..]),
        (table("SEMI_STRUCTURED"), &[][..]),
    ] {
        let (dir, snapshot) = mirror(&table, sort_by, 3).await;
        let root = dir.path().canonicalize().unwrap();
        let batches = scan(&db, &root, &snapshot);
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            table.rows.len()
        );
        assert_eq!(
            by_id(canonical_rows(&table, &batches)),
            by_id(expected_rows(&table)),
            "{}",
            table.name
        );
    }
}

#[tokio::test]
async fn metadata_describes_the_snapshot() {
    let table = eligible(&table("TYPE_MATRIX"));
    let (dir, snapshot) = mirror(&table, &["D", "ID"], 1).await;
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let metadata: serde_json::Value =
        serde_json::from_slice(&store.get(&snapshot.metadata).await.unwrap().bytes).unwrap();
    assert_eq!(metadata["format-version"], 2);
    assert_eq!(metadata["current-snapshot-id"], snapshot.mirror.snapshot.0);
    let fields = metadata["schemas"][0]["fields"].as_array().unwrap();
    let ty = |name: &str| {
        fields
            .iter()
            .find(|f| f["name"] == name)
            .map(|f| f["type"].as_str().unwrap().to_string())
            .unwrap()
    };
    assert_eq!(ty("ID"), "decimal(38, 0)");
    assert_eq!(ty("N38_37"), "decimal(38, 37)");
    assert_eq!(ty("F"), "double");
    assert_eq!(ty("BIN"), "binary");
    assert_eq!(ty("T6"), "time");
    assert_eq!(ty("NTZ6"), "timestamp");
    assert_eq!(ty("LTZ6"), "timestamptz");
    assert_eq!(ty("TZ6"), "timestamptz");
    assert_eq!(ty(&offset_name("TZ6")), "int");
    assert_eq!(ty("V"), "string");
    let id = |name: &str| fields.iter().find(|f| f["name"] == name).unwrap()["id"].clone();
    let kinds: serde_json::Value = serde_json::from_str(
        metadata["properties"]["superheavy.field-kinds"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(kinds[id("V").to_string()], "json");
    assert_eq!(
        kinds[id(&offset_name("TZ6")).to_string()]["offset-minutes-of"],
        id("TZ6")
    );
    let order = &metadata["sort-orders"][1];
    assert_eq!(metadata["default-sort-order-id"], order["order-id"]);
    assert_eq!(order["fields"][0]["source-id"], id("D"));
    assert_eq!(order["fields"][1]["source-id"], id("ID"));
    assert_eq!(order["fields"][0]["null-order"], "nulls-first");
    let list = metadata["snapshots"][0]["manifest-list"].as_str().unwrap();
    let list = std::fs::read(list).unwrap();
    let codec = b"\x14avro.codec\x0edeflate";
    assert!(
        list.windows(codec.len()).any(|w| w == codec),
        "the codec is named, since some readers assume gzip when it is absent"
    );
    let summary = &metadata["snapshots"][0]["summary"];
    assert_eq!(summary["operation"], "append");
    assert_eq!(summary["total-records"], table.rows.len().to_string());

    let db = duckdb();
    let path = root.join("store/objects").join(&snapshot.metadata.0);
    let (files, records): (i64, i64) = db
        .query_row(
            &format!(
                "SELECT count(*), sum(record_count) FROM iceberg_metadata('{}')",
                path.display()
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(usize::try_from(files).unwrap(), snapshot.files.len());
    assert_eq!(usize::try_from(records).unwrap(), table.rows.len());
    let snapshots: i64 = db
        .query_row(
            &format!(
                "SELECT count(*) FROM iceberg_snapshots('{}')",
                path.display()
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(snapshots, 1);
}

#[tokio::test]
async fn bounds_prune_files_without_losing_rows() {
    let table = eligible(&table("TYPE_MATRIX"));
    let (dir, snapshot) = mirror(&table, &["ID"], 1).await;
    let root = dir.path().canonicalize().unwrap();
    let db = duckdb();
    let path = root.join("store/objects").join(&snapshot.metadata.0);
    for (filter, expected) in [
        ("ID = 42", 1),
        ("ID BETWEEN 10 AND 19", 10),
        (
            "S = 'Straße'",
            table
                .rows
                .iter()
                .filter(
                    |r| matches!(&r[6], superheavy_testdata::Value::Varchar(s) if s == "Straße"),
                )
                .count(),
        ),
        (
            "BOOL IS NULL",
            table
                .rows
                .iter()
                .filter(|r| r[8] == superheavy_testdata::Value::Null)
                .count(),
        ),
    ] {
        let n: i64 = db
            .query_row(
                &format!(
                    "SELECT count(*) FROM iceberg_scan('{}') WHERE {filter}",
                    path.display()
                ),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(usize::try_from(n).unwrap(), expected, "{filter}");
    }
}

#[tokio::test]
async fn an_empty_copy_is_a_valid_snapshot_with_no_files() {
    let mut table = eligible(&table("TYPE_MATRIX"));
    table.rows.clear();
    let (dir, snapshot) = mirror(&table, &["ID"], 1).await;
    assert!(snapshot.files.is_empty());
    let root = dir.path().canonicalize().unwrap();
    let db = duckdb();
    let path = root.join("store/objects").join(&snapshot.metadata.0);
    let n: i64 = db
        .query_row(
            &format!("SELECT count(*) FROM iceberg_scan('{}')", path.display()),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 0);
    let columns: i64 = db
        .query_row(
            &format!(
                "SELECT count(*) FROM (DESCRIBE SELECT * FROM iceberg_scan('{}'))",
                path.display()
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        usize::try_from(columns).unwrap(),
        mirror_columns(&table).len()
    );
}

#[tokio::test]
async fn each_copy_writes_a_new_snapshot_and_keeps_the_old_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = table("SEMI_STRUCTURED");
    let dest = destination(&root.join("store"), &table.name);
    let mut snapshots = Vec::new();
    for _ in 0..2 {
        let copy = stage(&store, &table, 1).await;
        snapshots.push(
            write_snapshot(
                &store,
                &copy,
                &Layout::default(),
                &dest,
                &root,
                Resources::default(),
            )
            .await
            .unwrap(),
        );
    }
    assert_ne!(snapshots[0].mirror.snapshot, snapshots[1].mirror.snapshot);
    assert_ne!(snapshots[0].metadata, snapshots[1].metadata);
    let uuids: Vec<serde_json::Value> = table_uuids(&store, &snapshots).await;
    assert_eq!(uuids[0], uuids[1]);
    let db = duckdb();
    for snapshot in &snapshots {
        assert_eq!(
            by_id(canonical_rows(&table, &scan(&db, &root, snapshot))),
            by_id(expected_rows(&table))
        );
    }
}

async fn table_uuids(store: &DirectoryStore, snapshots: &[Snapshot]) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    for s in snapshots {
        let metadata: serde_json::Value =
            serde_json::from_slice(&store.get(&s.metadata).await.unwrap().bytes).unwrap();
        out.push(metadata["table-uuid"].clone());
    }
    out
}

#[tokio::test]
async fn file_bounds_equal_the_generator_extremes() {
    use superheavy_testdata::Value;
    let table = eligible(&table("TYPE_MATRIX"));
    let (_dir, snapshot) = mirror(&table, &["ID"], 1).await;
    let [file] = snapshot.files.as_slice() else {
        panic!("{} files", snapshot.files.len())
    };
    let columns = mirror_columns(&table);
    let stats = |name: &str| {
        let i = columns.iter().position(|c| c.name.0 == name).unwrap();
        file.columns[i].clone()
    };
    let column = |name: &str| table.columns.iter().position(|c| c.name == name).unwrap();
    let values = |name: &str| {
        let i = column(name);
        table
            .rows
            .iter()
            .map(move |r| r[i].clone())
            .filter(|v| *v != Value::Null)
    };
    let decimal = |b: &[u8]| {
        let fill = if b[0] & 0x80 == 0 { 0 } else { 0xff };
        let mut full = [fill; 16];
        full[16 - b.len()..].copy_from_slice(b);
        i128::from_be_bytes(full)
    };
    for name in ["ID", "N38_37", "N10_2"] {
        let unscaled: Vec<i128> = values(name)
            .map(|v| match v {
                Value::Number { unscaled, .. } => unscaled,
                _ => unreachable!(),
            })
            .collect();
        let s = stats(name);
        assert_eq!(
            decimal(s.lower.as_deref().unwrap()),
            *unscaled.iter().min().unwrap(),
            "{name}"
        );
        assert_eq!(
            decimal(s.upper.as_deref().unwrap()),
            *unscaled.iter().max().unwrap(),
            "{name}"
        );
    }
    let strings: Vec<Vec<u8>> = values("S")
        .map(|v| match v {
            Value::Varchar(s) => s.into_bytes(),
            _ => unreachable!(),
        })
        .collect();
    let s = stats("S");
    assert_eq!(s.lower.as_ref(), strings.iter().min());
    assert_eq!(s.upper.as_ref(), strings.iter().max());
    let days: Vec<i32> = values("D")
        .map(|v| match v {
            Value::Date(d) => i32::try_from(days_from_civil(d)).unwrap(),
            _ => unreachable!(),
        })
        .collect();
    let s = stats("D");
    assert_eq!(
        s.lower,
        Some(days.iter().min().unwrap().to_le_bytes().to_vec())
    );
    assert_eq!(
        s.upper,
        Some(days.iter().max().unwrap().to_le_bytes().to_vec())
    );
    let micros: Vec<i64> = values("LTZ6")
        .map(|v| match v {
            Value::TimestampLtz(dt) => i64::try_from(epoch_nanos(dt) / 1_000).unwrap(),
            _ => unreachable!(),
        })
        .collect();
    let s = stats("LTZ6");
    assert_eq!(
        s.lower,
        Some(micros.iter().min().unwrap().to_le_bytes().to_vec())
    );
    assert_eq!(
        s.upper,
        Some(micros.iter().max().unwrap().to_le_bytes().to_vec())
    );
    assert_eq!(stats("BOOL").lower, Some(vec![0]));
    assert_eq!(stats("BOOL").upper, Some(vec![1]));
    assert_eq!((stats("F").lower, stats("F").upper), (None, None));
    for (c, s) in columns.iter().zip(&file.columns) {
        let nulls = table.rows.len()
            - table
                .columns
                .iter()
                .position(|t| t.name == c.name.0 || offset_name(&t.name) == c.name.0)
                .map_or(0, |i| {
                    table.rows.iter().filter(|r| r[i] != Value::Null).count()
                });
        assert_eq!(s.nulls, Some(u64::try_from(nulls).unwrap()), "{}", c.name.0);
    }
}
