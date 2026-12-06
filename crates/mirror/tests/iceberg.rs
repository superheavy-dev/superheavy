mod common;

use arrow_array::RecordBatch;
use common::*;
use duckdb::Connection;
use superheavy_core::{Ident, MirrorColumn, MirrorType, ObjectStore};
use superheavy_mirror::{Layout, Resources, Snapshot, build_local_copy, write_snapshot};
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
        None,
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

fn scan_at(db: &Connection, metadata: &std::path::Path, snapshot: Option<i64>) -> Vec<RecordBatch> {
    let at = snapshot.map_or_else(String::new, |id| format!(", snapshot_from_id => {id}"));
    db.prepare(&format!(
        "SELECT * FROM iceberg_scan('{}'{at})",
        metadata.display()
    ))
    .unwrap()
    .query_arrow([])
    .unwrap()
    .collect()
}

#[tokio::test]
async fn each_copy_is_the_next_commit_of_one_table_and_earlier_snapshots_stay_readable() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let objects = root.join("store/objects");
    let full = eligible(&table("TYPE_MATRIX"));
    let mut fewer = full.clone();
    fewer.rows.retain(|r| {
        r[0].canonical_text()
            .is_some_and(|id| id.parse::<u32>().unwrap() % 3 == 0)
    });
    let column = |name: &str| full.columns.iter().position(|c| c.name == name).unwrap();
    let narrow = project(&fewer, &[column("ID"), column("S"), column("D")]);
    let dest = destination(&root.join("store"), &full.name);
    let layout = Layout {
        sort_by: vec![Ident("ID".into())],
        index_on: Vec::new(),
    };
    let mut snapshots: Vec<Snapshot> = Vec::new();
    for table in [&full, &fewer, &narrow] {
        let copy = stage(&store, table, 2).await;
        let previous = snapshots.last().map(|s| &s.metadata);
        snapshots.push(
            write_snapshot(
                &store,
                &copy,
                &layout,
                &dest,
                &root,
                previous,
                Resources::default(),
            )
            .await
            .unwrap(),
        );
    }
    let read = |s: &Snapshot| -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(objects.join(&s.metadata.0)).unwrap()).unwrap()
    };
    let (first, second, third) = (
        read(&snapshots[0]),
        read(&snapshots[1]),
        read(&snapshots[2]),
    );
    let id = |i: usize| snapshots[i].mirror.snapshot.0;

    assert_eq!(first["last-sequence-number"], 1);
    assert_eq!(first["snapshots"][0]["summary"]["operation"], "append");
    assert!(first["snapshots"][0].get("parent-snapshot-id").is_none());
    assert_eq!(second["table-uuid"], first["table-uuid"]);
    assert_eq!(second["last-sequence-number"], 2);
    assert_eq!(second["current-snapshot-id"], id(1));
    let latest = &second["snapshots"][1];
    assert_eq!(second["snapshots"][0], first["snapshots"][0]);
    assert_eq!(latest["sequence-number"], 2);
    assert_eq!(latest["parent-snapshot-id"], id(0));
    assert_eq!(latest["summary"]["operation"], "overwrite");
    assert_eq!(
        latest["summary"]["deleted-records"],
        full.rows.len().to_string()
    );
    assert_eq!(
        latest["summary"]["total-records"],
        fewer.rows.len().to_string()
    );
    assert_eq!(
        second["snapshot-log"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["snapshot-id"].clone())
            .collect::<Vec<_>>(),
        [id(0), id(1)]
    );
    assert_eq!(
        second["metadata-log"],
        serde_json::json!([{
            "metadata-file": objects.join(&snapshots[0].metadata.0).display().to_string(),
            "timestamp-ms": first["last-updated-ms"],
        }])
    );
    assert_eq!(second["schemas"], first["schemas"]);
    assert_eq!(third["last-sequence-number"], 3);
    assert_eq!(third["metadata-log"].as_array().unwrap().len(), 2);
    assert_eq!(third["schemas"].as_array().unwrap().len(), 2);
    assert_eq!(third["current-schema-id"], 1);
    assert_eq!(third["last-column-id"], first["last-column-id"]);
    let ids = |m: &serde_json::Value, schema: usize| -> Vec<(String, i64)> {
        m["schemas"][schema]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                (
                    f["name"].as_str().unwrap().to_string(),
                    f["id"].as_i64().unwrap(),
                )
            })
            .collect()
    };
    let earlier = ids(&first, 0);
    for (name, field) in ids(&third, 1) {
        assert!(
            earlier.contains(&(name.clone(), field)),
            "{name} keeps its field id"
        );
    }

    let db = duckdb();
    let latest_metadata = objects.join(&snapshots[2].metadata.0);
    for (snapshot, table) in [
        (None, &narrow),
        (Some(id(2)), &narrow),
        (Some(id(1)), &fewer),
        (Some(id(0)), &full),
    ] {
        let batches = scan_at(&db, &latest_metadata, snapshot);
        assert_eq!(
            by_id(canonical_rows(table, &batches)),
            by_id(expected_rows(table)),
            "snapshot {snapshot:?}"
        );
    }
}

#[tokio::test]
async fn previous_metadata_of_another_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = table("SEMI_STRUCTURED");
    let copy = stage(&store, &table, 1).await;
    let other = destination(&root.join("store"), "OTHER");
    let theirs = write_snapshot(
        &store,
        &copy,
        &Layout::default(),
        &other,
        &root,
        None,
        Resources::default(),
    )
    .await
    .unwrap();
    let dest = destination(&root.join("store"), &table.name);
    let err = write_snapshot(
        &store,
        &copy,
        &Layout::default(),
        &dest,
        &root,
        Some(&theirs.metadata),
        Resources::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, superheavy_mirror::Error::PreviousMetadata(_)),
        "{err}"
    );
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

#[tokio::test]
async fn the_advertised_sort_order_stops_before_the_first_floating_point_key() {
    let table = eligible(&table("TYPE_MATRIX"));
    for (sort_by, advertised) in [
        (&["F", "ID"][..], &[][..]),
        (&["D", "F", "ID"][..], &["D"][..]),
        (&["D", "ID"][..], &["D", "ID"][..]),
    ] {
        let (dir, snapshot) = mirror(&table, sort_by, 1).await;
        let root = dir.path().canonicalize().unwrap();
        let metadata: serde_json::Value = serde_json::from_slice(
            &std::fs::read(root.join("store/objects").join(&snapshot.metadata.0)).unwrap(),
        )
        .unwrap();
        let fields = metadata["schemas"][0]["fields"].as_array().unwrap();
        let id = |name: &str| fields.iter().find(|f| f["name"] == name).unwrap()["id"].clone();
        let default = metadata["default-sort-order-id"].clone();
        let order = metadata["sort-orders"]
            .as_array()
            .unwrap()
            .iter()
            .find(|o| o["order-id"] == default)
            .unwrap();
        let sources: Vec<serde_json::Value> = order["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["source-id"].clone())
            .collect();
        assert_eq!(
            sources,
            advertised.iter().map(|n| id(n)).collect::<Vec<_>>(),
            "{sort_by:?}"
        );
        if advertised.is_empty() {
            assert_eq!(default, 0, "{sort_by:?}");
        }
    }
}

fn extreme_matrix(low: &str, high: &str) -> (Vec<MirrorColumn>, RecordBatch) {
    use arrow_array::{
        ArrayRef, BinaryArray, Date32Array, Decimal128Array, Float64Array, StringArray,
    };
    use arrow_schema::{Field, Schema};
    let dec = |values: [Option<i128>; 4], p: u8, s: i8| -> ArrayRef {
        std::sync::Arc::new(
            values
                .into_iter()
                .collect::<Decimal128Array>()
                .with_precision_and_scale(p, s)
                .unwrap(),
        )
    };
    let nines = 10_i128.pow(38) - 1;
    let day = |y, m, d| {
        i32::try_from(days_from_civil(superheavy_testdata::Date {
            year: y,
            month: m,
            day: d,
        }))
        .unwrap()
    };
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    let mut columns = Vec::new();
    let mut push = |name: &str, ty: MirrorType, array: ArrayRef| {
        fields.push(Field::new(name, array.data_type().clone(), true));
        arrays.push(array);
        columns.push(MirrorColumn {
            name: Ident(name.into()),
            mirror_type: ty,
            source: None,
        });
    };
    let decimal = |precision, scale| MirrorType::Decimal { precision, scale };
    push(
        "I",
        decimal(10, 0),
        dec([Some(1), Some(2), Some(3), Some(4)], 10, 0),
    );
    push(
        low,
        decimal(38, 0),
        dec([Some(11), Some(12), Some(13), None], 38, 0),
    );
    push(
        high,
        decimal(38, 0),
        dec([Some(23), Some(24), Some(25), None], 38, 0),
    );
    push(
        "D",
        decimal(38, 18),
        dec([Some(nines), Some(-nines), Some(0), None], 38, 18),
    );
    push(
        "F",
        MirrorType::Double,
        std::sync::Arc::new(Float64Array::from(vec![
            Some(f64::NAN),
            Some(-0.0),
            Some(0.0),
            None,
        ])),
    );
    push(
        "B",
        MirrorType::Binary,
        std::sync::Arc::new(BinaryArray::from(vec![
            Some(&[0x00, 0x80, 0xff][..]),
            Some(&[][..]),
            None,
            None,
        ])),
    );
    push(
        "S",
        MirrorType::String,
        std::sync::Arc::new(StringArray::from(vec![
            Some("a  "),
            Some("\u{3042}\u{301}\u{1fae0}"),
            None,
            None,
        ])),
    );
    push(
        "DAY",
        MirrorType::Date,
        std::sync::Arc::new(Date32Array::from(vec![
            Some(day(1500, 3, 1)),
            Some(day(9999, 12, 31)),
            None,
            None,
        ])),
    );
    push(
        "TM",
        MirrorType::Time,
        dec([Some(86_399_999_999_000), Some(1_000), None, None], 38, 0),
    );
    push(
        "N",
        MirrorType::Timestamp,
        dec(
            [
                Some(-876_544_000),
                Some(-62_135_596_799_999_999_000),
                None,
                None,
            ],
            38,
            0,
        ),
    );
    push(
        "L",
        MirrorType::TimestampUtc,
        dec(
            [Some(1_000), Some(-2_208_977_754_876_544_000), None, None],
            38,
            0,
        ),
    );
    push(
        "Z",
        MirrorType::TimestampUtc,
        dec(
            [
                Some(1_767_335_645_123_456_000),
                Some(1_767_302_345_123_456_000),
                None,
                None,
            ],
            38,
            0,
        ),
    );
    push(
        "Z$offset",
        MirrorType::OffsetMinutes {
            of: Ident("Z".into()),
        },
        dec([Some(-210), Some(345), None, None], 38, 0),
    );
    let batch = RecordBatch::try_new(std::sync::Arc::new(Schema::new(fields)), arrays).unwrap();
    (columns, batch)
}

#[tokio::test]
async fn extreme_values_survive_and_an_emptied_table_is_the_next_snapshot() {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Decimal128Type, Int32Type, Time64MicrosecondType, TimestampMicrosecondType,
    };
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let (columns, batch) = extreme_matrix("a", "A");
    let copy = copy_of(&store, columns, 4, vec![put_staged(&store, &batch).await]).await;
    let dest = destination(&root.join("store"), "CASE_DISTINCT");
    let err = write_snapshot(
        &store,
        &copy,
        &Layout::default(),
        &dest,
        &root,
        None,
        Resources::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, superheavy_mirror::Error::CaseCollision(..)),
        "{err}"
    );

    let (columns, batch) = extreme_matrix("A_LOW", "A_UPPER");
    let copy = copy_of(&store, columns, 4, vec![put_staged(&store, &batch).await]).await;
    let dest = destination(&root.join("store"), "TYPE_MATRIX");
    let layout = Layout {
        sort_by: vec![Ident("I".into())],
        index_on: vec![Ident("I".into())],
    };
    let first = write_snapshot(
        &store,
        &copy,
        &layout,
        &dest,
        &root,
        None,
        Resources::default(),
    )
    .await
    .unwrap();
    let installed = build_local_copy(
        &store,
        &first,
        &layout,
        &root.join("local"),
        &root,
        Resources::default(),
        async { || true },
    )
    .await
    .unwrap();
    assert_eq!(installed.snapshot, first.mirror.snapshot);
    let mut empty = copy.clone();
    empty.rows = 0;
    empty.bytes = 0;
    empty.files.clear();
    let second = write_snapshot(
        &store,
        &empty,
        &layout,
        &dest,
        &root,
        Some(&first.metadata),
        Resources::default(),
    )
    .await
    .unwrap();

    let objects = root.join("store/objects");
    let read = |s: &Snapshot| -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(objects.join(&s.metadata.0)).unwrap()).unwrap()
    };
    let (m1, m2) = (read(&first), read(&second));
    assert_eq!(m1["table-uuid"], m2["table-uuid"]);
    assert_eq!(m2["last-sequence-number"], 2);
    assert_eq!(m2["snapshots"][1]["summary"]["total-records"], "0");
    assert_eq!(m2["snapshots"][1]["summary"]["deleted-records"], "4");

    let db = duckdb();
    let latest = objects.join(&second.metadata.0);
    let rows = |snapshot| {
        scan_at(&db, &latest, snapshot)
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>()
    };
    assert_eq!(rows(None), 0);
    assert_eq!(rows(Some(first.mirror.snapshot.0)), 4);

    let batches = scan_at(&db, &latest, Some(first.mirror.snapshot.0));
    let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
    let column = |name: &str| batch.column_by_name(name).unwrap();
    let decimals = |name: &str| -> Vec<Option<i128>> {
        column(name)
            .as_primitive::<Decimal128Type>()
            .iter()
            .collect()
    };
    let micros = |name: &str| -> Vec<Option<i64>> {
        match column(name).data_type() {
            arrow_schema::DataType::Time64(_) => column(name)
                .as_primitive::<Time64MicrosecondType>()
                .iter()
                .collect(),
            _ => column(name)
                .as_primitive::<TimestampMicrosecondType>()
                .iter()
                .collect(),
        }
    };
    let nines = 10_i128.pow(38) - 1;
    assert_eq!(decimals("I"), [Some(1), Some(2), Some(3), Some(4)]);
    assert_eq!(decimals("D"), [Some(nines), Some(-nines), Some(0), None]);
    assert_eq!(micros("TM"), [Some(86_399_999_999), Some(1), None, None]);
    assert_eq!(
        micros("N"),
        [Some(-876_544), Some(-62_135_596_799_999_999), None, None]
    );
    assert_eq!(
        micros("L"),
        [Some(1), Some(-2_208_977_754_876_544), None, None]
    );
    assert_eq!(
        micros("Z"),
        [
            Some(1_767_335_645_123_456),
            Some(1_767_302_345_123_456),
            None,
            None
        ]
    );
    assert_eq!(
        column("Z$offset")
            .as_primitive::<Int32Type>()
            .iter()
            .collect::<Vec<_>>(),
        [Some(-210), Some(345), None, None]
    );
    let floats: Vec<Option<u64>> = column("F")
        .as_primitive::<arrow_array::types::Float64Type>()
        .iter()
        .map(|f| f.map(f64::to_bits))
        .collect();
    assert!(f64::from_bits(floats[0].unwrap()).is_nan());
    assert_eq!(
        floats[1..],
        [Some((-0.0_f64).to_bits()), Some(0.0_f64.to_bits()), None]
    );
}

fn avro(path: &std::path::Path) -> Vec<apache_avro::types::Value> {
    apache_avro::Reader::new(std::fs::read(path).unwrap().as_slice())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn get<'a>(record: &'a apache_avro::types::Value, name: &str) -> &'a apache_avro::types::Value {
    use apache_avro::types::Value;
    let Value::Record(fields) = record else {
        panic!("{record:?} is not a record")
    };
    match &fields.iter().find(|(n, _)| n == name).unwrap().1 {
        Value::Union(_, inner) => inner,
        value => value,
    }
}

fn long(value: &apache_avro::types::Value) -> Option<i64> {
    match value {
        apache_avro::types::Value::Long(n) => Some(*n),
        apache_avro::types::Value::Int(n) => Some(i64::from(*n)),
        _ => None,
    }
}

#[tokio::test]
async fn each_overwrite_marks_every_file_of_the_previous_snapshot_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let objects = root.join("store/objects");
    let full = eligible(&table("TYPE_MATRIX"));
    let mut fewer = full.clone();
    fewer.rows.retain(|r| {
        r[0].canonical_text()
            .is_some_and(|id| id.parse::<u32>().unwrap() % 3 == 0)
    });
    let mut empty = full.clone();
    empty.rows.clear();
    let dest = destination(&root.join("store"), &full.name);
    let layout = Layout {
        sort_by: vec![Ident("ID".into())],
        index_on: Vec::new(),
    };
    let mut snapshots: Vec<Snapshot> = Vec::new();
    for (table, parts) in [(&full, 3), (&fewer, 2), (&empty, 1)] {
        let copy = stage(&store, table, parts).await;
        let previous = snapshots.last().map(|s| &s.metadata);
        snapshots.push(
            write_snapshot(
                &store,
                &copy,
                &layout,
                &dest,
                &root,
                previous,
                Resources::default(),
            )
            .await
            .unwrap(),
        );
    }
    assert!(!snapshots[0].files.is_empty() && !snapshots[1].files.is_empty());
    assert!(snapshots[2].files.is_empty());
    let described = |files: &[superheavy_mirror::DataFile]| -> Vec<(String, i64)> {
        let mut described: Vec<_> = files
            .iter()
            .map(|f| {
                (
                    objects.join(&f.path.0).display().to_string(),
                    i64::try_from(f.rows).unwrap(),
                )
            })
            .collect();
        described.sort();
        described
    };
    for i in 1..snapshots.len() {
        let metadata: serde_json::Value =
            serde_json::from_slice(&std::fs::read(objects.join(&snapshots[i].metadata.0)).unwrap())
                .unwrap();
        let id = snapshots[i].mirror.snapshot.0;
        let sequence = i64::try_from(i).unwrap() + 1;
        let snapshot = metadata["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["snapshot-id"] == id)
            .unwrap();
        let list = avro(std::path::Path::new(
            snapshot["manifest-list"].as_str().unwrap(),
        ));
        let mut added = Vec::new();
        let mut deleted = Vec::new();
        let mut counted = [0i64; 4];
        for manifest in &list {
            assert_eq!(long(get(manifest, "added_snapshot_id")), Some(id));
            assert_eq!(long(get(manifest, "sequence_number")), Some(sequence));
            for (slot, name) in [
                "added_files_count",
                "deleted_files_count",
                "added_rows_count",
                "deleted_rows_count",
            ]
            .into_iter()
            .enumerate()
            {
                counted[slot] += long(get(manifest, name)).unwrap();
            }
            assert_eq!(long(get(manifest, "existing_files_count")), Some(0));
            let apache_avro::types::Value::String(path) = get(manifest, "manifest_path") else {
                panic!("manifest path")
            };
            for entry in avro(std::path::Path::new(path)) {
                let file = get(&entry, "data_file");
                let apache_avro::types::Value::String(file_path) = get(file, "file_path") else {
                    panic!("file path")
                };
                let described = (file_path.clone(), long(get(file, "record_count")).unwrap());
                match get(&entry, "status") {
                    apache_avro::types::Value::Int(1) => added.push(described),
                    apache_avro::types::Value::Int(2) => {
                        assert_eq!(long(get(&entry, "snapshot_id")), Some(id));
                        assert_eq!(long(get(&entry, "sequence_number")), Some(sequence - 1));
                        assert_eq!(
                            long(get(&entry, "file_sequence_number")),
                            Some(sequence - 1)
                        );
                        deleted.push(described);
                    }
                    other => panic!("unexpected status {other:?}"),
                }
            }
        }
        added.sort();
        deleted.sort();
        let previous = described(&snapshots[i - 1].files);
        let current = described(&snapshots[i].files);
        assert_eq!(deleted, previous, "snapshot {i} removes every earlier file");
        assert_eq!(added, current, "snapshot {i} adds its own files");
        let rows = |files: &[(String, i64)]| files.iter().map(|f| f.1).sum::<i64>();
        let files = |files: &[(String, i64)]| i64::try_from(files.len()).unwrap();
        assert_eq!(
            counted,
            [
                files(&current),
                files(&previous),
                rows(&current),
                rows(&previous)
            ]
        );
        let summary = &snapshot["summary"];
        assert_eq!(summary["operation"], "overwrite");
        assert_eq!(summary["deleted-data-files"], files(&previous).to_string());
        assert_eq!(summary["deleted-records"], rows(&previous).to_string());
    }
}
