use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use duckdb::{AccessMode, Config, Connection};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use superheavy_core::{
    IcebergLocation, Ident, MirrorColumn, MirrorType, ObjectPath, ObjectStore, PutMode, SourceId,
    SourceInstant, SourceVersion, StagedCopy, TableRef,
};
use superheavy_mirror::{
    Destination, Error, Layout, Resources, Snapshot, build_local_copy, local_copy, write_snapshot,
};
use superheavy_store::DirectoryStore;

const RESOURCES: Resources = Resources {
    threads: 2,
    memory_limit_bytes: 1 << 30,
};

struct Mirrored {
    _dir: tempfile::TempDir,
    root: PathBuf,
    snapshot: Snapshot,
    local: PathBuf,
}

impl Mirrored {
    fn object(&self, path: &ObjectPath) -> String {
        self.root
            .join("store/objects")
            .join(&path.0)
            .display()
            .to_string()
    }

    fn iceberg(&self) -> String {
        format!("iceberg_scan('{}')", self.object(&self.snapshot.metadata))
    }

    fn parquet(&self) -> String {
        let files: Vec<String> = self
            .snapshot
            .files
            .iter()
            .map(|f| format!("'{}'", self.object(&f.path)))
            .collect();
        format!("read_parquet([{}])", files.join(", "))
    }

    fn local_db(&self) -> Connection {
        read_only(&self.local).unwrap()
    }

    fn arrow(&self) -> Vec<RecordBatch> {
        self.snapshot
            .files
            .iter()
            .flat_map(|f| {
                let bytes = bytes::Bytes::from(std::fs::read(self.object(&f.path)).unwrap());
                ParquetRecordBatchReaderBuilder::try_new(bytes)
                    .unwrap()
                    .build()
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
            .collect()
    }
}

fn read_only(path: &Path) -> duckdb::Result<Connection> {
    Connection::open_with_flags(path, Config::default().access_mode(AccessMode::ReadOnly)?)
}

fn col(name: &str, mirror_type: MirrorType) -> MirrorColumn {
    MirrorColumn {
        name: Ident(name.into()),
        mirror_type,
        source: None,
    }
}

fn id_col() -> MirrorColumn {
    col(
        "ID",
        MirrorType::Decimal {
            precision: 38,
            scale: 0,
        },
    )
}

fn dec(precision: u8, scale: i8, values: &[Option<i128>]) -> ArrayRef {
    Arc::new(
        values
            .iter()
            .copied()
            .collect::<Decimal128Array>()
            .with_precision_and_scale(precision, scale)
            .unwrap(),
    )
}

fn ids(n: usize) -> ArrayRef {
    let ids: Vec<Option<i128>> = (1..=n).map(|i| Some(i128::try_from(i).unwrap())).collect();
    dec(38, 0, &ids)
}

fn layout(sort_by: &[&str], index_on: &[&str]) -> Layout {
    let idents = |names: &[&str]| names.iter().map(|s| Ident((*s).into())).collect();
    Layout {
        sort_by: idents(sort_by),
        index_on: idents(index_on),
    }
}

fn destination(root: &Path) -> Destination {
    let objects = ObjectPath("mirror/T".into());
    Destination {
        table: TableRef {
            source: SourceId("test".into()),
            path: vec![Ident("T".into())],
        },
        location: IcebergLocation(format!("{}/store/objects/{}", root.display(), objects.0)),
        root: objects,
    }
}

fn staged_copy(
    columns: Vec<MirrorColumn>,
    rows: u64,
    bytes: u64,
    files: Vec<ObjectPath>,
) -> StagedCopy {
    StagedCopy {
        equal_at_read: true,
        withheld: Default::default(),
        lost_since: None,
        read_at: SourceInstant(1),
        before: SourceVersion::new(vec![1]),
        before_at: SourceInstant(1),
        after: SourceVersion::new(vec![1]),
        after_at: SourceInstant(2),
        columns,
        rows,
        bytes,
        files,
    }
}

fn parquet_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    out
}

async fn mirror(
    columns: Vec<(MirrorColumn, ArrayRef)>,
    files: usize,
    sort_by: &[&str],
    index_on: &[&str],
) -> Result<Mirrored, Error> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(c, a)| Field::new(c.name.0.clone(), a.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new(schema, columns.iter().map(|(_, a)| a.clone()).collect()).unwrap();
    let rows = batch.num_rows();
    let chunk = rows.div_ceil(files).max(1);
    let mut paths = Vec::new();
    let mut bytes = 0;
    for (i, offset) in (0..rows.max(1)).step_by(chunk).enumerate() {
        let out = parquet_bytes(&batch.slice(offset, chunk.min(rows - offset)));
        bytes += u64::try_from(out.len()).unwrap();
        let path = ObjectPath(format!("staging/{i}.parquet"));
        store.put(&path, out, PutMode::Create).await.unwrap();
        paths.push(path);
    }
    let copy = staged_copy(
        columns.into_iter().map(|(c, _)| c).collect(),
        u64::try_from(rows).unwrap(),
        bytes,
        paths,
    );
    let layout = layout(sort_by, index_on);
    let snapshot = write_snapshot(
        &store,
        &copy,
        &layout,
        &destination(&root),
        &root,
        None,
        RESOURCES,
    )
    .await?;
    let local = build_local_copy(
        &store,
        &snapshot,
        &layout,
        &root.join("local"),
        &root,
        RESOURCES,
        async { || true },
    )
    .await?
    .path;
    Ok(Mirrored {
        _dir: dir,
        root,
        snapshot,
        local,
    })
}

fn iceberg_db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("INSTALL iceberg; LOAD iceberg;").unwrap();
    db
}

fn count(db: &Connection, from: &str, filter: &str) -> i64 {
    db.query_row(
        &format!("SELECT count(*) FROM {from} WHERE {filter}"),
        [],
        |r| r.get(0),
    )
    .unwrap_or_else(|e| panic!("{from} WHERE {filter}: {e}"))
}

fn text(db: &Connection, sql: &str) -> Vec<Option<String>> {
    db.prepare(sql)
        .unwrap()
        .query_map([], |r| r.get::<_, Option<String>>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn compare(m: &Mirrored, cases: &[(&str, i64)]) -> Vec<String> {
    let ice = iceberg_db();
    let local = m.local_db();
    let mut bad = Vec::new();
    for (filter, expected) in cases {
        for (name, db, from) in [
            ("iceberg_scan", &ice, m.iceberg()),
            ("read_parquet", &ice, m.parquet()),
            ("local", &local, "\"T\"".to_string()),
        ] {
            let got = count(db, &from, filter);
            if got != *expected {
                bad.push(format!(
                    "{name}: WHERE {filter} -> {got}, expected {expected}"
                ));
            }
        }
    }
    bad
}

#[tokio::test]
async fn case_variant_column_names_are_refused() {
    let result = mirror(
        vec![
            (id_col(), ids(2)),
            (
                col("a", MirrorType::String),
                Arc::new(StringArray::from(vec!["lower1", "lower2"])),
            ),
            (
                col("A", MirrorType::String),
                Arc::new(StringArray::from(vec!["UPPER1", "UPPER2"])),
            ),
        ],
        1,
        &["ID"],
        &[],
    )
    .await;
    assert!(
        matches!(&result, Err(Error::CaseCollision(a, b)) if a.0 == "a" && b.0 == "A"),
        "{:?}",
        result.err()
    );
}

#[tokio::test]
async fn nan_and_signed_zero_rows_survive_filters() {
    let d: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(1.0),
        Some(2.0),
        Some(f64::NAN),
        Some(-0.0),
        Some(0.0),
        None,
    ]));
    let m = mirror(
        vec![(id_col(), ids(6)), (col("D", MirrorType::Double), d)],
        1,
        &["ID"],
        &["D"],
    )
    .await
    .unwrap();
    let bad = compare(
        &m,
        &[
            ("D > 5", 1),
            ("D > 2", 1),
            ("D >= 2", 2),
            ("D = 'NaN'::DOUBLE", 1),
            ("D = 0", 2),
            ("D = -0.0::DOUBLE", 2),
            ("D < 0", 0),
            ("D IS NULL", 1),
            ("D <> 1", 4),
        ],
    );
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn nan_in_one_row_group_of_many() {
    let n = 300_000;
    let mut v: Vec<Option<f64>> = (0..n).map(|i| Some(f64::from(i % 1000))).collect();
    v[usize::try_from(n - 1).unwrap()] = Some(f64::NAN);
    let m = mirror(
        vec![
            (id_col(), ids(v.len())),
            (
                col("D", MirrorType::Double),
                Arc::new(Float64Array::from(v)),
            ),
        ],
        2,
        &["ID"],
        &["D"],
    )
    .await
    .unwrap();
    let bad = compare(
        &m,
        &[("D > 5000", 1), ("D = 'NaN'::DOUBLE", 1), ("D >= 999", 300)],
    );
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn string_bounds_hold_every_value() {
    let long = "z".repeat(40_000);
    let long_min = "!".repeat(40_000);
    let values = vec![
        Some("a".to_string()),
        Some("é".to_string()),
        Some("日本".to_string()),
        Some(long.clone()),
        Some(long_min.clone()),
        Some("\u{10FFFF}".to_string()),
        None,
    ];
    let m = mirror(
        vec![
            (id_col(), ids(values.len())),
            (
                col("S", MirrorType::String),
                Arc::new(StringArray::from(values.clone())),
            ),
        ],
        1,
        &["ID"],
        &["S"],
    )
    .await
    .unwrap();
    let mut bad = Vec::new();
    let max = values.iter().flatten().max().unwrap().as_bytes();
    let min = values.iter().flatten().min().unwrap().as_bytes();
    for file in &m.snapshot.files {
        let stats = &file.columns[1];
        if stats.upper.as_deref().is_some_and(|u| u < max) {
            bad.push("upper bound below the maximum".to_string());
        }
        if stats.lower.as_deref().is_some_and(|l| l > min) {
            bad.push("lower bound above the minimum".to_string());
        }
    }
    bad.extend(compare(
        &m,
        &[
            (&format!("S = '{long}'"), 1),
            (&format!("S = '{long_min}'"), 1),
            ("S > 'z'", 4),
            ("S = '日本'", 1),
            ("S = chr(1114111)", 1),
            ("S >= 'é'", 3),
        ],
    ));
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn a_long_string_as_the_maximum_stays_inside_the_bounds() {
    let long = format!("{}z", "y".repeat(40_000));
    let values = vec![
        Some("a".to_string()),
        Some("y".repeat(40_000)),
        Some(long.clone()),
    ];
    let m = mirror(
        vec![
            (id_col(), ids(3)),
            (
                col("S", MirrorType::String),
                Arc::new(StringArray::from(values)),
            ),
            (
                col("J", MirrorType::Json),
                Arc::new(StringArray::from(vec!["{}", "[1]", "\"\""])),
            ),
        ],
        1,
        &["ID"],
        &["S"],
    )
    .await
    .unwrap();
    let mut bad = Vec::new();
    if let Some(upper) = &m.snapshot.files[0].columns[1].upper
        && upper.as_slice() < long.as_bytes()
    {
        bad.push(format!(
            "upper bound of {} bytes is below the maximum",
            upper.len()
        ));
    }
    bad.extend(compare(
        &m,
        &[
            (&format!("S = '{long}'"), 1),
            (&format!("S > '{}'", "y".repeat(40_000)), 1),
        ],
    ));
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn nul_and_empty_strings_and_bytes_round_trip() {
    let s = vec![
        Some("a"),
        Some("a\0b"),
        Some("a\0"),
        Some(""),
        None,
        Some("\0"),
    ];
    let b: Vec<Option<&[u8]>> = vec![
        Some(b"a"),
        Some(b"a\0b"),
        Some(b"\\x41"),
        Some(b""),
        None,
        Some(&[0xff, 0x00]),
    ];
    let m = mirror(
        vec![
            (id_col(), ids(6)),
            (col("S", MirrorType::String), Arc::new(StringArray::from(s))),
            (col("B", MirrorType::Binary), Arc::new(BinaryArray::from(b))),
        ],
        2,
        &["S"],
        &["S", "B"],
    )
    .await
    .unwrap();
    let mut bad = compare(
        &m,
        &[
            ("S = 'a'", 1),
            ("S = 'a' || chr(0) || 'b'", 1),
            ("S = 'a' || chr(0)", 1),
            ("S = chr(0)", 1),
            ("S = ''", 1),
            ("S IS NULL", 1),
            ("length(S) = 2", 1),
            ("B = 'a'::BLOB", 1),
            ("B = '\\x5Cx41'::BLOB", 1),
            ("octet_length(B) = 4", 1),
            ("B = '\\xFF\\x00'::BLOB", 1),
            ("B = ''::BLOB", 1),
        ],
    );
    let sql = |from: &str| format!("SELECT hex(S) || '/' || hex(B) FROM {from} ORDER BY ID");
    let want = text(&iceberg_db(), &sql(&m.parquet()));
    let got = text(&m.local_db(), &sql("\"T\""));
    if want != got {
        bad.push(format!("local {got:?} vs parquet {want:?}"));
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn awkward_column_names_keep_their_values_and_field_ids() {
    let names = [
        "it's", "a\"b", "x: 1}", "a.b", "Ünï", "select", " lead", "{'k': 2}", "ID2",
    ];
    let mut columns = vec![(id_col(), ids(2))];
    for n in names {
        columns.push((
            col(n, MirrorType::String),
            Arc::new(StringArray::from(vec![format!("{n}-1"), format!("{n}-2")])) as ArrayRef,
        ));
    }
    let m = mirror(columns, 1, &["ID"], &[]).await.unwrap();
    let batches = m.arrow();
    let mut bad = Vec::new();
    for (i, field) in batches[0].schema().fields().iter().enumerate() {
        let id = field.metadata().get("PARQUET:field_id").cloned();
        if id != Some((i + 1).to_string()) {
            bad.push(format!(
                "{:?} has field id {id:?}, expected {}",
                field.name(),
                i + 1
            ));
        }
        if i > 0 {
            let values = batches[0]
                .column(i)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            if values.value(0) != format!("{}-1", names[i - 1]) || field.name() != names[i - 1] {
                bad.push(format!("{:?} holds {:?}", field.name(), values.value(0)));
            }
        }
    }
    let ice = iceberg_db();
    for n in names {
        let sql = format!(
            "SELECT \"{}\" FROM {} ORDER BY ID",
            n.replace('"', "\"\""),
            m.iceberg()
        );
        let got = ice.prepare(&sql).and_then(|mut s| {
            s.query_map([], |r| r.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()
        });
        match got {
            Ok(v) if v == [format!("{n}-1"), format!("{n}-2")] => {}
            other => bad.push(format!("iceberg_scan {n:?}: {other:?}")),
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn decimal_and_temporal_extremes() {
    let big = 10i128.pow(38) - 1;
    let ns = |s: i128, us: i128| Some(s * 1_000_000_000 + us * 1_000);
    let instants = [
        ns(-62_135_596_800, 0),
        ns(253_402_300_799, 999_999),
        ns(-1, 999_999),
        None,
    ];
    let m = mirror(
        vec![
            (id_col(), ids(4)),
            (
                col(
                    "N",
                    MirrorType::Decimal {
                        precision: 38,
                        scale: 0,
                    },
                ),
                dec(38, 0, &[Some(big), Some(-big), Some(0), Some(-1)]),
            ),
            (
                col(
                    "M",
                    MirrorType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                ),
                dec(10, 2, &[Some(9_999_999_999), Some(-1), Some(0), None]),
            ),
            (col("TS", MirrorType::Timestamp), dec(38, 0, &instants)),
            (col("TZ", MirrorType::TimestampUtc), dec(38, 0, &instants)),
            (
                col("TM", MirrorType::Time),
                dec(38, 0, &[Some(0), ns(86_399, 999_999), Some(1_000), None]),
            ),
        ],
        2,
        &["TS"],
        &["N", "TZ"],
    )
    .await
    .unwrap();
    let mut bad = compare(
        &m,
        &[
            ("N = 99999999999999999999999999999999999999", 1),
            ("N = -99999999999999999999999999999999999999", 1),
            ("N < 0", 2),
            ("N > 0", 1),
            ("M = -0.01", 1),
            ("M = 99999999.99", 1),
            ("TS < TIMESTAMP '1000-01-01'", 1),
            ("TS > TIMESTAMP '9999-12-31 23:59:59.999998'", 1),
            ("TS < TIMESTAMP '1970-01-01'", 2),
            ("epoch_us(TZ) = -62135596800000000", 1),
            ("epoch_us(TZ) = 253402300799999999", 1),
            ("epoch_us(TZ) = -1", 1),
            ("TM = TIME '23:59:59.999999'", 1),
            ("TM = TIME '00:00:00.000001'", 1),
            ("TM < TIME '00:00:00.000001'", 1),
        ],
    );
    let sql = |from: &str| {
        format!("SELECT concat_ws('|', N, M, TS, epoch_us(TZ), TM) FROM {from} ORDER BY ID")
    };
    let want = text(&iceberg_db(), &sql(&m.iceberg()));
    let got = text(&m.local_db(), &sql("\"T\""));
    if want != got {
        bad.push(format!("local {got:?} vs iceberg {want:?}"));
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn narrow_physical_types_prune_correctly() {
    let m = mirror(
        vec![
            (id_col(), ids(8)),
            (
                col(
                    "P",
                    MirrorType::Decimal {
                        precision: 5,
                        scale: 2,
                    },
                ),
                dec(
                    5,
                    2,
                    &[
                        Some(-99999),
                        Some(-1),
                        Some(0),
                        Some(1),
                        Some(99999),
                        None,
                        Some(-128),
                        Some(128),
                    ],
                ),
            ),
            (
                col(
                    "Q",
                    MirrorType::Decimal {
                        precision: 18,
                        scale: 0,
                    },
                ),
                dec(
                    18,
                    0,
                    &[
                        Some(-999_999_999_999_999_999),
                        Some(i128::from(i64::MIN) / 10),
                        Some(0),
                        Some(1),
                        Some(999_999_999_999_999_999),
                        None,
                        Some(-1),
                        Some(2),
                    ],
                ),
            ),
            (
                col("BO", MirrorType::Boolean),
                Arc::new(BooleanArray::from(vec![
                    Some(false),
                    Some(false),
                    None,
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(true),
                ])),
            ),
            (
                col("DT", MirrorType::Date),
                Arc::new(Date32Array::from(vec![
                    Some(-719_162),
                    Some(2_932_896),
                    Some(-1),
                    Some(0),
                    None,
                    Some(1),
                    Some(-100_000),
                    Some(100_000),
                ])),
            ),
            (
                col("TSZ", MirrorType::TimestampUtc),
                dec(38, 0, &[Some(0); 8]),
            ),
            (
                col(
                    "OFF",
                    MirrorType::OffsetMinutes {
                        of: Ident("TSZ".into()),
                    },
                ),
                dec(
                    38,
                    0,
                    &[
                        Some(-840),
                        Some(840),
                        Some(0),
                        Some(-1),
                        None,
                        Some(1),
                        Some(-60),
                        Some(60),
                    ],
                ),
            ),
        ],
        4,
        &["ID"],
        &["P", "DT"],
    )
    .await
    .unwrap();
    let bad = compare(
        &m,
        &[
            ("P = -999.99", 1),
            ("P = 999.99", 1),
            ("P < 0", 3),
            ("P = -1.28", 1),
            ("P = 1.28", 1),
            ("Q = -999999999999999999", 1),
            ("Q < -1", 2),
            ("Q = 999999999999999999", 1),
            ("BO = true", 1),
            ("BO = false", 6),
            ("DT = DATE '0001-01-01'", 1),
            ("DT = DATE '9999-12-31'", 1),
            ("DT < DATE '1970-01-01'", 3),
            ("OFF = -840", 1),
            ("OFF < 0", 3),
        ],
    );
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[tokio::test]
async fn a_cancelled_local_build_leaves_the_retry_whole() {
    let n = 300_000;
    let m = mirror(
        vec![
            (id_col(), ids(n)),
            (
                col("S", MirrorType::String),
                Arc::new(StringArray::from(
                    (0..n).map(|i| format!("value-{i:08}")).collect::<Vec<_>>(),
                )),
            ),
        ],
        4,
        &["ID"],
        &["ID", "S"],
    )
    .await
    .unwrap();
    let store = DirectoryStore::open(&m.root.join("store")).unwrap();
    let layout = layout(&["ID"], &["ID", "S"]);
    let target = m.root.join("retry");
    let first = tokio::time::timeout(
        Duration::from_millis(20),
        build_local_copy(
            &store,
            &m.snapshot,
            &layout,
            &target,
            &m.root,
            RESOURCES,
            async { || true },
        ),
    )
    .await;
    assert!(
        first.is_err(),
        "the first build finished before it was cancelled"
    );
    let second = build_local_copy(
        &store,
        &m.snapshot,
        &layout,
        &target,
        &m.root,
        RESOURCES,
        async { || true },
    )
    .await;
    assert!(
        matches!(&second, Ok(copy) if copy.snapshot == m.snapshot.mirror.snapshot)
            || matches!(second, Err(Error::Superseded(id)) if id == m.snapshot.mirror.snapshot),
        "retry: {second:?}, first: {first:?}"
    );
    let directory = target.join(m.snapshot.table_uuid.to_string());
    let building = || {
        std::fs::read_dir(&directory)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains("building")
            })
            .count()
    };
    for _ in 0..600 {
        if building() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(building(), 0, "a build in progress was left behind");
    let installed = local_copy(&target, m.snapshot.table_uuid).unwrap().unwrap();
    assert_eq!(installed.snapshot, m.snapshot.mirror.snapshot);
    let rows: i64 = read_only(&installed.path)
        .unwrap()
        .query_row("SELECT count(*) FROM \"T\"", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, i64::try_from(n).unwrap());
}

#[tokio::test]
async fn utc_timestamps_are_stored_as_utc_micros() {
    let m = mirror(
        vec![
            (id_col(), ids(2)),
            (
                col("TZ", MirrorType::TimestampUtc),
                dec(38, 0, &[Some(0), Some(1_700_000_000_000_000_000)]),
            ),
        ],
        1,
        &["ID"],
        &[],
    )
    .await
    .unwrap();
    let batch = &m.arrow()[0];
    let tz = batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let stored: Vec<i64> = (0..tz.len()).map(|i| tz.value(i)).collect();
    let local: Vec<i64> = m
        .local_db()
        .prepare("SELECT epoch_us(TZ) FROM \"T\" ORDER BY ID")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(stored, [0, 1_700_000_000_000_000], "{:?}", tz.data_type());
    assert_eq!(local, [0, 1_700_000_000_000_000]);
}

#[tokio::test]
async fn a_staged_list_naming_a_file_twice_fails() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "ID",
            DataType::Decimal128(38, 0),
            true,
        )])),
        vec![ids(5)],
    )
    .unwrap();
    let out = parquet_bytes(&batch);
    let file = ObjectPath("staging/0.parquet".into());
    let size = u64::try_from(out.len()).unwrap();
    store.put(&file, out, PutMode::Create).await.unwrap();
    for rows in [5, 10] {
        let copy = staged_copy(vec![id_col()], rows, size, vec![file.clone(), file.clone()]);
        let result = write_snapshot(
            &store,
            &copy,
            &Layout::default(),
            &destination(&root),
            &root,
            None,
            RESOURCES,
        )
        .await;
        assert!(
            matches!(result, Err(Error::ByteCount { reported, found }) if reported == size && found == 2 * size),
            "rows {rows}: {:?}",
            result.map(|s| s.files.iter().map(|f| f.rows).sum::<u64>())
        );
    }
    assert!(
        store
            .list(&ObjectPath("mirror/T".into()))
            .await
            .unwrap()
            .is_empty()
    );
}
