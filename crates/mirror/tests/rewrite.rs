mod common;

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Decimal128Type};
use arrow_array::{Decimal128Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use common::*;
use parquet::basic::{
    ConvertedType, IntType, LogicalType, TimeType, TimeUnit, TimestampType, Type as PhysicalType,
};
use parquet::file::metadata::ParquetMetaDataReader;
use superheavy_core::{Ident, MirrorColumn, MirrorType, ObjectPath, ObjectStore};
use superheavy_mirror::{Error, Layout, Resources, write_snapshot};
use superheavy_store::DirectoryStore;

fn layout(sort_by: &[&str]) -> Layout {
    Layout {
        sort_by: sort_by.iter().map(|s| Ident((*s).into())).collect(),
        index_on: Vec::new(),
    }
}

fn resources() -> Resources {
    Resources {
        threads: 2,
        memory_limit_bytes: 1 << 30,
    }
}

#[tokio::test]
async fn type_matrix_rewrites_to_the_generator_rows_sorted_with_declared_types() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = eligible(&table("TYPE_MATRIX"));
    let copy = stage(&store, &table, 3).await;
    let dest = destination(&root.join("store"), "TYPE_MATRIX");
    let files = write_snapshot(
        &store,
        &copy,
        &layout(&["D", "ID"]),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap()
    .files;

    assert!(!files.is_empty());
    assert_eq!(files.iter().map(|f| f.rows).sum::<u64>(), copy.rows);
    let mut batches = Vec::new();
    for file in &files {
        assert!(file.path.0.starts_with("mirror/TYPE_MATRIX/data/"));
        batches.extend(read_parquet(&store, &file.path).await);
    }
    assert_eq!(
        by_id(canonical_rows(&table, &batches)),
        by_id(expected_rows(&table))
    );

    let keys: Vec<(Option<i32>, i128)> = batches
        .iter()
        .flat_map(|b| {
            let d = b
                .column_by_name("D")
                .unwrap()
                .as_primitive::<Date32Type>()
                .clone();
            let id = b
                .column_by_name("ID")
                .unwrap()
                .as_primitive::<Decimal128Type>()
                .clone();
            (0..b.num_rows())
                .map(move |i| ((!d.is_null(i)).then(|| d.value(i)), id.value(i)))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        keys.windows(2).all(|w| w[0] <= w[1]),
        "data files are sorted by D nulls first, then ID"
    );
    assert!(keys[0].0.is_none());

    let all_null = canonical_rows(&table, &batches)
        .into_iter()
        .find(|r| r[0].as_deref() == Some("0"))
        .unwrap();
    assert!(
        all_null[1..].iter().all(Option::is_none),
        "the all-NULL row survives"
    );

    let columns = mirror_columns(&table);
    for file in &files {
        let bytes = store.get(&file.path).await.unwrap().bytes;
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .unwrap();
        let schema = metadata.file_metadata().schema_descr();
        assert_eq!(schema.num_columns(), columns.len());
        for (i, column) in columns.iter().enumerate() {
            let descr = schema.column(i);
            assert_eq!(descr.name(), column.name.0);
            assert_eq!(
                descr.self_type().get_basic_info().id(),
                i32::try_from(i + 1).unwrap()
            );
            let (physical, logical) = (descr.physical_type(), descr.logical_type_ref().cloned());
            let converted = descr.converted_type();
            let declared = |expected: LogicalType, legacy: ConvertedType| {
                assert!(
                    logical.as_ref() == Some(&expected)
                        || (logical.is_none() && converted == legacy),
                    "{}: {physical:?} {logical:?} {converted:?}",
                    column.name.0
                );
            };
            match &column.mirror_type {
                MirrorType::Decimal { precision, scale } => {
                    declared(
                        LogicalType::decimal(i32::from(*scale), i32::from(*precision)),
                        ConvertedType::DECIMAL,
                    );
                    assert_eq!(
                        (descr.type_precision(), descr.type_scale()),
                        (i32::from(*precision), i32::from(*scale))
                    );
                }
                MirrorType::Double => assert_eq!((physical, logical), (PhysicalType::DOUBLE, None)),
                MirrorType::String | MirrorType::Json => {
                    assert_eq!(physical, PhysicalType::BYTE_ARRAY);
                    declared(LogicalType::String, ConvertedType::UTF8);
                }
                MirrorType::Binary => {
                    assert_eq!(
                        (physical, logical, converted),
                        (PhysicalType::BYTE_ARRAY, None, ConvertedType::NONE)
                    );
                }
                MirrorType::Boolean => {
                    assert_eq!((physical, logical), (PhysicalType::BOOLEAN, None))
                }
                MirrorType::Date => declared(LogicalType::Date, ConvertedType::DATE),
                MirrorType::Time => assert_eq!(
                    logical,
                    Some(LogicalType::Time(TimeType {
                        is_adjusted_to_u_t_c: false,
                        unit: TimeUnit::MICROS
                    })),
                    "{}",
                    column.name.0
                ),
                MirrorType::Timestamp | MirrorType::TimestampUtc => assert_eq!(
                    logical,
                    Some(LogicalType::Timestamp(TimestampType {
                        is_adjusted_to_u_t_c: column.mirror_type == MirrorType::TimestampUtc,
                        unit: TimeUnit::MICROS
                    })),
                    "{}",
                    column.name.0
                ),
                MirrorType::OffsetMinutes { .. } => {
                    assert_eq!(physical, PhysicalType::INT32);
                    assert!(
                        logical.is_none()
                            || logical
                                == Some(LogicalType::Integer(IntType {
                                    bit_width: 32,
                                    is_signed: true
                                })),
                        "{}",
                        column.name.0
                    );
                }
            }
            for group in metadata.row_groups() {
                let stats = group
                    .column(i)
                    .statistics()
                    .unwrap_or_else(|| panic!("{} has statistics", column.name.0));
                assert!(stats.null_count_opt().is_some(), "{}", column.name.0);
                if column.mirror_type != MirrorType::Double {
                    assert!(
                        stats.min_bytes_opt().is_some() && stats.max_bytes_opt().is_some(),
                        "{}",
                        column.name.0
                    );
                }
            }
        }
        assert_eq!(file.columns.len(), columns.len());
        for (stats, column) in file.columns.iter().zip(&columns) {
            assert_eq!(stats.values, file.rows);
            assert!(stats.nulls.is_some());
            if column.mirror_type != MirrorType::Double {
                assert!(stats.lower.is_some(), "{} has a lower bound", column.name.0);
            }
        }
    }
}

#[tokio::test]
async fn semi_structured_json_stays_text() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = table("SEMI_STRUCTURED");
    let copy = stage(&store, &table, 1).await;
    let dest = destination(&root.join("store"), "SEMI_STRUCTURED");
    let files = write_snapshot(
        &store,
        &copy,
        &layout(&["ID"]),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap()
    .files;
    let mut batches = Vec::new();
    for file in &files {
        batches.extend(read_parquet(&store, &file.path).await);
    }
    assert_eq!(canonical_rows(&table, &batches), expected_rows(&table));
}

#[tokio::test]
async fn sub_microsecond_values_fail_and_upload_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let full = table("TYPE_MATRIX");
    for name in ["T9", "NTZ9", "LTZ9", "TZ9"] {
        let i = full.columns.iter().position(|c| c.name == name).unwrap();
        let table = project(&full, &[0, i]);
        let copy = stage(&store, &table, 1).await;
        let dest = destination(&root.join("store"), name);
        let err = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(matches!(err, Error::DuckDb(_)), "{text}");
        assert!(text.contains(&format!("column {name} holds")), "{text}");
        assert!(text.contains("not a whole microsecond"), "{text}");
        assert!(store.list(&dest.root).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_decimal_staged_with_another_scale_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let staged = Decimal128Array::from(vec![Some(1_000), Some(1_005)])
        .with_precision_and_scale(38, 3)
        .unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "N",
            DataType::Decimal128(38, 3),
            true,
        )])),
        vec![Arc::new(staged)],
    )
    .unwrap();
    let path = put_staged(&store, &batch).await;
    let copy = copy_of(
        &store,
        vec![MirrorColumn {
            name: Ident("N".into()),
            mirror_type: MirrorType::Decimal {
                precision: 10,
                scale: 2,
            },
            source: None,
        }],
        2,
        vec![path],
    )
    .await;
    let dest = destination(&root.join("store"), "N");
    let err = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::StagedType { column, found, expected, .. }
            if column.0 == "N" && found == "DECIMAL(38,3)" && expected == "DECIMAL(10,2)"),
        "{err}"
    );
    assert!(store.list(&dest.root).await.unwrap().is_empty());
}

#[tokio::test]
async fn empty_copies_write_no_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let mut table = eligible(&table("TYPE_MATRIX"));
    table.rows.clear();
    let dest = destination(&root.join("store"), "EMPTY");
    let mut copy = stage(&store, &table, 1).await;
    assert_eq!(copy.files.len(), 0);
    assert!(
        write_snapshot(
            &store,
            &copy,
            &layout(&["ID"]),
            &dest,
            &root,
            None,
            resources()
        )
        .await
        .unwrap()
        .files
        .is_empty()
    );

    let file = put_staged(&store, &staged_batch(&table, &[])).await;
    copy.bytes = u64::try_from(store.get(&file).await.unwrap().bytes.len()).unwrap();
    copy.files = vec![file];
    assert!(
        write_snapshot(
            &store,
            &copy,
            &layout(&["ID"]),
            &dest,
            &root,
            None,
            resources()
        )
        .await
        .unwrap()
        .files
        .is_empty()
    );
    let data = ObjectPath(format!("{}/data/", dest.root.0));
    assert!(store.list(&data).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_row_count_other_than_the_source_reports_fails() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let table = table("SEMI_STRUCTURED");
    let mut copy = stage(&store, &table, 2).await;
    let dropped = copy.files.pop().unwrap();
    copy.bytes -= u64::try_from(store.get(&dropped).await.unwrap().bytes.len()).unwrap();
    let dest = destination(&root.join("store"), "SHORT");
    let err = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::RowCount { reported, .. } if reported == copy.rows),
        "{err}"
    );
    assert!(store.list(&dest.root).await.unwrap().is_empty());
}

#[tokio::test]
async fn unknown_layout_columns_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let copy = stage(&store, &table("SEMI_STRUCTURED"), 1).await;
    let dest = destination(&root.join("store"), "X");
    let err = write_snapshot(
        &store,
        &copy,
        &layout(&["NOPE"]),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::UnknownColumn(Ident(ref c)) if c == "NOPE"));
}

#[tokio::test]
async fn large_inputs_sort_across_row_groups_with_bounded_row_groups() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let rows: i128 = 600_000;
    let keys = (0..rows).rev().map(|i| Some(i * 7 % rows));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("K", DataType::Decimal128(18, 0), true),
            Field::new("S", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(
                keys.collect::<Decimal128Array>()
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
    let path = put_staged(&store, &batch).await;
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
        vec![path],
    )
    .await;
    let dest = destination(&root.join("store"), "BIG");
    let files = write_snapshot(
        &store,
        &copy,
        &layout(&["K"]),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap()
    .files;
    let mut previous = i128::MIN;
    let mut groups = 0;
    for file in &files {
        let bytes = store.get(&file.path).await.unwrap().bytes;
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes))
            .unwrap();
        for group in metadata.row_groups() {
            groups += 1;
            assert!(group.num_rows() <= 245_760);
        }
        for batch in read_parquet(&store, &file.path).await {
            for k in batch.column(0).as_primitive::<Decimal128Type>().values() {
                assert!(*k >= previous);
                previous = *k;
            }
        }
    }
    assert!(groups >= 3, "{groups} row groups");
    assert_eq!(previous, rows - 1);
}

fn string_batch(names: &[&str], rows: &[&[&str]]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        )),
        (0..names.len())
            .map(|i| {
                Arc::new(rows.iter().map(|r| Some(r[i])).collect::<StringArray>())
                    as arrow_array::ArrayRef
            })
            .collect(),
    )
    .unwrap()
}

fn string_columns(names: &[&str]) -> Vec<MirrorColumn> {
    names
        .iter()
        .map(|n| MirrorColumn {
            name: Ident((*n).into()),
            mirror_type: MirrorType::String,
            source: None,
        })
        .collect()
}

#[tokio::test]
async fn columns_whose_names_differ_only_in_case_are_rejected_before_any_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let staged = put_staged(&store, &string_batch(&["a", "A"], &[&["lower", "upper"]])).await;
    let dest = destination(&root.join("store"), "CASE");
    let mut copy = copy_of(&store, string_columns(&["a", "A"]), 1, vec![staged]).await;
    let err = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::CaseCollision(a, b) if a.0 == "a" && b.0 == "A"),
        "{err}"
    );
    copy.files = vec![ObjectPath("staging/never-written.parquet".into())];
    let err = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::CaseCollision(..)), "{err}");
    assert!(store.list(&dest.root).await.unwrap().is_empty());
}

#[tokio::test]
async fn staged_columns_are_read_by_position_and_must_carry_the_declared_names() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let dest = destination(&root.join("store"), "ORDER");
    let first = put_staged(&store, &string_batch(&["A", "B"], &[&["a1", "b1"]])).await;
    let swapped = put_staged(&store, &string_batch(&["B", "A"], &[&["b2", "a2"]])).await;
    let copy = copy_of(
        &store,
        string_columns(&["A", "B"]),
        2,
        vec![first.clone(), swapped.clone()],
    )
    .await;
    let err = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::StagedColumns { file, found } if *file == swapped && found == &["B", "A"]),
        "{err}"
    );
    let extra = put_staged(
        &store,
        &string_batch(&["A", "B", "C"], &[&["a3", "b3", "c3"]]),
    )
    .await;
    let copy = copy_of(
        &store,
        string_columns(&["A", "B"]),
        2,
        vec![first.clone(), extra.clone()],
    )
    .await;
    let err = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::StagedColumns { file, .. } if *file == extra),
        "{err}"
    );
    assert!(store.list(&dest.root).await.unwrap().is_empty());

    let second = put_staged(&store, &string_batch(&["A", "B"], &[&["a2", "b2"]])).await;
    let copy = copy_of(&store, string_columns(&["A", "B"]), 2, vec![first, second]).await;
    let snapshot = write_snapshot(
        &store,
        &copy,
        &layout(&["A"]),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap();
    let mut pairs = Vec::new();
    for file in &snapshot.files {
        for batch in read_parquet(&store, &file.path).await {
            let (a, b) = (
                batch.column(0).as_string::<i32>(),
                batch.column(1).as_string::<i32>(),
            );
            pairs.extend(
                (0..batch.num_rows()).map(|i| (a.value(i).to_string(), b.value(i).to_string())),
            );
        }
    }
    assert_eq!(
        pairs,
        [
            ("a1".to_string(), "b1".to_string()),
            ("a2".into(), "b2".into())
        ]
    );
}

#[tokio::test]
async fn long_string_and_binary_bounds_stay_bounds_and_strings_stay_utf8() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let strings = [
        Some(format!("{}{}", "a".repeat(63), "\u{1fae0}".repeat(100))),
        Some("z".repeat(200)),
        None,
    ];
    let blobs = [
        Some([b"a".repeat(63), (128..=255).collect()].concat()),
        Some(b"z".repeat(200)),
        None,
    ];
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("S", DataType::Utf8, true),
            Field::new("B", DataType::Binary, true),
        ])),
        vec![
            Arc::new(
                strings
                    .iter()
                    .map(Option::as_deref)
                    .collect::<StringArray>(),
            ),
            Arc::new(
                blobs
                    .iter()
                    .map(Option::as_deref)
                    .collect::<arrow_array::BinaryArray>(),
            ),
        ],
    )
    .unwrap();
    let columns = vec![
        MirrorColumn {
            name: Ident("S".into()),
            mirror_type: MirrorType::String,
            source: None,
        },
        MirrorColumn {
            name: Ident("B".into()),
            mirror_type: MirrorType::Binary,
            source: None,
        },
    ];
    let copy = copy_of(&store, columns, 3, vec![put_staged(&store, &batch).await]).await;
    let dest = destination(&root.join("store"), "BOUNDS");
    let snapshot = write_snapshot(&store, &copy, &layout(&[]), &dest, &root, None, resources())
        .await
        .unwrap();
    let [file] = snapshot.files.as_slice() else {
        panic!("one file")
    };
    let values: [Vec<Vec<u8>>; 2] = [
        strings
            .iter()
            .flatten()
            .map(|s| s.clone().into_bytes())
            .collect(),
        blobs.iter().flatten().cloned().collect(),
    ];
    for (stats, values) in file.columns.iter().zip(&values) {
        let lower = stats.lower.as_ref().expect("a lower bound");
        assert!(values.iter().all(|v| lower <= v), "{lower:?}");
        if let Some(upper) = &stats.upper {
            assert!(values.iter().all(|v| v <= upper), "{upper:?}");
        }
    }
    assert!(std::str::from_utf8(file.columns[0].lower.as_ref().unwrap()).is_ok());
    if let Some(upper) = &file.columns[0].upper {
        assert!(std::str::from_utf8(upper).is_ok());
    }
}

#[tokio::test]
async fn non_strict_json_from_the_source_round_trips_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let values = [
        "[1,undefined,3]",
        "[undefined]",
        "NaN",
        "Infinity",
        "-Infinity",
        "{\"a\":NaN,\"b\":[Infinity,undefined]}",
        "{\"a\":1",
    ];
    let ids: Vec<String> = (0..values.len()).map(|i| i.to_string()).collect();
    let rows: Vec<[&str; 2]> = ids
        .iter()
        .map(String::as_str)
        .zip(values)
        .map(|(i, v)| [i, v])
        .collect();
    let rows: Vec<&[&str]> = rows.iter().map(|r| r.as_slice()).collect();
    let batch = string_batch(&["ID", "V"], &rows);
    let mut columns = string_columns(&["ID", "V"]);
    columns[1].mirror_type = MirrorType::Json;
    let copy = copy_of(
        &store,
        columns,
        values.len() as u64,
        vec![put_staged(&store, &batch).await],
    )
    .await;
    let dest = destination(&root.join("store"), "NON_STRICT_JSON");
    let snapshot = write_snapshot(
        &store,
        &copy,
        &layout(&["ID"]),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap();
    let mut read = Vec::new();
    for file in &snapshot.files {
        for batch in read_parquet(&store, &file.path).await {
            let ids = batch
                .column_by_name("ID")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v = batch
                .column_by_name("V")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                read.push((
                    ids.value(row).parse::<usize>().unwrap(),
                    v.value(row).to_owned(),
                ));
            }
        }
    }
    read.sort();
    let expected: Vec<(usize, String)> = values
        .iter()
        .enumerate()
        .map(|(i, v)| (i, (*v).to_owned()))
        .collect();
    assert_eq!(read, expected);
}

#[tokio::test]
async fn files_staging_one_decimal_column_with_different_scales_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let batch = |value: i128, scale: i8| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "D",
                DataType::Decimal128(38, scale),
                true,
            )])),
            vec![Arc::new(
                Decimal128Array::from(vec![Some(value)])
                    .with_precision_and_scale(38, scale)
                    .unwrap(),
            )],
        )
        .unwrap()
    };
    let fraction = put_staged(&store, &batch(12_345_678_901_234_567_890, 20)).await;
    let whole = put_staged(&store, &batch(1, 0)).await;
    let columns = vec![MirrorColumn {
        name: Ident("D".into()),
        mirror_type: MirrorType::Decimal {
            precision: 38,
            scale: 20,
        },
        source: None,
    }];
    let copy = copy_of(&store, columns, 2, vec![fraction, whole.clone()]).await;
    let dest = destination(&root.join("store"), "DECIMAL_UNION");
    let err = write_snapshot(
        &store,
        &copy,
        &Layout::default(),
        &dest,
        &root,
        None,
        resources(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "staged file {whole:?} has column Ident(\"D\") as DECIMAL(38,0), not DECIMAL(38,20)"
        )
    );
    assert!(store.list(&dest.root).await.unwrap().is_empty());
}
