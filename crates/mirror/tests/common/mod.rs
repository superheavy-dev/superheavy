#![allow(
    dead_code,
    reason = "each test binary uses a different part of this module"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Int32Type, Time64MicrosecondType,
    TimestampMicrosecondType,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array,
    RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use superheavy_core::{
    ColumnSpec, IcebergLocation, Ident, MirrorColumn, MirrorType, ObjectPath, ObjectStore, PutMode,
    SourceId, SourceInstant, SourceType, SourceVersion, StagedCopy, TableRef,
};
use superheavy_mirror::Destination;
use superheavy_testdata::{ColumnType, Date, DateTime, Table, Time, Value};

pub const NANOS_PER_DAY: i128 = 86_400_000_000_000;

pub fn table(name: &str) -> Table {
    superheavy_testdata::generate(superheavy_testdata::SEED)
        .into_iter()
        .find(|t| t.name == name)
        .expect("generated table")
}

/// Keeps the columns whose values all fit in microseconds, the ones a mirror can hold.
pub fn eligible(table: &Table) -> Table {
    let keep: Vec<usize> = (0..table.columns.len())
        .filter(|&i| {
            table.rows.iter().all(|row| match &row[i] {
                Value::Time(t) => t.nanos % 1_000 == 0,
                Value::TimestampNtz(dt) | Value::TimestampLtz(dt) | Value::TimestampTz(dt, _) => {
                    dt.time.nanos % 1_000 == 0
                }
                _ => true,
            })
        })
        .collect();
    project(table, &keep)
}

pub fn project(table: &Table, keep: &[usize]) -> Table {
    Table {
        name: table.name.clone(),
        columns: keep.iter().map(|&i| table.columns[i].clone()).collect(),
        rows: table
            .rows
            .iter()
            .map(|row| keep.iter().map(|&i| row[i].clone()).collect())
            .collect(),
    }
}

pub fn offset_name(name: &str) -> String {
    format!("{name}_OFFSET")
}

/// The mirror columns of a source table, staged as the source adapter stages them.
pub fn mirror_columns(table: &Table) -> Vec<MirrorColumn> {
    table
        .columns
        .iter()
        .flat_map(|c| {
            let mirror_type = match c.ty {
                ColumnType::Number { precision, scale } => MirrorType::Decimal { precision, scale },
                ColumnType::Float => MirrorType::Double,
                ColumnType::Varchar => MirrorType::String,
                ColumnType::Binary => MirrorType::Binary,
                ColumnType::Boolean => MirrorType::Boolean,
                ColumnType::Date => MirrorType::Date,
                ColumnType::Time { .. } => MirrorType::Time,
                ColumnType::TimestampNtz { .. } => MirrorType::Timestamp,
                ColumnType::TimestampLtz { .. } | ColumnType::TimestampTz { .. } => {
                    MirrorType::TimestampUtc
                }
                ColumnType::Variant | ColumnType::Object | ColumnType::Array => MirrorType::Json,
            };
            let main = MirrorColumn {
                name: Ident(c.name.clone()),
                mirror_type,
                source: Some(ColumnSpec {
                    name: Ident(c.name.clone()),
                    source_type: SourceType(c.ty.sql()),
                    nullable: true,
                }),
            };
            let offset = matches!(c.ty, ColumnType::TimestampTz { .. }).then(|| MirrorColumn {
                name: Ident(offset_name(&c.name)),
                mirror_type: MirrorType::OffsetMinutes {
                    of: Ident(c.name.clone()),
                },
                source: None,
            });
            std::iter::once(main).chain(offset)
        })
        .collect()
}

pub fn days_from_civil(d: Date) -> i64 {
    let y = i64::from(d.year) - i64::from(d.month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(d.month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(d.day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub fn civil_from_days(z: i64) -> Date {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    Date {
        year: i32::try_from(year).unwrap(),
        month: u8::try_from(month).unwrap(),
        day: u8::try_from(day).unwrap(),
    }
}

pub fn time_nanos(t: Time) -> i128 {
    (i128::from(t.hour) * 3_600 + i128::from(t.minute) * 60 + i128::from(t.second)) * 1_000_000_000
        + i128::from(t.nanos)
}

pub fn epoch_nanos(dt: DateTime) -> i128 {
    i128::from(days_from_civil(dt.date)) * NANOS_PER_DAY + time_nanos(dt.time)
}

pub fn time_from_micros(us: i64) -> Time {
    let ns = u64::try_from(us).unwrap() * 1_000;
    let secs = ns / 1_000_000_000;
    Time {
        hour: u8::try_from(secs / 3_600).unwrap(),
        minute: u8::try_from(secs / 60 % 60).unwrap(),
        second: u8::try_from(secs % 60).unwrap(),
        nanos: u32::try_from(ns % 1_000_000_000).unwrap(),
    }
}

pub fn datetime_from_micros(us: i64) -> DateTime {
    let day = us.div_euclid(86_400_000_000);
    DateTime {
        date: civil_from_days(day),
        time: time_from_micros(us.rem_euclid(86_400_000_000)),
    }
}

fn nanos_array(values: impl Iterator<Item = Option<i128>>) -> ArrayRef {
    Arc::new(
        values
            .collect::<Decimal128Array>()
            .with_precision_and_scale(38, 0)
            .unwrap(),
    )
}

/// Encodes rows the way the source stages them: temporal values as exact integers of
/// nanoseconds in `DECIMAL(38,0)`, an offset column beside each zoned timestamp, and
/// semi-structured values as JSON text.
pub fn staged_batch(table: &Table, rows: &[Vec<Value>]) -> RecordBatch {
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for (i, column) in table.columns.iter().enumerate() {
        let cells = || rows.iter().map(move |r| &r[i]);
        let array: ArrayRef = match column.ty {
            ColumnType::Number { precision, scale } => Arc::new(
                cells()
                    .map(|v| match v {
                        Value::Number { unscaled, .. } => Some(*unscaled),
                        _ => None,
                    })
                    .collect::<Decimal128Array>()
                    .with_precision_and_scale(precision, i8::try_from(scale).unwrap())
                    .unwrap(),
            ),
            ColumnType::Float => Arc::new(
                cells()
                    .map(|v| match v {
                        Value::Float(f) => Some(*f),
                        _ => None,
                    })
                    .collect::<Float64Array>(),
            ),
            ColumnType::Varchar => Arc::new(
                cells()
                    .map(|v| match v {
                        Value::Varchar(s) => Some(s.as_str()),
                        _ => None,
                    })
                    .collect::<StringArray>(),
            ),
            ColumnType::Variant | ColumnType::Object | ColumnType::Array => {
                Arc::new(cells().map(Value::canonical_text).collect::<StringArray>())
            }
            ColumnType::Binary => Arc::new(
                cells()
                    .map(|v| match v {
                        Value::Binary(b) => Some(b.as_slice()),
                        _ => None,
                    })
                    .collect::<BinaryArray>(),
            ),
            ColumnType::Boolean => Arc::new(
                cells()
                    .map(|v| match v {
                        Value::Boolean(b) => Some(*b),
                        _ => None,
                    })
                    .collect::<BooleanArray>(),
            ),
            ColumnType::Date => Arc::new(
                cells()
                    .map(|v| match v {
                        Value::Date(d) => Some(i32::try_from(days_from_civil(*d)).unwrap()),
                        _ => None,
                    })
                    .collect::<Date32Array>(),
            ),
            ColumnType::Time { .. } => nanos_array(cells().map(|v| match v {
                Value::Time(t) => Some(time_nanos(*t)),
                _ => None,
            })),
            ColumnType::TimestampNtz { .. } | ColumnType::TimestampLtz { .. } => {
                nanos_array(cells().map(|v| match v {
                    Value::TimestampNtz(dt) | Value::TimestampLtz(dt) => Some(epoch_nanos(*dt)),
                    _ => None,
                }))
            }
            ColumnType::TimestampTz { .. } => {
                fields.push(Field::new(&column.name, DataType::Decimal128(38, 0), true));
                arrays.push(nanos_array(cells().map(|v| match v {
                    Value::TimestampTz(dt, offset) => {
                        Some(epoch_nanos(*dt) - i128::from(*offset) * 60_000_000_000)
                    }
                    _ => None,
                })));
                fields.push(Field::new(
                    offset_name(&column.name),
                    DataType::Decimal128(38, 0),
                    true,
                ));
                arrays.push(nanos_array(cells().map(|v| match v {
                    Value::TimestampTz(_, offset) => Some(i128::from(*offset)),
                    _ => None,
                })));
                continue;
            }
        };
        fields.push(Field::new(&column.name, array.data_type().clone(), true));
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

pub fn parquet_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    out
}

static STAGED: AtomicUsize = AtomicUsize::new(0);

/// Writes one staged file and returns its path.
pub async fn put_staged<S: ObjectStore>(store: &S, batch: &RecordBatch) -> ObjectPath {
    let n = STAGED.fetch_add(1, Ordering::Relaxed);
    let path = ObjectPath(format!("staging/{n}.parquet"));
    store
        .put(&path, parquet_bytes(batch), PutMode::Create)
        .await
        .unwrap();
    path
}

pub async fn copy_of<S: ObjectStore>(
    store: &S,
    columns: Vec<MirrorColumn>,
    rows: u64,
    files: Vec<ObjectPath>,
) -> StagedCopy {
    let mut bytes = 0;
    for file in &files {
        bytes += u64::try_from(store.get(file).await.unwrap().bytes.len()).unwrap();
    }
    StagedCopy {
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

/// Stages `table` in `parts` files and describes the copy.
pub async fn stage<S: ObjectStore>(store: &S, table: &Table, parts: usize) -> StagedCopy {
    let chunk = table.rows.len().div_ceil(parts.max(1)).max(1);
    let mut files = Vec::new();
    for rows in table.rows.chunks(chunk) {
        files.push(put_staged(store, &staged_batch(table, rows)).await);
    }
    copy_of(
        store,
        mirror_columns(table),
        u64::try_from(table.rows.len()).unwrap(),
        files,
    )
    .await
}

pub fn destination(store_root: &std::path::Path, name: &str) -> Destination {
    let root = ObjectPath(format!("mirror/{name}"));
    Destination {
        table: TableRef {
            source: SourceId("test".into()),
            path: vec![Ident(name.into())],
        },
        location: IcebergLocation(format!("{}/objects/{}", store_root.display(), root.0)),
        root,
    }
}

pub async fn read_parquet<S: ObjectStore>(store: &S, path: &ObjectPath) -> Vec<RecordBatch> {
    let bytes = bytes::Bytes::from(store.get(path).await.unwrap().bytes);
    ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Rebuilds each source column's values from mirror batches and renders them as canonical
/// text, keyed by the `ID` column.
pub fn canonical_rows(table: &Table, batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(
                table
                    .columns
                    .iter()
                    .map(|c| cell(batch, &c.name, c.ty, row).canonical_text())
                    .collect(),
            );
        }
    }
    out
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a ArrayRef {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no column {name}"))
}

fn string(array: &ArrayRef, row: usize) -> String {
    match array.data_type() {
        DataType::Utf8View => array.as_string_view().value(row).to_string(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).to_string(),
        _ => array.as_string::<i32>().value(row).to_string(),
    }
}

fn micros(array: &ArrayRef, row: usize) -> i64 {
    match array.data_type() {
        DataType::Time64(_) => array.as_primitive::<Time64MicrosecondType>().value(row),
        _ => array.as_primitive::<TimestampMicrosecondType>().value(row),
    }
}

pub fn cell(batch: &RecordBatch, name: &str, ty: ColumnType, row: usize) -> Value {
    let array = column(batch, name);
    if array.is_null(row) {
        return Value::Null;
    }
    match ty {
        ColumnType::Number { .. } => {
            let DataType::Decimal128(_, scale) = array.data_type() else {
                panic!("{name} is {:?}", array.data_type())
            };
            Value::Number {
                unscaled: array.as_primitive::<Decimal128Type>().value(row),
                scale: u8::try_from(*scale).unwrap(),
            }
        }
        ColumnType::Float => Value::Float(array.as_primitive::<Float64Type>().value(row)),
        ColumnType::Varchar | ColumnType::Variant | ColumnType::Object | ColumnType::Array => {
            Value::Varchar(string(array, row))
        }
        ColumnType::Binary => Value::Binary(match array.data_type() {
            DataType::BinaryView => array.as_binary_view().value(row).to_vec(),
            DataType::LargeBinary => array.as_binary::<i64>().value(row).to_vec(),
            _ => array.as_binary::<i32>().value(row).to_vec(),
        }),
        ColumnType::Boolean => Value::Boolean(array.as_boolean().value(row)),
        ColumnType::Date => Value::Date(civil_from_days(i64::from(
            array.as_primitive::<Date32Type>().value(row),
        ))),
        ColumnType::Time { .. } => Value::Time(time_from_micros(micros(array, row))),
        ColumnType::TimestampNtz { .. } => {
            Value::TimestampNtz(datetime_from_micros(micros(array, row)))
        }
        ColumnType::TimestampLtz { .. } => {
            Value::TimestampLtz(datetime_from_micros(micros(array, row)))
        }
        ColumnType::TimestampTz { .. } => {
            let offset = column(batch, &offset_name(name))
                .as_primitive::<Int32Type>()
                .value(row);
            let wall = micros(array, row) + i64::from(offset) * 60_000_000;
            Value::TimestampTz(datetime_from_micros(wall), i16::try_from(offset).unwrap())
        }
    }
}

/// The generator's rows as canonical text, the oracle every read is compared with.
pub fn expected_rows(table: &Table) -> Vec<Vec<Option<String>>> {
    table
        .rows
        .iter()
        .map(|row| row.iter().map(Value::canonical_text).collect())
        .collect()
}

/// Sorts canonical rows by the `ID` column, which is the first column of every test table.
pub fn by_id(mut rows: Vec<Vec<Option<String>>>) -> Vec<Vec<Option<String>>> {
    rows.sort_by_key(|r| r[0].as_deref().map(|s| s.parse::<i128>().unwrap()));
    rows
}
