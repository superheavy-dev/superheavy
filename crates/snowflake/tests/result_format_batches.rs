use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Int64Array, RecordBatch, Time64NanosecondArray,
    TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use superheavy_snowflake::{RowType, arrow_rowset, json_rowset};

fn col(name: &str, kind: &str, precision: Option<u32>, scale: Option<u32>) -> RowType {
    RowType {
        name: name.into(),
        kind: kind.into(),
        precision,
        scale,
        length: None,
        byte_length: None,
        nullable: true,
    }
}

fn batch(array: ArrayRef) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "C",
            array.data_type().clone(),
            true,
        )])),
        vec![array],
    )
    .unwrap()
}

fn decimals(values: &[Option<i128>], p: u8, s: i8) -> ArrayRef {
    Arc::new(
        values
            .iter()
            .copied()
            .collect::<Decimal128Array>()
            .with_precision_and_scale(p, s)
            .unwrap(),
    )
}

fn read_stream(bytes: &[u8]) -> Vec<RecordBatch> {
    arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn ints(batches: &[RecordBatch]) -> Vec<Option<i128>> {
    batches
        .iter()
        .flat_map(|b| {
            let a = b.column(0);
            (0..a.len())
                .map(|r| {
                    if a.is_null(r) {
                        return None;
                    }
                    Some(match a.data_type() {
                        DataType::Int8 => a.as_primitive::<Int8Type>().value(r).into(),
                        DataType::Int16 => a.as_primitive::<Int16Type>().value(r).into(),
                        DataType::Int32 => a.as_primitive::<Int32Type>().value(r).into(),
                        DataType::Int64 => a.as_primitive::<Int64Type>().value(r).into(),
                        DataType::Decimal128(..) => a.as_primitive::<Decimal128Type>().value(r),
                        other => panic!("{other}"),
                    })
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn fixed_width_growing_across_batches_keeps_every_value() {
    let columns = [col("C", "fixed", Some(38), Some(0))];
    let batches = [
        batch(decimals(&[Some(1)], 38, 0)),
        batch(decimals(&[Some(1000)], 38, 0)),
        batch(decimals(&[Some(100_000_000_000_000_000_000)], 38, 0)),
    ];
    let json = json_rowset(&columns, &batches).unwrap();
    let arrow = ints(&read_stream(&arrow_rowset(&columns, &batches).unwrap()));
    eprintln!("json  = {json:?}");
    eprintln!("arrow = {arrow:?}");
    assert_eq!(
        arrow,
        vec![Some(1), Some(1000), Some(100_000_000_000_000_000_000)],
        "arrow_rowset must not change values the JSON rowset encodes as {json:?}"
    );
}

#[test]
fn fixed_width_from_duckdb_batches_keeps_every_value() {
    let db = duckdb::Connection::open_in_memory().unwrap();
    let batches: Vec<RecordBatch> = db
        .prepare("select (i * 10)::decimal(38,0) C from range(4096) t(i) order by i")
        .unwrap()
        .query_arrow([])
        .unwrap()
        .collect();
    let columns = [col("C", "fixed", Some(38), Some(0))];
    let expected: Vec<Option<i128>> = (0..4096).map(|i| Some(i * 10)).collect();
    let arrow = ints(&read_stream(&arrow_rowset(&columns, &batches).unwrap()));
    let nulls = arrow.iter().filter(|v| v.is_none()).count();
    eprintln!(
        "duckdb batches = {:?}, nulls in arrow rowset = {nulls}, first null at row {:?}",
        batches
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>(),
        arrow.iter().position(Option::is_none)
    );
    assert_eq!(arrow, expected);
}

#[test]
fn time_out_of_day_at_scale_4_is_an_error_not_a_panic() {
    let columns = [col("C", "time", Some(0), Some(4))];
    let batches = [batch(Arc::new(Time64NanosecondArray::from(vec![Some(
        1_000_000_000_000_000,
    )])))];
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        arrow_rowset(&columns, &batches)
    }));
    assert!(
        matches!(result, Ok(Err(_))),
        "arrow_rowset panicked or accepted a TIME of 10^6 s at scale 4"
    );
}

#[test]
fn timestamp_without_rowtype_scale_decodes_the_same_in_json_and_arrow() {
    let columns = [col("C", "timestamp_ntz", None, None)];
    let batches = [batch(Arc::new(TimestampNanosecondArray::from(vec![Some(
        1_000_000_000,
    )])))];
    let json = json_rowset(&columns, &batches).unwrap();
    let stream = read_stream(&arrow_rowset(&columns, &batches).unwrap());
    let field = stream[0].schema().field(0).clone();
    let scale: u32 = field.metadata()["scale"].parse().unwrap();
    let arrow_seconds = match stream[0].column(0).as_struct_opt() {
        Some(parts) => format!(
            "{}",
            parts.column(0).as_primitive::<Int64Type>().value(0) as f64
                + f64::from(parts.column(1).as_primitive::<Int32Type>().value(0)) / 1e9
        ),
        None => format!(
            "{}",
            stream[0].column(0).as_primitive::<Int64Type>().value(0) as f64
                / 10f64.powi(scale as i32)
        ),
    };
    eprintln!(
        "json = {json:?}, arrow type = {}, arrow metadata scale = {scale}, arrow seconds = {arrow_seconds}",
        field.data_type()
    );
    assert_eq!(json[0][0].as_deref(), Some("1.000000000"));
    assert_eq!(
        arrow_seconds, "1",
        "Arrow metadata scale {scale} disagrees with the encoded unit"
    );
}

#[test]
fn time_without_rowtype_scale_decodes_the_same_in_json_and_arrow() {
    let columns = [col("C", "time", None, None)];
    let batches = [batch(Arc::new(Time64NanosecondArray::from(vec![Some(
        3_723_000_000_000,
    )])))];
    let json = json_rowset(&columns, &batches).unwrap();
    let stream = read_stream(&arrow_rowset(&columns, &batches).unwrap());
    let field = stream[0].schema().field(0).clone();
    let scale: i32 = field.metadata()["scale"].parse().unwrap();
    let raw = stream[0].column(0).as_primitive::<Int64Type>().value(0);
    let arrow_seconds = raw as f64 / 10f64.powi(scale);
    eprintln!(
        "json = {json:?}, arrow {} raw = {raw}, metadata scale = {scale}, driver seconds = {arrow_seconds}",
        field.data_type()
    );
    assert_eq!(json[0][0].as_deref(), Some("3723.000000000"));
    assert_eq!(
        arrow_seconds, 3723.0,
        "Arrow metadata scale {scale} disagrees with the encoded unit"
    );
}

#[test]
fn nulls_in_every_type_encode() {
    let kinds = [
        ("fixed", Some(38), Some(2)),
        ("real", None, None),
        ("text", None, None),
        ("binary", None, None),
        ("boolean", None, None),
        ("date", None, None),
        ("time", None, Some(9)),
        ("timestamp_ntz", None, Some(9)),
        ("timestamp_ltz", None, Some(3)),
        ("timestamp_tz", None, Some(9)),
        ("timestamp_tz", None, Some(0)),
        ("variant", None, None),
    ];
    let columns: Vec<RowType> = kinds
        .iter()
        .enumerate()
        .map(|(i, (k, p, s))| col(&format!("C{i}"), k, *p, *s))
        .collect();
    let ts = DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, None);
    let tz = DataType::Struct(
        vec![
            Field::new("t", ts.clone(), true),
            Field::new("o", DataType::Int32, true),
        ]
        .into(),
    );
    let types = [
        DataType::Decimal128(38, 2),
        DataType::Float64,
        DataType::Utf8,
        DataType::Binary,
        DataType::Boolean,
        DataType::Date32,
        DataType::Time64(arrow_schema::TimeUnit::Nanosecond),
        ts.clone(),
        ts.clone(),
        tz.clone(),
        tz,
        DataType::Utf8,
    ];
    let arrays: Vec<ArrayRef> = types
        .iter()
        .map(|t| arrow_array::new_null_array(t, 3))
        .collect();
    let schema = Schema::new(
        types
            .iter()
            .enumerate()
            .map(|(i, t)| Field::new(format!("C{i}"), t.clone(), true))
            .collect::<Vec<_>>(),
    );
    let b = RecordBatch::try_new(Arc::new(schema), arrays).unwrap();
    let json = json_rowset(&columns, std::slice::from_ref(&b)).unwrap();
    assert!(json.iter().all(|r| r.iter().all(Option::is_none)));
    let decoded = read_stream(&arrow_rowset(&columns, std::slice::from_ref(&b)).unwrap());
    for c in decoded[0].columns() {
        assert_eq!(c.null_count(), 3, "{}", c.data_type());
    }
}

#[test]
fn fixed_scaled_column_narrowing_after_a_decimal_batch_keeps_every_value() {
    let columns = [col("C", "fixed", Some(38), Some(2))];
    let batches = [
        batch(decimals(&[Some(100_000_000_000_000_000_000)], 38, 2)),
        batch(decimals(&[Some(5)], 38, 2)),
    ];
    let json = json_rowset(&columns, &batches).unwrap();
    let arrow = ints(&read_stream(&arrow_rowset(&columns, &batches).unwrap()));
    eprintln!("json  = {json:?}");
    eprintln!("arrow unscaled = {arrow:?}");
    assert_eq!(arrow, vec![Some(100_000_000_000_000_000_000), Some(5)]);
}

#[test]
fn fixed_width_after_small_values_keeps_every_value() {
    let columns = [col("C", "fixed", Some(38), Some(0))];
    let batches = [
        batch(Arc::new(Int64Array::from(vec![None, Some(1)]))),
        batch(Arc::new(Int64Array::from(vec![Some(128), Some(-129)]))),
    ];
    assert_eq!(
        json_rowset(&columns, &batches).unwrap()[2][0].as_deref(),
        Some("128")
    );
    let stream = read_stream(&arrow_rowset(&columns, &batches).unwrap());
    assert_eq!(stream.len(), 2);
    assert_eq!(ints(&stream), vec![None, Some(1), Some(128), Some(-129)]);
}

#[test]
fn fixed_scaled_column_widening_to_decimal_keeps_unscaled_units() {
    let columns = [col("C", "fixed", Some(38), Some(2))];
    let large = 10_000_000_000_000_000_000_i128;
    let batches = [
        batch(decimals(&[Some(1_000_000_000_000)], 38, 2)),
        batch(decimals(&[Some(large)], 38, 2)),
    ];
    assert_eq!(
        json_rowset(&columns, &batches).unwrap()[1][0].as_deref(),
        Some("100000000000000000.00")
    );
    let stream = read_stream(&arrow_rowset(&columns, &batches).unwrap());
    assert_eq!(ints(&stream), vec![Some(1_000_000_000_000), Some(large)]);
}

#[test]
fn a_null_in_a_not_null_column_keeps_the_field_nullable() {
    let columns = [
        col("F", "fixed", Some(38), Some(2)),
        col("R", "real", None, None),
        col("D", "date", None, None),
        col("N9", "timestamp_ntz", Some(0), Some(9)),
        col("N3", "timestamp_ntz", Some(0), Some(3)),
        col("V", "variant", None, None),
    ]
    .map(|mut c| {
        c.nullable = false;
        c
    });
    let batch = |nulls: bool| {
        let arrays: Vec<ArrayRef> = vec![
            decimals(&[pick(nulls, 125)], 38, 2),
            Arc::new(arrow_array::Float64Array::from(vec![pick(nulls, 1.5)])),
            Arc::new(arrow_array::Date32Array::from(vec![pick(nulls, 19_000)])),
            Arc::new(TimestampNanosecondArray::from(vec![pick(
                nulls,
                1_500_000_001,
            )])),
            Arc::new(TimestampNanosecondArray::from(vec![pick(
                nulls,
                1_500_000_000,
            )])),
            Arc::new(arrow_array::StringArray::from(vec![pick(nulls, "2")])),
        ];
        RecordBatch::try_new(
            Arc::new(Schema::new(
                columns
                    .iter()
                    .zip(&arrays)
                    .map(|(c, a)| Field::new(&c.name, a.data_type().clone(), true))
                    .collect::<Vec<_>>(),
            )),
            arrays,
        )
        .unwrap()
    };
    let stream = read_stream(&arrow_rowset(&columns, &[batch(false), batch(true)]).unwrap());
    let schema = stream[0].schema();
    for (i, field) in schema.fields().iter().enumerate() {
        assert!(field.is_nullable(), "{}", field.name());
        if let DataType::Struct(children) = field.data_type() {
            assert!(children.iter().all(|c| c.is_nullable()), "{}", field.name());
        }
        assert!(stream[1].column(i).is_null(0), "{}", field.name());
        assert!(!stream[0].column(i).is_null(0), "{}", field.name());
    }
}

fn pick<T>(nulls: bool, value: T) -> Option<T> {
    (!nulls).then_some(value)
}
