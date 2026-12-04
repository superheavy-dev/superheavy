use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use base64::Engine as _;
use serde::Deserialize;
use superheavy_snowflake::{RowType, arrow_rowset, json_rowset};

const PENDING: &[&str] = &[
    "binary",
    "boolean",
    "date",
    "empty",
    "fixed",
    "fixed_widths",
    "real",
    "semi_structured",
    "text",
    "time",
    "timestamp_ltz",
    "timestamp_ntz",
    "timestamp_tz",
];

#[derive(Deserialize)]
struct Case {
    name: String,
    duckdb: String,
}

#[derive(Deserialize)]
struct Recorded {
    json: Response,
    arrow: Response,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Response {
    rowtype: Vec<RowType>,
    rowset: Option<Vec<Vec<Option<String>>>>,
    rowset_base64: Option<String>,
}

fn dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/recorded/results")
}

fn cases() -> Vec<Case> {
    serde_json::from_str(&std::fs::read_to_string(dir().join("cases.json")).unwrap()).unwrap()
}

fn recorded() -> Vec<(Case, Recorded)> {
    cases()
        .into_iter()
        .filter_map(|case| {
            let text = std::fs::read_to_string(dir().join(format!("{}.json", case.name))).ok()?;
            Some((case, serde_json::from_str(&text).unwrap()))
        })
        .collect()
}

fn duckdb(sql: &str) -> Vec<RecordBatch> {
    let db = duckdb::Connection::open_in_memory().unwrap();
    db.execute_batch("SET TimeZone = 'UTC'").unwrap();
    db.prepare(sql).unwrap().query_arrow([]).unwrap().collect()
}

#[test]
fn every_case_is_recorded_or_pending() {
    let unrecorded: BTreeSet<String> = cases()
        .into_iter()
        .map(|c| c.name)
        .filter(|name| !dir().join(format!("{name}.json")).exists())
        .collect();
    let pending: BTreeSet<String> = PENDING.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(
        unrecorded, pending,
        "record a case with crates/snowflake/tests/live/record_results.py and remove it from PENDING"
    );
}

#[test]
fn every_case_runs_in_duckdb() {
    for case in cases() {
        let batches = duckdb(&case.duckdb);
        let columns = batches.first().map(RecordBatch::num_columns);
        assert!(
            columns.is_some_and(|n| n > 0) || case.name == "empty",
            "{}",
            case.name
        );
    }
}

#[test]
fn json_rowsets_equal_the_recorded_snowflake_rowsets() {
    for (case, recorded) in recorded() {
        let ours = json_rowset(&recorded.json.rowtype, &duckdb(&case.duckdb)).unwrap();
        assert_eq!(
            ours,
            recorded.json.rowset.unwrap_or_default(),
            "{}",
            case.name
        );
    }
}

#[test]
fn arrow_rowsets_decode_like_the_recorded_snowflake_rowsets() {
    for (case, recorded) in recorded() {
        let rowtype = &recorded.arrow.rowtype;
        let ours = arrow_rowset(rowtype, &duckdb(&case.duckdb)).unwrap();
        let theirs = base64::engine::general_purpose::STANDARD
            .decode(recorded.arrow.rowset_base64.unwrap_or_default())
            .unwrap();
        assert_eq!(decoded(&ours), decoded(&theirs), "{}", case.name);
    }
}

/// A column as a Snowflake driver reads it: its name, its field metadata apart from the
/// width a `FIXED` column happens to use, its Arrow type where Snowflake's type alone decides
/// it, and each value in the driver's units.
#[derive(Debug, PartialEq)]
struct Decoded {
    name: String,
    metadata: Vec<(String, String)>,
    data_type: Option<DataType>,
    values: Vec<Option<String>>,
}

fn decoded(ipc: &[u8]) -> Vec<Decoded> {
    if ipc.is_empty() {
        return Vec::new();
    }
    let reader = arrow_ipc::reader::StreamReader::try_new(ipc, None).unwrap();
    let schema = reader.schema();
    let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let md = field.metadata();
            let logical = md["logicalType"].as_str();
            let scale: u32 = md["scale"].parse().unwrap();
            Decoded {
                name: field.name().clone(),
                metadata: {
                    let mut m: Vec<_> = md
                        .iter()
                        .filter(|(k, _)| !(logical == "FIXED" && k.as_str() == "byteLength"))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    m.sort();
                    m
                },
                data_type: (logical != "FIXED").then(|| strip_metadata(field.data_type())),
                values: batches
                    .iter()
                    .flat_map(|b| {
                        let array = b.column(i);
                        (0..array.len())
                            .map(|row| value(logical, scale, array, row))
                            .collect::<Vec<_>>()
                    })
                    .collect(),
            }
        })
        .collect()
}

fn strip_metadata(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Field::new(f.name(), f.data_type().clone(), f.is_nullable()))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn int(array: &ArrayRef, row: usize) -> i128 {
    match array.data_type() {
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).into(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).into(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).into(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).into(),
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value(row),
        other => panic!("{other} is not an integer"),
    }
}

fn value(logical: &str, scale: u32, array: &ArrayRef, row: usize) -> Option<String> {
    if array.is_null(row) {
        return None;
    }
    let nanos_per_unit = 10i128.pow(9 - scale.min(9));
    Some(match logical {
        "FIXED" | "TIME" => format!("{}e-{scale}", int(array, row)),
        "REAL" => {
            let f = array.as_primitive::<Float64Type>().value(row);
            if f.is_nan() {
                "NaN".into()
            } else {
                format!("{:016x}", f.to_bits())
            }
        }
        "TEXT" | "VARIANT" | "OBJECT" | "ARRAY" => array.as_string::<i32>().value(row).to_owned(),
        "BINARY" => format!("{:02x?}", array.as_binary::<i32>().value(row)),
        "BOOLEAN" => array.as_boolean().value(row).to_string(),
        "DATE" => array.as_primitive::<Date32Type>().value(row).to_string(),
        "TIMESTAMP_NTZ" | "TIMESTAMP_LTZ" => match array.as_struct_opt() {
            Some(parts) => {
                (int(parts.column(0), row) * 1_000_000_000 + int(parts.column(1), row)).to_string()
            }
            None => (int(array, row) * nanos_per_unit).to_string(),
        },
        "TIMESTAMP_TZ" => {
            let parts = array.as_struct();
            let nanos = if parts.num_columns() == 3 {
                int(parts.column(0), row) * 1_000_000_000 + int(parts.column(1), row)
            } else {
                int(parts.column(0), row) * nanos_per_unit
            };
            let zone = int(parts.column(parts.num_columns() - 1), row);
            format!("{nanos} {zone}")
        }
        other => panic!("logical type {other}"),
    })
}

const PUBLIC_RESPONSE: &str = "https://github.com/joshuataylor/req_snowflake/blob/93ba15f37b0dfb8dd551560577e940a9c05e8e99/priv/testing/arrow/snowflake_spot_check_response.json";

fn row_type(
    name: &str,
    kind: &str,
    precision: Option<u32>,
    scale: Option<u32>,
    length: Option<u64>,
) -> RowType {
    RowType {
        name: name.into(),
        kind: kind.into(),
        precision,
        scale,
        length,
        byte_length: length,
        nullable: true,
    }
}

fn text_column(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(values.iter().copied().collect::<StringArray>())
}

#[test]
fn semi_structured_text_is_printed_as_snowflake_prints_it() {
    let columns = [
        row_type("SF_VARIANT_JSON", "variant", None, None, Some(16_777_216)),
        row_type("SF_ARRAY", "array", None, None, Some(16_777_216)),
        row_type("SF_OBJECT", "object", None, None, Some(16_777_216)),
    ];
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(
            columns
                .iter()
                .map(|c| Field::new(&c.name, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        )),
        vec![
            text_column(&[Some(r#"{"key_mXAqJh5bLX7TB5I7rcRs":true}"#), None]),
            text_column(&[Some(r#"[12,"twelve",undefined]"#), None]),
            text_column(&[Some(r#"{"arr1_yPmTZ":13,"zero":0}"#), None]),
        ],
    )
    .unwrap();
    let rows = json_rowset(&columns, std::slice::from_ref(&batch)).unwrap();
    assert_eq!(
        rows[0],
        vec![
            Some("{\n  \"key_mXAqJh5bLX7TB5I7rcRs\": true\n}".to_owned()),
            Some("[\n  12,\n  \"twelve\",\n  undefined\n]".to_owned()),
            Some("{\n  \"arr1_yPmTZ\": 13,\n  \"zero\": 0\n}".to_owned()),
        ],
        "{PUBLIC_RESPONSE}"
    );
    assert_eq!(rows[1], vec![None, None, None]);
}

#[test]
fn field_metadata_and_layout_match_a_snowflake_arrow_response() {
    let columns = [
        row_type("SF_BOOLEAN", "boolean", None, None, None),
        row_type("SF_VARCHAR", "text", None, None, Some(16_777_216)),
        row_type("SF_INTEGER", "fixed", Some(38), Some(0), None),
        row_type("SF_FLOAT", "real", None, None, None),
        row_type("SF_DECIMAL_38_2", "fixed", Some(38), Some(2), None),
        row_type("SF_TIMESTAMP_NTZ", "timestamp_ntz", Some(0), Some(9), None),
        row_type("SF_DATE", "date", None, None, None),
        row_type("SF_VARIANT_JSON", "variant", None, None, None),
        row_type("SF_HEX_BINARY", "binary", None, None, Some(8_388_608)),
    ];
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(arrow_array::BooleanArray::from(vec![Some(true)])),
        text_column(&[Some("oOHlCC3Gu9B0c2kh1lsg")]),
        Arc::new(
            arrow_array::Decimal128Array::from(vec![Some(5_121_339_214)])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        ),
        Arc::new(arrow_array::Float64Array::from(vec![Some(
            15_095.559_036_18,
        )])),
        Arc::new(
            arrow_array::Decimal128Array::from(vec![Some(339_360)])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        ),
        Arc::new(TimestampNanosecondArray::from(vec![Some(
            1_664_925_328_064_000_000,
        )])),
        Arc::new(arrow_array::Date32Array::from(vec![Some(19_548)])),
        text_column(&[Some(r#"{"k":true}"#)]),
        Arc::new(arrow_array::BinaryArray::from(vec![Some(&b"rust"[..])])),
    ];
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(
            columns
                .iter()
                .zip(&arrays)
                .map(|(c, a)| Field::new(&c.name, a.data_type().clone(), true))
                .collect::<Vec<_>>(),
        )),
        arrays,
    )
    .unwrap();
    let ipc = arrow_rowset(&columns, &[batch]).unwrap();
    let reader = arrow_ipc::reader::StreamReader::try_new(ipc.as_slice(), None).unwrap();
    let schema = reader.schema();
    let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
    let metadata = |logical: &str, precision: &str, scale: &str, chars: &str, bytes: &str| {
        HashMap::from(
            [
                ("logicalType", logical),
                ("precision", precision),
                ("scale", scale),
                ("charLength", chars),
                ("byteLength", bytes),
                ("finalType", "T"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        )
    };
    let ntz = metadata("TIMESTAMP_NTZ", "0", "9", "0", "16");
    let expected = [
        (DataType::Boolean, metadata("BOOLEAN", "38", "0", "0", "1")),
        (
            DataType::Utf8,
            metadata("TEXT", "38", "0", "16777216", "16777216"),
        ),
        (DataType::Int64, metadata("FIXED", "38", "0", "0", "8")),
        (DataType::Float64, metadata("REAL", "38", "0", "0", "8")),
        (DataType::Int32, metadata("FIXED", "38", "2", "0", "4")),
        (
            DataType::Struct(Fields::from(vec![
                Field::new("epoch", DataType::Int64, true).with_metadata(ntz.clone()),
                Field::new("fraction", DataType::Int32, true).with_metadata(ntz.clone()),
            ])),
            ntz,
        ),
        (DataType::Date32, metadata("DATE", "38", "0", "0", "4")),
        (
            DataType::Utf8,
            metadata("VARIANT", "38", "0", "16777216", "16777216"),
        ),
        (
            DataType::Binary,
            metadata("BINARY", "38", "0", "8388608", "8388608"),
        ),
    ];
    for (field, (data_type, metadata)) in schema.fields().iter().zip(expected) {
        assert_eq!(
            field.data_type(),
            &data_type,
            "{} {PUBLIC_RESPONSE}",
            field.name()
        );
        assert_eq!(
            field.metadata(),
            &metadata,
            "{} {PUBLIC_RESPONSE}",
            field.name()
        );
        assert!(field.is_nullable(), "{} {PUBLIC_RESPONSE}", field.name());
    }
    let ntz = batches[0].column(5).as_struct();
    assert_eq!(
        ntz.column(0).as_primitive::<Int64Type>().value(0),
        1_664_925_328
    );
    assert_eq!(
        ntz.column(1).as_primitive::<Int32Type>().value(0),
        64_000_000
    );
    assert_eq!(
        batches[0].column(4).as_primitive::<Int32Type>().value(0),
        339_360
    );
}
