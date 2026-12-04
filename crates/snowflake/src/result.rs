use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Float64Builder, Int8Builder, Int16Builder,
    Int32Builder, Int64Builder, StringBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Int32Array, Int64Array, RecordBatch, StructArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, TimeUnit};
use serde::{Deserialize, Serialize};

/// One result column as Snowflake describes it in the `rowtype` of a query response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowType {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub precision: Option<u32>,
    pub scale: Option<u32>,
    pub length: Option<u64>,
    pub byte_length: Option<u64>,
    pub nullable: bool,
}

/// Snowflake: an Arrow response gives a semi-structured column this character and byte length
/// in its field metadata although the column's `rowtype` gives none.
const SEMI_STRUCTURED_LENGTH: u64 = 134_217_728;

const NANOS_PER_DAY: i128 = 86_400_000_000_000;

#[derive(Debug, thiserror::Error)]
pub enum ResultError {
    #[error("the result has {found} columns, but the row type has {expected}")]
    Columns { expected: usize, found: usize },
    #[error("column {column} of Snowflake type {kind} cannot be encoded from {found}")]
    Type {
        column: String,
        kind: String,
        found: DataType,
    },
    #[error("Snowflake type {0} is not encoded")]
    Unsupported(String),
    #[error("column {column} row {row} does not fit its Snowflake type exactly")]
    Inexact { column: String, row: usize },
    #[error("column {column} row {row} is not JSON text")]
    Json { column: String, row: usize },
    #[error(transparent)]
    Arrow(#[from] ArrowError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Fixed { precision: u32, scale: u32 },
    Real,
    Text,
    Binary,
    Boolean,
    Date,
    Time { scale: u32 },
    Ntz { scale: u32 },
    Ltz { scale: u32 },
    Tz { scale: u32 },
    SemiStructured,
}

impl Kind {
    fn of(column: &RowType) -> Result<Self, ResultError> {
        let scale = column.scale.unwrap_or(9);
        Ok(match column.kind.to_ascii_lowercase().as_str() {
            "fixed" => Self::Fixed {
                precision: column.precision.unwrap_or(38),
                scale: column.scale.unwrap_or(0),
            },
            "real" => Self::Real,
            "text" => Self::Text,
            "binary" => Self::Binary,
            "boolean" => Self::Boolean,
            "date" => Self::Date,
            "time" => Self::Time { scale },
            "timestamp_ntz" => Self::Ntz { scale },
            "timestamp_ltz" => Self::Ltz { scale },
            "timestamp_tz" => Self::Tz { scale },
            "variant" | "object" | "array" => Self::SemiStructured,
            other => return Err(ResultError::Unsupported(other.to_owned())),
        })
    }
}

/// One value, already in the units Snowflake sends: a fixed-point number and a time or
/// timestamp as an integer scaled by the column's scale, a timestamp with time zone as that
/// integer for the UTC instant and its offset from UTC in minutes.
#[derive(Clone, Debug, PartialEq)]
enum Cell {
    Scaled(i128),
    Real(f64),
    Text(String),
    Binary(Vec<u8>),
    Boolean(bool),
    Date(i32),
    Tz(i128, i32),
}

/// Encodes `batches` as the `rowset` of a JSON-format query response: one list per row,
/// each value as Snowflake writes it in that format, or `None` for SQL NULL.
///
/// The batches carry the columns of `columns` in order, each as an Arrow type that holds its
/// Snowflake type exactly: a decimal or integer for `fixed`, a float for `real`, a string for
/// `text` and for semi-structured JSON text, binary, boolean, `Date32`, an Arrow time for
/// `time`, an Arrow timestamp for `timestamp_ntz` (wall clock) and `timestamp_ltz` (UTC), and
/// for `timestamp_tz` a struct whose first field is the UTC instant as an Arrow timestamp and
/// whose second is the offset from UTC in minutes as an integer.
pub fn json_rowset(
    columns: &[RowType],
    batches: &[RecordBatch],
) -> Result<Vec<Vec<Option<String>>>, ResultError> {
    let kinds = kinds(columns)?;
    let mut rows = Vec::new();
    for batch in batches {
        let cells = cells(columns, &kinds, batch)?;
        for row in 0..batch.num_rows() {
            rows.push(
                cells
                    .iter()
                    .zip(&kinds)
                    .map(|(column, kind)| column[row].as_ref().map(|c| json_text(*kind, c)))
                    .collect(),
            );
        }
    }
    Ok(rows)
}

/// Encodes `batches` as the Arrow IPC stream of an Arrow-format query response, which the
/// response carries base64-encoded as `rowsetBase64`: one record batch per non-empty input
/// batch under one schema, so each column has one Arrow type for the whole result. A result
/// with no rows encodes as no bytes. The batches follow the contract of [`json_rowset`].
pub fn arrow_rowset(columns: &[RowType], batches: &[RecordBatch]) -> Result<Vec<u8>, ResultError> {
    let kinds = kinds(columns)?;
    let mut all: Vec<Vec<Option<Cell>>> = vec![Vec::new(); columns.len()];
    for batch in batches {
        for (column, cells) in all.iter_mut().zip(cells(columns, &kinds, batch)?) {
            column.extend(cells);
        }
    }
    if all.first().is_none_or(Vec::is_empty) {
        return Ok(Vec::new());
    }
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays = Vec::with_capacity(columns.len());
    for ((column, kind), cells) in columns.iter().zip(&kinds).zip(&all) {
        let (array, byte_length) = arrow_column(*kind, cells);
        let metadata = metadata(column, *kind, byte_length);
        let nullable =
            physical(*kind, byte_length).is_some() || column.nullable || array.null_count() > 0;
        let array = with_children(array, &metadata, nullable);
        fields.push(
            Field::new(&column.name, array.data_type().clone(), nullable).with_metadata(metadata),
        );
        arrays.push(array);
    }
    let all = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
    let mut out = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut out, &all.schema())?;
    let mut offset = 0;
    for rows in batches.iter().map(RecordBatch::num_rows).filter(|&n| n > 0) {
        writer.write(&all.slice(offset, rows))?;
        offset += rows;
    }
    writer.finish()?;
    drop(writer);
    Ok(out)
}

fn kinds(columns: &[RowType]) -> Result<Vec<Kind>, ResultError> {
    columns.iter().map(Kind::of).collect()
}

fn cells(
    columns: &[RowType],
    kinds: &[Kind],
    batch: &RecordBatch,
) -> Result<Vec<Vec<Option<Cell>>>, ResultError> {
    if batch.num_columns() != columns.len() {
        return Err(ResultError::Columns {
            expected: columns.len(),
            found: batch.num_columns(),
        });
    }
    columns
        .iter()
        .zip(kinds)
        .zip(batch.columns())
        .map(|((column, kind), array)| column_cells(column, *kind, array))
        .collect()
}

fn column_cells(
    column: &RowType,
    kind: Kind,
    array: &ArrayRef,
) -> Result<Vec<Option<Cell>>, ResultError> {
    let wrong = || ResultError::Type {
        column: column.name.clone(),
        kind: column.kind.clone(),
        found: array.data_type().clone(),
    };
    let inexact = |row| ResultError::Inexact {
        column: column.name.clone(),
        row,
    };
    (0..array.len())
        .map(|row| {
            if array.is_null(row) {
                return Ok(None);
            }
            let cell = match kind {
                Kind::Fixed { precision, scale } => {
                    let (unscaled, from) = fixed(array, row).ok_or_else(wrong)?;
                    let value = rescale(unscaled, from, scale).ok_or_else(|| inexact(row))?;
                    if value.unsigned_abs() >= 10u128.pow(precision.min(38)) {
                        return Err(inexact(row));
                    }
                    Cell::Scaled(value)
                }
                Kind::Real => Cell::Real(match array.data_type() {
                    DataType::Float64 => array.as_primitive::<Float64Type>().value(row),
                    DataType::Float32 => f64::from(array.as_primitive::<Float32Type>().value(row)),
                    _ => return Err(wrong()),
                }),
                Kind::Text | Kind::SemiStructured => {
                    let text = text(array, row).ok_or_else(wrong)?;
                    if kind == Kind::SemiStructured {
                        Cell::Text(pretty(text).ok_or_else(|| ResultError::Json {
                            column: column.name.clone(),
                            row,
                        })?)
                    } else {
                        Cell::Text(text.to_owned())
                    }
                }
                Kind::Binary => Cell::Binary(match array.data_type() {
                    DataType::Binary => array.as_binary::<i32>().value(row).to_vec(),
                    DataType::LargeBinary => array.as_binary::<i64>().value(row).to_vec(),
                    DataType::BinaryView => array.as_binary_view().value(row).to_vec(),
                    _ => return Err(wrong()),
                }),
                Kind::Boolean => match array.data_type() {
                    DataType::Boolean => Cell::Boolean(array.as_boolean().value(row)),
                    _ => return Err(wrong()),
                },
                Kind::Date => match array.data_type() {
                    DataType::Date32 => Cell::Date(array.as_primitive::<Date32Type>().value(row)),
                    _ => return Err(wrong()),
                },
                Kind::Time { scale } => {
                    let nanos = time_nanos(array, row).ok_or_else(wrong)?;
                    if !(0..NANOS_PER_DAY).contains(&nanos) {
                        return Err(inexact(row));
                    }
                    Cell::Scaled(rescale(nanos, 9, scale).ok_or_else(|| inexact(row))?)
                }
                Kind::Ntz { scale } | Kind::Ltz { scale } => {
                    let nanos = timestamp_nanos(array, row).ok_or_else(wrong)?;
                    Cell::Scaled(rescale(nanos, 9, scale).ok_or_else(|| inexact(row))?)
                }
                Kind::Tz { scale } => {
                    let DataType::Struct(_) = array.data_type() else {
                        return Err(wrong());
                    };
                    let parts = array.as_struct();
                    if parts.num_columns() != 2
                        || parts.column(0).is_null(row)
                        || parts.column(1).is_null(row)
                    {
                        return Err(wrong());
                    }
                    let nanos = timestamp_nanos(parts.column(0), row).ok_or_else(wrong)?;
                    let (offset, 0) = fixed(parts.column(1), row).ok_or_else(wrong)? else {
                        return Err(wrong());
                    };
                    let offset = i32::try_from(offset)
                        .ok()
                        .filter(|o| o.abs() < 1440)
                        .ok_or_else(|| inexact(row))?;
                    Cell::Tz(
                        rescale(nanos, 9, scale).ok_or_else(|| inexact(row))?,
                        offset,
                    )
                }
            };
            Ok(Some(cell))
        })
        .collect()
}

fn fixed(array: &ArrayRef, row: usize) -> Option<(i128, u32)> {
    Some(match array.data_type() {
        DataType::Decimal128(_, scale) => (
            array.as_primitive::<Decimal128Type>().value(row),
            u32::try_from(*scale).ok()?,
        ),
        DataType::Int8 => (array.as_primitive::<Int8Type>().value(row).into(), 0),
        DataType::Int16 => (array.as_primitive::<Int16Type>().value(row).into(), 0),
        DataType::Int32 => (array.as_primitive::<Int32Type>().value(row).into(), 0),
        DataType::Int64 => (array.as_primitive::<Int64Type>().value(row).into(), 0),
        _ => return None,
    })
}

fn text(array: &ArrayRef, row: usize) -> Option<&str> {
    Some(match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(row),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row),
        DataType::Utf8View => array.as_string_view().value(row),
        _ => return None,
    })
}

fn time_nanos(array: &ArrayRef, row: usize) -> Option<i128> {
    Some(match array.data_type() {
        DataType::Time32(TimeUnit::Second) => {
            i128::from(array.as_primitive::<Time32SecondType>().value(row)) * 1_000_000_000
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            i128::from(array.as_primitive::<Time32MillisecondType>().value(row)) * 1_000_000
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            i128::from(array.as_primitive::<Time64MicrosecondType>().value(row)) * 1_000
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            i128::from(array.as_primitive::<Time64NanosecondType>().value(row))
        }
        _ => return None,
    })
}

fn timestamp_nanos(array: &ArrayRef, row: usize) -> Option<i128> {
    Some(match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            i128::from(array.as_primitive::<TimestampSecondType>().value(row)) * 1_000_000_000
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            i128::from(array.as_primitive::<TimestampMillisecondType>().value(row)) * 1_000_000
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            i128::from(array.as_primitive::<TimestampMicrosecondType>().value(row)) * 1_000
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            i128::from(array.as_primitive::<TimestampNanosecondType>().value(row))
        }
        _ => return None,
    })
}

fn rescale(value: i128, from: u32, to: u32) -> Option<i128> {
    if to >= from {
        value.checked_mul(10i128.checked_pow(to - from)?)
    } else {
        let divisor = 10i128.checked_pow(from - to)?;
        (value % divisor == 0).then_some(value / divisor)
    }
}

fn decimal_text(value: i128, scale: u32) -> String {
    let digits = value.unsigned_abs().to_string();
    let scale = scale as usize;
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = padded.split_at(padded.len() - scale);
    let sign = if value < 0 { "-" } else { "" };
    if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    }
}

fn json_text(kind: Kind, cell: &Cell) -> String {
    match (kind, cell) {
        (
            Kind::Fixed { scale, .. }
            | Kind::Time { scale }
            | Kind::Ntz { scale }
            | Kind::Ltz { scale },
            Cell::Scaled(v),
        ) => decimal_text(*v, scale),
        (Kind::Tz { scale }, Cell::Tz(v, offset)) => {
            format!("{} {}", decimal_text(*v, scale), offset + 1440)
        }
        (_, Cell::Real(f)) => real_text(*f),
        (_, Cell::Text(t)) => t.clone(),
        (_, Cell::Binary(b)) => b.iter().map(|byte| format!("{byte:02X}")).collect(),
        (_, Cell::Boolean(b)) => if *b { "1" } else { "0" }.to_owned(),
        (_, Cell::Date(d)) => d.to_string(),
        (_, Cell::Scaled(v) | Cell::Tz(v, _)) => v.to_string(),
    }
}

fn real_text(f: f64) -> String {
    if f.is_nan() {
        "NaN".to_owned()
    } else if f.is_infinite() {
        if f > 0.0 { "inf" } else { "-inf" }.to_owned()
    } else {
        significant(f)
    }
}

/// Snowflake prints a finite REAL the way C's `%.<p>g` does, with `p` significant digits: 10,
/// plus one for each digit of the integer part after the first, up to 15.
fn significant(f: f64) -> String {
    let exponent = |text: &str| -> i32 {
        text.rsplit_once('e')
            .and_then(|(_, e)| e.parse().ok())
            .expect("scientific notation has an exponent")
    };
    let digits = (exponent(&format!("{f:e}")) + 10).clamp(10, 15);
    let rounded = format!("{f:.*e}", usize::try_from(digits - 1).expect("positive"));
    let shown = exponent(&rounded);
    let trim = |number: &str| -> String {
        if number.contains('.') {
            number
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_owned()
        } else {
            number.to_owned()
        }
    };
    if (-4..digits).contains(&shown) {
        trim(&format!(
            "{f:.*}",
            usize::try_from(digits - 1 - shown).expect("non-negative")
        ))
    } else {
        let (mantissa, _) = rounded.split_once('e').expect("scientific notation");
        let sign = if shown < 0 { '-' } else { '+' };
        format!("{}e{sign}{:02}", trim(mantissa), shown.abs())
    }
}

fn arrow_column(kind: Kind, cells: &[Option<Cell>]) -> (ArrayRef, u64) {
    let scaled = || {
        cells.iter().map(|c| match c {
            Some(Cell::Scaled(v)) => Some(*v),
            _ => None,
        })
    };
    match kind {
        Kind::Fixed { precision, scale } => fixed_column(scaled(), cells.len(), precision, scale),
        Kind::Real => {
            let mut b = Float64Builder::with_capacity(cells.len());
            b.extend(cells.iter().map(|c| match c {
                Some(Cell::Real(f)) => Some(*f),
                _ => None,
            }));
            (Arc::new(b.finish()), 8)
        }
        Kind::Text | Kind::SemiStructured => {
            let mut b = StringBuilder::new();
            for c in cells {
                match c {
                    Some(Cell::Text(t)) => b.append_value(t),
                    _ => b.append_null(),
                }
            }
            (Arc::new(b.finish()), 0)
        }
        Kind::Binary => {
            let mut b = BinaryBuilder::new();
            for c in cells {
                match c {
                    Some(Cell::Binary(v)) => b.append_value(v),
                    _ => b.append_null(),
                }
            }
            (Arc::new(b.finish()), 0)
        }
        Kind::Boolean => {
            let mut b = BooleanBuilder::with_capacity(cells.len());
            b.extend(cells.iter().map(|c| match c {
                Some(Cell::Boolean(v)) => Some(*v),
                _ => None,
            }));
            (Arc::new(b.finish()), 1)
        }
        Kind::Date => {
            let mut b = Date32Builder::with_capacity(cells.len());
            b.extend(cells.iter().map(|c| match c {
                Some(Cell::Date(v)) => Some(*v),
                _ => None,
            }));
            (Arc::new(b.finish()), 4)
        }
        Kind::Time { scale } => {
            if scale <= 4 {
                let mut b = Int32Builder::with_capacity(cells.len());
                b.extend(
                    scaled().map(|v| {
                        v.map(|v| i32::try_from(v).expect("a time of day at scale 4 fits"))
                    }),
                );
                (Arc::new(b.finish()), 4)
            } else {
                let mut b = Int64Builder::with_capacity(cells.len());
                b.extend(
                    scaled().map(|v| v.map(|v| i64::try_from(v).expect("a time of day fits"))),
                );
                (Arc::new(b.finish()), 8)
            }
        }
        Kind::Ntz { scale } | Kind::Ltz { scale } => {
            let values: Vec<Option<i128>> = scaled().collect();
            if scale <= 7
                && let Some(column) = one_field(&values)
            {
                return (Arc::new(column), 8);
            }
            let (epoch, fraction) = split(&values, scale);
            let nulls = NullBuffer::from(values.iter().map(Option::is_some).collect::<Vec<_>>());
            let fields = Fields::from(vec![
                Field::new("epoch", DataType::Int64, true),
                Field::new("fraction", DataType::Int32, true),
            ]);
            let array = StructArray::new(
                fields,
                vec![Arc::new(epoch), Arc::new(fraction)],
                Some(nulls),
            );
            (Arc::new(array), 16)
        }
        Kind::Tz { scale } => {
            let values: Vec<Option<i128>> = cells
                .iter()
                .map(|c| match c {
                    Some(Cell::Tz(v, _)) => Some(*v),
                    _ => None,
                })
                .collect();
            let timezone: Int32Array = cells
                .iter()
                .map(|c| match c {
                    Some(Cell::Tz(_, offset)) => Some(offset + 1440),
                    _ => None,
                })
                .collect();
            let nulls = NullBuffer::from(values.iter().map(Option::is_some).collect::<Vec<_>>());
            if scale <= 7
                && let Some(epoch) = one_field(&values)
            {
                let fields = Fields::from(vec![
                    Field::new("epoch", DataType::Int64, true),
                    Field::new("timezone", DataType::Int32, true),
                ]);
                let array = StructArray::new(
                    fields,
                    vec![Arc::new(epoch), Arc::new(timezone)],
                    Some(nulls),
                );
                return (Arc::new(array), 8);
            }
            let (epoch, fraction) = split(&values, scale);
            let fields = Fields::from(vec![
                Field::new("epoch", DataType::Int64, true),
                Field::new("fraction", DataType::Int32, true),
                Field::new("timezone", DataType::Int32, true),
            ]);
            let array = StructArray::new(
                fields,
                vec![Arc::new(epoch), Arc::new(fraction), Arc::new(timezone)],
                Some(nulls),
            );
            (Arc::new(array), 16)
        }
    }
}

fn with_children(array: ArrayRef, metadata: &HashMap<String, String>, nullable: bool) -> ArrayRef {
    let Some(parts) = array.as_struct_opt() else {
        return array;
    };
    let (fields, columns, nulls) = parts.clone().into_parts();
    let fields: Fields = fields
        .iter()
        .map(|f| {
            f.as_ref()
                .clone()
                .with_nullable(nullable)
                .with_metadata(metadata.clone())
        })
        .collect();
    Arc::new(StructArray::new(fields, columns, nulls))
}

fn fixed_column(
    values: impl Iterator<Item = Option<i128>>,
    len: usize,
    precision: u32,
    scale: u32,
) -> (ArrayRef, u64) {
    let values: Vec<Option<i128>> = values.collect();
    let fits = |min: i128, max: i128| values.iter().flatten().all(|v| (min..=max).contains(v));
    if fits(i8::MIN.into(), i8::MAX.into()) {
        let mut b = Int8Builder::with_capacity(len);
        b.extend(
            values
                .iter()
                .map(|v| v.map(|v| i8::try_from(v).expect("checked"))),
        );
        (Arc::new(b.finish()), 1)
    } else if fits(i16::MIN.into(), i16::MAX.into()) {
        let mut b = Int16Builder::with_capacity(len);
        b.extend(
            values
                .iter()
                .map(|v| v.map(|v| i16::try_from(v).expect("checked"))),
        );
        (Arc::new(b.finish()), 2)
    } else if fits(i32::MIN.into(), i32::MAX.into()) {
        let mut b = Int32Builder::with_capacity(len);
        b.extend(
            values
                .iter()
                .map(|v| v.map(|v| i32::try_from(v).expect("checked"))),
        );
        (Arc::new(b.finish()), 4)
    } else if fits(i64::MIN.into(), i64::MAX.into()) {
        let mut b = Int64Builder::with_capacity(len);
        b.extend(
            values
                .iter()
                .map(|v| v.map(|v| i64::try_from(v).expect("checked"))),
        );
        (Arc::new(b.finish()), 8)
    } else {
        let array = values
            .into_iter()
            .collect::<Decimal128Array>()
            .with_precision_and_scale(
                u8::try_from(precision.min(38)).expect("at most 38"),
                i8::try_from(scale).expect("at most 38"),
            )
            .expect("precision and scale are valid");
        (Arc::new(array), 16)
    }
}

fn one_field(values: &[Option<i128>]) -> Option<Int64Array> {
    values
        .iter()
        .map(|v| v.map(i64::try_from).transpose().ok())
        .collect::<Option<Int64Array>>()
}

fn split(values: &[Option<i128>], scale: u32) -> (Int64Array, Int32Array) {
    let unit = 10i128.pow(scale);
    let to_nanos = 10i128.pow(9 - scale);
    let epoch = values
        .iter()
        .map(|v| v.map(|v| i64::try_from(v.div_euclid(unit)).expect("a Snowflake timestamp fits")))
        .collect();
    let fraction = values
        .iter()
        .map(|v| v.map(|v| i32::try_from(v.rem_euclid(unit) * to_nanos).expect("under a second")))
        .collect();
    (epoch, fraction)
}

/// Snowflake: TEXT, BINARY, BOOLEAN, TIME and TIMESTAMP_LTZ fields carry a `physicalType`
/// and only the lengths or the precision and scale that type needs; their fields and struct
/// children are always nullable. Other types carry the full set of keys, and their
/// nullability follows the row type.
fn physical(kind: Kind, byte_length: u64) -> Option<String> {
    match kind {
        Kind::Text | Kind::Binary => Some("LOB".to_owned()),
        Kind::Boolean | Kind::Time { .. } | Kind::Ltz { .. } => Some(format!("SB{byte_length}")),
        _ => None,
    }
}

fn metadata(column: &RowType, kind: Kind, byte_length: u64) -> HashMap<String, String> {
    let logical = match kind {
        Kind::Fixed { .. } => "FIXED".to_owned(),
        Kind::Real => "REAL".to_owned(),
        Kind::Ntz { .. } => "TIMESTAMP_NTZ".to_owned(),
        Kind::Ltz { .. } => "TIMESTAMP_LTZ".to_owned(),
        Kind::Tz { .. } => "TIMESTAMP_TZ".to_owned(),
        _ => column.kind.to_ascii_uppercase(),
    };
    let scale = match kind {
        Kind::Fixed { scale, .. }
        | Kind::Time { scale }
        | Kind::Ntz { scale }
        | Kind::Ltz { scale }
        | Kind::Tz { scale } => scale,
        _ => column.scale.unwrap_or(0),
    };
    let mut metadata = HashMap::from([("logicalType".to_owned(), logical)]);
    match (physical(kind, byte_length), kind) {
        (Some(physical), Kind::Text | Kind::Binary) => metadata.extend([
            ("physicalType".to_owned(), physical),
            (
                "charLength".to_owned(),
                column.length.unwrap_or(0).to_string(),
            ),
            (
                "byteLength".to_owned(),
                column.byte_length.unwrap_or(0).to_string(),
            ),
        ]),
        (Some(physical), Kind::Boolean) => {
            metadata.insert("physicalType".to_owned(), physical);
        }
        (Some(physical), _) => metadata.extend([
            ("physicalType".to_owned(), physical),
            (
                "precision".to_owned(),
                column.precision.unwrap_or(0).to_string(),
            ),
            ("scale".to_owned(), scale.to_string()),
        ]),
        (None, _) => {
            let (char_length, byte_length) = match kind {
                Kind::SemiStructured => (
                    column.length.unwrap_or(SEMI_STRUCTURED_LENGTH),
                    column.byte_length.unwrap_or(SEMI_STRUCTURED_LENGTH),
                ),
                _ => (column.length.unwrap_or(0), byte_length),
            };
            metadata.extend([
                (
                    "precision".to_owned(),
                    column.precision.unwrap_or(38).to_string(),
                ),
                ("scale".to_owned(), scale.to_string()),
                ("charLength".to_owned(), char_length.to_string()),
                ("byteLength".to_owned(), byte_length.to_string()),
                ("finalType".to_owned(), "T".to_owned()),
            ]);
        }
    }
    metadata
}

/// Re-indents JSON text the way Snowflake prints semi-structured values: two spaces per
/// level, one element or member per line, `": "` between a key and its value, and empty
/// arrays and objects as `[]` and `{}`. Scalars, including Snowflake's `undefined`, keep their
/// text. Returns `None` when brackets or quotes do not balance.
fn pretty(text: &str) -> Option<String> {
    let mut out = String::with_capacity(text.len() * 2);
    let mut depth = 0usize;
    let mut chars = text.chars().peekable();
    let newline = |out: &mut String, depth: usize| {
        out.push('\n');
        out.extend(std::iter::repeat_n(' ', depth * 2));
    };
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                out.push('"');
                loop {
                    let c = chars.next()?;
                    out.push(c);
                    match c {
                        '\\' => out.push(chars.next()?),
                        '"' => break,
                        _ => {}
                    }
                }
            }
            '{' | '[' => {
                while chars.next_if(|c| c.is_whitespace()).is_some() {}
                let close = if c == '{' { '}' } else { ']' };
                if chars.next_if_eq(&close).is_some() {
                    out.push(c);
                    out.push(close);
                } else {
                    depth += 1;
                    out.push(c);
                    newline(&mut out, depth);
                }
            }
            '}' | ']' => {
                depth = depth.checked_sub(1)?;
                newline(&mut out, depth);
                out.push(c);
            }
            ',' => {
                out.push(',');
                newline(&mut out, depth);
            }
            ':' => out.push_str(": "),
            c if c.is_whitespace() => {}
            c => out.push(c),
        }
    }
    (depth == 0).then_some(out)
}
