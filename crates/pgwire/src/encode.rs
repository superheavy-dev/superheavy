//! Result values in Postgres's text and binary formats, from
//! https://www.postgresql.org/docs/current/protocol-overview.html#PROTOCOL-FORMAT-CODES and the
//! send/recv functions of each type in the Postgres source.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use superheavy_translate::{OutputColumn, SqlType};

use crate::protocol::{Field, format_of};

/// One result row, each value encoded or NULL.
pub(crate) type Row = Vec<Option<Vec<u8>>>;

pub(crate) const BOOL: u32 = 16;
pub(crate) const BYTEA: u32 = 17;
pub(crate) const INT8: u32 = 20;
pub(crate) const INT2: u32 = 21;
pub(crate) const INT4: u32 = 23;
pub(crate) const TEXT: u32 = 25;
pub(crate) const FLOAT4: u32 = 700;
pub(crate) const FLOAT8: u32 = 701;
pub(crate) const UNKNOWN: u32 = 705;
pub(crate) const VARCHAR: u32 = 1043;
pub(crate) const DATE: u32 = 1082;
pub(crate) const TIME: u32 = 1083;
pub(crate) const TIMESTAMP: u32 = 1114;
pub(crate) const TIMESTAMPTZ: u32 = 1184;
pub(crate) const NUMERIC: u32 = 1700;

/// Microseconds from the Unix epoch to 2000-01-01, the Postgres epoch.
const POSTGRES_EPOCH_MICROS: i64 = 946_684_800_000_000;
const POSTGRES_EPOCH_DAYS: i32 = 10_957;

/// The Postgres type a Snowflake result type is sent as. A NUMBER with no scale and at most
/// 18 digits always fits a bigint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PgType {
    Bool,
    Int8,
    Numeric,
    Float8,
    Text,
    Bytea,
    Date,
    Time,
    Timestamp,
    Timestamptz,
}

impl PgType {
    pub fn of(ty: Option<SqlType>) -> Self {
        match ty {
            Some(SqlType::Number {
                precision,
                scale: 0,
            }) if precision <= 18 => Self::Int8,
            Some(SqlType::Number { .. }) => Self::Numeric,
            Some(SqlType::Float) => Self::Float8,
            Some(SqlType::Binary) => Self::Bytea,
            Some(SqlType::Boolean) => Self::Bool,
            Some(SqlType::Date) => Self::Date,
            Some(SqlType::Time { .. }) => Self::Time,
            Some(SqlType::TimestampNtz { .. }) => Self::Timestamp,
            Some(SqlType::TimestampLtz { .. } | SqlType::TimestampTz { .. }) => Self::Timestamptz,
            Some(SqlType::Varchar | SqlType::Variant | SqlType::Object | SqlType::Array) | None => {
                Self::Text
            }
        }
    }

    pub fn oid(self) -> u32 {
        match self {
            Self::Bool => BOOL,
            Self::Int8 => INT8,
            Self::Numeric => NUMERIC,
            Self::Float8 => FLOAT8,
            Self::Text => TEXT,
            Self::Bytea => BYTEA,
            Self::Date => DATE,
            Self::Time => TIME,
            Self::Timestamp => TIMESTAMP,
            Self::Timestamptz => TIMESTAMPTZ,
        }
    }

    fn size(self) -> i16 {
        match self {
            Self::Bool => 1,
            Self::Int8 | Self::Float8 | Self::Time | Self::Timestamp | Self::Timestamptz => 8,
            Self::Date => 4,
            Self::Numeric | Self::Text | Self::Bytea => -1,
        }
    }
}

/// The row description of `output`. Snowflake folds unquoted names to upper case and Postgres
/// to lower case, so a name with no lower-case letter is described in lower case.
pub(crate) fn fields(output: &[OutputColumn]) -> Vec<Field> {
    output
        .iter()
        .map(|c| {
            let ty = PgType::of(c.ty);
            let name = match &c.name {
                Some(n) if !n.0.chars().any(char::is_lowercase) => n.0.to_lowercase(),
                Some(n) => n.0.clone(),
                None => "?column?".into(),
            };
            Field {
                name,
                oid: ty.oid(),
                size: ty.size(),
            }
        })
        .collect()
}

/// Every row of `batches`, each value in the format `formats` asks for its column.
pub(crate) fn rows(
    output: &[OutputColumn],
    batches: &[RecordBatch],
    formats: &[i16],
) -> Result<Vec<Row>, String> {
    let mut rows = Vec::new();
    for batch in batches {
        if batch.num_columns() != output.len() {
            return Err("encode:columns".into());
        }
        let columns = output
            .iter()
            .zip(batch.columns())
            .enumerate()
            .map(|(i, (o, array))| {
                let binary = match format_of(formats, i) {
                    0 => false,
                    1 => true,
                    _ => return Err("encode:format".to_string()),
                };
                column(PgType::of(o.ty), array.as_ref(), binary)
            })
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            rows.push(columns.iter().map(|c| c[row].clone()).collect());
        }
    }
    Ok(rows)
}

fn column(ty: PgType, array: &dyn Array, binary: bool) -> Result<Row, String> {
    (0..array.len())
        .map(|i| {
            if array.is_null(i) {
                return Ok(None);
            }
            value(ty, array, i, binary).map(Some)
        })
        .collect()
}

fn value(ty: PgType, array: &dyn Array, i: usize, binary: bool) -> Result<Vec<u8>, String> {
    let unsupported = || format!("encode:{:?} as {ty:?}", array.data_type());
    match ty {
        PgType::Bool => {
            let v = array.as_boolean_opt().ok_or_else(unsupported)?.value(i);
            Ok(if binary {
                vec![u8::from(v)]
            } else {
                (if v { "t" } else { "f" }).into()
            })
        }
        PgType::Int8 => {
            let (unscaled, scale) = decimal(array, i).ok_or_else(unsupported)?;
            let v = i64::try_from(unscaled)
                .ok()
                .filter(|_| scale == 0)
                .ok_or_else(unsupported)?;
            Ok(if binary {
                v.to_be_bytes().to_vec()
            } else {
                v.to_string().into_bytes()
            })
        }
        PgType::Numeric => {
            let (unscaled, scale) = decimal(array, i).ok_or_else(unsupported)?;
            Ok(if binary {
                numeric_binary(unscaled, scale)
            } else {
                numeric_text(unscaled, scale).into_bytes()
            })
        }
        PgType::Float8 => {
            let v = if let Some(a) = array.as_primitive_opt::<Float64Type>() {
                a.value(i)
            } else {
                f64::from(
                    array
                        .as_primitive_opt::<Float32Type>()
                        .ok_or_else(unsupported)?
                        .value(i),
                )
            };
            Ok(if binary {
                v.to_bits().to_be_bytes().to_vec()
            } else {
                float_text(v).into_bytes()
            })
        }
        PgType::Text => {
            let s = text(array, i).ok_or_else(unsupported)?;
            Ok(s.as_bytes().to_vec())
        }
        PgType::Bytea => {
            let b = bytes(array, i).ok_or_else(unsupported)?;
            Ok(if binary {
                b.to_vec()
            } else {
                let mut s = String::from("\\x");
                for byte in b {
                    s.push_str(&format!("{byte:02x}"));
                }
                s.into_bytes()
            })
        }
        PgType::Date => {
            let days = array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(unsupported)?
                .value(i);
            if binary {
                return Ok(days
                    .checked_sub(POSTGRES_EPOCH_DAYS)
                    .ok_or_else(unsupported)?
                    .to_be_bytes()
                    .to_vec());
            }
            let date = jiff::civil::date(1970, 1, 1)
                .checked_add(
                    jiff::Span::new()
                        .try_days(days)
                        .map_err(|_| unsupported())?,
                )
                .map_err(|_| unsupported())?;
            if date.year() < 1 {
                return Err(unsupported());
            }
            Ok(date.to_string().into_bytes())
        }
        PgType::Time => {
            let micros = time_micros(array, i).ok_or_else(unsupported)?;
            Ok(if binary {
                micros.to_be_bytes().to_vec()
            } else {
                let seconds = micros / 1_000_000;
                format!(
                    "{:02}:{:02}:{:02}{}",
                    seconds / 3600,
                    seconds / 60 % 60,
                    seconds % 60,
                    fraction(micros % 1_000_000)
                )
                .into_bytes()
            })
        }
        PgType::Timestamp | PgType::Timestamptz => {
            let micros = timestamp_micros(array, i).ok_or_else(unsupported)?;
            if binary {
                return Ok(micros
                    .checked_sub(POSTGRES_EPOCH_MICROS)
                    .ok_or_else(unsupported)?
                    .to_be_bytes()
                    .to_vec());
            }
            let at = jiff::Timestamp::from_microsecond(micros).map_err(|_| unsupported())?;
            let civil = at.to_zoned_datetime(jiff::tz::TimeZone::UTC).datetime();
            if civil.year() < 1 {
                return Err(unsupported());
            }
            let mut s = format!(
                "{} {:02}:{:02}:{:02}{}",
                civil.date(),
                civil.hour(),
                civil.minute(),
                civil.second(),
                fraction(i64::from(civil.subsec_nanosecond()) / 1000)
            );
            if ty == PgType::Timestamptz {
                s.push_str("+00");
            }
            Ok(s.into_bytes())
        }
    }
}

fn decimal(array: &dyn Array, i: usize) -> Option<(i128, u32)> {
    macro_rules! int {
        ($($t:ty),*) => {
            $(if let Some(a) = array.as_primitive_opt::<$t>() {
                return Some((i128::from(a.value(i)), 0));
            })*
        };
    }
    int!(
        Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type
    );
    if let (Some(a), DataType::Decimal128(_, scale)) = (
        array.as_primitive_opt::<Decimal128Type>(),
        array.data_type(),
    ) {
        return Some((a.value(i), u32::try_from(*scale).ok()?));
    }
    None
}

fn text(array: &dyn Array, i: usize) -> Option<&str> {
    if let Some(a) = array.as_string_opt::<i32>() {
        return Some(a.value(i));
    }
    if let Some(a) = array.as_string_opt::<i64>() {
        return Some(a.value(i));
    }
    array.as_string_view_opt().map(|a| a.value(i))
}

fn bytes(array: &dyn Array, i: usize) -> Option<&[u8]> {
    if let Some(a) = array.as_binary_opt::<i32>() {
        return Some(a.value(i));
    }
    if let Some(a) = array.as_binary_opt::<i64>() {
        return Some(a.value(i));
    }
    if let Some(a) = array.as_binary_view_opt() {
        return Some(a.value(i));
    }
    array.as_fixed_size_binary_opt().map(|a| a.value(i))
}

fn time_micros(array: &dyn Array, i: usize) -> Option<i64> {
    if let Some(a) = array.as_primitive_opt::<Time64MicrosecondType>() {
        return Some(a.value(i));
    }
    if let Some(a) = array.as_primitive_opt::<Time64NanosecondType>() {
        let v = a.value(i);
        return (v % 1000 == 0).then_some(v / 1000);
    }
    if let Some(a) = array.as_primitive_opt::<Time32MillisecondType>() {
        return Some(i64::from(a.value(i)) * 1000);
    }
    array
        .as_primitive_opt::<Time32SecondType>()
        .map(|a| i64::from(a.value(i)) * 1_000_000)
}

fn timestamp_micros(array: &dyn Array, i: usize) -> Option<i64> {
    if let DataType::Struct(_) = array.data_type() {
        return timestamp_micros(array.as_struct().columns().first()?.as_ref(), i);
    }
    let DataType::Timestamp(unit, _) = array.data_type() else {
        return None;
    };
    let v = array
        .as_primitive_opt::<arrow_array::types::TimestampMicrosecondType>()
        .map(|a| a.value(i))
        .or_else(|| {
            array
                .as_primitive_opt::<arrow_array::types::TimestampNanosecondType>()
                .map(|a| a.value(i))
        })
        .or_else(|| {
            array
                .as_primitive_opt::<arrow_array::types::TimestampMillisecondType>()
                .map(|a| a.value(i))
        })
        .or_else(|| {
            array
                .as_primitive_opt::<arrow_array::types::TimestampSecondType>()
                .map(|a| a.value(i))
        })?;
    match unit {
        TimeUnit::Microsecond => Some(v),
        TimeUnit::Nanosecond => (v % 1000 == 0).then_some(v / 1000),
        TimeUnit::Millisecond => v.checked_mul(1000),
        TimeUnit::Second => v.checked_mul(1_000_000),
    }
}

/// `.ffffff` without trailing zeros, or nothing for a whole second, as Postgres prints it.
fn fraction(micros: i64) -> String {
    if micros == 0 {
        return String::new();
    }
    format!(".{micros:06}").trim_end_matches('0').to_owned()
}

fn float_text(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v.is_infinite() {
        (if v > 0.0 { "Infinity" } else { "-Infinity" }).into()
    } else {
        format!("{v:?}").trim_end_matches(".0").to_owned()
    }
}

pub(crate) fn numeric_text(unscaled: i128, scale: u32) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let scale = scale as usize;
    let padded = if digits.len() <= scale {
        format!("{}{digits}", "0".repeat(scale + 1 - digits.len()))
    } else {
        digits
    };
    let (int, frac) = padded.split_at(padded.len() - scale);
    let sign = if unscaled < 0 { "-" } else { "" };
    if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    }
}

/// Postgres's binary numeric: digit count, weight of the first base-10000 digit, sign, display
/// scale, then the base-10000 digits with leading and trailing zero digits dropped.
pub(crate) fn numeric_binary(unscaled: i128, scale: u32) -> Vec<u8> {
    let text = numeric_text(unscaled, scale);
    let text = text.trim_start_matches('-');
    let (int, frac) = text.split_once('.').unwrap_or((text, ""));
    let int_pad = (4 - int.len() % 4) % 4;
    let int = format!("{}{int}", "0".repeat(int_pad));
    let frac_pad = (4 - frac.len() % 4) % 4;
    let frac = format!("{frac}{}", "0".repeat(frac_pad));
    let group = |s: &str| -> Vec<i16> {
        s.as_bytes()
            .chunks(4)
            .map(|c| {
                std::str::from_utf8(c)
                    .expect("digits")
                    .parse()
                    .expect("digits")
            })
            .collect()
    };
    let int_groups = group(&int);
    let mut digits: Vec<i16> = int_groups
        .iter()
        .chain(group(&frac).iter())
        .copied()
        .collect();
    let mut weight = i16::try_from(int_groups.len()).unwrap_or(i16::MAX) - 1;
    while digits.first() == Some(&0) {
        digits.remove(0);
        weight -= 1;
    }
    while digits.last() == Some(&0) {
        digits.pop();
    }
    if digits.is_empty() {
        weight = 0;
    }
    let sign: u16 = if unscaled < 0 { 0x4000 } else { 0 };
    let mut out = Vec::with_capacity(8 + digits.len() * 2);
    out.extend_from_slice(
        &i16::try_from(digits.len())
            .unwrap_or(i16::MAX)
            .to_be_bytes(),
    );
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&u16::try_from(scale).unwrap_or(u16::MAX).to_be_bytes());
    for d in digits {
        out.extend_from_slice(&d.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(words: &[u16]) -> Vec<u8> {
        words.iter().flat_map(|w| w.to_be_bytes()).collect()
    }

    #[test]
    fn numerics_are_written_as_postgres_writes_them() {
        assert_eq!(numeric_text(12_345_678, 4), "1234.5678");
        assert_eq!(numeric_text(-1, 3), "-0.001");
        assert_eq!(numeric_text(500, 2), "5.00");
        assert_eq!(numeric_text(0, 0), "0");
        assert_eq!(
            numeric_binary(12_345_678, 4),
            words(&[2, 0, 0, 4, 1234, 5678])
        );
        assert_eq!(numeric_binary(-1, 3), words(&[1, 0xffff, 0x4000, 3, 10]));
        assert_eq!(numeric_binary(10_000, 0), words(&[1, 1, 0, 0, 1]));
        assert_eq!(numeric_binary(0, 2), words(&[0, 0, 0, 2]));
        assert_eq!(
            numeric_binary(100_000_000_000_000_000_000, 0),
            words(&[1, 5, 0, 0, 1])
        );
    }

    #[test]
    fn columns_are_described_in_postgres_types_and_case() {
        let output = [
            OutputColumn {
                name: Some(superheavy_core::Ident("ID".into())),
                ty: Some(SqlType::Number {
                    precision: 18,
                    scale: 0,
                }),
            },
            OutputColumn {
                name: Some(superheavy_core::Ident("Mixed".into())),
                ty: Some(SqlType::Number {
                    precision: 38,
                    scale: 0,
                }),
            },
            OutputColumn {
                name: None,
                ty: Some(SqlType::TimestampTz { precision: 9 }),
            },
        ];
        let described: Vec<(String, u32)> = fields(&output)
            .into_iter()
            .map(|f| (f.name, f.oid))
            .collect();
        assert_eq!(
            described,
            vec![
                ("id".into(), INT8),
                ("Mixed".into(), NUMERIC),
                ("?column?".into(), TIMESTAMPTZ)
            ]
        );
    }

    #[test]
    fn floats_and_times_are_written_as_postgres_writes_them() {
        assert_eq!(float_text(1.5), "1.5");
        assert_eq!(float_text(10.0), "10");
        assert_eq!(float_text(f64::NEG_INFINITY), "-Infinity");
        assert_eq!(fraction(250_000), ".25");
        assert_eq!(fraction(0), "");
    }
}
