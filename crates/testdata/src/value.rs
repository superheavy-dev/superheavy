use std::fmt::Write;

use crate::Json;

/// A column type of the source, with its declared parameters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    Number { precision: u8, scale: u8 },
    Float,
    Varchar,
    Binary,
    Boolean,
    Date,
    Time { precision: u8 },
    TimestampNtz { precision: u8 },
    TimestampLtz { precision: u8 },
    TimestampTz { precision: u8 },
    Variant,
    Object,
    Array,
}

impl ColumnType {
    /// The type as written in a column definition.
    pub fn sql(self) -> String {
        match self {
            Self::Number { precision, scale } => format!("NUMBER({precision},{scale})"),
            Self::Float => "FLOAT".into(),
            Self::Varchar => "VARCHAR".into(),
            Self::Binary => "BINARY".into(),
            Self::Boolean => "BOOLEAN".into(),
            Self::Date => "DATE".into(),
            Self::Time { precision } => format!("TIME({precision})"),
            Self::TimestampNtz { precision } => format!("TIMESTAMP_NTZ({precision})"),
            Self::TimestampLtz { precision } => format!("TIMESTAMP_LTZ({precision})"),
            Self::TimestampTz { precision } => format!("TIMESTAMP_TZ({precision})"),
            Self::Variant => "VARIANT".into(),
            Self::Object => "OBJECT".into(),
            Self::Array => "ARRAY".into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
}

/// A proleptic Gregorian calendar date.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Date {
    pub year: i32,
    pub month: u8,
    pub day: u8,
}

/// A wall-clock time of day.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Time {
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub nanos: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateTime {
    pub date: Date,
    pub time: Time,
}

/// One cell.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    /// A decimal equal to `unscaled` × 10^-`scale`.
    Number {
        unscaled: i128,
        scale: u8,
    },
    Float(f64),
    Varchar(String),
    Binary(Vec<u8>),
    Boolean(bool),
    Date(Date),
    Time(Time),
    TimestampNtz(DateTime),
    /// An instant, held as its UTC wall-clock time.
    TimestampLtz(DateTime),
    /// A wall-clock time and its offset from UTC in minutes.
    TimestampTz(DateTime, i16),
    /// A semi-structured value: VARIANT, OBJECT or ARRAY.
    Json(Json),
}

impl Value {
    /// The value's canonical text, or `None` for SQL NULL.
    ///
    /// - Number: optional `-`, the integer digits without leading zeros, then `.` and exactly
    ///   `scale` fraction digits when the scale is above zero, such as `-0.50`.
    /// - Float: `NaN`, `inf`, `-inf`, or scientific notation `[-]d[.ddd]e[-]x` with the
    ///   fewest significant digits that read back as the same double and, among those, the
    ///   digits nearest the double's exact value, taking the one farther from zero on an exact
    ///   tie, such as `1.5e0`, `-0e0`, `5e-324` and `5.629499534213123e14`.
    /// - Varchar: the string itself.
    /// - Binary: lowercase hex.
    /// - Boolean: `true` or `false`.
    /// - Date: `YYYY-MM-DD`.
    /// - Time: `HH:MM:SS.fffffffff`, always nine fraction digits.
    /// - Timestamp without time zone: `YYYY-MM-DDTHH:MM:SS.fffffffff`.
    /// - Timestamp with local time zone: the UTC wall-clock time followed by `+00:00`.
    /// - Timestamp with time zone: the wall-clock time followed by its offset, `±HH:MM`.
    /// - Semi-structured: compact JSON as [`Json`]'s `Display` writes it.
    pub fn canonical_text(&self) -> Option<String> {
        Some(match self {
            Self::Null => return None,
            Self::Number { unscaled, scale } => number_text(*unscaled, *scale),
            Self::Float(f) => float_text(*f),
            Self::Varchar(s) => s.clone(),
            Self::Binary(b) => b.iter().fold(String::new(), |mut s, byte| {
                let _ = write!(s, "{byte:02x}");
                s
            }),
            Self::Boolean(b) => b.to_string(),
            Self::Date(d) => date_text(*d),
            Self::Time(t) => time_text(*t),
            Self::TimestampNtz(dt) => datetime_text(*dt),
            Self::TimestampLtz(dt) => format!("{}+00:00", datetime_text(*dt)),
            Self::TimestampTz(dt, offset) => {
                let sign = if *offset < 0 { '-' } else { '+' };
                let minutes = offset.unsigned_abs();
                format!(
                    "{}{sign}{:02}:{:02}",
                    datetime_text(*dt),
                    minutes / 60,
                    minutes % 60
                )
            }
            Self::Json(v) => v.to_string(),
        })
    }
}

fn number_text(unscaled: i128, scale: u8) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let scale = usize::from(scale);
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = padded.split_at(padded.len() - scale);
    let sign = if unscaled < 0 { "-" } else { "" };
    if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    }
}

fn float_text(f: f64) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f.is_infinite() {
        if f > 0.0 { "inf".into() } else { "-inf".into() }
    } else {
        format!("{f:e}")
    }
}

fn date_text(d: Date) -> String {
    format!("{:04}-{:02}-{:02}", d.year, d.month, d.day)
}

fn time_text(t: Time) -> String {
    format!(
        "{:02}:{:02}:{:02}.{:09}",
        t.hour, t.minute, t.second, t.nanos
    )
}

fn datetime_text(dt: DateTime) -> String {
    format!("{}T{}", date_text(dt.date), time_text(dt.time))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn text(v: Value) -> String {
        v.canonical_text().unwrap()
    }

    fn dt(y: i32, mo: u8, d: u8, h: u8, mi: u8, s: u8, nanos: u32) -> DateTime {
        DateTime {
            date: Date {
                year: y,
                month: mo,
                day: d,
            },
            time: Time {
                hour: h,
                minute: mi,
                second: s,
                nanos,
            },
        }
    }

    #[test]
    fn numbers_keep_their_declared_scale() {
        let n = |unscaled, scale| text(Value::Number { unscaled, scale });
        assert_eq!(n(0, 0), "0");
        assert_eq!(n(0, 2), "0.00");
        assert_eq!(n(-1, 2), "-0.01");
        assert_eq!(n(150, 2), "1.50");
        assert_eq!(n(-123_456_789, 6), "-123.456789");
        assert_eq!(
            n(10_i128.pow(38) - 1, 37),
            "9.9999999999999999999999999999999999999"
        );
        assert_eq!(
            n(-(10_i128.pow(38) - 1), 0),
            "-99999999999999999999999999999999999999"
        );
    }

    #[test]
    fn floats_use_shortest_round_trip_scientific_notation() {
        let f = |x| text(Value::Float(x));
        assert_eq!(f(0.0), "0e0");
        assert_eq!(f(-0.0), "-0e0");
        assert_eq!(f(1.5), "1.5e0");
        assert_eq!(f(0.1), "1e-1");
        assert_eq!(f(f64::MAX), "1.7976931348623157e308");
        assert_eq!(f(5e-324), "5e-324");
        let tie = 562_949_953_421_312.0 + 0.25;
        assert_eq!(f(tie), "5.629499534213123e14");
        assert_eq!(f(-tie), "-5.629499534213123e14");
        assert_eq!(f(f64::NAN), "NaN");
        assert_eq!(f(f64::NEG_INFINITY), "-inf");
    }

    #[test]
    fn temporal_values_always_print_nine_fraction_digits() {
        assert_eq!(
            text(Value::TimestampNtz(dt(
                1969,
                12,
                31,
                23,
                59,
                59,
                999_999_999
            ))),
            "1969-12-31T23:59:59.999999999"
        );
        assert_eq!(
            text(Value::TimestampLtz(dt(2038, 1, 19, 3, 14, 8, 0))),
            "2038-01-19T03:14:08.000000000+00:00"
        );
        assert_eq!(
            text(Value::TimestampTz(dt(2026, 11, 1, 1, 30, 0, 1_000), -480)),
            "2026-11-01T01:30:00.000001000-08:00"
        );
        assert_eq!(
            text(Value::TimestampTz(dt(1700, 1, 1, 0, 0, 0, 0), 345)),
            "1700-01-01T00:00:00.000000000+05:45"
        );
        assert_eq!(
            text(Value::Time(dt(2000, 1, 1, 7, 5, 3, 120).time)),
            "07:05:03.000000120"
        );
    }

    #[test]
    fn other_types() {
        assert_eq!(text(Value::Binary(vec![0x00, 0xab, 0xff])), "00abff");
        assert_eq!(text(Value::Binary(vec![])), "");
        assert_eq!(text(Value::Boolean(false)), "false");
        assert_eq!(text(Value::Varchar("  a ".into())), "  a ");
        assert_eq!(
            text(Value::Json(
                json!({"z": 1, "a": [null, "é"], "m": {}}).into()
            )),
            r#"{"a":[null,"é"],"m":{},"z":1}"#
        );
        assert_eq!(text(Value::Json(Json::Null)), "null");
        assert_eq!(Value::Null.canonical_text(), None);
    }
}
