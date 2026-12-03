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
    /// - Float: `NaN`, `inf`, `-inf`, or C's `printf("%.17g")`: the value rounded to 17
    ///   significant digits (exact ties to even), printed in fixed notation when the decimal
    ///   exponent is from -4 to 16 and otherwise as `d.ddde±XX` with at least two exponent
    ///   digits, with trailing fraction zeros and a bare `.` removed, such as `0`, `-0`,
    ///   `1.5`, `0.10000000000000001` and `1.7976931348623157e+308`.
    /// - Varchar: the string itself.
    /// - Binary: lowercase hex.
    /// - Boolean: `true` or `false`.
    /// - Date: `YYYY-MM-DD`.
    /// - Time: `HH:MM:SS.fffffffff`, always nine fraction digits.
    /// - Timestamp without time zone: `YYYY-MM-DDTHH:MM:SS.fffffffff`.
    /// - Timestamp with local time zone: the UTC wall-clock time followed by `Z`.
    /// - Timestamp with time zone: the wall-clock time followed by its offset, `±HH:MM`, or `Z`
    ///   for a zero offset.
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
            Self::TimestampLtz(dt) => format!("{}Z", datetime_text(*dt)),
            Self::TimestampTz(dt, 0) => format!("{}Z", datetime_text(*dt)),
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
        return "NaN".into();
    }
    let sign = if f.is_sign_negative() { "-" } else { "" };
    if f.is_infinite() {
        return format!("{sign}inf");
    }
    if f == 0.0 {
        return format!("{sign}0");
    }
    let scientific = format!("{:.16e}", f.abs());
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific notation");
    let exponent: i32 = exponent.parse().expect("integer exponent");
    let digits = mantissa.replace('.', "");
    let trim = |s: String| {
        if s.contains('.') {
            s.trim_end_matches('0').trim_end_matches('.').to_string()
        } else {
            s
        }
    };
    if !(-4..17).contains(&exponent) {
        let mantissa = trim(format!("{}.{}", &digits[..1], &digits[1..]));
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        return format!("{sign}{mantissa}e{exponent_sign}{:02}", exponent.abs());
    }
    let fixed = if exponent >= 0 {
        let (int, frac) = digits.split_at(usize::try_from(exponent).expect("0..17") + 1);
        format!("{int}.{frac}")
    } else {
        let zeros = "0".repeat(usize::try_from(-exponent - 1).expect("0..4"));
        format!("0.{zeros}{digits}")
    };
    format!("{sign}{}", trim(fixed))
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
    fn floats_print_like_printf_17g() {
        let f = |x| text(Value::Float(x));
        assert_eq!(f(0.0), "0");
        assert_eq!(f(-0.0), "-0");
        assert_eq!(f(1.5), "1.5");
        assert_eq!(f(-2.25), "-2.25");
        assert_eq!(f(123.0), "123");
        assert_eq!(f(0.1), "0.10000000000000001");
        assert_eq!(f(1.0 / 3.0), "0.33333333333333331");
        assert_eq!(f(0.0001), "0.0001");
        assert_eq!(f(0.00001), "1.0000000000000001e-05");
        assert_eq!(f(1e16), "10000000000000000");
        assert_eq!(f(1e17), "1e+17");
        assert_eq!(f(12_345_678_901_234_567.0), "12345678901234568");
        assert_eq!(f(f64::MAX), "1.7976931348623157e+308");
        assert_eq!(f(f64::MIN_POSITIVE), "2.2250738585072014e-308");
        assert_eq!(f(5e-324), "4.9406564584124654e-324");
        assert_eq!(f(2_251_799_813_685_247.0 + 0.25), "2251799813685247.2");
        assert_eq!(f(2_251_799_813_685_247.0 + 0.75), "2251799813685247.8");
        assert_eq!(f(f64::NAN), "NaN");
        assert_eq!(f(f64::INFINITY), "inf");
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
            "2038-01-19T03:14:08.000000000Z"
        );
        assert_eq!(
            text(Value::TimestampTz(dt(2026, 11, 1, 1, 30, 0, 1_000), -480)),
            "2026-11-01T01:30:00.000001000-08:00"
        );
        assert_eq!(
            text(Value::TimestampTz(dt(2024, 2, 29, 0, 0, 0, 0), 0)),
            "2024-02-29T00:00:00.000000000Z"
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
                json!({"z": 1, "a": [null, "é"], "m": {}})
                    .try_into()
                    .unwrap()
            )),
            r#"{"a":[null,"é"],"m":{},"z":1}"#
        );
        assert_eq!(text(Value::Json(Json::Null)), "null");
        assert_eq!(Value::Null.canonical_text(), None);
    }
}
