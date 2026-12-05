//! Comparison of DuckDB results with Snowflake's, in Snowflake's canonical text for each type.

#![allow(
    dead_code,
    reason = "each test binary uses a different part of the oracle"
)]

use duckdb::Connection;
use superheavy_translate::{SqlType, TimestampMapping};

pub const NULL: &str = "\\N";

/// Snowflake's answer to one statement: its rowtype and rows as text (`None` for SQL NULL),
/// or its error.
pub struct Expected {
    pub columns: Vec<[String; 2]>,
    pub rows: Vec<Vec<Option<String>>>,
    pub error: Option<String>,
}

#[derive(Clone)]
pub struct EngineResult {
    pub columns: Vec<(String, String)>,
    pub rows: Vec<Vec<Option<String>>>,
}

pub fn run_engine(conn: &Connection, sql: &str) -> Result<EngineResult, String> {
    let mut describe = conn
        .prepare(&format!("DESCRIBE {sql}"))
        .map_err(|e| e.to_string())?;
    let columns: Vec<(String, String)> = describe
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|e| e.to_string())?
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())?;
    let mut stmt = conn
        .prepare(&format!(
            "SELECT CAST(COLUMNS(*) AS VARCHAR) FROM ({sql}) AS q"
        ))
        .map_err(|e| e.to_string())?;
    let width = columns.len();
    let rows = stmt
        .query_map([], |row| {
            (0..width)
                .map(|i| row.get::<_, Option<String>>(i))
                .collect::<Result<Vec<_>, _>>()
        })
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    Ok(EngineResult { columns, rows })
}

pub fn decimal_digits(text: &str) -> Option<(bool, String, String)> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if int.is_empty() && frac.is_empty()
        || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let int = int.trim_start_matches('0');
    Some((
        negative,
        if int.is_empty() {
            "0".into()
        } else {
            int.into()
        },
        frac.into(),
    ))
}

/// The value in Snowflake's canonical text for `ty`, or why DuckDB's value cannot be
/// encoded in that type without loss.
/// Whether DuckDB's column type can carry Snowflake's type without loss of meaning, checked
/// on the column so an all-NULL column of the wrong type still fails.
pub fn encodable(duck_type: &str, ty: SqlType) -> Result<(), String> {
    let duck = duck_type.to_ascii_uppercase();
    let ok = match ty {
        SqlType::Number { .. } => {
            ["TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"].contains(&duck.as_str())
                || duck.starts_with("DECIMAL")
        }
        SqlType::Float => duck == "DOUBLE",
        SqlType::Varchar => duck == "VARCHAR",
        SqlType::Boolean => duck == "BOOLEAN",
        SqlType::Date => duck == "DATE",
        SqlType::TimestampNtz { .. } => {
            duck.starts_with("TIMESTAMP") && !duck.contains("TIME ZONE")
        }
        _ => false,
    };
    if ok {
        Ok(())
    } else {
        Err(format!("{duck} where Snowflake returns {ty}"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorClass {
    DivisionByZero,
    Overflow,
    Conversion,
}

/// The class of a Snowflake or DuckDB error message; two errors agree only when both have
/// the same known class. A Snowflake error is classed by its leading error code, from
/// https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses; a DuckDB error by
/// its leading error type and, where that type is shared, its first diagnostic. Bind, parse
/// and catalog errors have no class.
pub fn error_class(message: &str) -> Option<ErrorClass> {
    let code = message.split_once(' ').map_or(message, |(code, _)| code);
    match code {
        "100051" => return Some(ErrorClass::DivisionByZero),
        "100046" => return Some(ErrorClass::Overflow),
        "100037" | "100038" | "100040" => return Some(ErrorClass::Conversion),
        _ => {}
    }
    let first = message.lines().next().unwrap_or("");
    if first.starts_with("Out of Range Error: ") {
        Some(ErrorClass::Overflow)
    } else if let Some(rest) = first.strip_prefix("Conversion Error: ") {
        if rest.ends_with("out of range!") || rest.starts_with("Could not cast value ") {
            Some(ErrorClass::Overflow)
        } else if rest.starts_with("Could not convert string 'Division by zero' ") {
            Some(ErrorClass::DivisionByZero)
        } else if rest.starts_with("Could not convert string ") {
            Some(ErrorClass::Conversion)
        } else {
            None
        }
    } else if first == "Invalid Input Error: Division by zero" {
        Some(ErrorClass::DivisionByZero)
    } else if first == "Invalid Input Error: Boolean value is not recognized" {
        Some(ErrorClass::Conversion)
    } else {
        None
    }
}

pub fn canonical(value: &str, duck_type: &str, ty: SqlType) -> Result<String, String> {
    encodable(duck_type, ty)?;
    match ty {
        SqlType::Number { scale, .. } => {
            let (negative, int, frac) =
                decimal_digits(value).ok_or_else(|| format!("not a decimal: {value}"))?;
            let scale = scale as usize;
            if frac.len() > scale && frac[scale..].bytes().any(|b| b != b'0') {
                return Err(format!("{value} does not fit scale {scale}"));
            }
            let mut frac: String = frac.chars().take(scale).collect();
            while frac.len() < scale {
                frac.push('0');
            }
            let zero = int == "0" && frac.bytes().all(|b| b == b'0');
            let sign = if negative && !zero { "-" } else { "" };
            Ok(if scale == 0 {
                format!("{sign}{int}")
            } else {
                format!("{sign}{int}.{frac}")
            })
        }
        SqlType::Float => {
            let v: f64 = value.parse().map_err(|_| format!("not a float: {value}"))?;
            Ok(float_text(v))
        }
        SqlType::Boolean => Ok(value.to_ascii_lowercase()),
        SqlType::TimestampNtz { .. } => {
            let (date_time, frac) = value.split_once('.').unwrap_or((value, ""));
            Ok(format!("{date_time}.{frac:0<9}"))
        }
        _ => Ok(value.to_string()),
    }
}

pub fn float_text(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v.is_infinite() {
        if v > 0.0 { "inf".into() } else { "-inf".into() }
    } else {
        format!("{v:e}")
    }
}

pub fn snowflake_canonical(value: &str, ty: SqlType) -> String {
    match ty {
        SqlType::Float => value
            .parse::<f64>()
            .map(float_text)
            .unwrap_or_else(|_| value.into()),
        SqlType::Boolean => value.to_ascii_lowercase(),
        SqlType::TimestampNtz { .. } => {
            let (date_time, frac) = value.split_once('.').unwrap_or((value, ""));
            format!("{date_time}.{frac:0<9}")
        }
        _ => value.to_string(),
    }
}

pub fn compare(
    label: &str,
    expected: &Expected,
    ordered: bool,
    result: Result<EngineResult, String>,
) -> Result<(), String> {
    let result = match (&expected.error, result) {
        (Some(error), Err(e)) => {
            return match (error_class(error), error_class(&e)) {
                (Some(a), Some(b)) if a == b => Ok(()),
                _ => Err(format!(
                    "Snowflake errors ({error}) but DuckDB errors differently ({e})"
                )),
            };
        }
        (Some(error), Ok(_)) => {
            return Err(format!(
                "Snowflake errors ({error}) but DuckDB returned rows"
            ));
        }
        (None, Err(e)) => return Err(format!("DuckDB errors: {e}")),
        (None, Ok(result)) => result,
    };
    if result.columns.len() != expected.columns.len() {
        return Err("column count".into());
    }
    let mut types = Vec::new();
    for ((name, duck), [sf_name, sf_type]) in result.columns.iter().zip(&expected.columns) {
        if name != sf_name {
            return Err(format!(
                "column name {name} where Snowflake returns {sf_name}"
            ));
        }
        let ty = SqlType::parse(sf_type, TimestampMapping::Ntz)
            .unwrap_or_else(|| panic!("{label}: recorded type {sf_type}"));
        if let Err(e) = encodable(duck, ty) {
            return Err(format!("column {name}: {e}"));
        }
        types.push((duck.clone(), ty));
    }
    let mut ours = Vec::new();
    for row in &result.rows {
        let mut out = Vec::new();
        for (value, (duck, ty)) in row.iter().zip(&types) {
            out.push(match value {
                None => None,
                Some(v) => Some(canonical(v, duck, *ty)?),
            });
        }
        ours.push(out);
    }
    let mut theirs: Vec<Vec<Option<String>>> = expected
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .zip(&types)
                .map(|(v, (_, ty))| v.as_ref().map(|v| snowflake_canonical(v, *ty)))
                .collect()
        })
        .collect();
    if !ordered {
        ours.sort_by_cached_key(|r| (shown(r), r.clone()));
        theirs.sort_by_cached_key(|r| (shown(r), r.clone()));
    }
    if ours == theirs {
        Ok(())
    } else {
        let ours: Vec<Vec<String>> = ours.iter().map(|r| shown(r)).collect();
        let theirs: Vec<Vec<String>> = theirs.iter().map(|r| shown(r)).collect();
        Err(format!("rows {ours:?} where Snowflake returns {theirs:?}"))
    }
}

fn shown(row: &[Option<String>]) -> Vec<String> {
    row.iter()
        .map(|v| v.clone().unwrap_or_else(|| NULL.to_string()))
        .collect()
}
