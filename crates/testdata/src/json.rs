use std::collections::BTreeMap;
use std::fmt::{self, Write};

/// A semi-structured value. Numbers keep the exact text they were written with, and object keys
/// are kept in byte order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Json {
    Null,
    Bool(bool),
    Number(JsonNumber),
    String(String),
    Array(Vec<Json>),
    Object(BTreeMap<String, Json>),
}

/// A JSON number in plain decimal form: an optional `-`, integer digits without leading zeros,
/// and optionally `.` with fraction digits that do not end in `0`, at most 38 digits in all,
/// and never `-0`.
///
/// These are the numbers Snowflake parses as exact INTEGER or DECIMAL values and prints back
/// unchanged. It rewrites other spellings (`12.50` as `12.5`, `-0` as `0`) and parses
/// exponent forms as DOUBLE, printed with 16 significant digits, so a digest over those
/// spellings could not be reproduced from Snowflake's copy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonNumber(String);

impl JsonNumber {
    /// Returns `None` unless `text` is in plain decimal form.
    pub fn new(text: &str) -> Option<Self> {
        let unsigned = text.strip_prefix('-').unwrap_or(text);
        let (int, frac) = match unsigned.split_once('.') {
            Some((int, frac)) if !frac.is_empty() && !frac.ends_with('0') => (int, frac),
            Some(_) => return None,
            None => (unsigned, ""),
        };
        let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        let valid = !int.is_empty()
            && digits(int)
            && digits(frac)
            && (int == "0" || !int.starts_with('0'))
            && int.len() + frac.len() <= 38
            && !(text.starts_with('-') && int == "0" && frac.is_empty());
        valid.then(|| Self(text.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A number whose text is not in [`JsonNumber`]'s plain decimal form.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} is not a plain decimal JSON number")]
pub struct NotPlainDecimal(pub String);

impl TryFrom<serde_json::Value> for Json {
    type Error = NotPlainDecimal;

    fn try_from(v: serde_json::Value) -> Result<Self, NotPlainDecimal> {
        Ok(match v {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(b) => Self::Bool(b),
            serde_json::Value::Number(n) => {
                let text = n.to_string();
                Self::Number(JsonNumber::new(&text).ok_or(NotPlainDecimal(text))?)
            }
            serde_json::Value::String(s) => Self::String(s),
            serde_json::Value::Array(items) => Self::Array(
                items
                    .into_iter()
                    .map(Self::try_from)
                    .collect::<Result<_, _>>()?,
            ),
            serde_json::Value::Object(map) => Self::Object(
                map.into_iter()
                    .map(|(k, v)| Ok((k, Self::try_from(v)?)))
                    .collect::<Result<_, NotPlainDecimal>>()?,
            ),
        })
    }
}

impl From<i64> for Json {
    fn from(n: i64) -> Self {
        Self::Number(JsonNumber(n.to_string()))
    }
}

impl From<&str> for Json {
    fn from(s: &str) -> Self {
        Self::String(s.to_string())
    }
}

/// Writes compact JSON: no whitespace, keys in byte order, numbers as written, and strings with
/// only `"`, `\\`, U+0000 to U+001F and U+007F escaped (`\\b`, `\\f`, `\\n`, `\\r`, `\\t`, otherwise
/// `\\u00xx` in lowercase hex), the same bytes Snowflake's `TO_JSON` writes.
impl fmt::Display for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Number(n) => f.write_str(&n.0),
            Self::String(s) => write_string(f, s),
            Self::Array(items) => {
                f.write_char('[')?;
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        f.write_char(',')?;
                    }
                    write!(f, "{item}")?;
                }
                f.write_char(']')
            }
            Self::Object(map) => {
                f.write_char('{')?;
                for (i, (key, value)) in map.iter().enumerate() {
                    if i > 0 {
                        f.write_char(',')?;
                    }
                    write_string(f, key)?;
                    write!(f, ":{value}")?;
                }
                f.write_char('}')
            }
        }
    }
}

fn write_string(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    f.write_char('"')?;
    for c in s.chars() {
        match c {
            '"' => f.write_str("\\\"")?,
            '\\' => f.write_str("\\\\")?,
            '\u{8}' => f.write_str("\\b")?,
            '\u{c}' => f.write_str("\\f")?,
            '\n' => f.write_str("\\n")?,
            '\r' => f.write_str("\\r")?,
            '\t' => f.write_str("\\t")?,
            c if u32::from(c) < 0x20 || c == '\u{7f}' => write!(f, "\\u{:04x}", u32::from(c))?,
            c => f.write_char(c)?,
        }
    }
    f.write_char('"')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn num(text: &str) -> Json {
        Json::Number(JsonNumber::new(text).unwrap())
    }

    #[test]
    fn numbers_are_plain_decimals_snowflake_prints_back_unchanged() {
        for ok in [
            "0",
            "-1",
            "12.5",
            "-0.5",
            "0.0001",
            "9007199254740993",
            "-1.00000000000000001",
            "12345678901234567890123456789012345678",
            "0.1234567890123456789012345678901234567",
        ] {
            assert!(JsonNumber::new(ok).is_some(), "{ok}");
        }
        for bad in [
            "",
            "-",
            "-0",
            "01",
            "1.",
            ".5",
            "+1",
            "12.50",
            "1.0",
            "0.0",
            "1.25e1",
            "1E+2",
            "1e-7",
            "NaN",
            "inf",
            "0x10",
            "1 ",
            "123456789012345678901234567890123456789",
            "1.23456789012345678901234567890123456789",
        ] {
            assert!(JsonNumber::new(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn writes_compact_sorted_json_with_exact_numbers() {
        let doc = Json::Object(BTreeMap::from([
            ("z".to_string(), num("1.00000000000000001")),
            (
                "a".to_string(),
                Json::Array(vec![Json::Null, "é\"\\\n\u{1}".into()]),
            ),
            ("m".to_string(), Json::Object(BTreeMap::new())),
        ]));
        assert_eq!(
            doc.to_string(),
            r#"{"a":[null,"é\"\\\n\u0001"],"m":{},"z":1.00000000000000001}"#
        );
    }

    #[test]
    fn escapes_the_characters_snowflake_escapes() {
        let key = "\u{7f}\u{0}\u{1f}\u{80}";
        let value = "\u{7f}\u{9f}\u{a0}\u{ad}\u{2028}\u{feff}\u{fffd}\u{10ffff}/<>&'~";
        let doc = Json::Object(BTreeMap::from([(key.to_string(), value.into())]));
        assert_eq!(
            doc.to_string(),
            "{\"\\u007f\\u0000\\u001f\u{80}\":\"\\u007f\u{9f}\u{a0}\u{ad}\u{2028}\u{feff}\u{fffd}\u{10ffff}/<>&'~\"}"
        );
    }
}
