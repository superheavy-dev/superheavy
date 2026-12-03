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

/// The text of a JSON number, as the JSON grammar (RFC 8259 §6) defines it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonNumber(String);

impl JsonNumber {
    /// Returns `None` if `text` is not a JSON number.
    pub fn new(text: &str) -> Option<Self> {
        let rest = text.strip_prefix('-').unwrap_or(text);
        let int_len = rest.bytes().take_while(u8::is_ascii_digit).count();
        let (int, rest) = rest.split_at(int_len);
        if int.is_empty() || (int.len() > 1 && int.starts_with('0')) {
            return None;
        }
        let rest = match rest.strip_prefix('.') {
            Some(frac) => {
                let frac_len = frac.bytes().take_while(u8::is_ascii_digit).count();
                if frac_len == 0 {
                    return None;
                }
                &frac[frac_len..]
            }
            None => rest,
        };
        let valid = match rest.strip_prefix(['e', 'E']) {
            Some(exp) => {
                let exp = exp.strip_prefix(['+', '-']).unwrap_or(exp);
                !exp.is_empty() && exp.bytes().all(|b| b.is_ascii_digit())
            }
            None => rest.is_empty(),
        };
        valid.then(|| Self(text.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<serde_json::Value> for Json {
    fn from(v: serde_json::Value) -> Self {
        match v {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(b) => Self::Bool(b),
            serde_json::Value::Number(n) => Self::Number(JsonNumber(n.to_string())),
            serde_json::Value::String(s) => Self::String(s),
            serde_json::Value::Array(items) => {
                Self::Array(items.into_iter().map(Self::from).collect())
            }
            serde_json::Value::Object(map) => {
                Self::Object(map.into_iter().map(|(k, v)| (k, Self::from(v))).collect())
            }
        }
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
/// only `"`, `\\` and U+0000 to U+001F escaped (`\\b`, `\\f`, `\\n`, `\\r`, `\\t`, otherwise
/// `\\u00xx` in lowercase hex).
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
            c if u32::from(c) < 0x20 => write!(f, "\\u{:04x}", u32::from(c))?,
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
    fn numbers_follow_the_json_grammar() {
        for ok in [
            "0",
            "-0",
            "12.5",
            "12.50",
            "1.25e1",
            "1E+2",
            "-1.00000000000000001",
        ] {
            assert!(JsonNumber::new(ok).is_some(), "{ok}");
        }
        for bad in [
            "", "-", "01", "1.", ".5", "+1", "1e", "1e+", "NaN", "inf", "0x10", "1 ",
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
        assert_ne!(num("12.5").to_string(), num("1.25e1").to_string());
    }
}
