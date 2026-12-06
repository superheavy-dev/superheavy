use std::fmt;

/// A Snowflake data type as the translator reasons about it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SqlType {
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

pub(crate) const INTEGER: SqlType = SqlType::Number {
    precision: 38,
    scale: 0,
};

impl SqlType {
    /// Parses a Snowflake type name such as `NUMBER(10,2)`, `INT`, `STRING` or
    /// `TIMESTAMP_NTZ(3)`. `TIMESTAMP` and `DATETIME` follow `mapping`, the session's
    /// TIMESTAMP_TYPE_MAPPING. A VARCHAR length is accepted and dropped.
    pub fn parse(text: &str, mapping: TimestampMapping) -> Option<SqlType> {
        let text = text.trim().to_ascii_uppercase();
        let (name, args) = match text.find('(') {
            Some(open) => {
                let close = text.rfind(')')?;
                if close != text.len() - 1 || close < open {
                    return None;
                }
                let args = text[open + 1..close]
                    .split(',')
                    .map(|a| a.trim().parse::<u32>().ok())
                    .collect::<Option<Vec<_>>>()?;
                (text[..open].trim().to_string(), args)
            }
            None => (text.clone(), Vec::new()),
        };
        let small = |n: u32| u8::try_from(n).ok();
        let length_ok = matches!(args.as_slice(), [] | [1..=u32::MAX]);
        let precision = |default: u8| match args.as_slice() {
            [] => Some(default),
            [p] if *p <= 9 => small(*p),
            _ => None,
        };
        let ty = match name.as_str() {
            "NUMBER" | "DECIMAL" | "NUMERIC" | "DEC" => {
                let (precision, scale) = match args.as_slice() {
                    [] => (38, 0),
                    [p] => (small(*p)?, 0),
                    [p, s] => (small(*p)?, small(*s)?),
                    _ => return None,
                };
                if !(1..=38).contains(&precision) || scale > precision {
                    return None;
                }
                SqlType::Number { precision, scale }
            }
            "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT"
                if args.is_empty() =>
            {
                INTEGER
            }
            "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => {
                SqlType::Float
            }
            "VARCHAR" | "STRING" | "TEXT" | "CHAR" | "CHARACTER" | "NCHAR" | "NVARCHAR"
            | "NVARCHAR2" | "CHAR VARYING" | "NCHAR VARYING"
                if length_ok =>
            {
                SqlType::Varchar
            }
            "BINARY" | "VARBINARY" if length_ok => SqlType::Binary,
            "BOOLEAN" | "BOOL" if args.is_empty() => SqlType::Boolean,
            "DATE" if args.is_empty() => SqlType::Date,
            "TIME" => SqlType::Time {
                precision: precision(9)?,
            },
            "TIMESTAMP_NTZ" | "TIMESTAMPNTZ" | "TIMESTAMP WITHOUT TIME ZONE" => {
                SqlType::TimestampNtz {
                    precision: precision(9)?,
                }
            }
            "TIMESTAMP_LTZ" | "TIMESTAMPLTZ" | "TIMESTAMP WITH LOCAL TIME ZONE" => {
                SqlType::TimestampLtz {
                    precision: precision(9)?,
                }
            }
            "TIMESTAMP_TZ" | "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => SqlType::TimestampTz {
                precision: precision(9)?,
            },
            "TIMESTAMP" | "DATETIME" => {
                let precision = precision(9)?;
                match mapping {
                    TimestampMapping::Ntz => SqlType::TimestampNtz { precision },
                    TimestampMapping::Ltz => SqlType::TimestampLtz { precision },
                    TimestampMapping::Tz => SqlType::TimestampTz { precision },
                }
            }
            "VARIANT" if args.is_empty() => SqlType::Variant,
            "OBJECT" if args.is_empty() => SqlType::Object,
            "ARRAY" if args.is_empty() => SqlType::Array,
            _ => return None,
        };
        Some(ty)
    }

    // Snowflake: arithmetic depends on a NUMBER's scale, and a cast to TIMESTAMP_NTZ truncates to its
    // precision.
    pub(crate) fn class(self) -> String {
        match self {
            SqlType::Number { scale, .. } => format!("NUMBER(*,{scale})"),
            SqlType::Time { .. } => "TIME".into(),
            SqlType::TimestampNtz { precision } => format!("TIMESTAMP_NTZ({precision})"),
            SqlType::TimestampLtz { .. } => "TIMESTAMP_LTZ".into(),
            SqlType::TimestampTz { .. } => "TIMESTAMP_TZ".into(),
            other => other.to_string(),
        }
    }

    /// The DuckDB type the translator expects the mirror to hold this type's values in, or
    /// `None` when it has no settled representation and refuses every reference to it.
    pub fn duckdb(self) -> Option<String> {
        Some(match self {
            SqlType::Number { precision, scale } => format!("DECIMAL({precision},{scale})"),
            SqlType::Float => "DOUBLE".into(),
            SqlType::Varchar => "VARCHAR".into(),
            SqlType::Boolean => "BOOLEAN".into(),
            SqlType::Date => "DATE".into(),
            SqlType::TimestampNtz { .. } => "TIMESTAMP".into(),
            _ => return None,
        })
    }
}

impl fmt::Display for SqlType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SqlType::Number { precision, scale } => write!(f, "NUMBER({precision},{scale})"),
            SqlType::Float => f.write_str("FLOAT"),
            SqlType::Varchar => f.write_str("VARCHAR"),
            SqlType::Binary => f.write_str("BINARY"),
            SqlType::Boolean => f.write_str("BOOLEAN"),
            SqlType::Date => f.write_str("DATE"),
            SqlType::Time { precision } => write!(f, "TIME({precision})"),
            SqlType::TimestampNtz { precision } => write!(f, "TIMESTAMP_NTZ({precision})"),
            SqlType::TimestampLtz { precision } => write!(f, "TIMESTAMP_LTZ({precision})"),
            SqlType::TimestampTz { precision } => write!(f, "TIMESTAMP_TZ({precision})"),
            SqlType::Variant => f.write_str("VARIANT"),
            SqlType::Object => f.write_str("OBJECT"),
            SqlType::Array => f.write_str("ARRAY"),
        }
    }
}

/// The session's TIMESTAMP_TYPE_MAPPING.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TimestampMapping {
    #[default]
    Ntz,
    Ltz,
    Tz,
}

pub(crate) fn number_result(op: Arith, (p1, s1): (u8, u8), (p2, s2): (u8, u8)) -> (u8, u8) {
    let (l1, l2) = (p1 - s1, p2 - s2);
    let (lead, scale) = match op {
        Arith::Add => (l1.max(l2) + 1, s1.max(s2)),
        Arith::Multiply => (l1 + l2, (s1 + s2).min(s1.max(s2).max(12))),
        Arith::Divide => (l1 + s2, s1.max((s1 + 6).min(12))),
        Arith::Modulo => (l1.max(l2), s1.max(s2)),
    };
    let scale = scale.min(37);
    ((lead + scale).clamp(scale.max(1), 38), scale)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Arith {
    Add,
    Multiply,
    Divide,
    Modulo,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_spellings_are_all_number_38_0() {
        for name in [
            "INT", "integer", "BIGINT", "SmallInt", "TINYINT", "BYTEINT", "NUMBER",
        ] {
            assert_eq!(
                SqlType::parse(name, TimestampMapping::Ntz),
                Some(INTEGER),
                "{name}"
            );
        }
    }

    #[test]
    fn every_float_spelling_is_one_64_bit_type() {
        for name in [
            "FLOAT",
            "FLOAT4",
            "FLOAT8",
            "DOUBLE",
            "DOUBLE PRECISION",
            "REAL",
        ] {
            let ty = SqlType::parse(name, TimestampMapping::Ntz).unwrap();
            assert_eq!(ty.duckdb().as_deref(), Some("DOUBLE"), "{name}");
        }
    }

    #[test]
    fn timestamp_follows_the_session_mapping() {
        assert_eq!(
            SqlType::parse("TIMESTAMP", TimestampMapping::Ltz),
            Some(SqlType::TimestampLtz { precision: 9 })
        );
        assert_eq!(
            SqlType::parse("datetime(3)", TimestampMapping::Ntz),
            Some(SqlType::TimestampNtz { precision: 3 })
        );
        assert_eq!(
            SqlType::parse("TIMESTAMP_NTZ(10)", TimestampMapping::Ntz),
            None
        );
        assert_eq!(SqlType::parse("NUMBER(39,0)", TimestampMapping::Ntz), None);
        assert_eq!(SqlType::parse("NUMBER(5,6)", TimestampMapping::Ntz), None);
        assert_eq!(SqlType::parse("NUMBER(300,0)", TimestampMapping::Ntz), None);
    }

    #[test]
    fn default_and_maximum_string_lengths_parse() {
        for (text, ty) in [
            ("VARCHAR(256)", SqlType::Varchar),
            ("VARCHAR(16777216)", SqlType::Varchar),
            ("VARCHAR(134217728)", SqlType::Varchar),
            ("BINARY(8388608)", SqlType::Binary),
            ("BINARY(67108864)", SqlType::Binary),
        ] {
            assert_eq!(
                SqlType::parse(text, TimestampMapping::Ntz),
                Some(ty),
                "{text}"
            );
        }
    }

    #[test]
    fn character_and_binary_lengths_must_be_one_positive_number() {
        for text in [
            "VARCHAR(0)",
            "BINARY(0)",
            "VARCHAR(16777216,1)",
            "BINARY(8388608,1)",
            "STRING(0)",
            "VARBINARY(1,1)",
        ] {
            assert_eq!(SqlType::parse(text, TimestampMapping::Ntz), None, "{text}");
        }
    }

    #[test]
    fn division_scale_follows_the_documented_rule() {
        assert_eq!(number_result(Arith::Divide, (1, 0), (1, 0)), (7, 6));
        assert_eq!(number_result(Arith::Divide, (38, 0), (38, 0)), (38, 6));
        assert_eq!(number_result(Arith::Divide, (10, 8), (3, 0)), (14, 12));
        assert_eq!(number_result(Arith::Divide, (20, 14), (3, 0)), (20, 14));
        assert_eq!(number_result(Arith::Multiply, (10, 8), (10, 8)), (16, 12));
        assert_eq!(number_result(Arith::Add, (10, 2), (5, 4)), (13, 4));
    }
}
