use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value as Json;
use superheavy_core::Ident;
use superheavy_translate::{Construct, NullOrdering, Session, TimestampMapping};

/// Session parameters that change what a statement returns or how a driver shows it, each with
/// the values the mirror answers under: Snowflake's defaults, from
/// https://docs.snowflake.com/en/sql-reference/parameters.
const SERVABLE: &[(&str, &[&str])] = &[
    ("BINARY_INPUT_FORMAT", &["HEX"]),
    ("BINARY_OUTPUT_FORMAT", &["HEX"]),
    ("DATE_INPUT_FORMAT", &["AUTO"]),
    ("DATE_OUTPUT_FORMAT", &["YYYY-MM-DD"]),
    ("DEFAULT_NULL_ORDERING", &["LAST", "FIRST"]),
    ("GEOGRAPHY_OUTPUT_FORMAT", &["GEOJSON"]),
    ("GEOMETRY_OUTPUT_FORMAT", &["GEOJSON"]),
    ("JSON_INDENT", &["2"]),
    ("QUOTED_IDENTIFIERS_IGNORE_CASE", &["FALSE", "TRUE"]),
    ("ROWS_PER_RESULTSET", &["0"]),
    ("SEARCH_PATH", &["$CURRENT, $PUBLIC", "$CURRENT,$PUBLIC"]),
    ("STRICT_JSON_OUTPUT", &["FALSE"]),
    ("TIMESTAMP_DAY_IS_ALWAYS_24H", &["FALSE"]),
    ("TIMESTAMP_INPUT_FORMAT", &["AUTO"]),
    ("TIMESTAMP_LTZ_OUTPUT_FORMAT", &[""]),
    (
        "TIMESTAMP_NTZ_OUTPUT_FORMAT",
        &["YYYY-MM-DD HH24:MI:SS.FF3", ""],
    ),
    (
        "TIMESTAMP_OUTPUT_FORMAT",
        &["YYYY-MM-DD HH24:MI:SS.FF3 TZHTZM"],
    ),
    ("TIMESTAMP_TYPE_MAPPING", &["TIMESTAMP_NTZ"]),
    ("TIMESTAMP_TZ_OUTPUT_FORMAT", &[""]),
    ("TIME_INPUT_FORMAT", &["AUTO"]),
    ("TIME_OUTPUT_FORMAT", &["HH24:MI:SS"]),
    ("TWO_DIGIT_CENTURY_START", &["1970"]),
    ("WEEK_OF_YEAR_POLICY", &["0"]),
    ("WEEK_START", &["0"]),
];

/// A parameter value as text that compares equal across the JSON types and letter cases
/// Snowflake reports it in.
pub(crate) fn text(value: &Json) -> String {
    let raw = match value {
        Json::String(s) => s.clone(),
        Json::Null => String::new(),
        other => other.to_string(),
    };
    raw.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase()
}

/// The first parameter in `parameters` set to a value the mirror does not answer under.
pub(crate) fn unservable(parameters: &BTreeMap<String, String>) -> Option<&'static str> {
    SERVABLE
        .iter()
        .find(|(name, allowed)| {
            parameters
                .get(*name)
                .is_some_and(|value| !allowed.contains(&value.as_str()))
        })
        .map(|(name, _)| *name)
}

/// The parameters a statement built from `constructs` depends on that Snowflake's responses
/// may leave unreported, so their values must be known before the mirror answers.
pub(crate) fn needed<'a>(
    constructs: impl Iterator<Item = &'a Construct>,
) -> BTreeSet<&'static str> {
    let mut needed = BTreeSet::new();
    for construct in constructs {
        let c = construct.0.to_ascii_uppercase();
        let text = c.contains("VARCHAR");
        if c.contains("TIMESTAMP") {
            needed.insert("TIMESTAMP_TYPE_MAPPING");
            if text {
                needed.insert("TIMESTAMP_INPUT_FORMAT");
            }
        }
        if text && c.contains("DATE") {
            needed.insert("DATE_INPUT_FORMAT");
        }
        if text && (c.contains("TIME(") || c.contains("TIME)")) {
            needed.insert("TIME_INPUT_FORMAT");
        }
        if text && c.contains("BINARY") {
            needed.insert("BINARY_INPUT_FORMAT");
        }
        if c.contains("WEEK") || c.contains("DAYOFWEEK") {
            needed.insert("WEEK_START");
            needed.insert("WEEK_OF_YEAR_POLICY");
        }
        if c.starts_with("SORT(") || c.contains(" OVER") || c.starts_with("CLAUSE:QUALIFY") {
            needed.insert("DEFAULT_NULL_ORDERING");
        }
    }
    needed
}

/// The translator's view of a session in `database` and `schema` with these parameters.
pub(crate) fn session(
    database: Option<&str>,
    schema: Option<&str>,
    parameters: &BTreeMap<String, String>,
) -> Session {
    let mut session = Session::new(
        database.map(|d| Ident(d.to_owned())),
        schema.map(|s| Ident(s.to_owned())),
    );
    session.null_ordering = match parameters.get("DEFAULT_NULL_ORDERING").map(String::as_str) {
        Some("FIRST") => NullOrdering::First,
        _ => NullOrdering::Last,
    };
    session.quoted_identifiers_ignore_case = parameters
        .get("QUOTED_IDENTIFIERS_IGNORE_CASE")
        .is_some_and(|v| v == "TRUE");
    session.timestamp_mapping = TimestampMapping::Ntz;
    session
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reported(pairs: &[(&str, Json)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), text(v)))
            .collect()
    }

    #[test]
    fn defaults_in_any_spelling_are_servable() {
        let parameters = reported(&[
            ("DATE_INPUT_FORMAT", Json::from("auto")),
            ("TIMESTAMP_NTZ_OUTPUT_FORMAT", Json::from("")),
            ("WEEK_START", Json::from(0)),
            ("STRICT_JSON_OUTPUT", Json::from(false)),
            ("SEARCH_PATH", Json::from("$current, $public")),
            ("TIMEZONE", Json::from("Europe/Berlin")),
            ("CLIENT_PREFETCH_THREADS", Json::from(4)),
        ]);
        assert_eq!(unservable(&parameters), None);
    }

    #[test]
    fn non_default_input_and_output_formats_are_not() {
        for (name, value) in [
            ("DATE_INPUT_FORMAT", "DD/MM/YYYY"),
            ("DATE_OUTPUT_FORMAT", "MM/DD/YYYY"),
            ("TIMESTAMP_INPUT_FORMAT", "YYYY-MM-DD HH24:MI:SS"),
            ("TIMESTAMP_OUTPUT_FORMAT", "YYYY-MM-DD"),
            ("TIMESTAMP_NTZ_OUTPUT_FORMAT", "YYYY-MM-DD"),
            ("TIME_INPUT_FORMAT", "HH12:MI AM"),
            ("TIME_OUTPUT_FORMAT", "HH24:MI"),
        ] {
            let parameters = reported(&[(name, Json::from(value))]);
            assert_eq!(unservable(&parameters), Some(name), "{name}");
        }
    }

    #[test]
    fn text_to_temporal_constructs_need_their_input_format() {
        let constructs = [
            Construct("cast(VARCHAR->DATE)".into()),
            Construct("cast(VARCHAR->TIMESTAMP_NTZ(9))".into()),
            Construct("sort(NUMBER(*,0))".into()),
            Construct("op:+(FLOAT,FLOAT)".into()),
        ];
        let needed = needed(constructs.iter());
        assert_eq!(
            needed,
            BTreeSet::from([
                "DATE_INPUT_FORMAT",
                "DEFAULT_NULL_ORDERING",
                "TIMESTAMP_INPUT_FORMAT",
                "TIMESTAMP_TYPE_MAPPING",
            ])
        );
    }
}
