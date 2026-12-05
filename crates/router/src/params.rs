use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value as Json;
use superheavy_core::{Ident, SourceInstant};
use superheavy_translate::{Construct, NullOrdering, STABLE_TIME_ZONES, Session, TimestampMapping};

/// Snowflake's TIMEZONE default, from https://docs.snowflake.com/en/sql-reference/parameters.
pub(crate) const DEFAULT_TIME_ZONE: &str = "America/Los_Angeles";

/// How much earlier than the source clock's lower bound Snowflake's clock may read.
const CLOCK_SLACK_BEFORE: i64 = 5 * 60 * 1_000_000_000;

/// How much later than the source clock's upper bound Snowflake could evaluate the statement
/// if it were sent there instead.
const CLOCK_SLACK_AFTER: i64 = 60 * 1_000_000_000;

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
        if c.contains("CURRENT_DATE") || c.contains("CURRENT_TIMESTAMP") {
            needed.insert("TIMEZONE");
        }
    }
    needed
}

/// The session's wall clock at `now` in `time_zone`, `YYYY-MM-DD HH:MM:SS`, when the zone is
/// one whose rules the mirror answers under and every instant from `earliest` to `now` at
/// which Snowflake could evaluate CURRENT_DATE falls on the same local day.
pub(crate) fn wall_clock(
    time_zone: &str,
    earliest: SourceInstant,
    now: SourceInstant,
) -> Option<String> {
    let zone = STABLE_TIME_ZONES
        .iter()
        .find(|z| z.eq_ignore_ascii_case(time_zone))?;
    let tz = jiff::tz::TimeZone::get(zone).ok()?;
    let at = |nanos: i64| {
        jiff::Timestamp::from_nanosecond(i128::from(nanos))
            .ok()
            .map(|t| t.to_zoned_datetime(tz.clone()))
    };
    if earliest > now {
        return None;
    }
    let earliest = at(earliest.0.checked_sub(CLOCK_SLACK_BEFORE)?)?;
    let latest = at(now.0.checked_add(CLOCK_SLACK_AFTER)?)?;
    if earliest.date() != latest.date() {
        return None;
    }
    Some(at(now.0)?.strftime("%Y-%m-%d %H:%M:%S").to_string())
}

/// The translator's view of a session in `database` and `schema` with these parameters,
/// with the source clock between `earliest` and `now`.
pub(crate) fn session(
    database: Option<&str>,
    schema: Option<&str>,
    parameters: &BTreeMap<String, String>,
    earliest: Option<SourceInstant>,
    now: SourceInstant,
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
    session.now = earliest.and_then(|earliest| {
        wall_clock(
            parameters
                .get("TIMEZONE")
                .map_or(DEFAULT_TIME_ZONE, String::as_str),
            earliest,
            now,
        )
    });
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

    fn instant(utc: &str) -> SourceInstant {
        let at: jiff::Timestamp = utc.parse().expect("an RFC 3339 instant");
        SourceInstant(i64::try_from(at.as_nanosecond()).expect("fits"))
    }

    #[test]
    fn the_wall_clock_is_local_time_in_a_stable_zone() {
        assert_eq!(
            wall_clock(
                "America/Los_Angeles",
                instant("2026-03-09T07:30:00Z"),
                instant("2026-03-09T07:30:00Z")
            )
            .as_deref(),
            Some("2026-03-09 00:30:00")
        );
        assert_eq!(
            wall_clock(
                "AMERICA/NEW_YORK",
                instant("2026-11-01T05:30:00Z"),
                instant("2026-11-01T05:30:00Z")
            )
            .as_deref(),
            Some("2026-11-01 01:30:00")
        );
        assert_eq!(
            wall_clock(
                "UTC",
                instant("2026-12-31T12:00:00Z"),
                instant("2026-12-31T12:00:00Z")
            )
            .as_deref(),
            Some("2026-12-31 12:00:00")
        );
    }

    #[test]
    fn no_wall_clock_in_other_zones_or_near_a_local_midnight() {
        for zone in [
            "America/Santiago",
            "Asia/Seoul",
            "EST",
            "PST8PDT",
            "Etc/GMT+8",
            "",
        ] {
            assert_eq!(
                wall_clock(
                    zone,
                    instant("2026-03-09T12:00:00Z"),
                    instant("2026-03-09T12:00:00Z")
                ),
                None,
                "{zone}"
            );
        }
        for utc in [
            "2026-03-09T07:00:00Z",
            "2026-03-09T07:04:59Z",
            "2026-03-09T06:59:30Z",
        ] {
            assert_eq!(
                wall_clock("America/Los_Angeles", instant(utc), instant(utc)),
                None,
                "{utc}"
            );
        }
        assert!(
            wall_clock(
                "America/Los_Angeles",
                instant("2026-03-09T07:05:01Z"),
                instant("2026-03-09T07:05:01Z")
            )
            .is_some()
        );
        assert!(
            wall_clock(
                "America/Los_Angeles",
                instant("2026-03-09T06:58:59Z"),
                instant("2026-03-09T06:58:59Z")
            )
            .is_some()
        );
    }

    #[test]
    fn a_loose_clock_gives_no_wall_clock_when_its_bounds_straddle_a_local_midnight() {
        let latest = instant("2027-01-01T00:05:16Z");
        assert_eq!(
            wall_clock("UTC", instant("2026-12-31T23:59:15Z"), latest),
            None
        );
        assert_eq!(
            wall_clock("UTC", instant("2027-01-01T00:06:00Z"), latest),
            None
        );
        assert_eq!(
            wall_clock(
                "UTC",
                instant("2027-01-01T06:00:00Z"),
                instant("2027-01-01T12:00:00Z")
            )
            .as_deref(),
            Some("2027-01-01 12:00:00")
        );
    }

    #[test]
    fn no_wall_clock_without_a_lower_bound() {
        let at = instant("2026-07-04T12:00:00Z");
        assert_eq!(session(None, None, &BTreeMap::new(), None, at).now, None);
    }

    #[test]
    fn the_session_clock_follows_the_timezone_parameter() {
        let parameters = reported(&[("TIMEZONE", Json::from("Europe/London"))]);
        let at = instant("2026-07-04T12:00:00Z");
        assert_eq!(
            session(None, None, &parameters, Some(at), at)
                .now
                .as_deref(),
            Some("2026-07-04 13:00:00")
        );
        assert_eq!(
            session(None, None, &BTreeMap::new(), Some(at), at)
                .now
                .as_deref(),
            Some("2026-07-04 05:00:00")
        );
        let parameters = reported(&[("TIMEZONE", Json::from("America/Sao_Paulo"))]);
        assert_eq!(session(None, None, &parameters, Some(at), at).now, None);
    }

    #[test]
    fn the_current_time_needs_the_timezone() {
        for construct in [
            "fn:CURRENT_DATE()",
            "fn:CURRENT_TIMESTAMP() in a day bucket",
        ] {
            let constructs = [Construct(construct.into())];
            assert!(
                needed(constructs.iter()).contains("TIMEZONE"),
                "{construct}"
            );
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
