use std::collections::HashSet;

use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use superheavy_core::{
    ColumnSpec, Ident, Ineligible, MirrorColumn, MirrorType, SourceType, SourceVersion,
};

use crate::Rows;

/// One row of SHOW TABLES.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ShowTable {
    pub name: Ident,
    /// Nanoseconds since the Unix epoch.
    pub created_on: i64,
    pub rows: u64,
    pub retention_days: u32,
    pub change_tracking: bool,
    /// The kind of object when it is not a permanent or transient standard table.
    pub unsupported_kind: Option<String>,
}

/// One row of SHOW COLUMNS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ShowColumn {
    pub table: Ident,
    pub name: Ident,
    /// The `data_type` JSON exactly as Snowflake returned it.
    pub data_type: String,
    pub ty: ColumnType,
    pub nullable: bool,
}

/// A column type as SHOW COLUMNS describes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ColumnType {
    Fixed {
        precision: u8,
        scale: u8,
    },
    Real,
    Text {
        length: u64,
        collation: Option<String>,
    },
    Binary {
        length: u64,
    },
    Boolean,
    Date,
    Time {
        scale: u8,
    },
    TimestampNtz {
        scale: u8,
    },
    TimestampLtz {
        scale: u8,
    },
    TimestampTz {
        scale: u8,
    },
    Variant,
    Object,
    Array,
    /// A type with no exact mirror type, as the plan names it.
    Other(String),
}

/// A table as one SHOW TABLES and SHOW COLUMNS read described it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableFacts {
    pub table: ShowTable,
    pub columns: Vec<ShowColumn>,
}

pub(crate) type Parse<T> = Result<T, String>;

fn column_index(result: &Rows, name: &str) -> Parse<usize> {
    result
        .columns
        .iter()
        .position(|c| c == name)
        .ok_or_else(|| format!("result has no column {name:?}"))
}

fn cell<'a>(row: &'a [Option<String>], index: usize, name: &str) -> Parse<&'a str> {
    match row.get(index) {
        Some(Some(value)) => Ok(value),
        Some(None) => Err(format!("{name} is NULL")),
        None => Err(format!("row has no {name}")),
    }
}

const UNSUPPORTED_FLAGS: [(&str, &str); 6] = [
    ("is_external", "EXTERNAL TABLE"),
    ("is_event", "EVENT TABLE"),
    ("is_hybrid", "HYBRID TABLE"),
    ("is_iceberg", "ICEBERG TABLE"),
    ("is_dynamic", "DYNAMIC TABLE"),
    ("is_interactive", "INTERACTIVE TABLE"),
];

pub(crate) fn parse_show_tables(result: &Rows) -> Parse<Vec<ShowTable>> {
    let name = column_index(result, "name")?;
    let created_on = column_index(result, "created_on")?;
    let kind = column_index(result, "kind")?;
    let rows = column_index(result, "rows")?;
    let retention = column_index(result, "retention_time")?;
    let change_tracking = column_index(result, "change_tracking")?;
    let flags = UNSUPPORTED_FLAGS
        .iter()
        .map(|&(column, kind)| Ok((column_index(result, column)?, column, kind)))
        .collect::<Parse<Vec<_>>>()?;
    result
        .rows
        .iter()
        .map(|row| {
            let table = cell(row, name, "name")?;
            let mut unsupported_kind = match cell(row, kind, "kind")? {
                "TABLE" | "TRANSIENT" => None,
                other => Some(other.to_string()),
            };
            for &(index, column, flagged) in &flags {
                match cell(row, index, column)? {
                    "N" => {}
                    "Y" => unsupported_kind = unsupported_kind.or(Some(flagged.to_string())),
                    other => return Err(format!("{table}: {column} is {other:?}")),
                }
            }
            Ok(ShowTable {
                name: Ident(table.to_string()),
                created_on: parse_epoch_nanos(cell(row, created_on, "created_on")?)?,
                rows: parse_number(cell(row, rows, "rows")?)?,
                retention_days: parse_number(cell(row, retention, "retention_time")?)?,
                change_tracking: match cell(row, change_tracking, "change_tracking")? {
                    "ON" => true,
                    "OFF" => false,
                    other => return Err(format!("{table}: change_tracking is {other:?}")),
                },
                unsupported_kind,
            })
        })
        .collect()
}

pub(crate) fn parse_show_columns(result: &Rows) -> Parse<Vec<ShowColumn>> {
    let table = column_index(result, "table_name")?;
    let name = column_index(result, "column_name")?;
    let data_type = column_index(result, "data_type")?;
    result
        .rows
        .iter()
        .map(|row| {
            let data_type = cell(row, data_type, "data_type")?;
            let invalid = |e: String| format!("data_type {data_type:?}: {e}");
            let json: Json = serde_json::from_str(data_type).map_err(|e| invalid(e.to_string()))?;
            Ok(ShowColumn {
                table: Ident(cell(row, table, "table_name")?.to_string()),
                name: Ident(cell(row, name, "column_name")?.to_string()),
                data_type: data_type.to_string(),
                ty: column_type(&json).map_err(invalid)?,
                nullable: json
                    .get("nullable")
                    .and_then(Json::as_bool)
                    .ok_or_else(|| invalid("no nullable".into()))?,
            })
        })
        .collect()
}

/// Every table SHOW TABLES lists, by database, schema and name, with its created_on.
pub(crate) fn parse_show_account_tables(result: &Rows) -> Parse<Vec<([Ident; 3], i64)>> {
    let database = column_index(result, "database_name")?;
    let schema = column_index(result, "schema_name")?;
    let name = column_index(result, "name")?;
    let created_on = column_index(result, "created_on")?;
    result
        .rows
        .iter()
        .map(|row| {
            let path = [
                (database, "database_name"),
                (schema, "schema_name"),
                (name, "name"),
            ]
            .map(|(index, column)| cell(row, index, column).map(|c| Ident(c.to_string())));
            let [database, schema, name] = path;
            Ok((
                [database?, schema?, name?],
                parse_epoch_nanos(cell(row, created_on, "created_on")?)?,
            ))
        })
        .collect()
}

/// For each table in `polled`, created at the matching instant of `created_on`, the other tables
/// of `account` created at that same instant.
pub(crate) fn created_on_siblings(
    polled: &[[&Ident; 3]],
    created_on: &[i64],
    account: &[([Ident; 3], i64)],
) -> Vec<Vec<[Ident; 3]>> {
    polled
        .iter()
        .zip(created_on)
        .map(|(path, created_on)| {
            account
                .iter()
                .filter(|(other, at)| at == created_on && other.each_ref() != *path)
                .map(|(other, _)| other.clone())
                .collect()
        })
        .collect()
}

/// Every schema SHOW SCHEMAS lists, by database and name.
pub(crate) fn parse_show_schemas(result: &Rows) -> Parse<Vec<[Ident; 2]>> {
    let database = column_index(result, "database_name")?;
    let name = column_index(result, "name")?;
    result
        .rows
        .iter()
        .map(|row| {
            Ok([
                Ident(cell(row, database, "database_name")?.to_string()),
                Ident(cell(row, name, "name")?.to_string()),
            ])
        })
        .collect()
}

/// The value SHOW PARAMETERS lists for `key`.
pub(crate) fn parse_show_parameter(result: &Rows, key: &str) -> Parse<String> {
    let keys = column_index(result, "key")?;
    let values = column_index(result, "value")?;
    for row in &result.rows {
        if cell(row, keys, "key")? == key {
            return Ok(cell(row, values, "value")?.to_string());
        }
    }
    Err(format!("SHOW PARAMETERS does not list {key}"))
}

/// The kind of view SHOW VIEWS lists under exactly `name`, if any.
pub(crate) fn parse_show_views(result: &Rows, name: &Ident) -> Parse<Option<String>> {
    let names = column_index(result, "name")?;
    let materialized = column_index(result, "is_materialized")?;
    for row in &result.rows {
        if cell(row, names, "name")? == name.0 {
            return Ok(Some(match cell(row, materialized, "is_materialized")? {
                "true" => "MATERIALIZED VIEW".into(),
                "false" => "VIEW".into(),
                other => return Err(format!("is_materialized is {other:?}")),
            }));
        }
    }
    Ok(None)
}

fn column_type(json: &Json) -> Parse<ColumnType> {
    let int = |key: &str| {
        json.get(key)
            .and_then(Json::as_u64)
            .ok_or_else(|| format!("no integer {key}"))
    };
    let small = |key: &str| int(key).and_then(|v| u8::try_from(v).map_err(|e| e.to_string()));
    let ty = json.get("type").and_then(Json::as_str).ok_or("no type")?;
    Ok(match ty {
        "FIXED" => ColumnType::Fixed {
            precision: small("precision")?,
            scale: small("scale")?,
        },
        "REAL" => ColumnType::Real,
        "TEXT" => ColumnType::Text {
            length: int("length")?,
            collation: match json.get("collation") {
                None => None,
                Some(Json::String(c)) => Some(c.clone()),
                Some(other) => return Err(format!("collation {other}")),
            },
        },
        "BINARY" => ColumnType::Binary {
            length: int("length")?,
        },
        "BOOLEAN" => ColumnType::Boolean,
        "DATE" => ColumnType::Date,
        "TIME" => ColumnType::Time {
            scale: small("scale")?,
        },
        "TIMESTAMP_NTZ" => ColumnType::TimestampNtz {
            scale: small("scale")?,
        },
        "TIMESTAMP_LTZ" => ColumnType::TimestampLtz {
            scale: small("scale")?,
        },
        "TIMESTAMP_TZ" => ColumnType::TimestampTz {
            scale: small("scale")?,
        },
        "VARIANT" => ColumnType::Variant,
        "OBJECT" if json.get("fields").is_some() => ColumnType::Other("structured OBJECT".into()),
        "ARRAY" if json.get("elementType").is_some() => {
            ColumnType::Other("structured ARRAY".into())
        }
        "OBJECT" => ColumnType::Object,
        "ARRAY" => ColumnType::Array,
        other => ColumnType::Other(other.to_string()),
    })
}

/// Parses an epoch time as the SQL API renders it, such as `1796344995.933`.
pub(crate) fn parse_epoch_nanos(text: &str) -> Parse<i64> {
    let invalid = || format!("{text:?} is not an epoch time");
    let (seconds, fraction) = text.split_once('.').unwrap_or((text, "0"));
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !digits(seconds) || !digits(fraction) || fraction.len() > 9 {
        return Err(invalid());
    }
    let seconds: i64 = seconds.parse().map_err(|_| invalid())?;
    let nanos: i64 = format!("{fraction:0<9}").parse().map_err(|_| invalid())?;
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|s| s.checked_add(nanos))
        .ok_or_else(invalid)
}

pub(crate) fn parse_number<T: std::str::FromStr>(text: &str) -> Parse<T> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{text:?} is not a non-negative integer"));
    }
    text.parse()
        .map_err(|_| format!("{text:?} is out of range"))
}

impl TableFacts {
    /// The table's version: its change token, created_on, column fingerprint and whether
    /// change tracking is on, so a recreation, a schema change or a change-tracking toggle
    /// changes it even when the token does not move.
    pub(crate) fn version(&self, token: &str) -> SourceVersion {
        let mut fingerprint = Sha256::new();
        for column in &self.columns {
            for part in [column.name.0.as_bytes(), column.data_type.as_bytes()] {
                fingerprint.update((part.len() as u64).to_be_bytes());
                fingerprint.update(part);
            }
        }
        let fingerprint: String = fingerprint
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        SourceVersion::new(
            format!(
                "{token}/{}/{}/{fingerprint}",
                self.table.created_on,
                u8::from(self.table.change_tracking)
            )
            .into_bytes(),
        )
    }

    /// The table's columns as the mirror stages them, or every reason it cannot be mirrored.
    pub(crate) fn mirror_columns(&self) -> Result<Vec<MirrorColumn>, Vec<Ineligible>> {
        let mut ineligible: Vec<Ineligible> = self
            .table
            .unsupported_kind
            .iter()
            .map(|kind| Ineligible::UnsupportedObject { kind: kind.clone() })
            .collect();
        let mut by_folded_name: Vec<(String, Vec<Ident>)> = Vec::new();
        for column in &self.columns {
            let folded = column.name.0.to_lowercase();
            match by_folded_name.iter_mut().find(|(name, _)| *name == folded) {
                Some((_, names)) => names.push(column.name.clone()),
                None => by_folded_name.push((folded, vec![column.name.clone()])),
            }
        }
        ineligible.extend(
            by_folded_name
                .into_iter()
                .filter(|(_, names)| names.len() > 1)
                .map(|(_, columns)| Ineligible::CaseCollision { columns }),
        );
        let mut taken: HashSet<String> = self
            .columns
            .iter()
            .map(|c| c.name.0.to_lowercase())
            .collect();
        let mut staged = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let mirror_type = match mirror_type(column) {
                Ok(t) => t,
                Err(reason) => {
                    ineligible.push(reason);
                    continue;
                }
            };
            staged.push(MirrorColumn {
                name: column.name.clone(),
                mirror_type,
                source: Some(ColumnSpec {
                    name: column.name.clone(),
                    source_type: SourceType(source_type(&column.ty)),
                    nullable: column.nullable,
                }),
            });
            if matches!(column.ty, ColumnType::TimestampTz { .. }) {
                let mut name = format!("{}$offset", column.name.0);
                while !taken.insert(name.to_lowercase()) {
                    name.push('$');
                }
                staged.push(MirrorColumn {
                    name: Ident(name),
                    mirror_type: MirrorType::OffsetMinutes {
                        of: column.name.clone(),
                    },
                    source: None,
                });
            }
        }
        if ineligible.is_empty() {
            Ok(staged)
        } else {
            Err(ineligible)
        }
    }
}

fn mirror_type(column: &ShowColumn) -> Result<MirrorType, Ineligible> {
    Ok(match &column.ty {
        ColumnType::Fixed { precision, scale } => MirrorType::Decimal {
            precision: *precision,
            scale: *scale,
        },
        ColumnType::Real => MirrorType::Double,
        ColumnType::Text {
            collation: Some(collation),
            ..
        } => {
            return Err(Ineligible::Collation {
                column: column.name.clone(),
                collation: collation.clone(),
            });
        }
        ColumnType::Text {
            collation: None, ..
        } => MirrorType::String,
        ColumnType::Binary { .. } => MirrorType::Binary,
        ColumnType::Boolean => MirrorType::Boolean,
        ColumnType::Date => MirrorType::Date,
        ColumnType::Time { .. } => MirrorType::Time,
        ColumnType::TimestampNtz { .. } => MirrorType::Timestamp,
        ColumnType::TimestampLtz { .. } | ColumnType::TimestampTz { .. } => {
            MirrorType::TimestampUtc
        }
        ColumnType::Variant | ColumnType::Object | ColumnType::Array => MirrorType::Json,
        ColumnType::Other(name) => {
            return Err(Ineligible::UnsupportedType {
                column: column.name.clone(),
                source_type: name.clone(),
            });
        }
    })
}

fn source_type(ty: &ColumnType) -> String {
    match ty {
        ColumnType::Fixed { precision, scale } => format!("NUMBER({precision},{scale})"),
        ColumnType::Real => "FLOAT".into(),
        ColumnType::Text { length, .. } => format!("VARCHAR({length})"),
        ColumnType::Binary { length } => format!("BINARY({length})"),
        ColumnType::Boolean => "BOOLEAN".into(),
        ColumnType::Date => "DATE".into(),
        ColumnType::Time { scale } => format!("TIME({scale})"),
        ColumnType::TimestampNtz { scale } => format!("TIMESTAMP_NTZ({scale})"),
        ColumnType::TimestampLtz { scale } => format!("TIMESTAMP_LTZ({scale})"),
        ColumnType::TimestampTz { scale } => format!("TIMESTAMP_TZ({scale})"),
        ColumnType::Variant => "VARIANT".into(),
        ColumnType::Object => "OBJECT".into(),
        ColumnType::Array => "ARRAY".into(),
        ColumnType::Other(name) => name.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recorded(json: &str) -> Rows {
        let value: Json = serde_json::from_str(json).expect("recorded JSON");
        Rows {
            columns: serde_json::from_value(value["columns"].clone()).expect("columns"),
            rows: serde_json::from_value(value["rows"].clone()).expect("rows"),
        }
    }

    fn tables(json: &str) -> Vec<ShowTable> {
        parse_show_tables(&recorded(json)).expect("SHOW TABLES parses")
    }

    fn facts(tables_json: &str, columns_json: &str, name: &str) -> TableFacts {
        let table = tables(tables_json)
            .into_iter()
            .find(|t| t.name.0 == name)
            .expect("table listed");
        let columns = parse_show_columns(&recorded(columns_json))
            .expect("SHOW COLUMNS parses")
            .into_iter()
            .filter(|c| c.table.0 == name)
            .collect();
        TableFacts { table, columns }
    }

    const KINDS: &str = include_str!("../tests/recorded/show_tables_kinds.json");
    const KIND_COLUMNS: &str = include_str!("../tests/recorded/show_columns_kinds.json");
    const TESTDATA: &str = include_str!("../tests/recorded/show_tables_testdata.json");
    const TESTDATA_COLUMNS: &str = include_str!("../tests/recorded/show_columns_testdata.json");

    #[test]
    fn reads_object_kinds_retention_and_change_tracking_from_show_tables() {
        let summary: Vec<(String, Option<String>, u32, bool)> = tables(KINDS)
            .into_iter()
            .map(|t| {
                (
                    t.name.0,
                    t.unsupported_kind,
                    t.retention_days,
                    t.change_tracking,
                )
            })
            .collect();
        let row = |name: &str, kind: Option<&str>, retention, tracking| {
            (
                name.to_string(),
                kind.map(str::to_string),
                retention,
                tracking,
            )
        };
        assert_eq!(
            summary,
            vec![
                row("P_DYNAMIC", Some("DYNAMIC TABLE"), 1, true),
                row("P_EVENTS", Some("EVENT TABLE"), 1, false),
                row("P_KINDS", None, 1, false),
                row("P_TRACKED", None, 0, true),
                row("P_TRANSIENT", None, 1, true),
                row("p mixed\"case", None, 1, false),
            ]
        );
        let iceberg = tables(include_str!("../tests/recorded/show_tables_iceberg.json"));
        assert_eq!(
            iceberg[0].unsupported_kind.as_deref(),
            Some("ICEBERG TABLE")
        );
        assert_eq!(iceberg[0].rows, 6);
        let temporary = tables(include_str!("../tests/recorded/show_tables_temporary.json"));
        assert_eq!(temporary[0].unsupported_kind.as_deref(), Some("TEMPORARY"));
        let matrix = tables(TESTDATA);
        let matrix = matrix.iter().find(|t| t.name.0 == "TYPE_MATRIX").unwrap();
        assert_eq!(matrix.rows, 2021);
        assert_eq!(matrix.created_on, 1_796_301_958_345_000_000);
    }

    #[test]
    fn parses_epoch_times_exactly() {
        assert_eq!(
            parse_epoch_nanos("1796344995.933"),
            Ok(1_796_344_995_933_000_000)
        );
        assert_eq!(parse_epoch_nanos("1.000000001"), Ok(1_000_000_001));
        assert_eq!(parse_epoch_nanos("7"), Ok(7_000_000_000));
        for bad in [
            "",
            ".5",
            "1.",
            "-1.0",
            "1.0000000001",
            "1e9",
            "1.2.3",
            "99999999999999999999",
        ] {
            assert!(parse_epoch_nanos(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn rejects_show_results_it_cannot_read_fully() {
        let mut missing_column = recorded(KINDS);
        let kind = missing_column
            .columns
            .iter()
            .position(|c| c == "is_hybrid")
            .unwrap();
        missing_column.columns[kind] = "is_hybrid_v2".into();
        assert!(parse_show_tables(&missing_column).is_err());
        let mut null_rows = recorded(KINDS);
        let rows = null_rows.columns.iter().position(|c| c == "rows").unwrap();
        null_rows.rows[0][rows] = None;
        assert!(parse_show_tables(&null_rows).is_err());
        let mut odd_flag = recorded(KINDS);
        let dynamic = odd_flag
            .columns
            .iter()
            .position(|c| c == "is_dynamic")
            .unwrap();
        odd_flag.rows[0][dynamic] = Some("MAYBE".into());
        assert!(parse_show_tables(&odd_flag).is_err());
        let mut bad_type = recorded(KIND_COLUMNS);
        let data_type = bad_type
            .columns
            .iter()
            .position(|c| c == "data_type")
            .unwrap();
        bad_type.rows[0][data_type] = Some(r#"{"type":"FIXED","nullable":true}"#.into());
        assert!(parse_show_columns(&bad_type).is_err());
    }

    #[test]
    fn maps_every_type_of_the_type_matrix() {
        let columns = facts(TESTDATA, TESTDATA_COLUMNS, "TYPE_MATRIX")
            .mirror_columns()
            .expect("the type matrix is eligible");
        let summary: Vec<(String, MirrorType, Option<String>)> = columns
            .into_iter()
            .map(|c| (c.name.0, c.mirror_type, c.source.map(|s| s.source_type.0)))
            .collect();
        let col = |name: &str, ty: MirrorType, source: &str| {
            (name.to_string(), ty, Some(source.to_string()))
        };
        let offset = |of: &str| {
            (
                format!("{of}$offset"),
                MirrorType::OffsetMinutes {
                    of: Ident(of.into()),
                },
                None,
            )
        };
        let decimal = |precision, scale| MirrorType::Decimal { precision, scale };
        let mut expected = vec![
            col("ID", decimal(38, 0), "NUMBER(38,0)"),
            col("N38_0", decimal(38, 0), "NUMBER(38,0)"),
            col("N38_37", decimal(38, 37), "NUMBER(38,37)"),
            col("N10_2", decimal(10, 2), "NUMBER(10,2)"),
            col("N18_6", decimal(18, 6), "NUMBER(18,6)"),
            col("F", MirrorType::Double, "FLOAT"),
            col("S", MirrorType::String, "VARCHAR(16777216)"),
            col("BIN", MirrorType::Binary, "BINARY(8388608)"),
            col("BOOL", MirrorType::Boolean, "BOOLEAN"),
            col("D", MirrorType::Date, "DATE"),
        ];
        for scale in 0..=9 {
            expected.push(col(
                &format!("T{scale}"),
                MirrorType::Time,
                &format!("TIME({scale})"),
            ));
        }
        for scale in [0, 3, 6, 9] {
            expected.push(col(
                &format!("NTZ{scale}"),
                MirrorType::Timestamp,
                &format!("TIMESTAMP_NTZ({scale})"),
            ));
            expected.push(col(
                &format!("LTZ{scale}"),
                MirrorType::TimestampUtc,
                &format!("TIMESTAMP_LTZ({scale})"),
            ));
            expected.push(col(
                &format!("TZ{scale}"),
                MirrorType::TimestampUtc,
                &format!("TIMESTAMP_TZ({scale})"),
            ));
            expected.push(offset(&format!("TZ{scale}")));
        }
        expected.push(col("V", MirrorType::Json, "VARIANT"));
        expected.push(col("O", MirrorType::Json, "OBJECT"));
        expected.push(col("A", MirrorType::Json, "ARRAY"));
        assert_eq!(summary, expected);
    }

    #[test]
    fn lists_every_reason_a_table_cannot_be_mirrored() {
        let reasons = facts(KINDS, KIND_COLUMNS, "P_KINDS")
            .mirror_columns()
            .expect_err("collations and unsupported types");
        let unsupported = |column: &str, source_type: &str| Ineligible::UnsupportedType {
            column: Ident(column.into()),
            source_type: source_type.into(),
        };
        assert_eq!(
            reasons,
            vec![
                Ineligible::Collation {
                    column: Ident("S_CI".into()),
                    collation: "en-ci".into(),
                },
                Ineligible::Collation {
                    column: Ident("S_UTF8".into()),
                    collation: "utf8".into(),
                },
                unsupported("G", "GEOGRAPHY"),
                unsupported("GM", "GEOMETRY"),
                unsupported("VEC", "VECTOR"),
                unsupported("SO", "structured OBJECT"),
                unsupported("SA", "structured ARRAY"),
                unsupported("SM", "MAP"),
                unsupported("DF", "DECFLOAT"),
            ]
        );
        for (name, kind) in [("P_DYNAMIC", "DYNAMIC TABLE"), ("P_EVENTS", "EVENT TABLE")] {
            let reasons = facts(KINDS, KIND_COLUMNS, name)
                .mirror_columns()
                .unwrap_err();
            assert_eq!(
                reasons[0],
                Ineligible::UnsupportedObject { kind: kind.into() },
                "{name}"
            );
        }
        assert!(
            facts(KINDS, KIND_COLUMNS, "P_TRANSIENT")
                .mirror_columns()
                .is_ok()
        );
    }

    fn column(name: &str, data_type: &str) -> ShowColumn {
        let json: Json = serde_json::from_str(data_type).unwrap();
        ShowColumn {
            table: Ident("T".into()),
            name: Ident(name.into()),
            data_type: data_type.into(),
            ty: column_type(&json).unwrap(),
            nullable: true,
        }
    }

    const TZ: &str = r#"{"type":"TIMESTAMP_TZ","precision":0,"scale":9,"nullable":true}"#;
    const INT: &str = r#"{"type":"FIXED","precision":38,"scale":0,"nullable":true}"#;

    #[test]
    fn column_names_that_differ_only_in_case_make_a_table_ineligible() {
        let facts = TableFacts {
            table: tables(KINDS).remove(2),
            columns: vec![
                column("a", INT),
                column("B", INT),
                column("A", TZ),
                column("b", INT),
                column("C", INT),
                column("É", INT),
                column("é", INT),
            ],
        };
        let names = |names: &[&str]| names.iter().map(|n| Ident((*n).into())).collect();
        assert_eq!(
            facts.mirror_columns().unwrap_err(),
            vec![
                Ineligible::CaseCollision {
                    columns: names(&["a", "A"])
                },
                Ineligible::CaseCollision {
                    columns: names(&["B", "b"])
                },
                Ineligible::CaseCollision {
                    columns: names(&["É", "é"])
                },
            ]
        );
    }

    #[test]
    fn names_offset_columns_apart_from_existing_columns_in_any_case() {
        let facts = TableFacts {
            table: tables(KINDS).remove(2),
            columns: vec![column("TS", TZ), column("ts$OFFSET", INT)],
        };
        let names: Vec<String> = facts
            .mirror_columns()
            .unwrap()
            .into_iter()
            .map(|c| c.name.0)
            .collect();
        assert_eq!(names, ["TS", "TS$offset$", "ts$OFFSET"]);
    }

    #[test]
    fn names_offset_columns_apart_from_existing_columns() {
        let facts = TableFacts {
            table: tables(KINDS).remove(2),
            columns: vec![column("TS", TZ), column("TS$offset", INT)],
        };
        let names: Vec<String> = facts
            .mirror_columns()
            .unwrap()
            .into_iter()
            .map(|c| c.name.0)
            .collect();
        assert_eq!(names, ["TS", "TS$offset$", "TS$offset"]);
    }

    #[test]
    fn version_changes_with_each_part_and_only_with_them() {
        let base = facts(KINDS, KIND_COLUMNS, "P_TRANSIENT");
        let v = |f: &TableFacts, token: &str| f.version(token);
        assert_eq!(v(&base, "5"), v(&base.clone(), "5"));
        assert_ne!(v(&base, "5"), v(&base, "6"));
        let mut changed = base.clone();
        changed.table.created_on += 1;
        assert_ne!(v(&base, "5"), v(&changed, "5"));
        let mut changed = base.clone();
        changed.table.change_tracking = !changed.table.change_tracking;
        assert_ne!(v(&base, "5"), v(&changed, "5"));
        let mut changed = base.clone();
        changed.columns.push(column("Y", INT));
        assert_ne!(v(&base, "5"), v(&changed, "5"));
        let mut changed = base.clone();
        changed.columns[0].data_type = TZ.into();
        assert_ne!(v(&base, "5"), v(&changed, "5"));
        let mut unrelated = base.clone();
        unrelated.table.rows = 99;
        unrelated.table.retention_days = 0;
        assert_eq!(v(&base, "5"), v(&unrelated, "5"));
        let split = |a: &str, b: &str| TableFacts {
            table: base.table.clone(),
            columns: vec![column(a, INT), column(b, INT)],
        };
        assert_ne!(v(&split("AB", "C"), "5"), v(&split("A", "BC"), "5"));
        assert_ne!(v(&split("A", "B"), "5"), v(&split("B", "A"), "5"));
    }

    #[test]
    fn finds_the_tables_created_at_the_same_instant_as_each_polled_table() {
        let json: serde_json::Value =
            serde_json::from_str(include_str!("../tests/recorded/show_tables_account.json"))
                .unwrap();
        let account = parse_show_account_tables(&Rows {
            columns: serde_json::from_value(json["columns"].clone()).unwrap(),
            rows: serde_json::from_value(json["rows"].clone()).unwrap(),
        })
        .unwrap();
        let path =
            |schema: &str, name: &str| ["SUPERHEAVY_TEST", schema, name].map(|p| Ident(p.into()));
        let created_on = |p: &[Ident; 3]| account.iter().find(|(a, _)| a == p).unwrap().1;
        let polled = [
            path("M2_ADAPTER_SIBLINGS", "A"),
            path("M2_ADAPTER_SIBLINGS_SRC", "A"),
            path("TPCH_SF10", "ORDERS"),
        ];
        let refs: Vec<[&Ident; 3]> = polled.iter().map(|p| p.each_ref()).collect();
        let times: Vec<i64> = polled.iter().map(created_on).collect();
        assert_eq!(
            created_on_siblings(&refs, &times, &account),
            vec![vec![path("M2_ADAPTER_SIBLINGS", "B")], vec![], vec![]]
        );
    }
}
