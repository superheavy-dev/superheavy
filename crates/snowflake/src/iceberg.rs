use serde_json::Value as Json;
use superheavy_core::{CopyOutcome, Ident, StagedCopy};

use crate::access_log::string_literal;
use crate::source::{SourceError, quote};
use crate::{Client, Rows};

/// The kind SHOW TABLES reports for every Iceberg table, whoever manages it.
pub(crate) const ICEBERG_KIND: &str = "ICEBERG TABLE";

/// What a copy of a table returned: an outcome, or a Snowflake-managed Iceberg table to serve
/// in place from the files Snowflake keeps for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Copied {
    Outcome(CopyOutcome),
    Iceberg(IcebergCopy),
}

/// A Snowflake-managed Iceberg table at one version: its metadata file then, and a staged copy
/// with no files that carries the version reads around it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergCopy {
    /// The opening and closing reads saw the same version; `rows` is the count SHOW TABLES
    /// reported at the closing read, and `files` is empty.
    pub staged: StagedCopy,
    /// The URI of the table's current metadata file, which Snowflake wrote for the version both
    /// reads saw.
    pub metadata: String,
}

/// Whether SHOW ICEBERG TABLES describes a table whose files hold its columns under their own
/// names, written by Snowflake: `Err` names why not.
pub(crate) fn managed_in_place(
    catalog: Option<&str>,
    table_type: Option<&str>,
    name_mapping: Option<&str>,
) -> Result<(), String> {
    if catalog != Some("SNOWFLAKE") || table_type == Some("UNMANAGED") {
        return Err(format!(
            "the catalog {} manages it, not Snowflake",
            catalog.unwrap_or("that SHOW ICEBERG TABLES does not name")
        ));
    }
    match name_mapping.map(str::trim) {
        None | Some("" | "null" | "[]") => Ok(()),
        Some(_) => Err("its files name columns through a name mapping".into()),
    }
}

/// Reads SHOW ICEBERG TABLES for the table at `path`.
pub(crate) async fn read_managed(
    client: &Client,
    [database, schema, name]: [&Ident; 3],
) -> Result<Result<(), String>, SourceError> {
    let sql = format!(
        "SHOW ICEBERG TABLES LIKE {} IN SCHEMA {}.{}",
        string_literal(&name.0),
        quote(database),
        quote(schema)
    );
    let rows = match client.query_rows(&sql, &[]).await {
        Ok(rows) => rows,
        Err(crate::Error::Statement { code, .. }) => {
            return Ok(Err(format!(
                "SHOW ICEBERG TABLES failed with Snowflake error {code}"
            )));
        }
        Err(e) => return Err(e.into()),
    };
    parse_managed(&rows, &name.0).map_err(SourceError::Unexpected)
}

fn parse_managed(rows: &Rows, name: &str) -> Result<Result<(), String>, String> {
    let index = |column: &str| {
        rows.columns
            .iter()
            .position(|c| c == column)
            .ok_or_else(|| format!("SHOW ICEBERG TABLES has no column {column:?}"))
    };
    let (names, catalog, table_type, mapping) = (
        index("name")?,
        index("catalog_name")?,
        index("iceberg_table_type")?,
        index("name_mapping")?,
    );
    let cell = |row: &[Option<String>], i: usize| row.get(i).cloned().flatten();
    let mut listed = rows
        .rows
        .iter()
        .filter(|row| cell(row, names).as_deref() == Some(name));
    let (Some(row), None) = (listed.next(), listed.next()) else {
        return Ok(Err(
            "SHOW ICEBERG TABLES does not list it exactly once for the role".into(),
        ));
    };
    Ok(managed_in_place(
        cell(row, catalog).as_deref(),
        cell(row, table_type).as_deref(),
        cell(row, mapping).as_deref(),
    ))
}

/// Asks Snowflake for the table's current metadata file. For a Snowflake-managed table, the
/// call first writes metadata for any change since Snowflake last wrote it
/// (https://docs.snowflake.com/en/sql-reference/functions/system_get_iceberg_table_information),
/// and it needs OWNERSHIP of the table.
pub(crate) async fn read_metadata_location(
    client: &Client,
    path: [&Ident; 3],
) -> Result<Result<String, String>, SourceError> {
    let name = path.map(quote).join(".");
    let rows = match client
        .query("SELECT SYSTEM$GET_ICEBERG_TABLE_INFORMATION(?)", &[&name])
        .await
    {
        Ok(rows) => rows,
        Err(crate::Error::Statement { code, .. }) => {
            return Ok(Err(format!(
                "its metadata location could not be read: Snowflake error {code}"
            )));
        }
        Err(e) => return Err(e.into()),
    };
    match rows.as_slice() {
        [row] => match row.as_slice() {
            [Some(text)] => Ok(parse_information(text)),
            _ => Err(SourceError::Unexpected(format!(
                "SYSTEM$GET_ICEBERG_TABLE_INFORMATION returned {row:?}"
            ))),
        },
        _ => Err(SourceError::Unexpected(format!(
            "SYSTEM$GET_ICEBERG_TABLE_INFORMATION returned {} rows",
            rows.len()
        ))),
    }
}

fn parse_information(text: &str) -> Result<String, String> {
    let json: Json = serde_json::from_str(text)
        .map_err(|e| format!("its table information is not JSON: {e}"))?;
    match (json["status"].as_str(), json["metadataLocation"].as_str()) {
        (Some("success"), Some(location)) if !location.is_empty() => Ok(location.to_owned()),
        (status, _) => Err(format!(
            "Snowflake reported status {} for its metadata",
            status.unwrap_or("none")
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listing(rows: &[[Option<&str>; 4]]) -> Rows {
        Rows {
            columns: ["name", "catalog_name", "iceberg_table_type", "name_mapping"]
                .map(str::to_owned)
                .to_vec(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|c| c.map(str::to_owned)).collect())
                .collect(),
        }
    }

    #[test]
    fn only_a_table_snowflake_manages_without_a_name_mapping_is_read_in_place() {
        let managed = [Some("T"), Some("SNOWFLAKE"), Some("NOT ICEBERG"), None];
        assert_eq!(parse_managed(&listing(&[managed]), "T"), Ok(Ok(())));
        for refused in [
            [Some("T"), Some("GLUE_CATALOG"), Some("UNMANAGED"), None],
            [Some("T"), Some("SNOWFLAKE"), Some("UNMANAGED"), None],
            [Some("T"), None, Some("NOT ICEBERG"), None],
            [
                Some("T"),
                Some("SNOWFLAKE"),
                Some("NOT ICEBERG"),
                Some(r#"[{"field-id":1,"names":["id"]}]"#),
            ],
        ] {
            assert!(
                matches!(parse_managed(&listing(&[refused]), "T"), Ok(Err(_))),
                "{refused:?}"
            );
        }
    }

    #[test]
    fn a_table_the_listing_does_not_name_exactly_once_is_not_read_in_place() {
        let row = |name| [Some(name), Some("SNOWFLAKE"), Some("NOT ICEBERG"), None];
        assert!(matches!(
            parse_managed(&listing(&[row("t"), row("T_")]), "T"),
            Ok(Err(_))
        ));
        assert!(matches!(
            parse_managed(&listing(&[row("T"), row("T")]), "T"),
            Ok(Err(_))
        ));
        let mut without_mapping = listing(&[row("T")]);
        without_mapping.columns.pop();
        assert!(parse_managed(&without_mapping, "T").is_err());
    }

    #[test]
    fn the_metadata_location_needs_a_successful_status() {
        assert_eq!(
            parse_information(
                r#"{"metadataLocation":"s3://lake/t/metadata/00001-a.metadata.json","status":"success"}"#
            ),
            Ok("s3://lake/t/metadata/00001-a.metadata.json".into())
        );
        for refused in [
            r#"{"metadataLocation":"s3://lake/t/metadata/v1.metadata.json","status":"failure"}"#,
            r#"{"status":"success"}"#,
            r#"{"metadataLocation":"","status":"success"}"#,
            "not json",
        ] {
            assert!(parse_information(refused).is_err(), "{refused}");
        }
    }
}
