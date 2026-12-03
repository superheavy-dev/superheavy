//! Loads the generated tables into Snowflake and recomputes their digests there.

use crate::{ColumnType, Digest, Table};

const NTZ: &str = r#"'YYYY-MM-DD"T"HH24:MI:SS.FF9'"#;
const TZ: &str = r#"'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM'"#;

pub fn create_table_sql(schema: &str, table: &Table) -> String {
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("{} {}", c.name, c.ty.sql()))
        .collect();
    format!(
        "CREATE OR REPLACE TABLE {schema}.{} ({})",
        table.name,
        columns.join(", ")
    )
}

/// An INSERT that reads rows from one bound JSON array, as built by [`load_batches`].
pub fn insert_sql(schema: &str, table: &Table) -> String {
    let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    let values: Vec<String> = table
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| load_expression(c.ty, &format!("f.value[{i}]::VARCHAR")))
        .collect();
    format!(
        "INSERT INTO {schema}.{} ({}) SELECT {} FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?))) f",
        table.name,
        names.join(", "),
        values.join(", ")
    )
}

/// The table's rows as JSON arrays of canonical text, at most `rows_per_batch` rows each.
pub fn load_batches(table: &Table, rows_per_batch: usize) -> Vec<String> {
    table
        .rows
        .chunks(rows_per_batch)
        .map(|rows| {
            let rows: Vec<Vec<Option<String>>> = rows
                .iter()
                .map(|row| row.iter().map(crate::Value::canonical_text).collect())
                .collect();
            serde_json::to_string(&rows).expect("strings always serialize")
        })
        .collect()
}

/// A query returning the table's row count and digest lanes as text, as defined by [`Digest`].
pub fn digest_sql(schema: &str, table: &Table) -> String {
    let fields: Vec<String> = table
        .columns
        .iter()
        .map(|c| {
            format!(
                "IFNULL(SHA2({}, 256), 'n')",
                canonical_expression(c.ty, &c.name)
            )
        })
        .collect();
    format!(
        "WITH h AS (SELECT SHA2(CONCAT_WS(',', {}), 256) AS r FROM {schema}.{}) \
         SELECT COUNT(*)::VARCHAR, \
         IFNULL(SUM(TO_NUMBER(SUBSTR(r, 1, 16), 'XXXXXXXXXXXXXXXX')), 0)::VARCHAR, \
         IFNULL(SUM(TO_NUMBER(SUBSTR(r, 17, 16), 'XXXXXXXXXXXXXXXX')), 0)::VARCHAR FROM h",
        fields.join(", "),
        table.name
    )
}

/// A query returning every column's canonical text, ordered by the table's first column.
pub fn canonical_rows_sql(schema: &str, table: &Table) -> String {
    let fields: Vec<String> = table
        .columns
        .iter()
        .map(|c| canonical_expression(c.ty, &c.name))
        .collect();
    format!(
        "SELECT {} FROM {schema}.{} ORDER BY {}",
        fields.join(", "),
        table.name,
        table.columns[0].name
    )
}

/// Parses the single row [`digest_sql`] returns.
pub fn parse_digest(row: &[Option<String>]) -> Option<Digest> {
    let [Some(rows), Some(high), Some(low)] = row else {
        return None;
    };
    Some(Digest {
        rows: rows.parse().ok()?,
        sum_high: high.parse().ok()?,
        sum_low: low.parse().ok()?,
    })
}

fn load_expression(ty: ColumnType, text: &str) -> String {
    match ty {
        ColumnType::Number { precision, scale } => {
            format!("TO_NUMBER({text}, {precision}, {scale})")
        }
        ColumnType::Float => format!("TO_DOUBLE({text})"),
        ColumnType::Varchar => text.to_string(),
        ColumnType::Binary => format!("TO_BINARY({text}, 'HEX')"),
        ColumnType::Boolean => format!("TO_BOOLEAN({text})"),
        ColumnType::Date => format!("TO_DATE({text}, 'YYYY-MM-DD')"),
        ColumnType::Time { .. } => format!("TO_TIME({text}, 'HH24:MI:SS.FF9')"),
        ColumnType::TimestampNtz { .. } => format!("TO_TIMESTAMP_NTZ({text}, {NTZ})"),
        ColumnType::TimestampLtz { .. } => format!("TO_TIMESTAMP_LTZ({text}, {TZ})"),
        ColumnType::TimestampTz { .. } => format!("TO_TIMESTAMP_TZ({text}, {TZ})"),
        ColumnType::Variant => format!("PARSE_JSON({text})"),
        ColumnType::Object => format!("PARSE_JSON({text})::OBJECT"),
        ColumnType::Array => format!("PARSE_JSON({text})::ARRAY"),
    }
}

fn canonical_expression(ty: ColumnType, column: &str) -> String {
    match ty {
        ColumnType::Number { .. } | ColumnType::Float => format!("{column}::VARCHAR"),
        ColumnType::Varchar => column.to_string(),
        ColumnType::Binary => format!("HEX_ENCODE({column}, 0)"),
        ColumnType::Boolean => format!("TO_VARCHAR({column})"),
        ColumnType::Date => format!("TO_VARCHAR({column}, 'YYYY-MM-DD')"),
        ColumnType::Time { .. } => format!("TO_VARCHAR({column}, 'HH24:MI:SS.FF9')"),
        ColumnType::TimestampNtz { .. } => format!("TO_VARCHAR({column}, {NTZ})"),
        ColumnType::TimestampLtz { .. } => {
            format!("TO_VARCHAR(CONVERT_TIMEZONE('UTC', {column}), {TZ})")
        }
        ColumnType::TimestampTz { .. } => format!("TO_VARCHAR({column}, {TZ})"),
        ColumnType::Variant | ColumnType::Object | ColumnType::Array => {
            format!("TO_JSON({column})")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, Value};

    #[test]
    fn batches_carry_canonical_text_and_json_null_for_sql_null() {
        let table = Table {
            name: "T".into(),
            columns: vec![
                Column {
                    name: "N".into(),
                    ty: ColumnType::Number {
                        precision: 10,
                        scale: 2,
                    },
                },
                Column {
                    name: "V".into(),
                    ty: ColumnType::Variant,
                },
            ],
            rows: vec![
                vec![
                    Value::Number {
                        unscaled: -5,
                        scale: 2,
                    },
                    Value::Json(crate::Json::Null),
                ],
                vec![Value::Null, Value::Null],
                vec![
                    Value::Number {
                        unscaled: 0,
                        scale: 2,
                    },
                    Value::Json(serde_json::json!({ "b": 1, "a": "x" }).try_into().unwrap()),
                ],
            ],
        };
        assert_eq!(
            load_batches(&table, 2),
            vec![
                r#"[["-0.05","null"],[null,null]]"#.to_string(),
                r#"[["0.00","{\"a\":\"x\",\"b\":1}"]]"#.to_string(),
            ]
        );
    }

    #[test]
    fn parses_a_digest_row() {
        let row = |a: &str, b: &str, c: &str| vec![Some(a.into()), Some(b.into()), Some(c.into())];
        assert_eq!(
            parse_digest(&row("2", "18446744073709551616", "7")),
            Some(Digest {
                rows: 2,
                sum_high: 1 << 64,
                sum_low: 7,
            })
        );
        assert_eq!(parse_digest(&row("2", "x", "7")), None);
        assert_eq!(parse_digest(&[Some("1".into()), None, None]), None);
    }
}
