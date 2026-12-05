use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use base64::Engine as _;
use serde_json::{Value as Json, json};
use superheavy_snowflake::RowType;

use crate::Format;

/// Snowflake's answer to a describe-only request: the result columns of the statement and the
/// names the session resolved it in.
#[derive(Clone, Debug)]
pub(crate) struct Described {
    pub rowtype: Vec<RowType>,
    /// The `rowtype` exactly as Snowflake sent it, carrying column metadata `rowtype` does not
    /// model, such as the source table and collation.
    pub columns: Json,
    pub database: Option<String>,
    pub schema: Option<String>,
    pub role: Option<String>,
}

fn data(json: &Json) -> Result<&Json, String> {
    if json.get("success") != Some(&Json::Bool(true)) {
        let code = json.get("code").and_then(Json::as_str).unwrap_or("none");
        return Err(format!("snowflake_refused:{code}"));
    }
    json.get("data")
        .filter(|d| d.is_object())
        .ok_or_else(|| "snowflake_unreadable".to_string())
}

fn name(data: &Json, field: &str) -> Option<String> {
    data.get(field)
        .and_then(Json::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub(crate) fn described(json: &Json) -> Result<Described, String> {
    let data = data(json)?;
    let columns = data
        .get("rowtype")
        .cloned()
        .ok_or_else(|| "snowflake_unreadable".to_string())?;
    let rowtype = serde_json::from_value::<Vec<RowType>>(columns.clone())
        .map_err(|_| "snowflake_unreadable".to_string())?;
    Ok(Described {
        rowtype,
        columns,
        database: name(data, "finalDatabaseName"),
        schema: name(data, "finalSchemaName"),
        role: name(data, "finalRoleName"),
    })
}

/// The column names and the rows of a small answer, as text, whether Snowflake sent it in its
/// JSON or its Arrow result format.
/// Rows of text cells, `None` for SQL NULL.
pub(crate) type TextRows = Vec<Vec<Option<String>>>;

pub(crate) fn rows(json: &Json) -> Result<(Vec<String>, TextRows), String> {
    let unreadable = || "snowflake_unreadable".to_string();
    let data = data(json)?;
    if data
        .get("chunks")
        .and_then(Json::as_array)
        .is_some_and(|c| !c.is_empty())
    {
        return Err(unreadable());
    }
    let columns: Vec<String> = data
        .get("rowtype")
        .and_then(Json::as_array)
        .ok_or_else(unreadable)?
        .iter()
        .map(|c| c.get("name").and_then(Json::as_str).map(str::to_owned))
        .collect::<Option<_>>()
        .ok_or_else(unreadable)?;
    if let Some(rowset) = data.get("rowset").and_then(Json::as_array) {
        let rows = rowset
            .iter()
            .map(|row| {
                row.as_array()
                    .filter(|r| r.len() == columns.len())
                    .ok_or_else(unreadable)?
                    .iter()
                    .map(|v| match v {
                        Json::Null => Ok(None),
                        Json::String(s) => Ok(Some(s.clone())),
                        _ => Err(unreadable()),
                    })
                    .collect()
            })
            .collect::<Result<_, _>>()?;
        return Ok((columns, rows));
    }
    let encoded = data
        .get("rowsetBase64")
        .and_then(Json::as_str)
        .ok_or_else(unreadable)?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| unreadable())?;
    let mut rows = Vec::new();
    if bytes.is_empty() {
        return Ok((columns, rows));
    }
    let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|_| unreadable())?;
    for batch in reader {
        let batch = batch.map_err(|_| unreadable())?;
        if batch.num_columns() != columns.len() {
            return Err(unreadable());
        }
        rows.extend(text_rows(&batch).ok_or_else(unreadable)?);
    }
    Ok((columns, rows))
}

fn text_rows(batch: &RecordBatch) -> Option<TextRows> {
    let columns: Vec<Vec<Option<String>>> = batch
        .columns()
        .iter()
        .map(|column| {
            let strings = column.as_string_opt::<i32>()?;
            Some(
                (0..strings.len())
                    .map(|i| (!strings.is_null(i)).then(|| strings.value(i).to_owned()))
                    .collect(),
            )
        })
        .collect::<Option<_>>()?;
    Some(
        (0..batch.num_rows())
            .map(|row| columns.iter().map(|c| c[row].clone()).collect())
            .collect(),
    )
}

/// An encoded result, in the field the response carries it in.
#[derive(Clone, Debug)]
pub(crate) struct Encoded {
    pub columns: Json,
    pub format: Format,
    pub rowset: Json,
    pub rows: usize,
    pub bytes: usize,
}

/// What a query response tells the driver about its session.
pub(crate) struct Names<'a> {
    pub database: Option<&'a str>,
    pub schema: Option<&'a str>,
    pub warehouse: Option<&'a str>,
    pub role: Option<&'a str>,
    pub parameters: &'a BTreeMap<String, Json>,
}

/// A successful query response in Snowflake's shape, carrying `encoded` under `query_id`.
pub(crate) fn body(query_id: &str, encoded: &Encoded, names: &Names<'_>) -> Vec<u8> {
    let parameters: Vec<Json> = names
        .parameters
        .iter()
        .map(|(name, value)| json!({ "name": name, "value": value }))
        .collect();
    let mut data = json!({
        "parameters": parameters,
        "rowtype": encoded.columns,
        "total": encoded.rows,
        "returned": encoded.rows,
        "queryId": query_id,
        "databaseProvider": null,
        "finalDatabaseName": names.database,
        "finalSchemaName": names.schema,
        "finalWarehouseName": names.warehouse,
        "finalRoleName": names.role,
        "numberOfBinds": 0,
        "arrayBindSupported": false,
        "statementTypeId": 4096,
        "version": 1,
        "sendResultTime": std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis()),
        "queryResultFormat": encoded.format.wire(),
    });
    let field = match encoded.format {
        Format::Json => "rowset",
        Format::Arrow => "rowsetBase64",
    };
    data[field] = encoded.rowset.clone();
    serde_json::to_vec(&json!({
        "data": data,
        "code": null,
        "message": null,
        "success": true,
    }))
    .expect("responses always serialize")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_rows_and_refusals_are_read() {
        let answer = json!({
            "success": true,
            "data": {
                "rowtype": [{"name": "CURRENT_ROLE()"}, {"name": "R"}],
                "rowset": [["ANALYST", "Y"]],
            },
        });
        assert_eq!(
            rows(&answer),
            Ok((
                vec!["CURRENT_ROLE()".into(), "R".into()],
                vec![vec![Some("ANALYST".into()), Some("Y".into())]]
            ))
        );
        let refused = json!({"success": false, "code": "002003", "data": null});
        assert_eq!(rows(&refused), Err("snowflake_refused:002003".into()));
    }

    #[test]
    fn arrow_rows_are_read() {
        use std::sync::Arc;

        use arrow_array::StringArray;
        use arrow_ipc::writer::StreamWriter;

        let batch = RecordBatch::try_from_iter([(
            "key",
            Arc::new(StringArray::from(vec![Some("WEEK_START"), None])) as _,
        )])
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        let answer = json!({
            "success": true,
            "data": {
                "rowtype": [{"name": "key"}],
                "rowsetBase64": base64::engine::general_purpose::STANDARD.encode(bytes),
            },
        });
        assert_eq!(
            rows(&answer),
            Ok((
                vec!["key".into()],
                vec![vec![Some("WEEK_START".into())], vec![None]]
            ))
        );
    }
}
