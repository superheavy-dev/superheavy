use apache_avro::Reader;
use apache_avro::types::Value;
use serde_json::Value as Json;
use superheavy_core::{MirrorTable, ObjectPath, ObjectStore};

use crate::objects::ObjectCache;
use crate::{Error, literal};

const DELETED: i32 = 2;

/// The data files and columns of one table at one snapshot.
pub(crate) struct Resolved {
    pub(crate) files: Vec<FileRef>,
    columns: Vec<(String, String)>,
}

pub(crate) struct FileRef {
    pub(crate) path: ObjectPath,
    pub(crate) bytes: u64,
}

impl Resolved {
    /// A statement that creates a temporary view named `name` over `local`, the local copies
    /// of [`Resolved::files`] in order.
    pub(crate) fn view(
        &self,
        name: &str,
        local: impl Iterator<Item = std::path::PathBuf>,
    ) -> String {
        let files: Vec<String> = local.map(|p| literal(&p.to_string_lossy())).collect();
        if files.is_empty() {
            let columns: Vec<String> = self
                .columns
                .iter()
                .map(|(name, ty)| format!("CAST(NULL AS {ty}) AS {}", quoted(name)))
                .collect();
            return format!(
                "CREATE TEMP VIEW {name} AS SELECT {} WHERE false;",
                columns.join(", ")
            );
        }
        format!(
            "CREATE TEMP VIEW {name} AS SELECT * FROM read_parquet([{}]);",
            files.join(", ")
        )
    }
}

/// Finds the data files of `pin`'s snapshot from the table metadata at `metadata`, the table's
/// current metadata as its catalog names it. Earlier snapshots stay listed there, so a pin
/// taken before a newer commit still resolves to its own files.
pub(crate) async fn resolve<S: ObjectStore>(
    store: &S,
    objects: &ObjectCache,
    metadata: &ObjectPath,
    pin: &MirrorTable,
) -> Result<Resolved, Error> {
    let invalid = |path: &ObjectPath, message: String| Error::Metadata {
        path: path.clone(),
        message,
    };
    let root = metadata
        .0
        .rsplit_once("/metadata/")
        .map(|(root, _)| root.to_owned())
        .ok_or_else(|| invalid(metadata, "not below a metadata directory".into()))?;
    let object = |uri: &str| {
        uri.strip_prefix(pin.iceberg.0.as_str())
            .filter(|rest| rest.starts_with('/'))
            .map(|rest| ObjectPath(format!("{root}{rest}")))
            .ok_or_else(|| invalid(metadata, format!("{uri} is not below {:?}", pin.iceberg)))
    };
    let json: Json = serde_json::from_slice(&objects.get(store, metadata).await?)
        .map_err(|e| invalid(metadata, e.to_string()))?;
    if json["format-version"] != 2 {
        return Err(invalid(metadata, "not format version 2".into()));
    }
    if json["location"] != pin.iceberg.0.as_str() {
        return Err(invalid(
            metadata,
            format!("location is not {:?}", pin.iceberg),
        ));
    }
    let snapshot = json["snapshots"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| s["snapshot-id"] == pin.snapshot.0)
        .ok_or_else(|| Error::SnapshotNotFound {
            table: pin.table.clone(),
            snapshot: pin.snapshot,
        })?;
    let schema_id = snapshot
        .get("schema-id")
        .unwrap_or(&json["current-schema-id"]);
    let schema = json["schemas"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| s["schema-id"] == *schema_id)
        .ok_or_else(|| invalid(metadata, format!("no schema {schema_id}")))?;
    let columns = schema["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .map(
            |f| match (f["name"].as_str(), f["type"].as_str().and_then(duckdb_type)) {
                (Some(name), Some(ty)) => Ok((name.to_owned(), ty)),
                _ => Err(invalid(metadata, format!("unsupported field {f}"))),
            },
        )
        .collect::<Result<_, _>>()?;
    let list_uri = snapshot["manifest-list"]
        .as_str()
        .ok_or_else(|| invalid(metadata, "the snapshot has no manifest list".into()))?;
    let list_path = object(list_uri)?;
    let list = objects.get(store, &list_path).await?;
    let mut files = Vec::new();
    for manifest in records(&list)? {
        if int(&manifest, "content").unwrap_or(0) != 0 {
            return Err(invalid(&list_path, "the snapshot has delete files".into()));
        }
        let uri = string(&manifest, "manifest_path")
            .ok_or_else(|| invalid(&list_path, "a manifest has no path".into()))?;
        let manifest_path = object(uri)?;
        let bytes = objects.get(store, &manifest_path).await?;
        for entry in records(&bytes)? {
            if int(&entry, "status") == Some(DELETED) {
                continue;
            }
            let bad = |why: &str| invalid(&manifest_path, why.into());
            let file =
                field(&entry, "data_file").ok_or_else(|| bad("an entry has no data file"))?;
            if int(file, "content").unwrap_or(0) != 0 {
                return Err(bad("an entry is a delete file"));
            }
            if !string(file, "file_format").is_some_and(|f| f.eq_ignore_ascii_case("parquet")) {
                return Err(bad("a data file is not Parquet"));
            }
            let (Some(uri), Some(Value::Long(size))) =
                (string(file, "file_path"), field(file, "file_size_in_bytes"))
            else {
                return Err(bad("a data file has no path or size"));
            };
            files.push(FileRef {
                path: object(uri)?,
                bytes: u64::try_from(*size).map_err(|_| bad("a data file has a negative size"))?,
            });
        }
    }
    Ok(Resolved { files, columns })
}

fn records(bytes: &[u8]) -> Result<Vec<Value>, Error> {
    Reader::new(bytes)
        .map_err(Box::new)?
        .map(|r| r.map_err(|e| Error::Avro(Box::new(e))))
        .collect()
}

fn field<'a>(record: &'a Value, name: &str) -> Option<&'a Value> {
    let Value::Record(fields) = record else {
        return None;
    };
    match fields.iter().find(|(n, _)| n == name).map(|(_, v)| v)? {
        Value::Union(_, inner) if **inner == Value::Null => None,
        Value::Union(_, inner) => Some(inner),
        value => Some(value),
    }
}

fn int(record: &Value, name: &str) -> Option<i32> {
    match field(record, name)? {
        Value::Int(n) => Some(*n),
        _ => None,
    }
}

fn string<'a>(record: &'a Value, name: &str) -> Option<&'a str> {
    match field(record, name)? {
        Value::String(s) => Some(s),
        _ => None,
    }
}

fn duckdb_type(iceberg: &str) -> Option<String> {
    let simple = match iceberg {
        "boolean" => "BOOLEAN",
        "int" => "INTEGER",
        "long" => "BIGINT",
        "float" => "FLOAT",
        "double" => "DOUBLE",
        "date" => "DATE",
        "time" => "TIME",
        "timestamp" => "TIMESTAMP",
        "timestamptz" => "TIMESTAMPTZ",
        "string" => "VARCHAR",
        "binary" => "BLOB",
        "uuid" => "UUID",
        other => {
            let (precision, scale) = other
                .strip_prefix("decimal(")?
                .strip_suffix(')')?
                .split_once(',')?;
            let precision: u8 = precision.trim().parse().ok()?;
            let scale: u8 = scale.trim().parse().ok()?;
            return Some(format!("DECIMAL({precision}, {scale})"));
        }
    };
    Some(simple.to_owned())
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
