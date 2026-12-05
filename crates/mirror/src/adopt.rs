use std::collections::HashSet;

use apache_avro::Reader;
use apache_avro::types::Value;
use serde_json::Value as Json;
use superheavy_core::{
    IcebergLocation, MirrorColumn, MirrorTable, MirrorType, ObjectPath, ObjectStore, SnapshotId,
    StoreError, TableRef,
};

use crate::iceberg::iceberg_type;

const DELETED: i32 = 2;

/// A snapshot of an Iceberg table another writer keeps in the mirror's store, which the mirror
/// serves in place instead of copying it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Adopted {
    pub mirror: MirrorTable,
    /// The table's metadata file, the one a catalog points at.
    pub metadata: ObjectPath,
    /// The rows of the snapshot's data files, from the counts its manifests record.
    pub rows: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum AdoptError {
    #[error("{uri} is not a key below the store at {url}")]
    Outside { uri: String, url: String },
    #[error("{path:?} cannot be read: {source}")]
    Unreadable {
        path: ObjectPath,
        source: StoreError,
    },
    #[error("{path:?}: {why}")]
    Invalid { path: ObjectPath, why: String },
    #[error("{0:?} lists delete files")]
    DeleteFiles(ObjectPath),
    #[error("the table's schema {0}")]
    Schema(String),
    #[error("the snapshot's manifests count {found} rows but the source reports {reported}")]
    RowCount { reported: u64, found: u64 },
}

/// Verifies the Iceberg table whose current metadata file is `metadata`, a URI below `url`,
/// the URI of the store's root, and returns its current snapshot as a mirror of `table`.
///
/// The snapshot is adopted only when reading it gives exactly what the mirror's own snapshot of
/// `columns` would: format version 2; the location the metadata file sits under; every file it
/// names below that location and present in the store; one schema in every version of the
/// table, whose fields are `columns` in order with the mirror's Iceberg type for each; Parquet
/// data files and no delete files; and `rows` rows by the manifests' counts. Anything else is
/// refused, and nothing is written.
pub async fn adopt<S: ObjectStore + Sync>(
    store: &S,
    url: &str,
    table: &TableRef,
    metadata: &str,
    columns: &[MirrorColumn],
    rows: u64,
) -> Result<Adopted, AdoptError> {
    let path = below(url, metadata).ok_or_else(|| AdoptError::Outside {
        uri: metadata.to_owned(),
        url: url.to_owned(),
    })?;
    let invalid = |path: &ObjectPath, why: &str| AdoptError::Invalid {
        path: path.clone(),
        why: why.to_owned(),
    };
    let root = match path.0.rsplit_once("/metadata/") {
        Some((root, file)) if !file.contains('/') && file.ends_with(".metadata.json") => root,
        _ => {
            return Err(invalid(
                &path,
                "not a metadata file below a metadata directory",
            ));
        }
    };
    let location = format!("{url}{root}");
    let json: Json = serde_json::from_slice(&get(store, &path).await?)
        .map_err(|e| invalid(&path, &e.to_string()))?;
    if json["format-version"] != 2 {
        return Err(invalid(&path, "not format version 2"));
    }
    if json["location"] != location.as_str() {
        return Err(invalid(&path, &format!("location is not {location}")));
    }
    let object = |uri: &str| {
        uri.strip_prefix(location.as_str())
            .and_then(|rest| rest.strip_prefix('/'))
            .filter(|rest| plain(rest))
            .map(|rest| ObjectPath(format!("{root}/{rest}")))
            .ok_or_else(|| invalid(&path, &format!("{uri} is not below {location}")))
    };
    let current = &json["current-snapshot-id"];
    let snapshot = json["snapshots"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| s["snapshot-id"] == *current && current.is_i64())
        .ok_or_else(|| invalid(&path, "the current snapshot is not listed"))?;
    let snapshot_id = current.as_i64().expect("checked above");
    let schema_id = snapshot
        .get("schema-id")
        .unwrap_or(&json["current-schema-id"]);
    if *schema_id != json["current-schema-id"] {
        return Err(AdoptError::Schema(
            "of the current snapshot is not the current schema".into(),
        ));
    }
    let schemas = json["schemas"].as_array().cloned().unwrap_or_default();
    let fields = schemas
        .iter()
        .find(|s| s["schema-id"] == *schema_id)
        .map(|s| &s["fields"])
        .ok_or_else(|| invalid(&path, &format!("no schema {schema_id}")))?;
    if schemas.iter().any(|s| s["fields"] != *fields) {
        return Err(AdoptError::Schema(
            "changed since the table was created, so older data files may name or type columns differently".into(),
        ));
    }
    same_columns(fields, columns).map_err(AdoptError::Schema)?;

    let list_path = object(
        snapshot["manifest-list"]
            .as_str()
            .ok_or_else(|| invalid(&path, "the current snapshot has no manifest list"))?,
    )?;
    let mut files = Vec::new();
    let mut found = 0u64;
    for manifest in records(&get(store, &list_path).await?, &list_path)? {
        if int(&manifest, "content") != Some(0) {
            return Err(AdoptError::DeleteFiles(list_path));
        }
        let manifest_path = object(
            string(&manifest, "manifest_path")
                .ok_or_else(|| invalid(&list_path, "a manifest has no path"))?,
        )?;
        for entry in records(&get(store, &manifest_path).await?, &manifest_path)? {
            if int(&entry, "status") == Some(DELETED) {
                continue;
            }
            let bad = |why: &str| invalid(&manifest_path, why);
            let file =
                field(&entry, "data_file").ok_or_else(|| bad("an entry has no data file"))?;
            if int(file, "content") != Some(0) {
                return Err(AdoptError::DeleteFiles(manifest_path));
            }
            if !string(file, "file_format").is_some_and(|f| f.eq_ignore_ascii_case("parquet")) {
                return Err(bad("a data file is not Parquet"));
            }
            let (Some(uri), Some(Value::Long(count))) =
                (string(file, "file_path"), field(file, "record_count"))
            else {
                return Err(bad("a data file has no path or record count"));
            };
            found += u64::try_from(*count).map_err(|_| bad("a record count is negative"))?;
            files.push(object(uri)?);
        }
    }
    let stored: HashSet<ObjectPath> = store
        .list(&ObjectPath(format!("{root}/")))
        .await
        .map_err(|source| AdoptError::Unreadable {
            path: ObjectPath(format!("{root}/")),
            source,
        })?
        .into_iter()
        .collect();
    if let Some(missing) = files.iter().find(|f| !stored.contains(*f)) {
        return Err(AdoptError::Unreadable {
            path: missing.clone(),
            source: StoreError::NotFound(missing.clone()),
        });
    }
    if found != rows {
        return Err(AdoptError::RowCount {
            reported: rows,
            found,
        });
    }
    Ok(Adopted {
        mirror: MirrorTable {
            table: table.clone(),
            iceberg: IcebergLocation(location),
            snapshot: SnapshotId(snapshot_id),
        },
        metadata: path,
        rows: found,
    })
}

fn below(url: &str, uri: &str) -> Option<ObjectPath> {
    uri.strip_prefix(url)
        .filter(|rest| plain(rest))
        .map(|rest| ObjectPath(rest.to_owned()))
}

fn plain(key: &str) -> bool {
    key.split('/')
        .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

fn same_columns(fields: &Json, columns: &[MirrorColumn]) -> Result<(), String> {
    let fields = fields.as_array().map(Vec::as_slice).unwrap_or_default();
    if fields.len() != columns.len() {
        return Err(format!(
            "has {} fields, not the table's {} columns",
            fields.len(),
            columns.len()
        ));
    }
    for (field, column) in fields.iter().zip(columns) {
        let expected = match (&column.mirror_type, &column.source) {
            (MirrorType::Json | MirrorType::OffsetMinutes { .. }, _) | (_, None) => {
                return Err(format!(
                    "column {:?} is not held in a type Iceberg stores as the mirror does",
                    column.name.0
                ));
            }
            (ty, Some(_)) => iceberg_type(ty),
        };
        let name = field["name"].as_str();
        let found = field["type"].as_str();
        if name != Some(column.name.0.as_str())
            || found.map(|t| t.replace(' ', "")) != Some(expected.replace(' ', ""))
        {
            return Err(format!(
                "field {} {} is not column {:?} {expected}",
                field["name"], field["type"], column.name.0
            ));
        }
    }
    Ok(())
}

async fn get<S: ObjectStore + Sync>(store: &S, path: &ObjectPath) -> Result<Vec<u8>, AdoptError> {
    store
        .get(path)
        .await
        .map(|object| object.bytes)
        .map_err(|source| AdoptError::Unreadable {
            path: path.clone(),
            source,
        })
}

fn records(bytes: &[u8], path: &ObjectPath) -> Result<Vec<Value>, AdoptError> {
    let invalid = |e: apache_avro::Error| AdoptError::Invalid {
        path: path.clone(),
        why: e.to_string(),
    };
    Reader::new(bytes)
        .map_err(invalid)?
        .map(|r| r.map_err(invalid))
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
