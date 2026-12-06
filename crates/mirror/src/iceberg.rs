use apache_avro::types::Value;
use apache_avro::{Codec, DeflateSettings, Reader, Schema, Writer};
use serde_json::{Value as Json, json};
use superheavy_core::{MirrorColumn, MirrorType, ObjectPath};

use crate::{DataFile, Error};

const MANIFEST_ENTRY: &str = r#"{
  "type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int", "field-id": 0},
    {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
    {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
    {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
    {"name": "data_file", "field-id": 2, "type": {"type": "record", "name": "r2", "fields": [
      {"name": "content", "type": "int", "field-id": 134},
      {"name": "file_path", "type": "string", "field-id": 100},
      {"name": "file_format", "type": "string", "field-id": 101},
      {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}, "field-id": 102},
      {"name": "record_count", "type": "long", "field-id": 103},
      {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
      {"name": "column_sizes", "default": null, "field-id": 108, "type": ["null", {"type": "array", "logicalType": "map", "items":
        {"type": "record", "name": "k117_v118", "fields": [{"name": "key", "type": "int", "field-id": 117}, {"name": "value", "type": "long", "field-id": 118}]}}]},
      {"name": "value_counts", "default": null, "field-id": 109, "type": ["null", {"type": "array", "logicalType": "map", "items":
        {"type": "record", "name": "k119_v120", "fields": [{"name": "key", "type": "int", "field-id": 119}, {"name": "value", "type": "long", "field-id": 120}]}}]},
      {"name": "null_value_counts", "default": null, "field-id": 110, "type": ["null", {"type": "array", "logicalType": "map", "items":
        {"type": "record", "name": "k121_v122", "fields": [{"name": "key", "type": "int", "field-id": 121}, {"name": "value", "type": "long", "field-id": 122}]}}]},
      {"name": "nan_value_counts", "default": null, "field-id": 137, "type": ["null", {"type": "array", "logicalType": "map", "items":
        {"type": "record", "name": "k138_v139", "fields": [{"name": "key", "type": "int", "field-id": 138}, {"name": "value", "type": "long", "field-id": 139}]}}]},
      {"name": "lower_bounds", "default": null, "field-id": 125, "type": ["null", {"type": "array", "logicalType": "map", "items":
        {"type": "record", "name": "k126_v127", "fields": [{"name": "key", "type": "int", "field-id": 126}, {"name": "value", "type": "bytes", "field-id": 127}]}}]},
      {"name": "upper_bounds", "default": null, "field-id": 128, "type": ["null", {"type": "array", "logicalType": "map", "items":
        {"type": "record", "name": "k129_v130", "fields": [{"name": "key", "type": "int", "field-id": 129}, {"name": "value", "type": "bytes", "field-id": 130}]}}]},
      {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 131},
      {"name": "split_offsets", "default": null, "field-id": 132, "type": ["null", {"type": "array", "items": "long", "element-id": 133}]},
      {"name": "equality_ids", "default": null, "field-id": 135, "type": ["null", {"type": "array", "items": "int", "element-id": 136}]},
      {"name": "sort_order_id", "type": ["null", "int"], "default": null, "field-id": 140}
    ]}}
  ]
}"#;

const MANIFEST_FILE: &str = r#"{
  "type": "record", "name": "manifest_file", "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "field-id": 517},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "existing_files_count", "type": "int", "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514},
    {"name": "partitions", "default": null, "field-id": 507, "type": ["null", {"type": "array", "element-id": 508, "items":
      {"type": "record", "name": "r508", "fields": [
        {"name": "contains_null", "type": "boolean", "field-id": 509},
        {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
        {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
        {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
      ]}}]},
    {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 519}
  ]
}"#;

const APPENDED_FILES: &str = "superheavy.appended-files";
const APPENDED_RECORDS: &str = "superheavy.appended-records";

const SORTED: i64 = 1;
const UNSORTED: i64 = 0;

const EXISTING: i32 = 0;
const ADDED: i32 = 1;
const DELETED: i32 = 2;

pub(crate) struct Written {
    pub snapshot_id: i64,
    pub table_uuid: uuid::Uuid,
    pub sequence_number: i64,
    pub manifests: Vec<(ObjectPath, Vec<u8>)>,
    pub manifest_list: (ObjectPath, Vec<u8>),
    pub metadata: (ObjectPath, Vec<u8>),
}

pub(crate) struct LiveFile {
    data_file: Value,
    snapshot_id: i64,
    sequence_number: i64,
    file_sequence_number: i64,
    rows: i64,
    bytes: i64,
}

pub(crate) struct Manifest {
    pub path: String,
    pub sequence_number: i64,
    pub snapshot_id: i64,
}

pub(crate) fn manifests(list: &[u8], uri: &str) -> Result<Vec<Manifest>, Error> {
    let invalid = |why: &str| Error::PreviousMetadata(format!("{uri}: {why}"));
    let schema = Schema::parse_str(MANIFEST_FILE)?;
    let mut manifests = Vec::new();
    for value in Reader::builder(list).reader_schema(&schema).build()? {
        let value = value?;
        if field(&value, "content") != Some(&Value::Int(0)) {
            return Err(invalid("the table has delete files"));
        }
        let (
            Some(Value::String(path)),
            Some(Value::Long(sequence_number)),
            Some(Value::Long(snapshot_id)),
        ) = (
            field(&value, "manifest_path"),
            field(&value, "sequence_number"),
            field(&value, "added_snapshot_id"),
        )
        else {
            return Err(invalid(
                "a manifest has no path, sequence number or adding snapshot",
            ));
        };
        manifests.push(Manifest {
            path: path.clone(),
            sequence_number: *sequence_number,
            snapshot_id: *snapshot_id,
        });
    }
    Ok(manifests)
}

pub(crate) fn live_files(bytes: &[u8], manifest: &Manifest) -> Result<Vec<LiveFile>, Error> {
    let uri = &manifest.path;
    let invalid = |why: &str| Error::PreviousMetadata(format!("{uri}: {why}"));
    let schema = Schema::parse_str(MANIFEST_ENTRY)?;
    let mut live = Vec::new();
    for value in Reader::builder(bytes).reader_schema(&schema).build()? {
        let value = value?;
        if field(&value, "status") == Some(&Value::Int(DELETED)) {
            continue;
        }
        let inherited = |name: &str, default: i64| match field(&value, name) {
            Some(Value::Long(n)) => *n,
            _ => default,
        };
        let Some(data_file) = field(&value, "data_file") else {
            return Err(invalid("an entry has no data file"));
        };
        let (Some(Value::Long(rows)), Some(Value::Long(bytes))) = (
            field(data_file, "record_count"),
            field(data_file, "file_size_in_bytes"),
        ) else {
            return Err(invalid("a data file has no record count or size"));
        };
        live.push(LiveFile {
            snapshot_id: inherited("snapshot_id", manifest.snapshot_id),
            sequence_number: inherited("sequence_number", manifest.sequence_number),
            file_sequence_number: inherited("file_sequence_number", manifest.sequence_number),
            rows: *rows,
            bytes: *bytes,
            data_file: data_file.clone(),
        });
    }
    Ok(live)
}

impl LiveFile {
    pub fn rows(&self) -> u64 {
        u64::try_from(self.rows).unwrap_or(0)
    }

    pub fn data_file(
        &self,
        field_ids: &[i32],
        path: impl FnOnce(&str) -> Result<ObjectPath, Error>,
    ) -> Result<DataFile, Error> {
        let invalid = |why: String| Error::PreviousMetadata(why);
        let Some(Value::String(uri)) = field(&self.data_file, "file_path") else {
            return Err(invalid("a data file has no path".into()));
        };
        let map = |name: &str| -> Result<Vec<(i32, Value)>, Error> {
            let Some(value) = field(&self.data_file, name) else {
                return Ok(Vec::new());
            };
            let Value::Array(pairs) = value else {
                return Err(invalid(format!("{uri}: {name} is not a map")));
            };
            pairs
                .iter()
                .map(|pair| match (field(pair, "key"), field(pair, "value")) {
                    (Some(Value::Int(key)), Some(value)) => Ok((*key, value.clone())),
                    _ => Err(invalid(format!("{uri}: {name} has an entry without a key"))),
                })
                .collect()
        };
        let long = |pairs: &[(i32, Value)], id: i32| {
            pairs
                .iter()
                .find(|(k, _)| *k == id)
                .and_then(|(_, v)| match v {
                    Value::Long(n) => u64::try_from(*n).ok(),
                    _ => None,
                })
        };
        let bytes = |pairs: &[(i32, Value)], id: i32| {
            pairs
                .iter()
                .find(|(k, _)| *k == id)
                .and_then(|(_, v)| match v {
                    Value::Bytes(b) => Some(b.clone()),
                    _ => None,
                })
        };
        let (sizes, values, nulls, lower, upper) = (
            map("column_sizes")?,
            map("value_counts")?,
            map("null_value_counts")?,
            map("lower_bounds")?,
            map("upper_bounds")?,
        );
        let columns = field_ids
            .iter()
            .map(|&id| {
                Ok(crate::ColumnStats {
                    field_id: id,
                    bytes: long(&sizes, id)
                        .ok_or_else(|| invalid(format!("{uri}: no column size for field {id}")))?,
                    values: long(&values, id)
                        .ok_or_else(|| invalid(format!("{uri}: no value count for field {id}")))?,
                    nulls: long(&nulls, id),
                    lower: bytes(&lower, id),
                    upper: bytes(&upper, id),
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        Ok(DataFile {
            path: path(uri)?,
            rows: self.rows(),
            bytes: u64::try_from(self.bytes).unwrap_or(0),
            columns,
        })
    }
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

pub(crate) struct Previous {
    metadata: Json,
    uri: String,
}

impl Previous {
    pub fn parse(bytes: &[u8], uri: String, location: &str) -> Result<Self, Error> {
        let invalid = |why: &str| Error::PreviousMetadata(format!("{uri}: {why}"));
        let metadata: Json = serde_json::from_slice(bytes).map_err(|e| invalid(&e.to_string()))?;
        if metadata["format-version"] != 2 {
            return Err(invalid("not format version 2"));
        }
        if metadata["location"] != location {
            return Err(invalid(&format!("location is not {location}")));
        }
        if metadata["partition-specs"]
            .as_array()
            .is_none_or(|specs| specs.iter().any(|s| s["fields"] != json!([])))
        {
            return Err(invalid("the table is partitioned"));
        }
        for key in [
            "table-uuid",
            "last-sequence-number",
            "last-column-id",
            "last-updated-ms",
        ] {
            if metadata[key].is_null() {
                return Err(invalid(&format!("{key} is missing")));
            }
        }
        for key in [
            "schemas",
            "snapshots",
            "snapshot-log",
            "metadata-log",
            "sort-orders",
        ] {
            if !metadata[key].is_array() {
                return Err(invalid(&format!("{key} is not a list")));
            }
        }
        Ok(Self { metadata, uri })
    }

    fn list(&self, key: &str) -> Vec<Json> {
        self.metadata[key].as_array().cloned().unwrap_or_default()
    }

    pub fn manifest_list(&self) -> Option<&str> {
        self.current_snapshot()?["manifest-list"].as_str()
    }

    pub fn appended(&self) -> crate::Appended {
        appended(&self.metadata)
    }

    pub fn table_uuid(&self) -> Result<uuid::Uuid, Error> {
        self.metadata["table-uuid"]
            .as_str()
            .and_then(|uuid| uuid::Uuid::parse_str(uuid).ok())
            .ok_or_else(|| {
                Error::PreviousMetadata(format!("{}: table-uuid is not a UUID", self.uri))
            })
    }

    pub fn current(&self) -> Option<(i64, i64)> {
        let snapshot = self.current_snapshot()?;
        Some((
            snapshot["snapshot-id"].as_i64()?,
            snapshot["sequence-number"].as_i64()?,
        ))
    }

    fn current_snapshot(&self) -> Option<&Json> {
        let id = &self.metadata["current-snapshot-id"];
        self.metadata["snapshots"]
            .as_array()?
            .iter()
            .find(|s| s["snapshot-id"] == *id)
    }
}

pub(crate) fn appended(metadata: &Json) -> crate::Appended {
    let id = &metadata["current-snapshot-id"];
    let summary = metadata["snapshots"]
        .as_array()
        .and_then(|snapshots| snapshots.iter().find(|s| s["snapshot-id"] == *id))
        .map(|s| &s["summary"]);
    let count = |key: &str| {
        summary
            .and_then(|s| s[key].as_str())
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    };
    crate::Appended {
        files: count(APPENDED_FILES),
        rows: count(APPENDED_RECORDS),
    }
}

pub(crate) fn field_ids(columns: &[MirrorColumn], previous: Option<&Previous>) -> Vec<i32> {
    let current: Vec<Json> = previous
        .map(|p| {
            let id = &p.metadata["current-schema-id"];
            p.list("schemas")
                .into_iter()
                .find(|s| s["schema-id"] == *id)
                .and_then(|s| s["fields"].as_array().cloned())
                .unwrap_or_default()
        })
        .unwrap_or_default();
    let mut next = previous
        .and_then(|p| p.metadata["last-column-id"].as_i64())
        .and_then(|n| i32::try_from(n).ok())
        .unwrap_or(0);
    columns
        .iter()
        .map(|c| {
            current
                .iter()
                .find(|f| f["name"] == c.name.0 && f["type"] == iceberg_type(&c.mirror_type))
                .and_then(|f| f["id"].as_i64())
                .and_then(|id| i32::try_from(id).ok())
                .unwrap_or_else(|| {
                    next += 1;
                    next
                })
        })
        .collect()
}

pub(crate) struct Table<'a> {
    pub columns: &'a [MirrorColumn],
    pub field_ids: &'a [i32],
    pub sort_by: &'a [superheavy_core::Ident],
    pub root: &'a ObjectPath,
    pub location: &'a str,
    pub previous: Option<&'a Previous>,
    pub new_table_uuid: uuid::Uuid,
    pub snapshot_id: i64,
    pub now_ms: i64,
    pub files: &'a [DataFile],
    pub removed: &'a [LiveFile],
    pub carried: &'a [LiveFile],
    pub appended: Option<crate::Appended>,
}

impl Table<'_> {
    pub fn write(&self) -> Result<Written, Error> {
        let name = uuid::Uuid::new_v4();
        let key = |file: String| ObjectPath(format!("{}/metadata/{file}", self.root.0));
        let uri = |path: &ObjectPath| {
            format!(
                "{}{}",
                self.location,
                path.0.strip_prefix(&self.root.0).expect("below the root")
            )
        };
        let prev = |key: &str| self.previous.map(|p| p.list(key)).unwrap_or_default();
        let sequence_number = self
            .previous
            .and_then(|p| p.metadata["last-sequence-number"].as_i64())
            .unwrap_or(0)
            + 1;
        let parent = self
            .previous
            .and_then(|p| p.current_snapshot())
            .map(|s| s["snapshot-id"].clone());
        let timestamp_ms = self
            .previous
            .and_then(|p| p.metadata["last-updated-ms"].as_i64())
            .map_or(self.now_ms, |last| self.now_ms.max(last));

        let fields = self.schema_fields();
        let mut schemas = prev("schemas");
        let schema_id = match schemas.iter().find(|s| s["fields"] == fields) {
            Some(s) => s["schema-id"].as_i64().unwrap_or(0),
            None => {
                let id = next_id(&schemas, "schema-id");
                schemas.push(json!({"type": "struct", "schema-id": id, "fields": fields}));
                id
            }
        };
        let schema = json!({"type": "struct", "schema-id": schema_id, "fields": fields});
        let appending = |what: &str| match self.previous {
            Some(p) if self.appended.is_some() => Err(Error::NotAppendable(format!(
                "{}: the copy's {what} is not the table's current one",
                p.uri
            ))),
            _ => Ok(()),
        };
        if self.previous.map(|p| &p.metadata["current-schema-id"]) != Some(&json!(schema_id)) {
            appending("schema")?;
        }

        let mut sort_orders = prev("sort-orders");
        if sort_orders.is_empty() {
            sort_orders.push(json!({"order-id": UNSORTED, "fields": []}));
        }
        let order_fields = self.sort_fields();
        let sort_order_id = match sort_orders.iter().find(|o| o["fields"] == order_fields) {
            Some(o) => o["order-id"].as_i64().unwrap_or(UNSORTED),
            None => {
                let id = next_id(&sort_orders, "order-id").max(SORTED);
                sort_orders.push(json!({"order-id": id, "fields": order_fields}));
                id
            }
        };
        if self.previous.map(|p| &p.metadata["default-sort-order-id"])
            != Some(&json!(sort_order_id))
        {
            appending("sort order")?;
        }
        if self.appended.is_some() && !self.removed.is_empty() {
            return Err(Error::NotAppendable(
                "an append removes no data files".into(),
            ));
        }

        let manifest = |entries: Vec<Value>| -> Result<Vec<u8>, Error> {
            let avro = Schema::parse_str(MANIFEST_ENTRY)?;
            let mut writer = Writer::with_codec(
                &avro,
                Vec::new(),
                Codec::Deflate(DeflateSettings::default()),
            )?;
            writer.add_user_metadata("schema".into(), schema.to_string())?;
            writer.add_user_metadata("schema-id".into(), schema_id.to_string())?;
            writer.add_user_metadata("partition-spec".into(), "[]")?;
            writer.add_user_metadata("partition-spec-id".into(), "0")?;
            writer.add_user_metadata("format-version".into(), "2")?;
            writer.add_user_metadata("content".into(), "data")?;
            for entry in entries {
                writer.append_value(entry)?;
            }
            Ok(writer.into_inner()?)
        };
        let some = |v: Value| Value::Union(1, Box::new(v));
        let tracked = |status: i32, snapshot_id: i64, file: &LiveFile| {
            Value::Record(vec![
                ("status".into(), Value::Int(status)),
                ("snapshot_id".into(), some(Value::Long(snapshot_id))),
                (
                    "sequence_number".into(),
                    some(Value::Long(file.sequence_number)),
                ),
                (
                    "file_sequence_number".into(),
                    some(Value::Long(file.file_sequence_number)),
                ),
                ("data_file".into(), file.data_file.clone()),
            ])
        };
        let removed_rows: i64 = self.removed.iter().map(|r| r.rows).sum();
        let removed_bytes: i64 = self.removed.iter().map(|r| r.bytes).sum();
        let carried_rows: i64 = self.carried.iter().map(|r| r.rows).sum();
        let carried_bytes: i64 = self.carried.iter().map(|r| r.bytes).sum();
        let mut manifests = Vec::new();
        let mut listed = Vec::new();
        if !self.files.is_empty() || !self.carried.is_empty() {
            let path = key(format!("{name}-m0.avro"));
            let bytes = manifest(
                self.carried
                    .iter()
                    .map(|file| tracked(EXISTING, file.snapshot_id, file))
                    .chain(
                        self.files
                            .iter()
                            .map(|file| self.entry(file, &uri(&file.path), sort_order_id)),
                    )
                    .collect(),
            )?;
            let mut entry = manifest_file(
                uri(&path),
                &bytes,
                sequence_number,
                self.snapshot_id,
                [count(self.files.len()), count(self.carried.len()), 0],
                [self.rows(), carried_rows, 0],
            );
            if let Some(oldest) = self.carried.iter().map(|f| f.sequence_number).min()
                && let Value::Record(fields) = &mut entry
                && let Some((_, min)) = fields
                    .iter_mut()
                    .find(|(name, _)| name == "min_sequence_number")
            {
                *min = Value::Long(oldest.min(sequence_number));
            }
            listed.push(entry);
            manifests.push((path, bytes));
        }
        if !self.removed.is_empty() {
            let path = key(format!("{name}-m1.avro"));
            let bytes = manifest(
                self.removed
                    .iter()
                    .map(|removed| tracked(DELETED, self.snapshot_id, removed))
                    .collect(),
            )?;
            listed.push(manifest_file(
                uri(&path),
                &bytes,
                sequence_number,
                self.snapshot_id,
                [0, 0, count(self.removed.len())],
                [0, 0, removed_rows],
            ));
            manifests.push((path, bytes));
        }

        let manifest_list_path = key(format!("snap-{}-1-{name}.avro", self.snapshot_id));
        let manifest_list = {
            let avro = Schema::parse_str(MANIFEST_FILE)?;
            let mut writer = Writer::with_codec(
                &avro,
                Vec::new(),
                Codec::Deflate(DeflateSettings::default()),
            )?;
            writer.add_user_metadata("snapshot-id".into(), self.snapshot_id.to_string())?;
            writer.add_user_metadata(
                "parent-snapshot-id".into(),
                parent
                    .as_ref()
                    .map_or_else(|| "null".into(), Json::to_string),
            )?;
            writer.add_user_metadata("sequence-number".into(), sequence_number.to_string())?;
            writer.add_user_metadata("format-version".into(), "2")?;
            for entry in listed {
                writer.append_value(entry)?;
            }
            writer.into_inner()?
        };

        let added_bytes = self.files.iter().map(|f| f.bytes).sum::<u64>();
        let mut summary = json!({
            "operation": "append",
            "added-data-files": self.files.len().to_string(),
            "added-records": self.rows().to_string(),
            "added-files-size": added_bytes.to_string(),
            "total-data-files": (self.files.len() + self.carried.len()).to_string(),
            "total-records": (self.rows() + carried_rows).to_string(),
            "total-files-size": (len(added_bytes) + carried_bytes).to_string(),
            "total-delete-files": "0",
            "total-position-deletes": "0",
            "total-equality-deletes": "0",
        });
        match self.appended {
            Some(appended) => {
                summary[APPENDED_FILES] = json!(appended.files.to_string());
                summary[APPENDED_RECORDS] = json!(appended.rows.to_string());
            }
            None if self.previous.is_some() => summary["operation"] = json!("overwrite"),
            None => {}
        }
        if !self.removed.is_empty() {
            summary["deleted-data-files"] = json!(self.removed.len().to_string());
            summary["deleted-records"] = json!(removed_rows.to_string());
            summary["removed-files-size"] = json!(removed_bytes.to_string());
        }
        let mut snapshot = json!({
            "snapshot-id": self.snapshot_id,
            "sequence-number": sequence_number,
            "timestamp-ms": timestamp_ms,
            "manifest-list": uri(&manifest_list_path),
            "schema-id": schema_id,
            "summary": summary,
        });
        if let Some(parent) = &parent {
            snapshot["parent-snapshot-id"] = parent.clone();
        }
        let mut snapshots = prev("snapshots");
        snapshots.push(snapshot);
        let mut snapshot_log = prev("snapshot-log");
        snapshot_log.push(json!({"snapshot-id": self.snapshot_id, "timestamp-ms": timestamp_ms}));
        let mut metadata_log = prev("metadata-log");
        if let Some(previous) = self.previous {
            metadata_log.push(json!({
                "metadata-file": previous.uri,
                "timestamp-ms": previous.metadata["last-updated-ms"],
            }));
        }
        let mut properties = self
            .previous
            .and_then(|p| p.metadata["properties"].as_object().cloned())
            .unwrap_or_default();
        properties.insert(
            "superheavy.field-kinds".into(),
            json!(self.field_kinds().to_string()),
        );
        let last_column_id = self
            .previous
            .and_then(|p| p.metadata["last-column-id"].as_i64())
            .unwrap_or(0)
            .max(self.field_ids.iter().copied().max().map_or(0, i64::from));
        let table_uuid = match self.previous {
            Some(p) => p.table_uuid()?,
            None => self.new_table_uuid,
        };
        let metadata = json!({
            "format-version": 2,
            "table-uuid": self.previous.map_or_else(
                || json!(table_uuid.to_string()),
                |p| p.metadata["table-uuid"].clone(),
            ),
            "location": self.location,
            "last-sequence-number": sequence_number,
            "last-updated-ms": timestamp_ms,
            "last-column-id": last_column_id,
            "current-schema-id": schema_id,
            "schemas": schemas,
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": sort_order_id,
            "sort-orders": sort_orders,
            "properties": properties,
            "current-snapshot-id": self.snapshot_id,
            "refs": {"main": {"snapshot-id": self.snapshot_id, "type": "branch"}},
            "snapshots": snapshots,
            "snapshot-log": snapshot_log,
            "metadata-log": metadata_log,
        });
        Ok(Written {
            snapshot_id: self.snapshot_id,
            table_uuid,
            sequence_number,
            manifests,
            manifest_list: (manifest_list_path, manifest_list),
            metadata: (
                key(format!("{timestamp_ms:013}-{name}.metadata.json")),
                serde_json::to_vec_pretty(&metadata).expect("JSON values serialize"),
            ),
        })
    }

    fn rows(&self) -> i64 {
        len(self.files.iter().map(|f| f.rows).sum::<u64>())
    }

    fn field_id(&self, ident: &superheavy_core::Ident) -> i32 {
        self.field_ids[self
            .columns
            .iter()
            .position(|c| c.name == *ident)
            .expect("layout columns are checked before the rewrite")]
    }

    fn schema_fields(&self) -> Json {
        Json::Array(
            self.columns
                .iter()
                .zip(self.field_ids)
                .map(|(c, id)| {
                    json!({"id": id, "name": c.name.0, "required": false, "type": iceberg_type(&c.mirror_type)})
                })
                .collect(),
        )
    }

    // DuckDB: +0 sorts before -0, while Iceberg's identity order puts -0 first, so the advertised
    // order ends before the first floating-point key.
    fn sort_fields(&self) -> Json {
        Json::Array(
            self.sort_by
                .iter()
                .take_while(|c| {
                    self.columns
                        .iter()
                        .find(|column| column.name == **c)
                        .is_some_and(|column| column.mirror_type != MirrorType::Double)
                })
                .map(|c| {
                    json!({
                        "transform": "identity",
                        "source-id": self.field_id(c),
                        "direction": "asc",
                        "null-order": "nulls-first",
                    })
                })
                .collect(),
        )
    }

    fn field_kinds(&self) -> Json {
        let kinds: serde_json::Map<String, Json> = self
            .columns
            .iter()
            .zip(self.field_ids)
            .filter_map(|(c, id)| {
                let kind = match &c.mirror_type {
                    MirrorType::Json => json!("json"),
                    MirrorType::OffsetMinutes { of } => {
                        json!({"offset-minutes-of": self.field_id(of)})
                    }
                    _ => return None,
                };
                Some((id.to_string(), kind))
            })
            .collect();
        Json::Object(kinds)
    }

    fn entry(&self, file: &DataFile, path: &str, sort_order_id: i64) -> Value {
        let null = || Value::Union(0, Box::new(Value::Null));
        let some = |v: Value| Value::Union(1, Box::new(v));
        let map = |pairs: Vec<(i32, Value)>| {
            some(Value::Array(
                pairs
                    .into_iter()
                    .map(|(k, v)| {
                        Value::Record(vec![("key".into(), Value::Int(k)), ("value".into(), v)])
                    })
                    .collect(),
            ))
        };
        let longs = |f: &dyn Fn(&crate::ColumnStats) -> Option<u64>| {
            map(file
                .columns
                .iter()
                .filter_map(|c| f(c).map(|v| (c.field_id, Value::Long(len(v)))))
                .collect())
        };
        let bounds = |f: &dyn Fn(&crate::ColumnStats) -> Option<&Vec<u8>>| {
            map(file
                .columns
                .iter()
                .filter_map(|c| f(c).map(|v| (c.field_id, Value::Bytes(v.clone()))))
                .collect())
        };
        Value::Record(vec![
            ("status".into(), Value::Int(ADDED)),
            ("snapshot_id".into(), some(Value::Long(self.snapshot_id))),
            ("sequence_number".into(), null()),
            ("file_sequence_number".into(), null()),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(0)),
                    ("file_path".into(), Value::String(path.into())),
                    ("file_format".into(), Value::String("PARQUET".into())),
                    ("partition".into(), Value::Record(Vec::new())),
                    ("record_count".into(), Value::Long(len(file.rows))),
                    ("file_size_in_bytes".into(), Value::Long(len(file.bytes))),
                    ("column_sizes".into(), longs(&|c| Some(c.bytes))),
                    ("value_counts".into(), longs(&|c| Some(c.values))),
                    ("null_value_counts".into(), longs(&|c| c.nulls)),
                    ("nan_value_counts".into(), null()),
                    ("lower_bounds".into(), bounds(&|c| c.lower.as_ref())),
                    ("upper_bounds".into(), bounds(&|c| c.upper.as_ref())),
                    ("key_metadata".into(), null()),
                    ("split_offsets".into(), null()),
                    ("equality_ids".into(), null()),
                    (
                        "sort_order_id".into(),
                        some(Value::Int(i32::try_from(sort_order_id).expect("0 or 1"))),
                    ),
                ]),
            ),
        ])
    }
}

pub(crate) fn iceberg_type(ty: &MirrorType) -> String {
    match ty {
        MirrorType::Boolean => "boolean".into(),
        MirrorType::Decimal { precision, scale } => format!("decimal({precision}, {scale})"),
        MirrorType::Double => "double".into(),
        MirrorType::String | MirrorType::Json => "string".into(),
        MirrorType::Binary => "binary".into(),
        MirrorType::Date => "date".into(),
        MirrorType::Time => "time".into(),
        MirrorType::Timestamp => "timestamp".into(),
        MirrorType::TimestampUtc => "timestamptz".into(),
        MirrorType::OffsetMinutes { .. } => "int".into(),
    }
}

fn manifest_file(
    path: String,
    manifest: &[u8],
    sequence_number: i64,
    snapshot_id: i64,
    [added, existing, deleted]: [i32; 3],
    [added_rows, existing_rows, deleted_rows]: [i64; 3],
) -> Value {
    Value::Record(vec![
        ("manifest_path".into(), Value::String(path)),
        ("manifest_length".into(), Value::Long(len(manifest.len()))),
        ("partition_spec_id".into(), Value::Int(0)),
        ("content".into(), Value::Int(0)),
        ("sequence_number".into(), Value::Long(sequence_number)),
        ("min_sequence_number".into(), Value::Long(sequence_number)),
        ("added_snapshot_id".into(), Value::Long(snapshot_id)),
        ("added_files_count".into(), Value::Int(added)),
        ("existing_files_count".into(), Value::Int(existing)),
        ("deleted_files_count".into(), Value::Int(deleted)),
        ("added_rows_count".into(), Value::Long(added_rows)),
        ("existing_rows_count".into(), Value::Long(existing_rows)),
        ("deleted_rows_count".into(), Value::Long(deleted_rows)),
        ("partitions".into(), Value::Union(0, Box::new(Value::Null))),
        (
            "key_metadata".into(),
            Value::Union(0, Box::new(Value::Null)),
        ),
    ])
}

fn count(n: usize) -> i32 {
    i32::try_from(n).expect("fewer than 2^31 files")
}

fn next_id(items: &[Json], key: &str) -> i64 {
    items
        .iter()
        .filter_map(|i| i[key].as_i64())
        .max()
        .map_or(0, |id| id + 1)
}

fn len(n: impl TryInto<i64>) -> i64 {
    n.try_into().unwrap_or(i64::MAX)
}
