use apache_avro::types::Value;
use apache_avro::{Codec, DeflateSettings, Schema, Writer};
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

const SEQUENCE_NUMBER: i64 = 1;
const SORTED: i64 = 1;
const UNSORTED: i64 = 0;

/// One snapshot's metadata files, in the order they must be written.
pub(crate) struct Written {
    pub manifest: (ObjectPath, Vec<u8>),
    pub manifest_list: (ObjectPath, Vec<u8>),
    pub metadata: (ObjectPath, Vec<u8>),
}

pub(crate) struct Table<'a> {
    pub columns: &'a [MirrorColumn],
    pub sort_by: &'a [superheavy_core::Ident],
    pub root: &'a ObjectPath,
    pub location: &'a str,
    pub table_uuid: uuid::Uuid,
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
    pub files: &'a [DataFile],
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
        let schema = self.schema();
        let sort_order_id = if self.sort_by.is_empty() {
            UNSORTED
        } else {
            SORTED
        };

        let manifest_path = key(format!("{name}-m0.avro"));
        let manifest = {
            let avro = Schema::parse_str(MANIFEST_ENTRY)?;
            let mut writer = Writer::with_codec(
                &avro,
                Vec::new(),
                Codec::Deflate(DeflateSettings::default()),
            )?;
            writer.add_user_metadata("schema".into(), schema.to_string())?;
            writer.add_user_metadata("schema-id".into(), "0")?;
            writer.add_user_metadata("partition-spec".into(), "[]")?;
            writer.add_user_metadata("partition-spec-id".into(), "0")?;
            writer.add_user_metadata("format-version".into(), "2")?;
            writer.add_user_metadata("content".into(), "data")?;
            for file in self.files {
                writer.append_value(self.entry(file, &uri(&file.path), sort_order_id))?;
            }
            writer.into_inner()?
        };

        let manifest_list_path = key(format!("snap-{}-1-{name}.avro", self.snapshot_id));
        let manifest_list = {
            let avro = Schema::parse_str(MANIFEST_FILE)?;
            let mut writer = Writer::with_codec(
                &avro,
                Vec::new(),
                Codec::Deflate(DeflateSettings::default()),
            )?;
            writer.add_user_metadata("snapshot-id".into(), self.snapshot_id.to_string())?;
            writer.add_user_metadata("parent-snapshot-id".into(), "null")?;
            writer.add_user_metadata("sequence-number".into(), SEQUENCE_NUMBER.to_string())?;
            writer.add_user_metadata("format-version".into(), "2")?;
            if !self.files.is_empty() {
                writer.append_value(Value::Record(vec![
                    ("manifest_path".into(), Value::String(uri(&manifest_path))),
                    ("manifest_length".into(), Value::Long(len(manifest.len()))),
                    ("partition_spec_id".into(), Value::Int(0)),
                    ("content".into(), Value::Int(0)),
                    ("sequence_number".into(), Value::Long(SEQUENCE_NUMBER)),
                    ("min_sequence_number".into(), Value::Long(SEQUENCE_NUMBER)),
                    ("added_snapshot_id".into(), Value::Long(self.snapshot_id)),
                    (
                        "added_files_count".into(),
                        Value::Int(i32::try_from(self.files.len()).expect("fewer than 2^31 files")),
                    ),
                    ("existing_files_count".into(), Value::Int(0)),
                    ("deleted_files_count".into(), Value::Int(0)),
                    ("added_rows_count".into(), Value::Long(self.rows())),
                    ("existing_rows_count".into(), Value::Long(0)),
                    ("deleted_rows_count".into(), Value::Long(0)),
                    ("partitions".into(), Value::Union(0, Box::new(Value::Null))),
                    (
                        "key_metadata".into(),
                        Value::Union(0, Box::new(Value::Null)),
                    ),
                ]))?;
            }
            writer.into_inner()?
        };

        let bytes = self.files.iter().map(|f| f.bytes).sum::<u64>().to_string();
        let files = self.files.len().to_string();
        let rows = self.rows().to_string();
        let metadata = json!({
            "format-version": 2,
            "table-uuid": self.table_uuid.to_string(),
            "location": self.location,
            "last-sequence-number": SEQUENCE_NUMBER,
            "last-updated-ms": self.timestamp_ms,
            "last-column-id": self.columns.len(),
            "current-schema-id": 0,
            "schemas": [schema],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": sort_order_id,
            "sort-orders": self.sort_orders(),
            "properties": {"superheavy.field-kinds": self.field_kinds().to_string()},
            "current-snapshot-id": self.snapshot_id,
            "refs": {"main": {"snapshot-id": self.snapshot_id, "type": "branch"}},
            "snapshots": [{
                "snapshot-id": self.snapshot_id,
                "sequence-number": SEQUENCE_NUMBER,
                "timestamp-ms": self.timestamp_ms,
                "manifest-list": uri(&manifest_list_path),
                "schema-id": 0,
                "summary": {
                    "operation": "append",
                    "added-data-files": files,
                    "added-records": rows,
                    "added-files-size": bytes,
                    "total-data-files": files,
                    "total-records": rows,
                    "total-files-size": bytes,
                    "total-delete-files": "0",
                    "total-position-deletes": "0",
                    "total-equality-deletes": "0",
                },
            }],
            "snapshot-log": [{"snapshot-id": self.snapshot_id, "timestamp-ms": self.timestamp_ms}],
            "metadata-log": [],
        });
        Ok(Written {
            manifest: (manifest_path, manifest),
            manifest_list: (manifest_list_path, manifest_list),
            metadata: (
                key(format!("{:013}-{name}.metadata.json", self.timestamp_ms)),
                serde_json::to_vec_pretty(&metadata).expect("JSON values serialize"),
            ),
        })
    }

    fn rows(&self) -> i64 {
        len(self.files.iter().map(|f| f.rows).sum::<u64>())
    }

    fn field_id(&self, ident: &superheavy_core::Ident) -> usize {
        1 + self
            .columns
            .iter()
            .position(|c| c.name == *ident)
            .expect("layout columns are checked before the rewrite")
    }

    fn schema(&self) -> Json {
        let fields: Vec<Json> = self
            .columns
            .iter()
            .zip(1..)
            .map(|(c, id)| {
                json!({"id": id, "name": c.name.0, "required": false, "type": iceberg_type(&c.mirror_type)})
            })
            .collect();
        json!({"type": "struct", "schema-id": 0, "fields": fields})
    }

    fn sort_orders(&self) -> Json {
        let mut orders = vec![json!({"order-id": UNSORTED, "fields": []})];
        if !self.sort_by.is_empty() {
            let fields: Vec<Json> = self
                .sort_by
                .iter()
                .map(|c| {
                    json!({
                        "transform": "identity",
                        "source-id": self.field_id(c),
                        "direction": "asc",
                        "null-order": "nulls-first",
                    })
                })
                .collect();
            orders.push(json!({"order-id": SORTED, "fields": fields}));
        }
        Json::Array(orders)
    }

    /// Marks the fields whose Iceberg type alone does not say how to read them: `"json"` for
    /// JSON text, and `{"offset-minutes-of": <field id>}` for an offset column.
    fn field_kinds(&self) -> Json {
        let kinds: serde_json::Map<String, Json> = self
            .columns
            .iter()
            .zip(1..)
            .filter_map(|(c, id): (_, usize)| {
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
            ("status".into(), Value::Int(1)),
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

fn iceberg_type(ty: &MirrorType) -> String {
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

fn len(n: impl TryInto<i64>) -> i64 {
    n.try_into().unwrap_or(i64::MAX)
}
