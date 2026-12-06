use std::collections::HashSet;
use std::sync::Mutex;

use apache_avro::Reader;
use apache_avro::types::Value;
use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as Physical};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::schema::types::Type;
use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use superheavy_core::{
    IcebergLocation, MirrorColumn, MirrorTable, MirrorType, ObjectPath, ObjectStore, SnapshotId,
    StoreError, TableRef,
};

use crate::iceberg::iceberg_type;

const DELETED: i32 = 2;

const MAGIC: &[u8; 4] = b"PAR1";

const TAIL_BYTES: u64 = 64 << 10;

const FOOTER_LIMIT_BYTES: u64 = 16 << 20;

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

/// Data files [`adopt`] has already read and found to hold the columns it was given, by key,
/// size and columns. Snowflake never rewrites a data file under the same key, so a file found
/// here is not read again.
#[derive(Debug, Default)]
pub struct Verified(Mutex<HashSet<[u8; 32]>>);

impl Verified {
    fn key(path: &ObjectPath, bytes: u64, columns: &[MirrorColumn]) -> [u8; 32] {
        Sha256::digest(format!("{path:?}\n{bytes}\n{columns:?}").as_bytes()).into()
    }

    fn holds(&self, key: &[u8; 32]) -> bool {
        self.0.lock().expect("lock poisoned").contains(key)
    }

    fn add(&self, key: [u8; 32]) {
        self.0.lock().expect("lock poisoned").insert(key);
    }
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
    /// A data file does not hold exactly the schema's fields, by name, field id and type, in
    /// order, or its size or row count is not the one its manifest records. A reader that binds
    /// Parquet columns by name would read it differently from an Iceberg reader.
    #[error("data file {path:?} {why}")]
    DataFile { path: ObjectPath, why: String },
}

/// Verifies the Iceberg table whose current metadata file is `metadata`, a URI below `url`,
/// the URI of the store's root, and returns its current snapshot as a mirror of `table`.
///
/// The snapshot is adopted only when reading it gives exactly what the mirror's own snapshot of
/// `columns` would: format version 2; the location the metadata file sits under; every file it
/// names below that location and present in the store; one schema in every version of the
/// table, whose fields are `columns` in order with the mirror's Iceberg type for each; Parquet
/// data files, each holding exactly those fields by name, field id and Parquet type, in order,
/// with the size and row count its manifest records; no delete files; and `rows` rows by the
/// manifests' counts. Data files in `verified` are not read again; those read and found to
/// hold the columns are added to it. Anything else is refused, and nothing is written.
pub async fn adopt<S: ObjectStore + Sync>(
    store: &S,
    url: &str,
    table: &TableRef,
    metadata: &str,
    columns: &[MirrorColumn],
    rows: u64,
    verified: &Verified,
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
            let (Some(uri), Some(Value::Long(count)), Some(Value::Long(size))) = (
                string(file, "file_path"),
                field(file, "record_count"),
                field(file, "file_size_in_bytes"),
            ) else {
                return Err(bad("a data file has no path, record count or size"));
            };
            let count = u64::try_from(*count).map_err(|_| bad("a record count is negative"))?;
            let size = u64::try_from(*size).map_err(|_| bad("a file size is negative"))?;
            found += count;
            files.push((object(uri)?, count, size));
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
    if let Some((missing, ..)) = files.iter().find(|(f, ..)| !stored.contains(f)) {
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
    let fields = fields.as_array().map(Vec::as_slice).unwrap_or_default();
    for (path, count, size) in &files {
        let key = Verified::key(path, *size, columns);
        if verified.holds(&key) {
            continue;
        }
        let metadata = footer(store, path, *size).await?;
        data_file(&metadata, *count, fields, columns).map_err(|why| AdoptError::DataFile {
            path: path.clone(),
            why,
        })?;
        verified.add(key);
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

async fn footer<S: ObjectStore + Sync>(
    store: &S,
    path: &ObjectPath,
    size: u64,
) -> Result<ParquetMetaData, AdoptError> {
    let refuse = |why: String| AdoptError::DataFile {
        path: path.clone(),
        why,
    };
    let minimum = 2 * MAGIC.len() as u64 + 4;
    if size < minimum {
        return Err(refuse(format!(
            "is {size} bytes by its manifest, fewer than Parquet's {minimum}"
        )));
    }
    let tail = suffix(store, path, TAIL_BYTES.min(size), size).await?;
    let end: [u8; 8] = tail[tail.len() - 8..].try_into().expect("eight bytes");
    if end[4..] != MAGIC[..] {
        return Err(refuse("does not end in Parquet's magic bytes".into()));
    }
    let length = u64::from(u32::from_le_bytes(end[..4].try_into().expect("four bytes")));
    if length > FOOTER_LIMIT_BYTES {
        return Err(refuse(format!(
            "has a footer of {length} bytes, over the {FOOTER_LIMIT_BYTES} read"
        )));
    }
    if length + minimum > size {
        return Err(refuse(format!(
            "has a footer of {length} bytes, more than its {size} bytes hold"
        )));
    }
    let read = length + 8;
    let footer = if read <= tail.len() as u64 {
        tail
    } else {
        let footer = suffix(store, path, read, size).await?;
        if footer[footer.len() - 8..] != end {
            return Err(refuse("changed while it was read".into()));
        }
        footer
    };
    let start = footer.len() - usize::try_from(read).expect("under the footer limit");
    ParquetMetaDataReader::decode_metadata(&footer[start..footer.len() - 8])
        .map_err(|e| refuse(format!("is not Parquet: {e}")))
}

async fn suffix<S: ObjectStore + Sync>(
    store: &S,
    path: &ObjectPath,
    n: u64,
    size: u64,
) -> Result<Vec<u8>, AdoptError> {
    let suffix = store
        .get_suffix(path, n)
        .await
        .map_err(|source| AdoptError::Unreadable {
            path: path.clone(),
            source,
        })?;
    if suffix.length != size {
        return Err(AdoptError::DataFile {
            path: path.clone(),
            why: format!("holds {} bytes, not {size}", suffix.length),
        });
    }
    if suffix.bytes.len() as u64 != n {
        return Err(AdoptError::Unreadable {
            path: path.clone(),
            source: StoreError::Other(
                format!(
                    "the store returned {} bytes, not the last {n}",
                    suffix.bytes.len()
                )
                .into(),
            ),
        });
    }
    Ok(suffix.bytes)
}

fn data_file(
    metadata: &ParquetMetaData,
    rows: u64,
    fields: &[Json],
    columns: &[MirrorColumn],
) -> Result<(), String> {
    if u64::try_from(metadata.file_metadata().num_rows()).ok() != Some(rows) {
        return Err(format!(
            "holds {} rows, not {rows}",
            metadata.file_metadata().num_rows()
        ));
    }
    let held = metadata
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    if held.len() != fields.len() {
        return Err(format!(
            "holds {} columns, not the schema's {}",
            held.len(),
            fields.len()
        ));
    }
    for ((column, field), mirror) in held.iter().zip(fields).zip(columns) {
        let info = column.get_basic_info();
        let id = info.has_id().then(|| i64::from(info.id()));
        if column.name() != mirror.name.0
            || id.is_none()
            || id != field["id"].as_i64()
            || !parquet_type(column, &mirror.mirror_type)
        {
            return Err(format!(
                "holds column {:?} with field id {id:?}, not field {} {:?} as {:?}",
                column.name(),
                field["id"],
                mirror.name.0,
                mirror.mirror_type
            ));
        }
    }
    Ok(())
}

fn parquet_type(column: &Type, mirror: &MirrorType) -> bool {
    if !column.is_primitive() {
        return false;
    }
    let physical = column.get_physical_type();
    let info = column.get_basic_info();
    let logical = info.logical_type_ref();
    let converted = info.converted_type();
    match mirror {
        MirrorType::Boolean => physical == Physical::BOOLEAN,
        MirrorType::Double => physical == Physical::DOUBLE,
        MirrorType::String => {
            physical == Physical::BYTE_ARRAY
                && (logical == Some(&LogicalType::String) || converted == ConvertedType::UTF8)
        }
        MirrorType::Binary => {
            physical == Physical::BYTE_ARRAY
                && logical.is_none()
                && converted == ConvertedType::NONE
        }
        MirrorType::Date => {
            physical == Physical::INT32
                && (logical == Some(&LogicalType::Date) || converted == ConvertedType::DATE)
        }
        MirrorType::Decimal { precision, scale } => matches!(
            logical,
            Some(LogicalType::Decimal(d))
                if d.precision == i32::from(*precision) && d.scale == i32::from(*scale)
        ),
        MirrorType::Time => {
            physical == Physical::INT64
                && matches!(logical, Some(LogicalType::Time(t)) if t.unit == TimeUnit::MICROS)
        }
        MirrorType::Timestamp | MirrorType::TimestampUtc => {
            physical == Physical::INT64
                && matches!(
                    logical,
                    Some(LogicalType::Timestamp(t)) if t.unit == TimeUnit::MICROS
                        && t.is_adjusted_to_u_t_c == matches!(mirror, MirrorType::TimestampUtc)
                )
        }
        MirrorType::Json | MirrorType::OffsetMinutes { .. } => false,
    }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BinaryArray, Float64Array, RecordBatch, TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit as ArrowUnit};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use serde_json::json;
    use superheavy_core::{ETag, Ident, Object, PutMode, Suffix};

    use super::*;

    #[derive(Debug, PartialEq)]
    enum Read {
        Whole,
        Last(u64),
    }

    struct File {
        bytes: Vec<u8>,
        short: bool,
        reads: Mutex<Vec<Read>>,
    }

    impl File {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes,
                short: false,
                reads: Mutex::default(),
            }
        }

        fn reads(&self) -> Vec<Read> {
            std::mem::take(&mut *self.reads.lock().unwrap())
        }

        fn size(&self) -> u64 {
            self.bytes.len() as u64
        }

        async fn footer(&self, size: u64) -> Result<ParquetMetaData, AdoptError> {
            footer(self, &ObjectPath("data/f.parquet".into()), size).await
        }
    }

    impl ObjectStore for File {
        async fn get(&self, _: &ObjectPath) -> Result<Object, StoreError> {
            self.reads.lock().unwrap().push(Read::Whole);
            Ok(Object {
                bytes: self.bytes.clone(),
                etag: ETag("e".into()),
            })
        }

        async fn get_suffix(&self, _: &ObjectPath, n: u64) -> Result<Suffix, StoreError> {
            self.reads.lock().unwrap().push(Read::Last(n));
            let start = self.bytes.len().saturating_sub(n as usize) + usize::from(self.short);
            Ok(Suffix {
                bytes: self.bytes[start..].to_vec(),
                length: self.size(),
            })
        }

        async fn put(&self, _: &ObjectPath, _: Vec<u8>, _: PutMode) -> Result<ETag, StoreError> {
            unreachable!("adoption never writes")
        }

        async fn list(&self, _: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
            unreachable!("a data file is read by its key")
        }

        async fn delete(&self, _: &ObjectPath) -> Result<(), StoreError> {
            unreachable!("adoption never deletes")
        }
    }

    fn numbered(name: &str, ty: DataType, id: i64) -> Field {
        Field::new(name, ty, true).with_metadata(std::collections::HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]))
    }

    fn parquet(fields: Vec<(Field, ArrayRef)>, extra: Option<String>) -> Vec<u8> {
        let (fields, arrays): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let properties = WriterProperties::builder()
            .set_key_value_metadata(extra.map(|v| vec![KeyValue::new("padding".into(), v)]))
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        out
    }

    fn noise(len: usize, seed: u64) -> Vec<u8> {
        let mut state = seed;
        (0..len)
            .map(|_| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (state >> 56) as u8
            })
            .collect()
    }

    fn amounts_and_notes(rows: usize, note_bytes: usize, extra: Option<String>) -> Vec<u8> {
        let notes: Vec<Vec<u8>> = (0..rows).map(|i| noise(note_bytes, i as u64)).collect();
        parquet(
            vec![
                (
                    numbered("AMOUNT", DataType::Float64, 1),
                    Arc::new(Float64Array::from_iter_values((0..rows).map(|i| i as f64))),
                ),
                (
                    numbered("NOTE", DataType::Binary, 2),
                    Arc::new(BinaryArray::from_iter_values(notes.iter())),
                ),
            ],
            extra,
        )
    }

    fn column(name: &str, mirror_type: MirrorType) -> MirrorColumn {
        MirrorColumn {
            name: Ident(name.into()),
            mirror_type,
            source: None,
        }
    }

    fn amounts_and_notes_schema() -> (Vec<Json>, Vec<MirrorColumn>) {
        (
            vec![json!({"id": 1}), json!({"id": 2})],
            vec![
                column("AMOUNT", MirrorType::Double),
                column("NOTE", MirrorType::Binary),
            ],
        )
    }

    fn footer_length(bytes: &[u8]) -> u64 {
        let end = bytes.len() - 8;
        u64::from(u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()))
    }

    fn with_footer_length(mut bytes: Vec<u8>, length: u32) -> Vec<u8> {
        let end = bytes.len() - 8;
        bytes[end..end + 4].copy_from_slice(&length.to_le_bytes());
        bytes
    }

    fn refused(result: Result<ParquetMetaData, AdoptError>) -> String {
        match result {
            Err(AdoptError::DataFile { why, .. }) => why,
            other => panic!("expected a refused data file, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_large_file_is_verified_from_its_last_64_kib_alone() {
        let file = File::new(amounts_and_notes(256, 16 << 10, None));
        assert!(file.size() > 4 << 20, "{}", file.size());
        let metadata = file.footer(file.size()).await.unwrap();
        assert_eq!(file.reads(), vec![Read::Last(64 << 10)]);
        let (fields, columns) = amounts_and_notes_schema();
        data_file(&metadata, 256, &fields, &columns).unwrap();
    }

    #[tokio::test]
    async fn a_file_smaller_than_the_tail_is_read_once_whole_through_its_suffix() {
        let file = File::new(amounts_and_notes(3, 8, None));
        assert!(file.size() < 64 << 10, "{}", file.size());
        let metadata = file.footer(file.size()).await.unwrap();
        assert_eq!(file.reads(), vec![Read::Last(file.size())]);
        let (fields, columns) = amounts_and_notes_schema();
        data_file(&metadata, 3, &fields, &columns).unwrap();
    }

    #[tokio::test]
    async fn a_footer_longer_than_the_tail_is_read_by_its_exact_length() {
        let file = File::new(amounts_and_notes(64, 4 << 10, Some("x".repeat(300 << 10))));
        let length = footer_length(&file.bytes);
        assert!(length > 64 << 10, "{length}");
        let metadata = file.footer(file.size()).await.unwrap();
        assert_eq!(
            file.reads(),
            vec![Read::Last(64 << 10), Read::Last(length + 8)]
        );
        assert!(length + 8 < file.size());
        let (fields, columns) = amounts_and_notes_schema();
        data_file(&metadata, 64, &fields, &columns).unwrap();
    }

    #[tokio::test]
    async fn a_file_without_parquet_magic_at_its_end_is_refused() {
        let mut bytes = amounts_and_notes(3, 8, None);
        *bytes.last_mut().unwrap() = b'E';
        let file = File::new(bytes);
        let why = refused(file.footer(file.size()).await);
        assert!(why.contains("magic"), "{why}");
        assert_eq!(file.reads(), vec![Read::Last(file.size())]);
    }

    #[tokio::test]
    async fn a_footer_length_over_the_limit_is_refused_without_reading_it() {
        let file = File::new(with_footer_length(
            amounts_and_notes(256, 16 << 10, None),
            u32::MAX,
        ));
        let why = refused(file.footer(file.size()).await);
        assert!(why.contains(&u32::MAX.to_string()), "{why}");
        assert_eq!(file.reads(), vec![Read::Last(64 << 10)]);

        let over: u32 = (16 << 20) + 1;
        let mut bytes = vec![0; 32 << 20];
        bytes.extend(over.to_le_bytes());
        bytes.extend(b"PAR1");
        let file = File::new(bytes);
        let why = refused(file.footer(file.size()).await);
        assert!(why.contains("over the"), "{why}");
        assert_eq!(file.reads(), vec![Read::Last(64 << 10)]);
    }

    #[tokio::test]
    async fn a_footer_length_past_the_start_of_the_file_is_refused_without_reading_it() {
        let bytes = amounts_and_notes(256, 16 << 10, None);
        for length in [bytes.len() - 11, bytes.len() - 8, bytes.len()] {
            let file = File::new(with_footer_length(
                bytes.clone(),
                u32::try_from(length).unwrap(),
            ));
            refused(file.footer(file.size()).await);
            assert_eq!(file.reads(), vec![Read::Last(64 << 10)], "length {length}");
        }
    }

    #[tokio::test]
    async fn a_footer_length_that_does_not_frame_the_metadata_is_refused() {
        let bytes = amounts_and_notes(3, 8, None);
        let length = u32::try_from(footer_length(&bytes)).unwrap();
        for wrong in [0, 1, length - 1, length + 1] {
            let file = File::new(with_footer_length(bytes.clone(), wrong));
            let why = refused(file.footer(file.size()).await);
            assert!(why.contains("is not Parquet"), "{wrong}: {why}");
        }
    }

    #[tokio::test]
    async fn a_file_whose_size_differs_from_its_manifest_is_refused() {
        let file = File::new(amounts_and_notes(3, 8, None));
        for size in [file.size() - 1, file.size() + 1] {
            let why = refused(file.footer(size).await);
            assert_eq!(why, format!("holds {} bytes, not {size}", file.size()));
        }
        let file = File::new(amounts_and_notes(256, 16 << 10, None));
        let why = refused(file.footer(file.size() + (64 << 10)).await);
        assert!(why.starts_with("holds"), "{why}");
    }

    #[tokio::test]
    async fn a_manifest_size_too_small_for_parquet_is_refused_without_a_read() {
        let file = File::new(b"PAR1\0\0\0\0PAR1".to_vec());
        for size in [0, 4, 11] {
            refused(file.footer(size).await);
        }
        assert_eq!(file.reads(), Vec::new());
    }

    #[tokio::test]
    async fn a_store_that_returns_fewer_bytes_than_asked_is_an_unreadable_file() {
        let mut file = File::new(amounts_and_notes(3, 8, None));
        file.short = true;
        assert!(matches!(
            file.footer(file.size()).await,
            Err(AdoptError::Unreadable { .. })
        ));
    }

    async fn checked(
        fields: Vec<(Field, ArrayRef)>,
        ids: &[i64],
        columns: &[MirrorColumn],
        rows: u64,
    ) -> Result<(), String> {
        let file = File::new(parquet(fields, None));
        let metadata = file.footer(file.size()).await.unwrap();
        let ids: Vec<Json> = ids.iter().map(|id| json!({ "id": id })).collect();
        data_file(&metadata, rows, &ids, columns)
    }

    fn amount(name: &str, id: i64) -> (Field, ArrayRef) {
        (
            numbered(name, DataType::Float64, id),
            Arc::new(Float64Array::from(vec![1.5, 2.5])),
        )
    }

    fn at(tz: Option<&str>, id: i64) -> (Field, ArrayRef) {
        let values = TimestampMicrosecondArray::from(vec![0, 1_700_000_000_000_000]);
        let values = values.with_timezone_opt(tz.map(str::to_owned));
        (
            numbered(
                "AT",
                DataType::Timestamp(ArrowUnit::Microsecond, tz.map(Into::into)),
                id,
            ),
            Arc::new(values),
        )
    }

    #[tokio::test]
    async fn the_footer_s_columns_rows_and_field_ids_must_match_the_schema() {
        let amounts = [column("AMOUNT", MirrorType::Double)];
        checked(vec![amount("AMOUNT", 1)], &[1], &amounts, 2)
            .await
            .unwrap();
        for (fields, ids, rows) in [
            (vec![amount("amount", 1)], vec![1], 2),
            (vec![amount("AMOUNT", 2)], vec![1], 2),
            (vec![amount("AMOUNT", 1)], vec![1], 3),
            (vec![amount("AMOUNT", 1), amount("TAX", 2)], vec![1], 2),
        ] {
            let found = checked(fields, &ids, &amounts, rows).await;
            assert!(found.is_err(), "{ids:?} {rows}: {found:?}");
        }
        let unnumbered = (
            Field::new("AMOUNT", DataType::Float64, true),
            Arc::new(Float64Array::from(vec![1.5, 2.5])) as ArrayRef,
        );
        assert!(checked(vec![unnumbered], &[1], &amounts, 2).await.is_err());
        let text = (
            numbered("AMOUNT", DataType::Utf8, 1),
            Arc::new(arrow_array::StringArray::from(vec!["a", "b"])) as ArrayRef,
        );
        assert!(checked(vec![text], &[1], &amounts, 2).await.is_err());
    }

    #[tokio::test]
    async fn timestamps_must_be_microseconds_adjusted_to_utc_exactly_when_the_column_is() {
        let wall = [column("AT", MirrorType::Timestamp)];
        let utc = [column("AT", MirrorType::TimestampUtc)];
        checked(vec![at(None, 1)], &[1], &wall, 2).await.unwrap();
        checked(vec![at(Some("UTC"), 1)], &[1], &utc, 2)
            .await
            .unwrap();
        assert!(
            checked(vec![at(Some("UTC"), 1)], &[1], &wall, 2)
                .await
                .is_err()
        );
        assert!(checked(vec![at(None, 1)], &[1], &utc, 2).await.is_err());
        let nanos = (
            numbered("AT", DataType::Timestamp(ArrowUnit::Nanosecond, None), 1),
            Arc::new(arrow_array::TimestampNanosecondArray::from(vec![0, 1])) as ArrayRef,
        );
        assert!(checked(vec![nanos], &[1], &wall, 2).await.is_err());
    }
}
