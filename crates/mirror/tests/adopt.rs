mod common;

use apache_avro::types::Value as Avro;
use apache_avro::{Reader, Writer};
use arrow_array::RecordBatch;
use common::*;
use duckdb::Connection;
use serde_json::Value as Json;
use superheavy_core::{
    ETag, IcebergLocation, Ident, MirrorColumn, MirrorType, Object, ObjectPath, ObjectStore,
    PutMode, SourceId, StoreError, Suffix, TableRef,
};
use superheavy_mirror::{
    AdoptError, Destination, Layout, Resources, Verified, adopt, write_snapshot,
};
use superheavy_store::DirectoryStore;
use superheavy_testdata::{ColumnType, Table};

const ROOT: &str = "lake/SALES/PUBLIC/ORDERS.x7Kq2";

struct Lake {
    _dir: tempfile::TempDir,
    store: DirectoryStore,
    url: String,
    table: Table,
    columns: Vec<MirrorColumn>,
    metadata: ObjectPath,
}

impl Lake {
    fn uri(&self, path: &ObjectPath) -> String {
        format!("{}{}", self.url, path.0)
    }

    fn table_ref(&self) -> TableRef {
        TableRef {
            source: SourceId("acct".into()),
            path: ["SALES", "PUBLIC", "ORDERS"]
                .map(|s| Ident(s.into()))
                .to_vec(),
        }
    }

    async fn adopt(&self) -> Result<superheavy_mirror::Adopted, AdoptError> {
        self.adopt_at(&self.uri(&self.metadata)).await
    }

    async fn adopt_at(&self, uri: &str) -> Result<superheavy_mirror::Adopted, AdoptError> {
        adopt(
            &self.store,
            &self.url,
            &self.table_ref(),
            uri,
            &self.columns,
            u64::try_from(self.table.rows.len()).unwrap(),
            &Verified::default(),
        )
        .await
    }

    async fn json(&self) -> Json {
        serde_json::from_slice(&self.store.get(&self.metadata).await.unwrap().bytes).unwrap()
    }

    async fn set_json(&self, json: &Json) {
        self.store
            .put(
                &self.metadata,
                serde_json::to_vec(json).unwrap(),
                PutMode::Overwrite,
            )
            .await
            .unwrap();
    }

    fn object(&self, uri: &str) -> ObjectPath {
        ObjectPath(uri.strip_prefix(&self.url).unwrap().to_owned())
    }

    async fn manifest_list(&self) -> ObjectPath {
        let json = self.json().await;
        let current = &json["current-snapshot-id"];
        let snapshot = json["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["snapshot-id"] == *current)
            .unwrap();
        self.object(snapshot["manifest-list"].as_str().unwrap())
    }

    async fn manifest(&self) -> ObjectPath {
        let list = avro(
            &self
                .store
                .get(&self.manifest_list().await)
                .await
                .unwrap()
                .bytes,
        );
        let Avro::String(uri) = get(&list[0], "manifest_path") else {
            panic!("a manifest path")
        };
        self.object(uri)
    }

    async fn rewrite(&self, path: &ObjectPath, edit: impl Fn(&mut Avro)) {
        let bytes = self.store.get(path).await.unwrap().bytes;
        let reader = Reader::new(&bytes[..]).unwrap();
        let schema = reader.writer_schema().clone();
        let records: Vec<Avro> = reader.map(Result::unwrap).collect();
        let mut writer = Writer::new(&schema, Vec::new()).unwrap();
        for mut record in records {
            edit(&mut record);
            writer.append_value(record).unwrap();
        }
        self.store
            .put(path, writer.into_inner().unwrap(), PutMode::Overwrite)
            .await
            .unwrap();
    }
}

fn avro(bytes: &[u8]) -> Vec<Avro> {
    Reader::new(bytes).unwrap().map(Result::unwrap).collect()
}

fn get<'a>(record: &'a Avro, name: &str) -> &'a Avro {
    let Avro::Record(fields) = record else {
        panic!("{record:?} is not a record")
    };
    match &fields.iter().find(|(n, _)| n == name).unwrap().1 {
        Avro::Union(_, inner) => inner,
        value => value,
    }
}

fn set(record: &mut Avro, name: &str, value: Avro) {
    let Avro::Record(fields) = record else {
        panic!("{record:?} is not a record")
    };
    fields.iter_mut().find(|(n, _)| n == name).unwrap().1 = value;
}

fn iceberg_table() -> Table {
    let table = eligible(&table("TYPE_MATRIX"));
    let keep: Vec<usize> = (0..table.columns.len())
        .filter(|&i| {
            !matches!(
                table.columns[i].ty,
                ColumnType::TimestampTz { .. }
                    | ColumnType::Variant
                    | ColumnType::Object
                    | ColumnType::Array
            )
        })
        .collect();
    project(&table, &keep)
}

async fn lake() -> Lake {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let url = store.url();
    let table = iceberg_table();
    let copy = stage(&store, &table, 3).await;
    let destination = Destination {
        table: TableRef {
            source: SourceId("acct".into()),
            path: vec![Ident("ORDERS".into())],
        },
        root: ObjectPath(ROOT.into()),
        location: IcebergLocation(format!("{url}{ROOT}")),
    };
    let written = write_snapshot(
        &store,
        &copy,
        &Layout::default(),
        &destination,
        &root,
        None,
        Resources {
            threads: 2,
            memory_limit_bytes: 1 << 30,
        },
    )
    .await
    .unwrap();
    Lake {
        _dir: dir,
        store,
        url,
        columns: copy.columns,
        table,
        metadata: written.metadata,
    }
}

#[tokio::test]
async fn a_table_kept_in_the_store_is_adopted_at_its_current_snapshot_and_reads_as_the_source() {
    let lake = lake().await;
    let adopted = lake.adopt().await.unwrap();
    let json = lake.json().await;
    assert_eq!(adopted.metadata, lake.metadata);
    assert_eq!(adopted.mirror.iceberg.0, format!("{}{ROOT}", lake.url));
    assert_eq!(
        Some(adopted.mirror.snapshot.0),
        json["current-snapshot-id"].as_i64()
    );
    assert_eq!(adopted.mirror.table, lake.table_ref());
    assert_eq!(adopted.rows, u64::try_from(lake.table.rows.len()).unwrap());

    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("INSTALL iceberg; LOAD iceberg;").unwrap();
    let batches: Vec<RecordBatch> = db
        .prepare(&format!(
            "SELECT * FROM iceberg_scan('{}')",
            lake.uri(&adopted.metadata)
        ))
        .unwrap()
        .query_arrow([])
        .unwrap()
        .collect();
    assert_eq!(
        by_id(canonical_rows(&lake.table, &batches)),
        by_id(expected_rows(&lake.table))
    );
}

#[tokio::test]
async fn delete_files_are_refused_in_the_manifest_list_and_in_a_manifest() {
    let lake = lake().await;
    let list = lake.manifest_list().await;
    lake.rewrite(&list, |m| set(m, "content", Avro::Int(1)))
        .await;
    assert!(matches!(lake.adopt().await, Err(AdoptError::DeleteFiles(p)) if p == list));

    let positional = self::lake().await;
    let manifest = positional.manifest().await;
    positional
        .rewrite(&manifest, |entry| {
            let Avro::Record(fields) = entry else {
                unreachable!()
            };
            let file = &mut fields.iter_mut().find(|(n, _)| n == "data_file").unwrap().1;
            set(file, "content", Avro::Int(2));
        })
        .await;
    assert!(matches!(positional.adopt().await, Err(AdoptError::DeleteFiles(p)) if p == manifest));
}

#[tokio::test]
async fn metadata_outside_the_store_or_escaping_it_is_refused_before_any_read() {
    let lake = lake().await;
    let file = lake.metadata.0.rsplit_once('/').unwrap().1;
    for uri in [
        format!("s3://another-bucket/{ROOT}/metadata/{file}"),
        format!("{}lake/../mirror/T/metadata/{file}", lake.url),
        format!("{}lake//ORDERS/metadata/{file}", lake.url),
    ] {
        assert!(
            matches!(lake.adopt_at(&uri).await, Err(AdoptError::Outside { .. })),
            "{uri}"
        );
    }
    let data = format!("{}{ROOT}/data/x.parquet", lake.url);
    assert!(matches!(
        lake.adopt_at(&data).await,
        Err(AdoptError::Invalid { .. })
    ));
}

#[tokio::test]
async fn a_metadata_file_or_data_file_the_store_does_not_hold_is_refused() {
    let lake = lake().await;
    let missing = format!("{}{ROOT}/metadata/99999-missing.metadata.json", lake.url);
    assert!(matches!(
        lake.adopt_at(&missing).await,
        Err(AdoptError::Unreadable { .. })
    ));

    let data = lake
        .store
        .list(&ObjectPath(format!("{ROOT}/data/")))
        .await
        .unwrap();
    lake.store.delete(&data[0]).await.unwrap();
    assert!(matches!(
        lake.adopt().await,
        Err(AdoptError::Unreadable { path, .. }) if path == data[0]
    ));
}

#[tokio::test]
async fn a_location_or_file_that_points_elsewhere_is_refused() {
    let lake = lake().await;
    let original = lake.json().await;

    let mut json = original.clone();
    json["location"] = Json::String(format!("{}lake/OTHER", lake.url));
    lake.set_json(&json).await;
    assert!(matches!(
        lake.adopt().await,
        Err(AdoptError::Invalid { .. })
    ));

    let mut json = original.clone();
    let current = json["current-snapshot-id"].clone();
    for snapshot in json["snapshots"].as_array_mut().unwrap() {
        if snapshot["snapshot-id"] == current {
            snapshot["manifest-list"] =
                Json::String(format!("{}mirror/T/metadata/snap.avro", lake.url));
        }
    }
    lake.set_json(&json).await;
    assert!(matches!(
        lake.adopt().await,
        Err(AdoptError::Invalid { .. })
    ));

    lake.set_json(&original).await;
    let manifest = lake.manifest().await;
    let elsewhere = format!("{}mirror/T/data/stolen.parquet", lake.url);
    lake.rewrite(&manifest, |entry| {
        let Avro::Record(fields) = entry else {
            unreachable!()
        };
        let file = &mut fields.iter_mut().find(|(n, _)| n == "data_file").unwrap().1;
        set(file, "file_path", Avro::String(elsewhere.clone()));
    })
    .await;
    assert!(matches!(
        lake.adopt().await,
        Err(AdoptError::Invalid { .. })
    ));
}

#[tokio::test]
async fn a_format_other_than_version_2_is_refused() {
    let lake = lake().await;
    for version in [1, 3] {
        let mut json = lake.json().await;
        json["format-version"] = Json::from(version);
        lake.set_json(&json).await;
        assert!(
            matches!(lake.adopt().await, Err(AdoptError::Invalid { .. })),
            "{version}"
        );
    }
}

#[tokio::test]
async fn an_evolved_schema_or_columns_that_differ_from_the_source_are_refused() {
    let lake = lake().await;
    let original = lake.json().await;

    let mut json = original.clone();
    let mut older = json["schemas"][0].clone();
    older["schema-id"] = Json::from(-1);
    older["fields"].as_array_mut().unwrap().pop();
    json["schemas"].as_array_mut().unwrap().push(older);
    lake.set_json(&json).await;
    assert!(matches!(lake.adopt().await, Err(AdoptError::Schema(_))));

    let mut json = original.clone();
    for schema in json["schemas"].as_array_mut().unwrap() {
        schema["fields"][0]["name"] = Json::from("RENAMED");
    }
    lake.set_json(&json).await;
    assert!(matches!(lake.adopt().await, Err(AdoptError::Schema(_))));

    lake.set_json(&original).await;
    let mut columns = lake.columns.clone();
    let decimal = columns
        .iter_mut()
        .find(|c| matches!(c.mirror_type, MirrorType::Decimal { .. }))
        .unwrap();
    decimal.mirror_type = MirrorType::Decimal {
        precision: 10,
        scale: 0,
    };
    let narrowed = adopt(
        &lake.store,
        &lake.url,
        &lake.table_ref(),
        &lake.uri(&lake.metadata),
        &columns,
        u64::try_from(lake.table.rows.len()).unwrap(),
        &Verified::default(),
    )
    .await;
    assert!(matches!(narrowed, Err(AdoptError::Schema(_))));

    let mut extra = lake.columns.clone();
    extra.pop();
    let fewer = adopt(
        &lake.store,
        &lake.url,
        &lake.table_ref(),
        &lake.uri(&lake.metadata),
        &extra,
        u64::try_from(lake.table.rows.len()).unwrap(),
        &Verified::default(),
    )
    .await;
    assert!(matches!(fewer, Err(AdoptError::Schema(_))));
}

#[tokio::test]
async fn a_row_count_other_than_the_source_reports_is_refused() {
    let lake = lake().await;
    let rows = u64::try_from(lake.table.rows.len()).unwrap();
    let refused = adopt(
        &lake.store,
        &lake.url,
        &lake.table_ref(),
        &lake.uri(&lake.metadata),
        &lake.columns,
        rows + 1,
        &Verified::default(),
    )
    .await;
    assert!(matches!(
        refused,
        Err(AdoptError::RowCount { reported, found }) if reported == rows + 1 && found == rows
    ));
}

#[tokio::test]
async fn data_files_whose_columns_differ_from_the_schema_by_field_id_are_refused() {
    let lake = lake().await;
    let mut json = lake.json().await;
    for schema in json["schemas"].as_array_mut().unwrap() {
        let fields = schema["fields"].as_array_mut().unwrap();
        let (first, second) = (fields[0]["id"].clone(), fields[1]["id"].clone());
        fields[0]["id"] = second;
        fields[1]["id"] = first;
    }
    lake.set_json(&json).await;
    assert!(
        matches!(lake.adopt().await, Err(AdoptError::DataFile { .. })),
        "{:?}",
        lake.adopt().await
    );
}

#[tokio::test]
async fn a_data_file_verified_once_is_not_read_again_for_the_same_columns() {
    let lake = lake().await;
    let verified = Verified::default();
    let rows = u64::try_from(lake.table.rows.len()).unwrap();
    let uri = lake.uri(&lake.metadata);
    adopt(
        &lake.store,
        &lake.url,
        &lake.table_ref(),
        &uri,
        &lake.columns,
        rows,
        &verified,
    )
    .await
    .unwrap();
    let data = lake
        .store
        .list(&ObjectPath(format!("{ROOT}/data/")))
        .await
        .unwrap();
    for path in &data {
        lake.store
            .put(path, b"not parquet".to_vec(), PutMode::Overwrite)
            .await
            .unwrap();
    }
    assert!(matches!(
        adopt(
            &lake.store,
            &lake.url,
            &lake.table_ref(),
            &uri,
            &lake.columns,
            rows,
            &Verified::default()
        )
        .await,
        Err(AdoptError::DataFile { .. })
    ));
    adopt(
        &lake.store,
        &lake.url,
        &lake.table_ref(),
        &uri,
        &lake.columns,
        rows,
        &verified,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_manifest_or_data_file_uri_that_is_not_a_plain_key_is_refused_before_any_read() {
    for edit in ["../data/", "./", "/"] {
        let lake = lake().await;
        let manifest = lake.manifest().await;
        let data = lake
            .store
            .list(&ObjectPath(format!("{ROOT}/data/")))
            .await
            .unwrap();
        let file = data[0].0.rsplit_once('/').unwrap().1;
        let path = format!("{ROOT}/data/{edit}{file}");
        let uri = lake.uri(&ObjectPath(path.clone()));
        lake.rewrite(&manifest, |entry| {
            let Avro::Record(fields) = entry else {
                unreachable!()
            };
            let file = &mut fields.iter_mut().find(|(n, _)| n == "data_file").unwrap().1;
            set(file, "file_path", Avro::String(uri.clone()));
        })
        .await;
        assert!(
            matches!(lake.adopt().await, Err(AdoptError::Invalid { .. })),
            "{path}: {:?}",
            lake.adopt().await
        );
    }

    let lake = lake().await;
    let manifest = lake.manifest().await;
    let list = lake.manifest_list().await;
    let manifest_file = manifest.0.rsplit_once('/').unwrap().1.to_owned();
    let uri = lake.uri(&ObjectPath(format!(
        "{ROOT}/metadata/../metadata/{manifest_file}"
    )));
    lake.rewrite(&list, |m| {
        set(m, "manifest_path", Avro::String(uri.clone()))
    })
    .await;
    assert!(
        matches!(lake.adopt().await, Err(AdoptError::Invalid { .. })),
        "{:?}",
        lake.adopt().await
    );
}

#[tokio::test]
async fn a_data_file_a_later_snapshot_deleted_is_not_counted_or_read() {
    let lake = lake().await;
    let manifest = lake.manifest().await;
    let data = lake
        .store
        .list(&ObjectPath(format!("{ROOT}/data/")))
        .await
        .unwrap();
    let removed = ObjectPath(format!("{ROOT}/data/removed-by-a-rewrite.parquet"));
    lake.store
        .put(
            &removed,
            lake.store.get(&data[0]).await.unwrap().bytes,
            PutMode::Create,
        )
        .await
        .unwrap();
    let bytes = lake.store.get(&manifest).await.unwrap().bytes;
    let reader = Reader::new(&bytes[..]).unwrap();
    let schema = reader.writer_schema().clone();
    let live: Vec<Avro> = reader.map(Result::unwrap).collect();
    let mut deleted = live[0].clone();
    set(&mut deleted, "status", Avro::Int(2));
    let Avro::Record(fields) = &mut deleted else {
        unreachable!()
    };
    let file = &mut fields.iter_mut().find(|(n, _)| n == "data_file").unwrap().1;
    set(file, "file_path", Avro::String(lake.uri(&removed)));
    let mut writer = Writer::new(&schema, Vec::new()).unwrap();
    for record in live.into_iter().chain([deleted]) {
        writer.append_value(record).unwrap();
    }
    lake.store
        .put(&manifest, writer.into_inner().unwrap(), PutMode::Overwrite)
        .await
        .unwrap();

    let adopted = lake.adopt().await.unwrap();
    assert_eq!(adopted.rows, u64::try_from(lake.table.rows.len()).unwrap());

    lake.store
        .put(&removed, b"not parquet".to_vec(), PutMode::Overwrite)
        .await
        .unwrap();
    assert!(lake.adopt().await.is_ok());
}

#[derive(Default)]
struct Reads {
    whole: std::sync::Mutex<Vec<ObjectPath>>,
    last: std::sync::Mutex<Vec<(ObjectPath, u64)>>,
}

struct Recorded {
    store: DirectoryStore,
    reads: Reads,
}

impl ObjectStore for Recorded {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.reads.whole.lock().unwrap().push(path.clone());
        self.store.get(path).await
    }

    async fn get_suffix(&self, path: &ObjectPath, n: u64) -> Result<Suffix, StoreError> {
        self.reads.last.lock().unwrap().push((path.clone(), n));
        self.store.get_suffix(path, n).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        self.store.put(path, bytes, mode).await
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.store.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.store.delete(path).await
    }
}

#[tokio::test]
async fn data_files_are_verified_from_their_footers_without_reading_them_whole() {
    let lake = lake().await;
    let recorded = Recorded {
        store: lake.store.clone(),
        reads: Reads::default(),
    };
    adopt(
        &recorded,
        &lake.url,
        &lake.table_ref(),
        &lake.uri(&lake.metadata),
        &lake.columns,
        u64::try_from(lake.table.rows.len()).unwrap(),
        &Verified::default(),
    )
    .await
    .unwrap();
    let data_prefix = format!("{ROOT}/data/");
    let whole = recorded.reads.whole.lock().unwrap().clone();
    assert!(
        whole.iter().all(|p| !p.0.starts_with(&data_prefix)),
        "{whole:?}"
    );
    let data = lake.store.list(&ObjectPath(data_prefix)).await.unwrap();
    assert!(!data.is_empty());
    let mut expected = Vec::new();
    for path in data {
        let on_disk = std::fs::metadata(format!("{}{}", lake.url, path.0))
            .unwrap()
            .len();
        expected.push((path, on_disk.min(64 * 1024)));
    }
    let mut last = recorded.reads.last.lock().unwrap().clone();
    last.sort();
    assert_eq!(last, expected);
}

#[tokio::test]
async fn a_data_file_whose_size_is_not_the_manifest_s_is_refused() {
    let lake = lake().await;
    lake.rewrite(&lake.manifest().await, |entry| {
        let Avro::Record(fields) = entry else {
            unreachable!()
        };
        let file = &mut fields.iter_mut().find(|(n, _)| n == "data_file").unwrap().1;
        let Avro::Long(size) = get(file, "file_size_in_bytes").clone() else {
            panic!("a file size")
        };
        set(file, "file_size_in_bytes", Avro::Long(size + 1));
    })
    .await;
    assert!(matches!(
        lake.adopt().await,
        Err(AdoptError::DataFile { why, .. }) if why.starts_with("holds ")
    ));
}
