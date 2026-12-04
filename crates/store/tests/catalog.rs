use std::collections::BTreeMap;

use superheavy_core::{
    Catalog, CatalogError, ColumnSpec, FileCatalog, IcebergLocation, Ident, MirrorColumn,
    MirrorTable, MirrorType, ObjectPath, ObjectStore, PollRecord, PutMode, SnapshotId, SourceId,
    SourceInstant, SourceType, SourceVersion, StagedCopy, StoreError, TableRef, TableState,
};
use superheavy_store::LocalStore;

fn table(name: &str) -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: vec![Ident("DB".into()), Ident("S".into()), Ident(name.into())],
    }
}

fn committed(name: &str) -> TableState {
    let mut state = TableState::new(table(name), SourceInstant(1));
    state.commit(
        &StagedCopy {
            read_at: SourceInstant(10),
            before: SourceVersion::new(vec![0, 255, 7]),
            after: SourceVersion::new(vec![0, 255, 7]),
            after_requested_at: SourceInstant(20),
            columns: vec![
                MirrorColumn {
                    name: Ident("TS".into()),
                    mirror_type: MirrorType::TimestampUtc,
                    source: Some(ColumnSpec {
                        name: Ident("TS".into()),
                        source_type: SourceType("TIMESTAMP_TZ(9)".into()),
                        nullable: true,
                    }),
                },
                MirrorColumn {
                    name: Ident("TS$offset".into()),
                    mirror_type: MirrorType::OffsetMinutes {
                        of: Ident("TS".into()),
                    },
                    source: None,
                },
                MirrorColumn {
                    name: Ident("N".into()),
                    mirror_type: MirrorType::Decimal {
                        precision: 38,
                        scale: 2,
                    },
                    source: None,
                },
            ],
            rows: 42,
            files: vec![ObjectPath("staging/a.parquet".into())],
        },
        MirrorTable {
            table: table(name),
            iceberg: IcebergLocation("s3://bucket/mirror/T".into()),
            snapshot: SnapshotId(-5),
        },
        ObjectPath("mirror/T/metadata/v1.metadata.json".into()),
    );
    state.fence(SourceInstant(3));
    state
}

#[tokio::test]
async fn states_round_trip_and_commits_are_conditional() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = FileCatalog::new(LocalStore::open(dir.path()).unwrap());
    assert!(catalog.load(&table("T")).await.unwrap().is_none());

    let state = committed("T");
    let token = catalog.commit(&state, None).await.unwrap();
    assert!(matches!(
        catalog.commit(&state, None).await,
        Err(CatalogError::Conflict(_))
    ));
    let (loaded, loaded_token) = catalog.load(&table("T")).await.unwrap().unwrap();
    assert_eq!(loaded, state);
    assert_eq!(loaded_token, token);

    let mut next = loaded.clone();
    next.fence(SourceInstant(30));
    let newer = catalog.commit(&next, Some(&token)).await.unwrap();
    assert!(matches!(
        catalog.commit(&loaded, Some(&token)).await,
        Err(CatalogError::Conflict(_))
    ));
    assert_eq!(
        catalog.load(&table("T")).await.unwrap().unwrap(),
        (next, newer)
    );

    catalog.commit(&committed("a/b"), None).await.unwrap();
    let mut tables = catalog.tables().await.unwrap();
    tables.sort();
    assert_eq!(tables, vec![table("T"), table("a/b")]);
}

#[tokio::test]
async fn poll_records_round_trip_per_source() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = FileCatalog::new(LocalStore::open(dir.path()).unwrap());
    let source = SourceId("acct".into());
    assert!(catalog.latest_poll(&source).await.unwrap().is_none());
    let record = PollRecord {
        source: source.clone(),
        requested_at: SourceInstant(99),
        tables: BTreeMap::from([
            (table("T"), Some(SourceVersion::new(vec![1, 2]))),
            (table("GONE"), None),
        ]),
    };
    catalog.publish_poll(&record).await.unwrap();
    assert_eq!(catalog.latest_poll(&source).await.unwrap(), Some(record));
    assert!(
        catalog
            .latest_poll(&SourceId("other".into()))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_corrupt_state_is_an_error_not_an_empty_table() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalStore::open(dir.path()).unwrap();
    store
        .put(
            &ObjectPath(format!(
                "_superheavy/tables/{}/state.json",
                table("T").key()
            )),
            b"{".to_vec(),
            PutMode::Create,
        )
        .await
        .unwrap();
    let catalog = FileCatalog::new(store);
    assert!(matches!(
        catalog.load(&table("T")).await,
        Err(CatalogError::Corrupt { .. })
    ));
}

#[tokio::test]
async fn local_store_writes_are_conditional_and_paths_stay_inside_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalStore::open(dir.path()).unwrap();
    let path = ObjectPath("a/b.json".into());
    assert!(matches!(
        store.get(&path).await,
        Err(StoreError::NotFound(_))
    ));
    let first = store
        .put(&path, b"1".to_vec(), PutMode::Create)
        .await
        .unwrap();
    assert!(matches!(
        store.put(&path, b"2".to_vec(), PutMode::Create).await,
        Err(StoreError::PreconditionFailed(_))
    ));
    let second = store
        .put(&path, b"2".to_vec(), PutMode::Update(first.clone()))
        .await
        .unwrap();
    assert!(matches!(
        store
            .put(&path, b"3".to_vec(), PutMode::Update(first))
            .await,
        Err(StoreError::PreconditionFailed(_))
    ));
    assert!(matches!(
        store
            .put(
                &ObjectPath("new".into()),
                b"x".to_vec(),
                PutMode::Update(second.clone())
            )
            .await,
        Err(StoreError::PreconditionFailed(_))
    ));
    assert_eq!(store.get(&path).await.unwrap().etag, second);
    store
        .put(&ObjectPath("a/c".into()), Vec::new(), PutMode::Overwrite)
        .await
        .unwrap();
    assert_eq!(
        store.list(&ObjectPath("a/".into())).await.unwrap(),
        vec![path.clone(), ObjectPath("a/c".into())]
    );
    store.delete(&path).await.unwrap();
    store.delete(&path).await.unwrap();
    assert_eq!(
        store.list(&ObjectPath(String::new())).await.unwrap(),
        vec![ObjectPath("a/c".into())]
    );
    for bad in ["../x", "/etc/passwd", "a/../../x", "", "a/", "a/.tmp-x"] {
        assert!(
            store.get(&ObjectPath(bad.into())).await.is_err()
                && store
                    .put(&ObjectPath(bad.into()), Vec::new(), PutMode::Overwrite)
                    .await
                    .is_err(),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn concurrent_conditional_updates_have_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(LocalStore::open(dir.path()).unwrap());
    let path = ObjectPath("x".into());
    let base = store
        .put(&path, b"0".to_vec(), PutMode::Create)
        .await
        .unwrap();
    let writers: Vec<_> = (0..16u8)
        .map(|i| {
            let (store, path, base) = (store.clone(), path.clone(), base.clone());
            tokio::spawn(async move { store.put(&path, vec![i + 1], PutMode::Update(base)).await })
        })
        .collect();
    let mut wins = 0;
    for w in writers {
        if w.await.unwrap().is_ok() {
            wins += 1;
        }
    }
    assert_eq!(wins, 1);
}
