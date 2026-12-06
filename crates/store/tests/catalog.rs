use std::collections::BTreeMap;

use superheavy_core::{
    Catalog, CatalogError, ColumnSpec, FileCatalog, IcebergLocation, Ident, MirrorColumn,
    MirrorTable, MirrorType, ObjectPath, ObjectStore, Observed, Poll, PollRecord, PutMode,
    Sighting, SnapshotId, SourceId, SourceInstant, SourceType, SourceVersion, StagedCopy, TableRef,
    TableState,
};
use superheavy_store::{DirectoryStore, MemoryStore};

fn table(name: &str) -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: vec![Ident("DB".into()), Ident("S".into()), Ident(name.into())],
    }
}

fn committed(name: &str) -> TableState {
    committed_reading(name, true)
}

fn committed_reading(name: &str, equal_at_read: bool) -> TableState {
    let mut state = TableState::new(table(name), SourceInstant(1));
    state.begin_copy(SourceInstant(9));
    state
        .open_copy(Sighting {
            at: SourceInstant(9),
            version: Some(SourceVersion::new(vec![0, 255, 7])),
            confirms: false,
        })
        .unwrap();
    state
        .commit(
            &StagedCopy {
                equal_at_read,
                withheld: Default::default(),
                lost_since: None,
                read_at: SourceInstant(10),
                before: SourceVersion::new(vec![0, 255, 7]),
                before_at: SourceInstant(9),
                after: SourceVersion::new(vec![0, 255, 7]),
                after_at: SourceInstant(20),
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
                bytes: 0,
                files: vec![ObjectPath("staging/a.parquet".into())],
            },
            MirrorTable {
                table: table(name),
                iceberg: IcebergLocation("s3://bucket/mirror/T".into()),
                snapshot: SnapshotId(-5),
            },
            ObjectPath("mirror/T/metadata/v1.metadata.json".into()),
        )
        .unwrap();
    state.fence(SourceInstant(3));
    state.begin_copy(SourceInstant(30));
    state
        .open_copy(Sighting {
            at: SourceInstant(30),
            version: Some(SourceVersion::new(vec![9])),
            confirms: false,
        })
        .unwrap();
    state.observe(
        &Poll {
            lost_since: None,
            table: table(name),
            requested_at: SourceInstant(31),
            observed_at: SourceInstant(32),
            confirms: true,
            observed: Observed::Missing,
        },
        None,
    );
    state
}

fn stored_states(dir: &std::path::Path) -> Vec<String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(stored_states(&path));
        } else if let Ok(text) = std::fs::read_to_string(&path)
            && text.contains("\"read_at\"")
        {
            found.push(text);
        }
    }
    found
}

#[tokio::test]
async fn a_copy_whose_read_is_unproven_keeps_that_across_a_reload() {
    for equal_at_read in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let catalog = FileCatalog::new(DirectoryStore::open(dir.path()).unwrap());
        let state = committed_reading("T", equal_at_read);
        catalog.commit(&state, None).await.unwrap();
        let (loaded, _) = catalog.load(&table("T")).await.unwrap().unwrap();
        assert_eq!(loaded, state);
        assert_eq!(loaded.copy.unwrap().equal_at_read, equal_at_read);
        let stored = stored_states(dir.path());
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].contains("read_unproven"), !equal_at_read);
    }
}

#[tokio::test]
async fn states_round_trip_and_commits_are_conditional() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = FileCatalog::new(DirectoryStore::open(dir.path()).unwrap());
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
    let mut tables: Vec<_> = catalog
        .tables()
        .await
        .unwrap()
        .into_iter()
        .map(|(key, table)| {
            let table = table.unwrap();
            assert_eq!(key, table.key());
            table
        })
        .collect();
    tables.sort();
    let mut expected = vec![table("T"), table("a/b")];
    expected.sort();
    assert_eq!(tables, expected);
}

#[tokio::test]
async fn tables_differing_only_in_case_keep_separate_state() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = FileCatalog::new(DirectoryStore::open(dir.path()).unwrap());
    let upper = committed("ORDERS");
    let mut lower = committed("orders");
    lower.fence(SourceInstant(77));
    catalog.commit(&upper, None).await.unwrap();
    catalog.commit(&lower, None).await.unwrap();
    assert_eq!(
        catalog.load(&table("ORDERS")).await.unwrap().unwrap().0,
        upper
    );
    assert_eq!(
        catalog.load(&table("orders")).await.unwrap().unwrap().0,
        lower
    );
}

#[tokio::test]
async fn identifiers_at_the_source_s_maximum_length_fit_the_file_system() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = FileCatalog::new(DirectoryStore::open(dir.path()).unwrap());
    let long = |c: &str| TableRef {
        source: SourceId("acct".into()),
        path: vec![Ident(c.repeat(255)); 3],
    };
    for t in [long("X"), long("x"), long("é")] {
        let mut state = TableState::new(t.clone(), SourceInstant(0));
        state.fence(SourceInstant(1));
        catalog.commit(&state, None).await.unwrap();
        assert_eq!(catalog.load(&t).await.unwrap().unwrap().0, state);
    }
}

#[tokio::test]
async fn poll_records_round_trip_per_source_and_publish_conditionally() {
    let catalog = FileCatalog::new(MemoryStore::default());
    let source = SourceId("acct".into());
    assert!(catalog.latest_poll(&source).await.unwrap().is_none());
    let record = PollRecord::new(
        source.clone(),
        SourceInstant(99),
        Some(SourceInstant(97)),
        BTreeMap::from([
            (
                table("T"),
                Sighting {
                    at: SourceInstant(98),
                    version: Some(SourceVersion::new(vec![1, 2])),
                    confirms: true,
                },
            ),
            (
                table("GONE"),
                Sighting {
                    at: SourceInstant(97),
                    version: None,
                    confirms: false,
                },
            ),
        ]),
        None,
    );
    let token = catalog.publish_poll(&record, None).await.unwrap();
    assert!(matches!(
        catalog.publish_poll(&record, None).await,
        Err(CatalogError::Conflict(_))
    ));
    assert_eq!(
        catalog.latest_poll(&source).await.unwrap(),
        Some((record.clone(), token.clone()))
    );
    let next = PollRecord::new(
        source.clone(),
        SourceInstant(100),
        None,
        BTreeMap::from([(
            table("T"),
            Sighting {
                at: SourceInstant(101),
                version: Some(SourceVersion::new(vec![1, 2])),
                confirms: false,
            },
        )]),
        Some(&record),
    );
    assert_eq!(next.confirmed(&table("T")), Some(SourceInstant(98)));
    assert_eq!(next.confirmed(&table("GONE")), None);
    catalog.publish_poll(&next, Some(&token)).await.unwrap();
    assert!(matches!(
        catalog.publish_poll(&next, Some(&token)).await,
        Err(CatalogError::Conflict(_))
    ));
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
    let store = MemoryStore::default();
    store
        .put(
            &ObjectPath(format!("_superheavy/tables/{}.json", table("T").key())),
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
async fn concurrent_conditional_updates_have_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(DirectoryStore::open(dir.path()).unwrap());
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

async fn a_revision_bump_fences_a_byte_identical_write(store: impl ObjectStore + Sync) -> bool {
    let catalog = FileCatalog::new(store);
    let mut state = TableState::new(table("FENCED"), SourceInstant(1));
    state.begin_copy(SourceInstant(1));
    let first = catalog.commit(&state, None).await.unwrap();
    let same = catalog.commit(&state, Some(&first)).await.unwrap();
    state.revision += 1;
    let fenced = catalog.commit(&state, Some(&same)).await.unwrap();
    assert_ne!(fenced, same);
    assert!(matches!(
        catalog.commit(&state, Some(&same)).await,
        Err(CatalogError::Conflict(_))
    ));
    first == same
}

#[tokio::test]
async fn fences_hold_whether_entity_tags_hash_content_or_count_writes() {
    assert!(a_revision_bump_fences_a_byte_identical_write(MemoryStore::default()).await);
    let counting = superheavy_store::S3Store::with_client(
        std::sync::Arc::new(object_store::memory::InMemory::new()),
        "bucket",
        "",
    )
    .unwrap();
    assert!(!a_revision_bump_fences_a_byte_identical_write(counting).await);
}

#[tokio::test]
async fn a_copy_keeps_its_owner_and_a_state_without_one_still_loads() {
    let store = MemoryStore::default();
    let catalog = FileCatalog::new(store);
    let mut state = TableState::new(table("OWNED"), SourceInstant(1));
    state.begin_copy(SourceInstant(2));
    let owner = superheavy_core::CopyOwner {
        attempt: "a1".into(),
        publisher: "p1".into(),
    };
    state.copying.as_mut().unwrap().owner = Some(owner.clone());
    catalog.commit(&state, None).await.unwrap();
    let loaded = catalog.load(&table("OWNED")).await.unwrap().unwrap().0;
    assert_eq!(loaded.copying.unwrap().owner, Some(owner));

    let mut unowned = TableState::new(table("UNOWNED"), SourceInstant(1));
    unowned.begin_copy(SourceInstant(2));
    catalog.commit(&unowned, None).await.unwrap();
    let loaded = catalog.load(&table("UNOWNED")).await.unwrap().unwrap().0;
    assert_eq!(loaded.copying.unwrap().owner, None);
}
