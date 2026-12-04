//! Runs against a real bucket only when SUPERHEAVY_S3_TEST_BUCKET is set, with credentials and
//! region from the standard AWS environment variables.

use superheavy_core::{ObjectPath, ObjectStore, PutMode, StoreError};
use superheavy_store::S3Store;

#[tokio::test]
async fn s3_conditional_writes_behave_like_the_local_store() {
    let Ok(bucket) = std::env::var("SUPERHEAVY_S3_TEST_BUCKET") else {
        eprintln!("SUPERHEAVY_S3_TEST_BUCKET is not set; skipping");
        return;
    };
    let prefix = format!(
        "store-test/{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let store = S3Store::new(&bucket, &prefix).unwrap();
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
    let object = store.get(&path).await.unwrap();
    assert_eq!((object.bytes, object.etag), (b"2".to_vec(), second));
    store
        .put(&ObjectPath("a/c".into()), Vec::new(), PutMode::Overwrite)
        .await
        .unwrap();
    store
        .put(&ObjectPath("ab".into()), Vec::new(), PutMode::Overwrite)
        .await
        .unwrap();
    assert_eq!(
        store.list(&ObjectPath("a/".into())).await.unwrap(),
        vec![path.clone(), ObjectPath("a/c".into())]
    );
    for p in ["a/b.json", "a/c", "ab"] {
        store.delete(&ObjectPath(p.into())).await.unwrap();
    }
    store.delete(&path).await.unwrap();
    assert!(
        store
            .list(&ObjectPath(String::new()))
            .await
            .unwrap()
            .is_empty()
    );
}
