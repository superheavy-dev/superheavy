use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use sha2::{Digest, Sha256};
use superheavy_core::{ETag, ObjectPath, ObjectStore, PutMode, StoreError};
use superheavy_store::DirectoryStore;

fn scale() -> usize {
    if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
        20
    } else {
        1
    }
}

fn sha(bytes: &[u8]) -> ETag {
    ETag(
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect(),
    )
}

fn body(writer: u32, seq: u32) -> Vec<u8> {
    let len = 16 + ((writer as usize * 7919 + seq as usize * 104_729) % (2 << 20));
    let fill = (writer.wrapping_mul(31).wrapping_add(seq) % 251) as u8;
    let mut bytes = Vec::with_capacity(len);
    bytes.extend_from_slice(&writer.to_le_bytes());
    bytes.extend_from_slice(&seq.to_le_bytes());
    bytes.extend_from_slice(&(len as u64).to_le_bytes());
    bytes.resize(len, fill);
    bytes
}

fn whole(bytes: &[u8]) -> bool {
    if bytes.len() < 16 {
        return false;
    }
    let writer = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
    let seq = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    let len = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
    len == bytes.len() && body(writer, seq) == bytes
}

fn leftovers(root: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.to_string_lossy().ends_with(".tmp") {
                found.push(path.display().to_string());
            }
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn readers_see_only_whole_objects_while_several_stores_on_one_root_overwrite_them() {
    let dir = tempfile::tempdir().unwrap();
    let stores: Vec<DirectoryStore> = (0..4)
        .map(|_| DirectoryStore::open(dir.path()).unwrap())
        .collect();
    let keys: Vec<ObjectPath> = ["a", "b", "c"]
        .iter()
        .map(|k| ObjectPath(format!("_superheavy/tables/{k}.json")))
        .collect();
    for key in &keys {
        stores[0]
            .put(key, body(99, 0), PutMode::Overwrite)
            .await
            .unwrap();
    }
    let done = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let writers: Vec<_> = (0..8u32)
        .map(|w| {
            let (store, keys) = (stores[w as usize % 4].clone(), keys.clone());
            tokio::spawn(async move {
                for seq in 0..(40 * scale() as u32) {
                    let key = &keys[(w + seq) as usize % keys.len()];
                    store
                        .put(key, body(w, seq), PutMode::Overwrite)
                        .await
                        .unwrap();
                }
            })
        })
        .collect();
    let readers: Vec<_> = (0..8usize)
        .map(|r| {
            let (store, keys, done, reads) = (
                stores[r % 4].clone(),
                keys.clone(),
                done.clone(),
                reads.clone(),
            );
            tokio::spawn(async move {
                while !done.load(Ordering::SeqCst) {
                    for key in &keys {
                        let object = store.get(key).await.unwrap_or_else(|e| {
                            panic!("reading {} while it is replaced: {e}", key.0)
                        });
                        assert!(whole(&object.bytes), "a torn read of {}", key.0);
                        assert_eq!(object.etag, sha(&object.bytes));
                        reads.fetch_add(1, Ordering::SeqCst);
                    }
                    let listed = store
                        .list(&ObjectPath("_superheavy/".into()))
                        .await
                        .unwrap();
                    assert_eq!(listed, keys);
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
    done.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.await.unwrap();
    }
    assert!(reads.load(Ordering::SeqCst) > 0);
    assert_eq!(leftovers(dir.path()), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn conditional_updates_from_several_stores_lose_no_increment() {
    let dir = tempfile::tempdir().unwrap();
    let stores: Vec<DirectoryStore> = (0..4)
        .map(|_| DirectoryStore::open(dir.path()).unwrap())
        .collect();
    let key = ObjectPath("_superheavy/polls/counter.json".into());
    stores[0]
        .put(&key, b"0".to_vec(), PutMode::Create)
        .await
        .unwrap();
    let per_task = 25 * scale();
    let tasks: Vec<_> = (0..8usize)
        .map(|t| {
            let (store, key) = (stores[t % 4].clone(), key.clone());
            tokio::spawn(async move {
                let mut done = 0;
                while done < per_task {
                    let object = store.get(&key).await.unwrap();
                    let n: u64 = std::str::from_utf8(&object.bytes).unwrap().parse().unwrap();
                    match store
                        .put(
                            &key,
                            (n + 1).to_string().into_bytes(),
                            PutMode::Update(object.etag),
                        )
                        .await
                    {
                        Ok(_) => done += 1,
                        Err(StoreError::PreconditionFailed(_)) => {}
                        Err(e) => panic!("{e}"),
                    }
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    let object = stores[1].get(&key).await.unwrap();
    assert_eq!(object.bytes, (8 * per_task).to_string().into_bytes());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn exactly_one_create_wins_a_race_across_stores() {
    for round in 0..(20 * scale()) {
        let dir = tempfile::tempdir().unwrap();
        let key = ObjectPath(format!("_superheavy/claims/{round}/claim.json"));
        let tasks: Vec<_> = (0..16u32)
            .map(|t| {
                let (store, key) = (DirectoryStore::open(dir.path()).unwrap(), key.clone());
                tokio::spawn(async move { store.put(&key, body(t, 0), PutMode::Create).await })
            })
            .collect();
        let mut won = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(_) => won += 1,
                Err(StoreError::PreconditionFailed(_)) => {}
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(won, 1, "round {round}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn deletes_and_recreates_show_readers_a_whole_object_or_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let store = DirectoryStore::open(dir.path()).unwrap();
    let key = ObjectPath("_superheavy/copies/t/record.json".into());
    store.put(&key, body(0, 0), PutMode::Create).await.unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let (store, key) = (store.clone(), key.clone());
        tokio::spawn(async move {
            for seq in 1..(60 * scale() as u32) {
                store.delete(&key).await.unwrap();
                store
                    .put(&key, body(0, seq), PutMode::Create)
                    .await
                    .unwrap();
                let fresh = ObjectPath(format!("_superheavy/copies/n{seq}/d/record.json"));
                store
                    .put(&fresh, body(1, seq), PutMode::Create)
                    .await
                    .unwrap();
            }
        })
    };
    let readers: Vec<_> = (0..6)
        .map(|_| {
            let (store, key, done) = (store.clone(), key.clone(), done.clone());
            tokio::spawn(async move {
                while !done.load(Ordering::SeqCst) {
                    match store.get(&key).await {
                        Ok(object) => assert!(whole(&object.bytes)),
                        Err(StoreError::NotFound(_)) => {}
                        Err(e) => panic!("{e}"),
                    }
                    let listed = store
                        .list(&ObjectPath("_superheavy/copies/".into()))
                        .await
                        .unwrap();
                    assert!(listed.iter().all(|p| !p.0.contains(".tmp")));
                }
            })
        })
        .collect();
    writer.await.unwrap();
    done.store(true, Ordering::SeqCst);
    for reader in readers {
        reader.await.unwrap();
    }
    assert_eq!(leftovers(dir.path()), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_put_leaves_a_whole_object_and_releases_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let store = DirectoryStore::open(dir.path()).unwrap();
    let key = ObjectPath("_superheavy/tables/t.json".into());
    store
        .put(&key, body(0, 0), PutMode::Overwrite)
        .await
        .unwrap();
    for seq in 1..(30 * scale() as u32) {
        let _ = tokio::time::timeout(
            std::time::Duration::from_micros(50),
            store.put(&key, body(1, seq), PutMode::Overwrite),
        )
        .await;
        let object = store.get(&key).await.unwrap();
        assert!(whole(&object.bytes));
    }
    let settled = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let object = store.get(&key).await.unwrap();
            match store
                .put(&key, body(2, 0), PutMode::Update(object.etag))
                .await
            {
                Ok(_) => break,
                Err(StoreError::PreconditionFailed(_)) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await
                }
                Err(e) => panic!("{e}"),
            }
        }
    })
    .await;
    assert!(
        settled.is_ok(),
        "the lock is still held after abandoned puts"
    );
    assert_eq!(store.get(&key).await.unwrap().bytes, body(2, 0));
}
