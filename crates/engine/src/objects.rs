use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use superheavy_core::{ObjectPath, ObjectStore};
use tokio::sync::OnceCell;

use crate::Error;

const BUDGET_BYTES: u64 = 64 << 20;
const MAX_ENTRIES: usize = 4096;

/// Table metadata, manifest lists and manifests, kept in memory by object path. The mirror
/// writes each of them once under a new name and never rewrites it, so a copy read once stays
/// correct. Concurrent readers of an object that is not kept share one read.
#[derive(Default)]
pub(crate) struct ObjectCache {
    state: Mutex<Objects>,
}

#[derive(Default)]
struct Objects {
    entries: HashMap<ObjectPath, Slot>,
    bytes: u64,
    tick: u64,
}

struct Slot {
    cell: Arc<OnceCell<Arc<[u8]>>>,
    bytes: u64,
    last_used: u64,
}

impl ObjectCache {
    pub(crate) async fn get<S: ObjectStore>(
        &self,
        store: &S,
        path: &ObjectPath,
    ) -> Result<Arc<[u8]>, Error> {
        let cell = {
            let mut state = self.state.lock().expect("not poisoned");
            state.tick += 1;
            let tick = state.tick;
            let slot = state.entries.entry(path.clone()).or_insert_with(|| Slot {
                cell: Arc::default(),
                bytes: 0,
                last_used: tick,
            });
            slot.last_used = tick;
            slot.cell.clone()
        };
        let read = cell
            .get_or_try_init(|| async { Ok::<_, Error>(Arc::from(store.get(path).await?.bytes)) })
            .await
            .cloned();
        let mut state = self.state.lock().expect("not poisoned");
        let own = state
            .entries
            .get(path)
            .is_some_and(|slot| Arc::ptr_eq(&slot.cell, &cell));
        match &read {
            Ok(bytes) if own => {
                let slot = state.entries.get_mut(path).expect("just found");
                if slot.bytes == 0 {
                    slot.bytes = u64::try_from(bytes.len()).expect("fits in u64").max(1);
                    let added = slot.bytes;
                    state.bytes += added;
                }
            }
            Err(_) if own && !cell.initialized() => {
                state.entries.remove(path);
            }
            _ => {}
        }
        while state.bytes > BUDGET_BYTES || state.entries.len() > MAX_ENTRIES {
            let Some(oldest) = state
                .entries
                .iter()
                .min_by_key(|(_, slot)| slot.last_used)
                .map(|(path, _)| path.clone())
            else {
                break;
            };
            let slot = state.entries.remove(&oldest).expect("just found");
            state.bytes -= slot.bytes;
        }
        read
    }
}
