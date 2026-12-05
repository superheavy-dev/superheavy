use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use superheavy_core::{ObjectPath, ObjectStore};
use tokio::sync::OnceCell;
use tokio::time::Instant;

use crate::Error;

const BUDGET_BYTES: u64 = 64 << 20;
const MAX_ENTRIES: usize = 4096;
const GET_TIMEOUT: Duration = Duration::from_secs(30);

type Cell = Arc<Shared>;

struct Shared {
    contents: OnceCell<Arc<[u8]>>,
    deadline: Instant,
}

#[derive(Default)]
pub(crate) struct ObjectCache {
    state: Mutex<Objects>,
}

#[derive(Default)]
struct Objects {
    kept: HashMap<ObjectPath, Kept>,
    flights: HashMap<ObjectPath, Cell>,
    bytes: u64,
    tick: u64,
}

struct Kept {
    contents: Arc<[u8]>,
    last_used: u64,
}

struct Flight<'a> {
    cache: &'a ObjectCache,
    path: &'a ObjectPath,
    cell: Option<Cell>,
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        let mut state = self.cache.state.lock().expect("not poisoned");
        let Some(cell) = self.cell.take() else {
            return;
        };
        let ours = state
            .flights
            .get(self.path)
            .is_some_and(|shared| Arc::ptr_eq(shared, &cell));
        let done = cell.contents.initialized();
        drop(cell);
        let last = state
            .flights
            .get(self.path)
            .is_some_and(|shared| Arc::strong_count(shared) == 1);
        if ours && (done || last) {
            state.flights.remove(self.path);
        }
    }
}

impl ObjectCache {
    pub(crate) async fn get<S: ObjectStore>(
        &self,
        store: &S,
        path: &ObjectPath,
    ) -> Result<Arc<[u8]>, Error> {
        let flight = {
            let mut state = self.state.lock().expect("not poisoned");
            state.tick += 1;
            let tick = state.tick;
            if let Some(kept) = state.kept.get_mut(path) {
                kept.last_used = tick;
                return Ok(kept.contents.clone());
            }
            Flight {
                cache: self,
                path,
                cell: Some(
                    state
                        .flights
                        .entry(path.clone())
                        .or_insert_with(|| {
                            Arc::new(Shared {
                                contents: OnceCell::new(),
                                deadline: Instant::now() + GET_TIMEOUT,
                            })
                        })
                        .clone(),
                ),
            }
        };
        let shared = flight.cell.as_ref().expect("taken only on drop");
        let contents = shared
            .contents
            .get_or_try_init(|| async {
                let timed_out = || Error::GetTimedOut {
                    path: path.clone(),
                    after: GET_TIMEOUT,
                };
                if Instant::now() >= shared.deadline {
                    return Err(timed_out());
                }
                let object = tokio::time::timeout_at(shared.deadline, store.get(path))
                    .await
                    .map_err(|_| timed_out())??;
                Ok::<_, Error>(Arc::from(object.bytes))
            })
            .await?
            .clone();
        self.keep(path, &contents);
        drop(flight);
        Ok(contents)
    }

    fn keep(&self, path: &ObjectPath, contents: &Arc<[u8]>) {
        let bytes = u64::try_from(contents.len()).expect("fits in u64");
        let mut state = self.state.lock().expect("not poisoned");
        if bytes > BUDGET_BYTES || state.kept.contains_key(path) {
            return;
        }
        while state.bytes + bytes > BUDGET_BYTES || state.kept.len() >= MAX_ENTRIES {
            let Some(oldest) = state
                .kept
                .iter()
                .min_by_key(|(_, kept)| kept.last_used)
                .map(|(path, _)| path.clone())
            else {
                break;
            };
            let evicted = state.kept.remove(&oldest).expect("just found");
            state.bytes -= u64::try_from(evicted.contents.len()).expect("fits in u64");
        }
        let last_used = state.tick;
        state.bytes += bytes;
        state.kept.insert(
            path.clone(),
            Kept {
                contents: contents.clone(),
                last_used,
            },
        );
    }
}
