use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use superheavy_controller::{Config, Controller, Layout};
use superheavy_core::{
    ETag, FileCatalog, Object, ObjectPath, ObjectStore, PutMode, StoreError, Watermark,
};
use tokio::sync::Notify;

use crate::sim::{CommitLog, Env, FakeWriter, Faults, SimAdapter, TestStore, table};

#[derive(Clone)]
struct Interleave {
    inner: TestStore,
    pause_next_publish: Arc<AtomicBool>,
    poll_entered: Arc<Notify>,
    release_poll: Arc<Notify>,
    verdict_written: Arc<AtomicBool>,
}

impl ObjectStore for Interleave {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.inner.get(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        if path.0.starts_with("_superheavy/polls/")
            && self.pause_next_publish.swap(false, Ordering::SeqCst)
        {
            self.poll_entered.notify_one();
            self.release_poll.notified().await;
        }
        if path.0.starts_with("_superheavy/tables/") && self.verdict_written.load(Ordering::SeqCst)
        {
            return Err(StoreError::Other(
                "copy stopped between refusal and withdrawal".into(),
            ));
        }
        let result = self.inner.put(path, bytes, mode).await;
        if result.is_ok() && path.0.starts_with("_superheavy/eligibility/") {
            self.verdict_written.store(true, Ordering::SeqCst);
        }
        result
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.inner.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[tokio::test]
async fn a_poll_in_flight_does_not_confirm_a_newly_refused_snapshot() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    let env = Env::new(log, vec!["A".into()], 4, Faults::default());
    env.controller(&env.store).await.cycle().await.unwrap();
    assert!(env.state("A").await.unwrap().copy.is_some());
    env.sim.set_faults(Faults {
        misjudge: true,
        ..Faults::default()
    });
    let healthy = env.store.healthy();
    let interleave = Interleave {
        inner: healthy.clone(),
        pause_next_publish: Arc::default(),
        poll_entered: Arc::default(),
        release_poll: Arc::default(),
        verdict_written: Arc::default(),
    };
    let controller = Arc::new(
        Controller::start(
            table("A").source,
            Config::new("2".into()),
            BTreeMap::from([(table("A"), Layout::default())]),
            SimAdapter {
                sim: env.sim.clone(),
                store: healthy.clone(),
            },
            FileCatalog::new(interleave.clone()),
            interleave.clone(),
            FakeWriter {
                store: healthy,
                drop_row: Arc::default(),
            },
        )
        .await
        .unwrap(),
    );
    controller.poll().await.unwrap();
    let before = env.latest().await.unwrap().requested_at;
    interleave.pause_next_publish.store(true, Ordering::SeqCst);
    let polling = tokio::spawn({
        let controller = controller.clone();
        async move { controller.poll().await }
    });
    tokio::time::timeout(Duration::from_secs(2), interleave.poll_entered.notified())
        .await
        .unwrap();
    controller.copy().await.unwrap();
    assert!(interleave.verdict_written.load(Ordering::SeqCst));
    interleave.release_poll.notify_one();
    let _ = polling.await.unwrap();
    let latest = env.latest().await.unwrap();
    let state = env.state("A").await.unwrap();
    if latest.requested_at > before
        && let Watermark::Copied { equal_at, .. } = state.watermark(Some(&latest))
    {
        assert!(
            !equal_at.contains(&latest.requested_at),
            "the poll gave A new coverage at {:?} after the refusal was durable",
            latest.requested_at,
        );
    }
}
