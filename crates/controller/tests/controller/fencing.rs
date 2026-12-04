use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use superheavy_controller::{Config, Controller, CopyRecord, CopyResult, Layout};
use superheavy_core::{
    ETag, FileCatalog, Object, ObjectPath, ObjectStore, PutMode, StoreError, Watermark,
};
use tokio::sync::Notify;

use crate::sim::{CommitLog, Env, FakeWriter, Faults, SimAdapter, TestStore, table};

fn scenario() -> Env {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    Env::new(log, vec!["A".into()], 4, Faults::default())
}

async fn prepared_refusal() -> Env {
    let env = scenario();
    env.controller(&env.store).await.cycle().await.unwrap();
    assert!(env.state("A").await.unwrap().copy.is_some());
    env.sim.set_faults(Faults {
        misjudge: true,
        ..Faults::default()
    });
    env
}

#[tokio::test]
async fn a_durable_refusal_has_no_new_coverage_even_while_awaiting_copy_recovery() {
    let rules = Config::new("2".into());
    let baseline = prepared_refusal().await;
    let traced = baseline.store.healthy();
    baseline
        .controller_with(&traced, rules.clone())
        .await
        .cycle()
        .await
        .unwrap();
    let writes = traced.writes();
    let verdict = writes
        .iter()
        .position(|p| p.starts_with("_superheavy/eligibility/"))
        .unwrap();
    assert_eq!(
        writes[..verdict]
            .iter()
            .filter(|p| p.starts_with("_superheavy/tables/"))
            .count(),
        2,
        "the copy must begin and withdraw before the refusal is stored"
    );
    let refusal = verdict + 1;
    let env = prepared_refusal().await;
    let crashed = env.store.failing(refusal as u64, false, true);
    assert!(
        env.controller_with(&crashed, rules.clone())
            .await
            .cycle()
            .await
            .is_err()
    );
    assert!(crashed.failed());
    let restarted = env.controller_with(&env.store.healthy(), rules).await;
    restarted.poll().await.unwrap();
    let latest = env.latest().await.unwrap();
    let state = env.state("A").await.unwrap();
    if let Watermark::Copied { equal_at, .. } = state.watermark(Some(&latest)) {
        assert!(
            !equal_at.contains(&latest.requested_at),
            "publish after restart reconfirmed a snapshot whose refusal was already durable: {:?}",
            latest.requested_at
        );
    }
}

#[derive(Clone)]
struct GateInFlight {
    inner: TestStore,
    pending: Arc<Notify>,
    release: Arc<Notify>,
    written: Arc<AtomicBool>,
}

impl ObjectStore for GateInFlight {
    async fn get(&self, key: &ObjectPath) -> Result<Object, StoreError> {
        self.inner.get(key).await
    }
    async fn put(&self, key: &ObjectPath, val: Vec<u8>, mode: PutMode) -> Result<ETag, StoreError> {
        if key.0.starts_with("_superheavy/pending-copies/") {
            let token = self.inner.put(key, val, mode).await?;
            self.written.store(true, Ordering::SeqCst);
            self.pending.notify_one();
            self.release.notified().await;
            return Ok(token);
        }
        if key.0.starts_with("_superheavy/tables/") && self.written.load(Ordering::SeqCst) {
            self.inner.put(key, val, mode).await?;
            return Err(StoreError::Other(
                "crash after the snapshot state commits".into(),
            ));
        }
        self.inner.put(key, val, mode).await
    }
    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn settling_does_not_discard_a_live_attempt_that_later_commits() {
    let env = scenario();
    let healthy = env.store.healthy();
    let gated = GateInFlight {
        inner: healthy.clone(),
        pending: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
        written: Arc::default(),
    };
    let copier = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([(table("A"), Layout::default())]),
        SimAdapter {
            sim: env.sim.clone(),
            store: healthy.clone(),
        },
        FileCatalog::new(gated.clone()),
        gated.clone(),
        FakeWriter {
            store: healthy.clone(),
            drop_row: Arc::default(),
        },
    )
    .await
    .unwrap();
    let task = tokio::spawn(async move { copier.cycle().await });
    tokio::time::timeout(Duration::from_secs(2), gated.pending.notified())
        .await
        .unwrap();
    let next = env.controller(&healthy).await;
    next.copy().await.unwrap();
    gated.release.notify_one();
    assert!(task.await.unwrap().is_err());
    let committed = env
        .state("A")
        .await
        .unwrap()
        .copy
        .unwrap()
        .mirror
        .snapshot
        .0;
    next.cycle().await.unwrap();
    let mut outcomes = Vec::new();
    for path in env.objects("_superheavy/copies/").await {
        let record: CopyRecord =
            serde_json::from_slice(&healthy.get(&path).await.unwrap().bytes).unwrap();
        if record.snapshot == Some(committed) {
            outcomes.push(record.result);
        }
    }
    assert_eq!(
        outcomes,
        vec![CopyResult::Committed],
        "a second process finalized the first process's still-live attempt as Interrupted and deleted the evidence"
    );
}
