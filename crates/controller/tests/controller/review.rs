use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use superheavy_controller::{
    Config, Controller, ControllerError, CopyRecord, CopyResult, Layout, SnapshotWriter, Written,
};
use superheavy_core::{
    Catalog, CopyOutcome, ETag, FileCatalog, Object, ObjectPath, ObjectStore, Observed, Poll,
    PutMode, SourceAdapter, SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef,
    Watermark,
};

use crate::sim::{CommitLog, Env, FakeWriter, Faults, TestStore, read_mirror, table};

struct Script {
    store: TestStore,
    cycle: AtomicUsize,
    stagger: bool,
    short: bool,
}

impl SourceAdapter for Script {
    type Error = StoreError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, StoreError> {
        let tick = self.cycle.fetch_add(1, Ordering::SeqCst);
        Ok(tables
            .iter()
            .map(|table| {
                let b = table == &crate::sim::table("B");
                let (at, ver, rows) = if self.stagger {
                    match (tick, b) {
                        (0, _) => (1, 1, 1),
                        (_, false) => (10, 1, 1),
                        (_, true) => (12, 1, 1),
                    }
                } else {
                    (10 + tick as i64 * 10, 1, 3)
                };
                Poll {
                    lost_since: None,
                    table: table.clone(),
                    requested_at: SourceInstant(at),
                    observed_at: SourceInstant(at),
                    confirms: true,
                    observed: Observed::Present {
                        version: SourceVersion::new(vec![ver]),
                        rows: Some(rows),
                    },
                }
            })
            .collect())
    }

    async fn full_copy(
        &self,
        _: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, StoreError> {
        let file = ObjectPath(format!("{}source.json", staging.0));
        let data = if self.stagger {
            vec![1_i64]
        } else if self.short {
            vec![1, 2]
        } else {
            vec![1, 2, 3]
        };
        self.store
            .put(&file, serde_json::to_vec(&data).unwrap(), PutMode::Create)
            .await?;
        Ok(CopyOutcome::Staged(StagedCopy {
            equal_at_read: true,
            withheld: Default::default(),
            lost_since: None,
            read_at: SourceInstant(if self.stagger { 2 } else { 11 }),
            before: SourceVersion::new(vec![1]),
            before_at: SourceInstant(if self.stagger { 2 } else { 11 }),
            after: SourceVersion::new(vec![1]),
            after_at: SourceInstant(if self.stagger { 3 } else { 12 }),
            columns: Vec::new(),
            rows: data.len() as u64,
            bytes: 8 * data.len() as u64,
            files: vec![file],
        }))
    }
}

#[tokio::test]
async fn a_poll_without_one_send_time_publishes_nothing() {
    let store = TestStore::new();
    let catalog = FileCatalog::new(store.clone());
    let ctl = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([
            (table("A"), Layout::default()),
            (table("B"), Layout::default()),
        ]),
        Script {
            store: store.clone(),
            cycle: AtomicUsize::new(0),
            stagger: true,
            short: false,
        },
        FileCatalog::new(store.clone()),
        store.clone(),
        FakeWriter {
            store: store.clone(),
            drop_row: Arc::default(),
        },
    )
    .await
    .unwrap();
    ctl.cycle().await.unwrap();
    let result = ctl.cycle().await;
    let (poll, _) = catalog
        .latest_poll(&table("A").source)
        .await
        .unwrap()
        .unwrap();
    let reading = catalog.reading(&table("B")).await.unwrap().unwrap();
    let Watermark::Copied { equal_at, .. } = reading.watermark() else {
        panic!("healthy copy vanished")
    };
    assert!(
        !equal_at.contains(&SourceInstant(10)),
        "B was never read at 10, but the controller published {equal_at:?}"
    );
    assert!(
        matches!(result, Err(ControllerError::UnexpectedPoll)),
        "{result:?}"
    );
    assert_eq!(poll.requested_at, SourceInstant(1));
}

#[tokio::test]
async fn a_copy_short_of_a_same_version_poll_count_is_discarded() {
    let store = TestStore::new();
    let catalog = FileCatalog::new(store.clone());
    let ctl = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([(table("A"), Layout::default())]),
        Script {
            store: store.clone(),
            cycle: AtomicUsize::new(0),
            stagger: false,
            short: true,
        },
        FileCatalog::new(store.clone()),
        store.clone(),
        FakeWriter {
            store: store.clone(),
            drop_row: Arc::default(),
        },
    )
    .await
    .unwrap();
    ctl.cycle().await.unwrap();
    let (state, _) = catalog.load(&table("A")).await.unwrap().unwrap();
    assert!(
        state.copy.is_none(),
        "published {} rows at t=11 despite an independent same-version count of 3",
        state.copy.unwrap().rows
    );
}

#[tokio::test]
async fn a_committed_copy_keeps_its_cost_record_across_a_crash() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2, 3], true);
    let env = Env::new(log, vec!["A".into()], 1, Faults::default());
    let first = env.controller(&env.store).await;
    first.cycle().await.unwrap();
    let n = env
        .store
        .writes()
        .iter()
        .position(|p| p.starts_with("_superheavy/copies/"))
        .unwrap()
        + 1;
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2, 3], true);
    let env = Env::new(log, vec!["A".into()], 1, Faults::default());
    let failing = env.store.failing(n as u64, false, true);
    let ctl = env.controller(&failing).await;
    assert!(ctl.cycle().await.is_err());
    let before = env.state("A").await.unwrap().copy.unwrap();
    assert_eq!(
        read_mirror(&env.store.healthy(), &before.metadata)
            .await
            .unwrap(),
        vec![1, 2, 3]
    );
    let restarted = env.controller(&env.store.healthy()).await;
    for _ in 0..3 {
        restarted.cycle().await.unwrap();
    }
    let mut committed = Vec::new();
    for path in env.objects("_superheavy/copies/").await {
        let record: CopyRecord =
            serde_json::from_slice(&env.store.healthy().get(&path).await.unwrap().bytes).unwrap();
        if record.snapshot == Some(before.mirror.snapshot.0) {
            committed.push(record.result);
        }
    }
    assert_eq!(
        committed,
        vec![CopyResult::Committed],
        "the durably published copy has no cost record after restart"
    );
}

#[derive(Clone)]
struct RetriedPollPut {
    inner: TestStore,
    once: Arc<AtomicBool>,
}

#[derive(Clone)]
struct RefusedVerdictGet(TestStore);

impl ObjectStore for RefusedVerdictGet {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        if path.0 == format!("_superheavy/eligibility/{}.json", table("A").key()) {
            return Err(StoreError::Other(
                "only A's eligibility record is unavailable".into(),
            ));
        }
        self.0.get(path).await
    }
    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        self.0.put(path, bytes, mode).await
    }
    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.0.list(prefix).await
    }
    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.0.delete(path).await
    }
}

#[tokio::test]
async fn a_failed_eligibility_lookup_does_not_starve_other_tables() {
    let inner = TestStore::new();
    let store = RefusedVerdictGet(inner.clone());
    let catalog = FileCatalog::new(inner.clone());
    let ctl = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([
            (table("A"), Layout::default()),
            (table("B"), Layout::default()),
        ]),
        Script {
            store: inner.clone(),
            cycle: AtomicUsize::new(0),
            stagger: false,
            short: false,
        },
        FileCatalog::new(store.clone()),
        store,
        FakeWriter {
            store: inner,
            drop_row: Arc::default(),
        },
    )
    .await
    .unwrap();
    for _ in 0..3 {
        let _ = ctl.cycle().await;
    }
    assert!(
        catalog
            .load(&table("B"))
            .await
            .unwrap()
            .is_some_and(|(s, _)| s.copy.is_some()),
        "B never copied although the only storage failure was a GET on A's verdict"
    );
}

pub(crate) struct HeldWriter {
    pub(crate) inner: FakeWriter,
    pub(crate) entered: Arc<tokio::sync::Notify>,
    pub(crate) resume: Arc<tokio::sync::Notify>,
}

impl SnapshotWriter for HeldWriter {
    type Error = StoreError;

    async fn write(
        &self,
        staged: &StagedCopy,
        layout: &Layout,
        table: &TableRef,
    ) -> Result<Written, StoreError> {
        self.entered.notify_one();
        self.resume.notified().await;
        self.inner.write(staged, layout, table).await
    }
}

#[tokio::test]
async fn a_deposed_copier_does_not_consume_its_successors_in_progress_copy() {
    let store = TestStore::new();
    let catalog = FileCatalog::new(store.clone());
    let make = |tick| {
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let start = Controller::start(
            table("A").source,
            Config::new("1".into()),
            BTreeMap::from([(table("A"), Layout::default())]),
            TimedScript {
                store: store.clone(),
                tick,
            },
            FileCatalog::new(store.clone()),
            store.clone(),
            HeldWriter {
                inner: FakeWriter {
                    store: store.clone(),
                    drop_row: Arc::default(),
                },
                entered: entered.clone(),
                resume: resume.clone(),
            },
        );
        (start, entered, resume)
    };
    let (start, first_entered, first_resume) = make(10);
    let first = start.await.unwrap();
    let first_task = tokio::spawn(async move { first.cycle().await });
    first_entered.notified().await;
    let (start, second_entered, second_resume) = make(20);
    let second = start.await.unwrap();
    let second_task = tokio::spawn(async move { second.cycle().await });
    second_entered.notified().await;
    first_resume.notify_one();
    let _ = first_task.await.unwrap();
    second_resume.notify_one();
    let _ = second_task.await.unwrap();
    let (state, _) = catalog.load(&table("A")).await.unwrap().unwrap();
    let copy = state.copy.expect("the active copier did not publish");
    assert_eq!(
        copy.read_at,
        SourceInstant(21),
        "old copier consumed the new copier's state; the only visible copy is at {:?}",
        copy.read_at
    );
}

pub(crate) struct TimedScript {
    pub(crate) store: TestStore,
    pub(crate) tick: i64,
}

impl SourceAdapter for TimedScript {
    type Error = StoreError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, StoreError> {
        Ok(tables
            .iter()
            .map(|table| Poll {
                lost_since: None,
                table: table.clone(),
                requested_at: SourceInstant(self.tick),
                observed_at: SourceInstant(self.tick),
                confirms: true,
                observed: Observed::Present {
                    version: SourceVersion::new(vec![self.tick as u8]),
                    rows: Some(1),
                },
            })
            .collect())
    }
    async fn full_copy(
        &self,
        _: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, StoreError> {
        let file = ObjectPath(format!("{}source.json", staging.0));
        self.store
            .put(
                &file,
                serde_json::to_vec(&vec![self.tick]).unwrap(),
                PutMode::Create,
            )
            .await?;
        Ok(CopyOutcome::Staged(StagedCopy {
            equal_at_read: true,
            withheld: Default::default(),
            lost_since: None,
            read_at: SourceInstant(self.tick + 1),
            before: SourceVersion::new(vec![self.tick as u8]),
            before_at: SourceInstant(self.tick + 1),
            after: SourceVersion::new(vec![self.tick as u8]),
            after_at: SourceInstant(self.tick + 2),
            columns: Vec::new(),
            rows: 1,
            bytes: 8,
            files: vec![file],
        }))
    }
}

impl ObjectStore for RetriedPollPut {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.inner.get(path).await
    }
    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        if path.0.starts_with("_superheavy/polls/") && self.once.swap(false, Ordering::SeqCst) {
            self.inner.put(path, bytes.clone(), mode.clone()).await?;
        }
        self.inner.put(path, bytes, mode).await
    }
    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[tokio::test]
async fn a_retried_publish_of_our_own_record_keeps_the_only_poller() {
    let inner = TestStore::new();
    let store = RetriedPollPut {
        inner: inner.clone(),
        once: Arc::new(AtomicBool::new(true)),
    };
    let ctl = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([(table("A"), Layout::default())]),
        Script {
            store: inner.clone(),
            cycle: AtomicUsize::new(0),
            stagger: false,
            short: false,
        },
        FileCatalog::new(store.clone()),
        store,
        FakeWriter {
            store: inner,
            drop_row: Arc::default(),
        },
    )
    .await
    .unwrap();
    let _ = ctl.cycle().await;
    let next = ctl.cycle().await;
    assert!(
        next.is_ok(),
        "the sole poller cannot resume after its own publish: {next:?}"
    );
}
