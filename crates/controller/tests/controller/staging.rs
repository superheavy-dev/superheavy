use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use superheavy_controller::{Config, Controller, Layout, SnapshotWriter, Written};
use superheavy_core::{
    Catalog, ETag, FileCatalog, Object, ObjectPath, ObjectStore, PutMode, SourceInstant,
    StagedCopy, StoreError, TableRef,
};
use tokio::sync::Notify;

use crate::review::{HeldWriter, TimedScript};
use crate::sim::{CommitLog, Env, FakeWriter, Faults, TestStore, read_mirror, table};

const STAGING: &str = "_superheavy/staging/";

fn staging_of(name: &str) -> String {
    format!("{STAGING}{}/", table(name).key())
}

#[derive(Clone, Default)]
struct Gate {
    entered: Arc<Notify>,
    resume: Arc<Notify>,
    passed: Arc<AtomicBool>,
}

impl Gate {
    async fn pause(&self) {
        if self.passed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.entered.notify_one();
        self.resume.notified().await;
    }
}

/// A store that can stop once before listing all staged files, stop once before the first
/// write that begins a copy, and refuse to delete one object.
#[derive(Clone)]
struct GatedStore {
    inner: TestStore,
    listing: Option<Gate>,
    state_put: Option<Gate>,
    deny_delete: Option<ObjectPath>,
}

impl GatedStore {
    fn new(inner: &TestStore) -> Self {
        Self {
            inner: inner.clone(),
            listing: None,
            state_put: None,
            deny_delete: None,
        }
    }
}

impl ObjectStore for GatedStore {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.inner.get(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        if (path.0.starts_with("_superheavy/tables/")
            || path.0.starts_with("_superheavy/attempts/"))
            && let Some(gate) = &self.state_put
        {
            gate.pause().await;
        }
        self.inner.put(path, bytes, mode).await
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        if prefix.0 == STAGING
            && let Some(gate) = &self.listing
        {
            gate.pause().await;
        }
        self.inner.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        if self.deny_delete.as_ref() == Some(path) {
            return Err(StoreError::Other("access denied".into()));
        }
        self.inner.delete(path).await
    }
}

async fn controller<W: SnapshotWriter>(
    tick: i64,
    name: &str,
    store: GatedStore,
    writer: W,
) -> Controller<TimedScript, FileCatalog<GatedStore>, GatedStore, W> {
    let table = table(name);
    Controller::start(
        table.source.clone(),
        Config::new("1".into()),
        BTreeMap::from([(table, Layout::default())]),
        TimedScript {
            store: store.inner.clone(),
            tick,
        },
        FileCatalog::new(store.clone()),
        store,
        writer,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_deposed_sweep_keeps_the_input_of_the_copy_in_progress() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let inner = TestStore::new();
        let writer = || FakeWriter {
            store: inner.clone(),
            drop_row: Arc::default(),
        };
        let listing = Gate::default();
        let sweeper = controller(
            10,
            "B",
            GatedStore {
                listing: Some(listing.clone()),
                ..GatedStore::new(&inner)
            },
            writer(),
        )
        .await;
        let sweep = tokio::spawn(async move { sweeper.cycle().await });
        listing.entered.notified().await;

        let state_put = Gate::default();
        let stale = controller(
            20,
            "A",
            GatedStore {
                state_put: Some(state_put.clone()),
                ..GatedStore::new(&inner)
            },
            writer(),
        )
        .await;
        let stale_copy = tokio::spawn(async move { stale.cycle().await });
        state_put.entered.notified().await;

        let held = Gate::default();
        let current = controller(
            30,
            "A",
            GatedStore::new(&inner),
            HeldWriter {
                inner: writer(),
                entered: held.entered.clone(),
                resume: held.resume.clone(),
            },
        )
        .await;
        let current_copy = tokio::spawn(async move { current.cycle().await });
        held.entered.notified().await;

        let prefix = ObjectPath(staging_of("A"));
        let staged = inner.list(&prefix).await.unwrap();
        assert_eq!(staged.len(), 1);

        state_put.resume.notify_one();
        stale_copy.await.unwrap().unwrap();
        listing.resume.notify_one();
        sweep.await.unwrap().unwrap();
        assert_eq!(inner.list(&prefix).await.unwrap(), staged);

        held.resume.notify_one();
        current_copy.await.unwrap().unwrap();
        let state = FileCatalog::new(inner.clone())
            .load(&table("A"))
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(state.copy.unwrap().read_at, SourceInstant(31));
        assert!(inner.list(&prefix).await.unwrap().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn the_staged_input_of_a_copy_that_crashed_before_its_table_was_dropped_is_removed() {
    let scenario = |dropped_at| {
        let mut log = CommitLog::default();
        log.create(0, "A", vec![1, 2, 3], true);
        log.create(0, "B", vec![4], true);
        if let Some(at) = dropped_at {
            log.set(at, "A", None);
        }
        Env::new(log, vec!["A".into(), "B".into()], 1, Faults::default())
    };
    let prefix = staging_of("A");
    let baseline = scenario(None);
    baseline
        .controller(&baseline.store)
        .await
        .cycle()
        .await
        .unwrap();
    let fail_at = baseline
        .store
        .writes()
        .iter()
        .enumerate()
        .filter(|(_, p)| p.starts_with(&prefix))
        .nth(1)
        .unwrap()
        .0
        + 1;

    let undropped = scenario(None);
    let failing = undropped.store.failing(fail_at as u64, false, true);
    undropped
        .controller(&failing)
        .await
        .cycle()
        .await
        .unwrap_err();
    let dropped_at = undropped.sim.now() + 1;

    let env = scenario(Some(dropped_at));
    let failing = env.store.failing(fail_at as u64, false, true);
    env.controller(&failing).await.cycle().await.unwrap_err();
    assert_eq!(env.objects(&prefix).await.len(), 1);
    let restarted = env.controller(&env.store.healthy()).await;
    for _ in 0..10 {
        restarted.cycle().await.unwrap();
    }
    assert!(env.sim.now() > dropped_at);
    assert!(env.state("B").await.unwrap().copy.is_some());
    assert!(env.state("A").await.unwrap().copy.is_none());
    assert_eq!(env.objects(&prefix).await, Vec::new());
}

#[tokio::test]
async fn an_undeletable_staged_object_does_not_stop_copies() {
    let inner = TestStore::new();
    let orphan = ObjectPath(format!("{}old/source.json", staging_of("B")));
    inner
        .put(&orphan, b"orphan".to_vec(), PutMode::Create)
        .await
        .unwrap();
    let ctl = controller(
        20,
        "A",
        GatedStore {
            deny_delete: Some(orphan),
            ..GatedStore::new(&inner)
        },
        FakeWriter {
            store: inner.clone(),
            drop_row: Arc::default(),
        },
    )
    .await;
    for _ in 0..3 {
        assert!(ctl.cycle().await.is_err());
    }
    let state = FileCatalog::new(inner).load(&table("A")).await.unwrap();
    assert!(state.is_some_and(|(s, _)| s.copy.is_some()));
}

#[tokio::test]
async fn a_failed_staging_delete_after_a_commit_is_retried() {
    let scenario = || {
        let mut log = CommitLog::default();
        log.create(0, "A", vec![1, 2, 3], true);
        Env::new(log, vec!["A".into()], 1, Faults::default())
    };
    let prefix = staging_of("A");
    let baseline = scenario();
    baseline
        .controller(&baseline.store)
        .await
        .cycle()
        .await
        .unwrap();
    let fail_at = baseline
        .store
        .writes()
        .iter()
        .enumerate()
        .filter(|(_, p)| p.starts_with(&prefix))
        .nth(2)
        .unwrap()
        .0
        + 1;
    let env = scenario();
    let flaky = env.store.failing(fail_at as u64, false, false);
    let ctl = env.controller(&flaky).await;
    ctl.cycle().await.unwrap_err();
    let copy = env.state("A").await.unwrap().copy.unwrap();
    for _ in 0..10 {
        ctl.cycle().await.unwrap();
    }
    assert_eq!(
        env.state("A").await.unwrap().copy.unwrap().mirror.snapshot,
        copy.mirror.snapshot
    );
    assert_eq!(
        read_mirror(&env.store.healthy(), &copy.metadata)
            .await
            .unwrap(),
        vec![1, 2, 3]
    );
    assert_eq!(env.objects(&prefix).await, Vec::new());
}

fn static_env(names: &[&str]) -> Env {
    let mut log = CommitLog::default();
    for (i, name) in names.iter().enumerate() {
        log.create(0, name, vec![i as i64, 7, 8], true);
    }
    Env::new(
        log,
        names.iter().map(|n| (*n).to_owned()).collect(),
        11,
        Faults::default(),
    )
}

#[tokio::test]
async fn a_crash_between_a_commit_and_its_staging_delete_leaves_nothing_staged() {
    let baseline = static_env(&["S"]);
    let ctl = baseline.controller(&baseline.store).await;
    for _ in 0..10 {
        ctl.cycle().await.unwrap();
    }
    let writes = baseline.store.writes();
    let staging = staging_of("S");
    let mut seen = BTreeSet::new();
    let deletes: Vec<u64> = writes
        .iter()
        .enumerate()
        .filter(|(_, path)| path.starts_with(&staging) && !seen.insert((*path).clone()))
        .map(|(i, _)| i as u64 + 1)
        .collect();
    assert!(!deletes.is_empty(), "{writes:#?}");
    for n in deletes {
        let env = static_env(&["S"]);
        let failing = env.store.failing(n, false, true);
        let ctl = env.controller(&failing).await;
        while !failing.failed() {
            let _ = ctl.cycle().await;
        }
        let restarted = env.controller(&env.store.healthy()).await;
        for _ in 0..3 {
            restarted.cycle().await.unwrap();
        }
        assert_eq!(
            env.objects(&staging).await,
            Vec::new(),
            "killed at write {n}"
        );
    }
}

#[tokio::test]
async fn a_crash_mid_copy_of_a_table_later_dropped_from_the_plan_leaves_nothing_staged() {
    let baseline = static_env(&["A", "C"]);
    let ctl = baseline.controller(&baseline.store).await;
    for _ in 0..10 {
        ctl.cycle().await.unwrap();
    }
    let staging = staging_of("C");
    let first = baseline
        .store
        .writes()
        .iter()
        .position(|p| p.starts_with(&staging))
        .expect("C was staged") as u64
        + 2;
    let env = static_env(&["A", "C"]);
    let failing = env.store.failing(first, false, true);
    let ctl = env.controller(&failing).await;
    while !failing.failed() {
        let _ = ctl.cycle().await;
    }
    assert!(!env.objects(&staging).await.is_empty());
    let without_c = Env {
        sim: env.sim.clone(),
        store: env.store.clone(),
        names: vec!["A".into()],
        drop_row: env.drop_row.clone(),
    };
    let restarted = without_c.controller(&env.store.healthy()).await;
    for _ in 0..3 {
        restarted.cycle().await.unwrap();
    }
    assert_eq!(env.objects(&staging).await, Vec::new());
}

struct HeldOnTable {
    inner: FakeWriter,
    table: TableRef,
    gate: Gate,
}

impl SnapshotWriter for HeldOnTable {
    type Error = StoreError;

    async fn write(
        &self,
        staged: &StagedCopy,
        layout: &Layout,
        table: &TableRef,
    ) -> Result<Written, StoreError> {
        if *table == self.table {
            self.gate.pause().await;
        }
        self.inner.write(staged, layout, table).await
    }
}

#[tokio::test]
async fn a_copier_deposed_mid_round_leaves_the_next_table_to_the_new_holder() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let store = TestStore::new();
        let approved = || {
            BTreeMap::from([
                (table("A"), Layout::default()),
                (table("B"), Layout::default()),
            ])
        };
        let start = |tick, held: &str, gate: &Gate| {
            Controller::start(
                table("A").source,
                Config::new("1".into()),
                approved(),
                TimedScript {
                    store: store.clone(),
                    tick,
                },
                FileCatalog::new(store.clone()),
                store.clone(),
                HeldOnTable {
                    inner: FakeWriter {
                        store: store.clone(),
                        drop_row: Arc::default(),
                    },
                    table: table(held),
                    gate: gate.clone(),
                },
            )
        };

        let first_gate = Gate::default();
        let first = start(10, "A", &first_gate).await.unwrap();
        let first_task = tokio::spawn(async move { first.cycle().await });
        first_gate.entered.notified().await;

        let second_gate = Gate::default();
        let second = start(20, "B", &second_gate).await.unwrap();
        let second_task = tokio::spawn(async move { second.cycle().await });
        second_gate.entered.notified().await;

        let b_staging = ObjectPath(staging_of("B"));
        let staged = store.list(&b_staging).await.unwrap();
        assert_eq!(staged.len(), 2, "each round staged B before it wrote A");

        first_gate.resume.notify_one();
        first_task.await.unwrap().unwrap();
        let kept = store.list(&b_staging).await.unwrap();
        assert_eq!(kept.len(), 1);
        assert!(staged.contains(&kept[0]));

        second_gate.resume.notify_one();
        second_task.await.unwrap().unwrap();
        let b = FileCatalog::new(store.clone())
            .load(&table("B"))
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(b.copy.map(|c| c.read_at), Some(SourceInstant(21)));
        assert!(b.copying.is_none());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_unreadable_table_state_does_not_stop_the_sweep_or_the_rounds() {
    let baseline = static_env(&["A", "C"]);
    let ctl = baseline.controller(&baseline.store).await;
    for _ in 0..10 {
        ctl.cycle().await.unwrap();
    }
    let staging = staging_of("C");
    let first = baseline
        .store
        .writes()
        .iter()
        .position(|p| p.starts_with(&staging))
        .expect("C was staged") as u64
        + 2;
    let env = static_env(&["A", "C"]);
    let failing = env.store.failing(first, false, true);
    let ctl = env.controller(&failing).await;
    while !failing.failed() {
        let _ = ctl.cycle().await;
    }
    assert!(!env.objects(&staging).await.is_empty());
    env.store
        .healthy()
        .put(
            &ObjectPath("_superheavy/tables/0123456789abcdef0123456789abcdef.json".into()),
            b"{not json".to_vec(),
            PutMode::Create,
        )
        .await
        .unwrap();
    let restarted = env.controller(&env.store.healthy()).await;
    for _ in 0..50 {
        restarted.cycle().await.unwrap();
    }
    assert_eq!(env.objects(&staging).await, Vec::<ObjectPath>::new());
}
