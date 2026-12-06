use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use superheavy_controller::{Config, Controller, Layout, SnapshotWriter, Written};
use superheavy_core::{
    Catalog, CopyOutcome, CopyOwner, FileCatalog, ObjectPath, ObjectStore, Observed, Poll, PutMode,
    SourceAdapter, SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef, Watermark,
};

use crate::sim::{FakeWriter, TestStore, table};

/// An adapter that finds the table lost since 15 from its third poll on and, as
/// [`Poll::lost_since`] requires, reports it on every poll until a copy begins after that.
struct LostFromThirdPoll {
    store: TestStore,
    tick: AtomicUsize,
    copied_after_loss: AtomicBool,
}

impl LostFromThirdPoll {
    fn lost(&self, tick: usize) -> bool {
        tick >= 2 && !self.copied_after_loss.load(Ordering::SeqCst)
    }
}

impl SourceAdapter for LostFromThirdPoll {
    type Error = StoreError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, StoreError> {
        let tick = self.tick.fetch_add(1, Ordering::SeqCst);
        let at = SourceInstant(10 + tick as i64 * 10);
        Ok(tables
            .iter()
            .map(|t| Poll {
                lost_since: self.lost(tick).then_some(SourceInstant(15)),
                table: t.clone(),
                requested_at: at,
                observed_at: at,
                confirms: true,
                observed: Observed::Present {
                    version: SourceVersion::new(vec![1]),
                    rows: Some(3),
                },
            })
            .collect())
    }

    async fn full_copy(
        &self,
        _: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, StoreError> {
        if self.lost(self.tick.load(Ordering::SeqCst)) {
            self.copied_after_loss.store(true, Ordering::SeqCst);
        }
        let file = ObjectPath(format!("{}source.json", staging.0));
        self.store
            .put(
                &file,
                serde_json::to_vec(&vec![1_i64, 2, 3]).unwrap(),
                PutMode::Create,
            )
            .await?;
        Ok(CopyOutcome::Staged(StagedCopy {
            equal_at_read: true,
            withheld: Default::default(),
            lost_since: None,
            read_at: SourceInstant(11),
            before: SourceVersion::new(vec![1]),
            before_at: SourceInstant(11),
            after: SourceVersion::new(vec![1]),
            after_at: SourceInstant(12),
            columns: Vec::new(),
            rows: 3,
            bytes: 24,
            files: vec![file],
        }))
    }
}

/// Copies A, confirms it at 20, then polls twice with the loss since 15. Returns how many
/// writes came before the first poll that carries the loss.
async fn run(store: &TestStore) -> usize {
    let controller = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([(table("A"), Layout::default())]),
        LostFromThirdPoll {
            store: store.clone(),
            tick: AtomicUsize::new(0),
            copied_after_loss: AtomicBool::new(false),
        },
        FileCatalog::new(store.clone()),
        store.clone(),
        FakeWriter {
            store: store.clone(),
            drop_row: Arc::new(AtomicBool::new(false)),
        },
    )
    .await
    .unwrap();
    controller.cycle().await.unwrap();
    controller.poll().await.unwrap();
    let before_loss = store.writes().len();
    let _ = controller.poll().await;
    let _ = controller.poll().await;
    before_loss
}

async fn equal_at(store: &TestStore) -> Vec<SourceInstant> {
    let catalog = FileCatalog::new(store.healthy());
    let reading = catalog.reading(&table("A")).await.unwrap().unwrap();
    assert!(reading.state().needs_copy());
    match reading.watermark() {
        Watermark::Copied { equal_at, .. } => equal_at.into_iter().collect(),
        other => panic!("{other:?}"),
    }
}

/// The poll that first carries the loss fails to store its state. The loss withdraws the
/// confirmation at 20, after 15, all the same.
#[tokio::test]
async fn a_failed_state_write_does_not_drop_a_loss_the_source_reported() {
    let healthy = TestStore::new();
    let before_loss = run(&healthy).await;
    assert_eq!(equal_at(&healthy).await, [SourceInstant(11)]);

    let failing = TestStore::new().failing(before_loss as u64 + 1, false, false);
    run(&failing).await;
    assert!(failing.failed());
    assert_eq!(equal_at(&failing).await, [SourceInstant(11)]);
}

#[derive(Clone, Copy, Debug)]
enum Ending {
    Committed,
    StagedGuard,
    WriterFailed,
    CommitGuard,
    Replaced,
}

/// Copies A at 11 and confirms it at 20. A poll at 30 sees another version, and the copy after
/// it stages with a loss since 15 that no poll carried, then ends as `ending` says. As
/// [`SourceAdapter::copy_ended`] requires, polls carry the loss once that copy ends uncommitted.
struct LossInCopy {
    store: TestStore,
    ending: Ending,
    polls: AtomicUsize,
    copies: AtomicUsize,
    ended: Arc<std::sync::Mutex<Vec<bool>>>,
}

impl SourceAdapter for LossInCopy {
    type Error = StoreError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, StoreError> {
        let tick = self.polls.fetch_add(1, Ordering::SeqCst);
        let at = SourceInstant(10 + tick as i64 * 10);
        Ok(tables
            .iter()
            .map(|t| Poll {
                lost_since: self
                    .ended
                    .lock()
                    .unwrap()
                    .contains(&false)
                    .then_some(SourceInstant(15)),
                table: t.clone(),
                requested_at: at,
                observed_at: at,
                confirms: true,
                observed: Observed::Present {
                    version: SourceVersion::new(vec![u8::from(tick >= 2) + 1]),
                    rows: Some(3),
                },
            })
            .collect())
    }

    async fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, StoreError> {
        let second = self.copies.fetch_add(1, Ordering::SeqCst) > 0;
        if second && matches!(self.ending, Ending::Replaced) {
            let catalog = FileCatalog::new(self.store.clone());
            let (mut state, token) = catalog.load(table).await.unwrap().unwrap();
            state.begin_copy(SourceInstant(0));
            if let Some(copying) = &mut state.copying {
                copying.owner = Some(CopyOwner {
                    attempt: "another attempt".into(),
                    publisher: "another poller".into(),
                });
            }
            catalog.commit(&state, Some(&token)).await.unwrap();
        }
        let file = ObjectPath(format!("{}source.json", staging.0));
        self.store
            .put(
                &file,
                serde_json::to_vec(&vec![1_i64, 2, 3]).unwrap(),
                PutMode::Create,
            )
            .await?;
        let version = SourceVersion::new(vec![u8::from(second) + 1]);
        let at = if second { 31 } else { 11 };
        Ok(CopyOutcome::Staged(StagedCopy {
            equal_at_read: true,
            withheld: Default::default(),
            lost_since: second.then_some(SourceInstant(15)),
            read_at: SourceInstant(at),
            before: version.clone(),
            before_at: SourceInstant(at),
            after: version,
            after_at: SourceInstant(at + 1),
            columns: Vec::new(),
            rows: if second && matches!(self.ending, Ending::StagedGuard) {
                4
            } else {
                3
            },
            bytes: 24,
            files: if second && matches!(self.ending, Ending::WriterFailed) {
                vec![ObjectPath(format!("{}missing.json", staging.0))]
            } else {
                vec![file]
            },
        }))
    }

    fn copy_ended(&self, _: &TableRef, committed: bool) {
        self.ended.lock().unwrap().push(committed);
    }
}

#[tokio::test]
async fn a_loss_a_staged_copy_carries_withdraws_confirmations_however_the_copy_ends() {
    for ending in [
        Ending::Committed,
        Ending::StagedGuard,
        Ending::WriterFailed,
        Ending::CommitGuard,
    ] {
        let store = TestStore::new();
        let drop_row = Arc::new(AtomicBool::new(false));
        let ended = Arc::new(std::sync::Mutex::new(Vec::new()));
        let controller = Controller::start(
            table("A").source,
            Config::new("1".into()),
            BTreeMap::from([(table("A"), Layout::default())]),
            LossInCopy {
                store: store.clone(),
                ending,
                polls: AtomicUsize::new(0),
                copies: AtomicUsize::new(0),
                ended: ended.clone(),
            },
            FileCatalog::new(store.clone()),
            store.clone(),
            FakeWriter {
                store: store.clone(),
                drop_row: drop_row.clone(),
            },
        )
        .await
        .unwrap();
        controller.cycle().await.unwrap();
        controller.poll().await.unwrap();
        drop_row.store(matches!(ending, Ending::CommitGuard), Ordering::SeqCst);
        let _ = controller.cycle().await;
        controller.poll().await.unwrap();
        let ended = ended.lock().unwrap().clone();
        assert_eq!(
            ended,
            [true, matches!(ending, Ending::Committed)],
            "{ending:?}"
        );
        let catalog = FileCatalog::new(store.healthy());
        let reading = catalog.reading(&table("A")).await.unwrap().unwrap();
        match reading.watermark() {
            Watermark::Copied { equal_at, .. } => assert!(
                !equal_at.contains(&SourceInstant(20)),
                "{ending:?}: the read at 20, after the loss at 15, still confirms: {equal_at:?}"
            ),
            other => panic!("{ending:?}: {other:?}"),
        }
    }
}

/// A writer that never returns once `stuck` is set.
struct Sticks {
    inner: FakeWriter,
    stuck: Arc<AtomicBool>,
}

impl SnapshotWriter for Sticks {
    type Error = StoreError;

    async fn write(
        &self,
        staged: &StagedCopy,
        layout: &Layout,
        table: &TableRef,
    ) -> Result<Written, StoreError> {
        if self.stuck.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.write(staged, layout, table).await
    }
}

/// The second copy stages with the loss, and its attempt is abandoned while the writer runs.
#[tokio::test]
async fn an_abandoned_copy_attempt_returns_its_loss_to_the_polls() {
    let store = TestStore::new();
    let stuck = Arc::new(AtomicBool::new(false));
    let ended = Arc::new(std::sync::Mutex::new(Vec::new()));
    let controller = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([(table("A"), Layout::default())]),
        LossInCopy {
            store: store.clone(),
            ending: Ending::Committed,
            polls: AtomicUsize::new(0),
            copies: AtomicUsize::new(0),
            ended: ended.clone(),
        },
        FileCatalog::new(store.clone()),
        store.clone(),
        Sticks {
            inner: FakeWriter {
                store: store.clone(),
                drop_row: Arc::new(AtomicBool::new(false)),
            },
            stuck: stuck.clone(),
        },
    )
    .await
    .unwrap();
    controller.cycle().await.unwrap();
    controller.poll().await.unwrap();
    stuck.store(true, Ordering::SeqCst);
    let abandoned =
        tokio::time::timeout(std::time::Duration::from_millis(200), controller.cycle()).await;
    assert!(abandoned.is_err(), "the writer never returns");
    assert_eq!(*ended.lock().unwrap(), [true, false]);
    controller.poll().await.unwrap();
    let catalog = FileCatalog::new(store.healthy());
    let reading = catalog.reading(&table("A")).await.unwrap().unwrap();
    match reading.watermark() {
        Watermark::Copied { equal_at, .. } => {
            assert!(!equal_at.contains(&SourceInstant(20)), "{equal_at:?}")
        }
        other => panic!("{other:?}"),
    }
}

/// What a reader sees once the second copy has staged with the loss since 15 and its attempt
/// ended as `ending` says, before any poll after it: with `stuck`, while its writer never
/// returns; with [`Ending::Replaced`], after another attempt took the table over during the copy.
async fn equal_at_after_the_second_copy(ending: Ending, stuck: bool) -> Vec<SourceInstant> {
    let store = TestStore::new();
    let sticks = Arc::new(AtomicBool::new(false));
    let controller = Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([(table("A"), Layout::default())]),
        LossInCopy {
            store: store.clone(),
            ending,
            polls: AtomicUsize::new(0),
            copies: AtomicUsize::new(0),
            ended: Arc::default(),
        },
        FileCatalog::new(store.clone()),
        store.clone(),
        Sticks {
            inner: FakeWriter {
                store: store.clone(),
                drop_row: Arc::new(AtomicBool::new(false)),
            },
            stuck: sticks.clone(),
        },
    )
    .await
    .unwrap();
    controller.cycle().await.unwrap();
    controller.poll().await.unwrap();
    sticks.store(stuck, Ordering::SeqCst);
    let second =
        tokio::time::timeout(std::time::Duration::from_millis(200), controller.cycle()).await;
    assert_eq!(second.is_err(), stuck, "{ending:?}");
    let catalog = FileCatalog::new(store.healthy());
    let reading = catalog.reading(&table("A")).await.unwrap().unwrap();
    match reading.watermark() {
        Watermark::Copied { equal_at, .. } => equal_at.into_iter().collect(),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn the_loss_is_in_the_state_while_the_staged_copy_is_being_written() {
    assert_eq!(
        equal_at_after_the_second_copy(Ending::Committed, true).await,
        [SourceInstant(11)]
    );
}

#[tokio::test]
async fn a_copy_whose_attempt_was_replaced_still_stores_its_loss() {
    assert_eq!(
        equal_at_after_the_second_copy(Ending::Replaced, false).await,
        [SourceInstant(11)]
    );
}
