use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use superheavy_controller::{Config, Controller, Layout};
use superheavy_core::{
    Catalog, CopyOutcome, FileCatalog, ObjectPath, ObjectStore, Observed, Poll, PutMode,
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
                    rows: 3,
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
