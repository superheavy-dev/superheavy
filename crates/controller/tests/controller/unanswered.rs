use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use superheavy_controller::{Config, Controller, ControllerError, Layout};
use superheavy_core::{
    Catalog, CopyOutcome, FileCatalog, ObjectPath, ObjectStore, Observed, Poll, PutMode,
    SourceAdapter, SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef, Watermark,
};

use crate::sim::{FakeWriter, TestStore, table};

const LIMIT: Duration = Duration::from_nanos(100);

#[derive(Clone, Copy)]
enum Step {
    Answer { at: i64, version: u8 },
    Fail,
    Hang,
}

/// An adapter that answers each poll as the next step of its script says and copies the
/// version its last answered poll saw.
#[derive(Clone)]
struct Scripted {
    store: TestStore,
    steps: Arc<Mutex<VecDeque<Step>>>,
    last: Arc<Mutex<(i64, u8)>>,
    copies: Arc<AtomicUsize>,
    limit: Option<Duration>,
}

impl Scripted {
    fn new(store: &TestStore, limit: Option<Duration>) -> Self {
        Self {
            store: store.clone(),
            steps: Arc::default(),
            last: Arc::new(Mutex::new((0, 1))),
            copies: Arc::default(),
            limit,
        }
    }

    fn then(&self, step: Step) {
        self.steps.lock().unwrap().push_back(step);
    }

    fn copies(&self) -> usize {
        self.copies.load(Ordering::SeqCst)
    }
}

impl SourceAdapter for Scripted {
    type Error = StoreError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, StoreError> {
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("a scripted step");
        let (at, version) = match step {
            Step::Answer { at, version } => (at, version),
            Step::Fail => return Err(StoreError::Other("the poll failed".into())),
            Step::Hang => std::future::pending().await,
        };
        *self.last.lock().unwrap() = (at, version);
        Ok(tables
            .iter()
            .map(|t| Poll {
                lost_since: None,
                table: t.clone(),
                requested_at: SourceInstant(at),
                observed_at: SourceInstant(at),
                confirms: true,
                observed: Observed::Present {
                    version: SourceVersion::new(vec![version]),
                    rows: Some(3),
                },
            })
            .collect())
    }

    fn poll_statement_limit(&self) -> Option<Duration> {
        self.limit
    }

    async fn full_copy(
        &self,
        _: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, StoreError> {
        self.copies.fetch_add(1, Ordering::SeqCst);
        let (at, version) = *self.last.lock().unwrap();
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
            read_at: SourceInstant(at + 1),
            before: SourceVersion::new(vec![version]),
            before_at: SourceInstant(at + 1),
            after: SourceVersion::new(vec![version]),
            after_at: SourceInstant(at + 2),
            columns: Vec::new(),
            rows: 3,
            bytes: 24,
            files: vec![file],
        }))
    }
}

type Ctl = Controller<Scripted, FileCatalog<TestStore>, TestStore, FakeWriter>;

async fn controller(store: &TestStore, adapter: &Scripted) -> Ctl {
    let mut config = Config::new("1".into());
    config.poll_timeout = Duration::from_millis(50);
    Controller::start(
        table("A").source,
        config,
        BTreeMap::from([(table("A"), Layout::default())]),
        adapter.clone(),
        FileCatalog::new(store.clone()),
        store.clone(),
        FakeWriter {
            store: store.clone(),
            drop_row: Arc::new(AtomicBool::new(false)),
        },
    )
    .await
    .unwrap()
}

async fn answer(controller: &Ctl, adapter: &Scripted, at: i64, version: u8) {
    adapter.then(Step::Answer { at, version });
    controller.cycle().await.unwrap();
}

async fn equal_at(store: &TestStore) -> Vec<i64> {
    let reading = FileCatalog::new(store.healthy())
        .reading(&table("A"))
        .await
        .unwrap()
        .unwrap();
    match reading.watermark() {
        Watermark::Copied { equal_at, .. } => equal_at.into_iter().map(|t| t.0).collect(),
        other => panic!("{other:?}"),
    }
}

/// Copies A at version 1 read at 11, confirms it at 20, and then loses a poll as `lost` says.
async fn copied_then_lost(lost: Step, limit: Option<Duration>) -> (TestStore, Scripted, Ctl) {
    let store = TestStore::new();
    let adapter = Scripted::new(&store, limit);
    let controller = controller(&store, &adapter).await;
    answer(&controller, &adapter, 10, 1).await;
    answer(&controller, &adapter, 20, 1).await;
    assert_eq!(adapter.copies(), 1);
    assert_eq!(equal_at(&store).await, [11, 20]);
    adapter.then(lost);
    let error = controller.poll().await.unwrap_err();
    assert!(
        matches!(
            error,
            ControllerError::Poll(_) | ControllerError::PollTimedOut
        ),
        "{error}"
    );
    controller.copy().await.unwrap();
    (store, adapter, controller)
}

#[tokio::test]
async fn a_lost_poll_clears_without_a_copy_once_a_poll_reads_the_version_after_its_bound() {
    for lost in [Step::Fail, Step::Hang] {
        let (store, adapter, controller) = copied_then_lost(lost, Some(LIMIT)).await;
        assert_eq!(adapter.copies(), 1);
        assert_eq!(equal_at(&store).await, [11]);

        answer(&controller, &adapter, 30, 1).await;
        answer(&controller, &adapter, 100, 1).await;
        answer(&controller, &adapter, 130, 1).await;
        assert_eq!(adapter.copies(), 1);
        assert_eq!(equal_at(&store).await, [11]);

        answer(&controller, &adapter, 131, 1).await;
        assert_eq!(adapter.copies(), 1);
        assert_eq!(equal_at(&store).await, [11, 131]);
        answer(&controller, &adapter, 140, 1).await;
        assert_eq!(adapter.copies(), 1);
        assert_eq!(equal_at(&store).await, [11, 140]);
        let state = FileCatalog::new(store.healthy())
            .load(&table("A"))
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(state.changed_at, None);
        assert!(!state.needs_copy());
    }
}

#[tokio::test]
async fn a_poll_before_the_bound_of_a_lost_poll_claims_nothing_after_the_loss() {
    let (store, adapter, controller) = copied_then_lost(Step::Fail, Some(LIMIT)).await;
    answer(&controller, &adapter, 30, 1).await;
    for at in [40, 80, 120, 130] {
        answer(&controller, &adapter, at, 1).await;
        assert_eq!(equal_at(&store).await, [11], "{at}");
    }
    adapter.then(Step::Fail);
    controller.poll().await.unwrap_err();
    answer(&controller, &adapter, 135, 1).await;
    answer(&controller, &adapter, 200, 1).await;
    assert_eq!(
        equal_at(&store).await,
        [11],
        "a second loss needs a new bound"
    );
    answer(&controller, &adapter, 236, 1).await;
    assert_eq!(equal_at(&store).await, [11, 236]);
    assert_eq!(adapter.copies(), 1);
}

#[tokio::test]
async fn a_change_after_a_lost_poll_is_still_copied() {
    for at in [30, 140] {
        let (store, adapter, controller) = copied_then_lost(Step::Fail, Some(LIMIT)).await;
        if at > 30 {
            answer(&controller, &adapter, 30, 1).await;
        }
        assert_eq!(adapter.copies(), 1);
        answer(&controller, &adapter, at, 2).await;
        assert_eq!(adapter.copies(), 2, "{at}");
        answer(&controller, &adapter, at + 200, 2).await;
        assert_eq!(adapter.copies(), 2, "{at}");
        assert_eq!(equal_at(&store).await, [at + 1, at + 200], "{at}");
    }
}

#[tokio::test]
async fn without_a_statement_limit_a_lost_poll_is_copied_again() {
    let (store, adapter, controller) = copied_then_lost(Step::Fail, None).await;
    assert_eq!(adapter.copies(), 2);
    answer(&controller, &adapter, 30, 1).await;
    answer(&controller, &adapter, 1000, 1).await;
    assert_eq!(adapter.copies(), 2);
    assert_eq!(equal_at(&store).await, [21, 1000]);
}

#[tokio::test]
async fn a_restarted_controller_clears_the_polls_it_took_over_without_a_copy() {
    let store = TestStore::new();
    let adapter = Scripted::new(&store, Some(LIMIT));
    {
        let first = controller(&store, &adapter).await;
        answer(&first, &adapter, 10, 1).await;
        answer(&first, &adapter, 20, 1).await;
    }
    let second = controller(&store, &adapter).await;
    answer(&second, &adapter, 30, 1).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    answer(&second, &adapter, 40, 1).await;
    assert_eq!(equal_at(&store).await, [11]);
    answer(&second, &adapter, 50, 1).await;
    answer(&second, &adapter, 150, 1).await;
    assert_eq!(equal_at(&store).await, [11]);
    answer(&second, &adapter, 151, 1).await;
    assert_eq!(equal_at(&store).await, [11, 151]);
    assert_eq!(adapter.copies(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_deposed_poll_cannot_bound_a_newer_controllers_loss() {
    let limit = Duration::from_millis(100);
    let ms = |millis: i64| millis * 1_000_000;
    let (store, old_adapter, old) = copied_then_lost(Step::Fail, Some(limit)).await;
    old_adapter.then(Step::Answer {
        at: ms(30),
        version: 1,
    });
    let (entered, release) = store.block_next_table_load();
    let (deposed, (new, new_adapter)) = tokio::join!(old.poll(), async {
        entered.await.unwrap();
        let new_store = store.healthy();
        let adapter = Scripted::new(&new_store, Some(limit));
        let new = controller(&new_store, &adapter).await;
        answer(&new, &adapter, ms(80), 1).await;
        tokio::time::advance(Duration::from_millis(51)).await;
        answer(&new, &adapter, ms(140), 1).await;
        adapter.then(Step::Fail);
        assert!(matches!(new.poll().await, Err(ControllerError::Poll(_))));
        release.send(()).unwrap();
        (new, adapter)
    });
    assert!(
        matches!(deposed, Err(ControllerError::AnotherPoller)),
        "{deposed:?}"
    );

    answer(&new, &new_adapter, ms(150), 1).await;
    answer(&new, &new_adapter, ms(151), 1).await;
    let claimed = equal_at(&store).await;
    assert!(
        claimed == [11] || new_adapter.copies() > 0,
        "past the old poll's bound (130 ms) and before the newer loss's bound (250 ms), only a new copy can be claimed: {claimed:?}"
    );
    answer(&new, &new_adapter, ms(251), 1).await;
    assert!(equal_at(&store).await.contains(&ms(251)));
}

#[tokio::test(start_paused = true)]
async fn a_delayed_loss_write_from_a_deposed_controller_does_not_strand_freshness() {
    let limit = Duration::from_millis(100);
    let ms = |millis: i64| millis * 1_000_000;
    let store = TestStore::new();
    let old_adapter = Scripted::new(&store, Some(limit));
    let old = controller(&store, &old_adapter).await;
    answer(&old, &old_adapter, 10, 1).await;
    answer(&old, &old_adapter, 20, 1).await;
    assert_eq!(equal_at(&store).await, [11, 20]);

    old_adapter.then(Step::Fail);
    let (entered, release) = store.block_next_table_load();
    let (deposed, (new, new_adapter)) = tokio::join!(old.poll(), async {
        entered.await.unwrap();
        let new_store = store.healthy();
        let adapter = Scripted::new(&new_store, Some(limit));
        let new = controller(&new_store, &adapter).await;
        answer(&new, &adapter, ms(80), 1).await;
        tokio::time::advance(Duration::from_millis(51)).await;
        answer(&new, &adapter, ms(140), 1).await;
        assert_eq!(equal_at(&new_store).await, [11]);
        release.send(()).unwrap();
        (new, adapter)
    });
    assert!(
        matches!(
            deposed,
            Err(ControllerError::Poll(_) | ControllerError::AnotherPoller)
        ),
        "{deposed:?}"
    );
    assert!(matches!(
        old.poll().await,
        Err(ControllerError::AnotherPoller)
    ));

    answer(&new, &new_adapter, ms(150), 1).await;
    answer(&new, &new_adapter, ms(251), 1).await;
    answer(&new, &new_adapter, ms(500), 1).await;
    let claimed = equal_at(&store).await;
    let (state, _) = FileCatalog::new(store.healthy())
        .load(&table("A"))
        .await
        .unwrap()
        .unwrap();
    assert!(
        claimed.contains(&ms(500)),
        "expected a confirmation after recovery, got {claimed:?}; needs_copy: {}; unanswered: {:?}; recopies: {}",
        state.needs_copy(),
        state.unanswered,
        new_adapter.copies()
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_loss_from_a_deposed_controller_after_the_new_bound_does_not_strand_the_table() {
    let limit = Duration::from_millis(100);
    let ms = |millis: i64| millis * 1_000_000;
    let store = TestStore::new();
    let old_adapter = Scripted::new(&store, Some(limit));
    let old = controller(&store, &old_adapter).await;
    answer(&old, &old_adapter, 10, 1).await;
    answer(&old, &old_adapter, 20, 1).await;
    assert_eq!(equal_at(&store).await, [11, 20]);
    old_adapter.then(Step::Fail);
    let (entered, release) = store.block_next_table_load();
    let (_, (new, new_adapter)) = tokio::join!(old.poll(), async {
        entered.await.unwrap();
        let new_store = store.healthy();
        let adapter = Scripted::new(&new_store, Some(limit));
        let new = controller(&new_store, &adapter).await;
        answer(&new, &adapter, ms(30), 1).await;
        tokio::time::advance(Duration::from_millis(51)).await;
        answer(&new, &adapter, ms(40), 1).await;
        answer(&new, &adapter, ms(50), 1).await;
        release.send(()).unwrap();
        (new, adapter)
    });
    for at in [151, 300, 1_000, 5_000, 60_000] {
        answer(&new, &new_adapter, ms(at), 1).await;
    }
    let s = FileCatalog::new(store.healthy())
        .load(&table("A"))
        .await
        .unwrap()
        .unwrap()
        .0;
    let claimed = equal_at(&store).await;
    assert!(
        claimed.contains(&ms(60_000)) || s.needs_copy(),
        "the table is neither confirmed nor copied again: {claimed:?} {:?}",
        s.unanswered
    );
}

#[tokio::test(start_paused = true)]
async fn a_delayed_deposed_loss_after_the_successor_cleared_does_not_strand_the_table() {
    let limit = Duration::from_millis(100);
    let ms = |millis: i64| millis * 1_000_000;
    let store = TestStore::new();
    let old_adapter = Scripted::new(&store, Some(limit));
    let old = controller(&store, &old_adapter).await;
    answer(&old, &old_adapter, 10, 1).await;
    answer(&old, &old_adapter, 20, 1).await;
    assert_eq!(equal_at(&store).await, [11, 20]);

    old_adapter.then(Step::Fail);
    let (entered, release) = store.block_next_table_load();
    let (deposed, (new, new_adapter)) = tokio::join!(old.poll(), async {
        entered.await.unwrap();
        let new_store = store.healthy();
        let adapter = Scripted::new(&new_store, Some(limit));
        let new = controller(&new_store, &adapter).await;
        answer(&new, &adapter, ms(80), 1).await;
        tokio::time::advance(Duration::from_millis(51)).await;
        answer(&new, &adapter, ms(140), 1).await;
        answer(&new, &adapter, ms(150), 1).await;
        answer(&new, &adapter, ms(251), 1).await;
        assert!(equal_at(&new_store).await.contains(&ms(251)));
        let (state, _) = FileCatalog::new(new_store)
            .load(&table("A"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.unanswered, None);
        assert_eq!(state.changed_at, None);
        release.send(()).unwrap();
        (new, adapter)
    });
    assert!(matches!(
        deposed,
        Err(ControllerError::Poll(_) | ControllerError::AnotherPoller)
    ));
    assert!(matches!(
        old.poll().await,
        Err(ControllerError::AnotherPoller)
    ));

    for at in [500, 1_000, 60_000] {
        answer(&new, &new_adapter, ms(at), 1).await;
    }
    let claimed = equal_at(&store).await;
    let (state, _) = FileCatalog::new(store.healthy())
        .load(&table("A"))
        .await
        .unwrap()
        .unwrap();
    assert!(
        claimed.contains(&ms(60_000)),
        "expected eventual confirmation after the successor had already recovered: {claimed:?}; needs_copy: {}; unanswered: {:?}; recopies: {}",
        state.needs_copy(),
        state.unanswered,
        new_adapter.copies()
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_loss_from_a_deposed_controller_after_the_new_clear_does_not_strand_the_table() {
    let limit = Duration::from_millis(100);
    let ms = |millis: i64| millis * 1_000_000;
    let store = TestStore::new();
    let old_adapter = Scripted::new(&store, Some(limit));
    let old = controller(&store, &old_adapter).await;
    answer(&old, &old_adapter, 10, 1).await;
    answer(&old, &old_adapter, 20, 1).await;
    assert_eq!(equal_at(&store).await, [11, 20]);
    old_adapter.then(Step::Fail);
    let (entered, release) = store.block_next_table_load();
    let (_, (new, new_adapter)) = tokio::join!(old.poll(), async {
        entered.await.unwrap();
        let new_store = store.healthy();
        let adapter = Scripted::new(&new_store, Some(limit));
        let new = controller(&new_store, &adapter).await;
        answer(&new, &adapter, ms(30), 1).await;
        tokio::time::advance(Duration::from_millis(51)).await;
        answer(&new, &adapter, ms(40), 1).await;
        answer(&new, &adapter, ms(50), 1).await;
        answer(&new, &adapter, ms(151), 1).await;
        assert_eq!(
            equal_at(&store).await,
            [11, ms(151)],
            "the new controller cleared its loss"
        );
        release.send(()).unwrap();
        (new, adapter)
    });
    for at in [151, 300, 1_000, 5_000, 60_000] {
        answer(&new, &new_adapter, ms(at), 1).await;
    }
    let s = FileCatalog::new(store.healthy())
        .load(&table("A"))
        .await
        .unwrap()
        .unwrap()
        .0;
    let claimed = equal_at(&store).await;
    assert!(
        claimed.contains(&ms(60_000)) || s.needs_copy(),
        "the table is neither confirmed nor copied again: {claimed:?} {:?}",
        s.unanswered
    );
}
