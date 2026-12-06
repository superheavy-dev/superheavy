use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};

use superheavy_controller::{Config, Controller, CopyRecord, CopyResult, Layout};
use superheavy_core::{
    CopyOutcome, FileCatalog, ObjectPath, ObjectStore, Observed, Poll, PutMode, SourceAdapter,
    SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef,
};

use crate::sim::{CommitLog, Env, FakeWriter, Faults, TestStore, table};

struct Changing {
    store: TestStore,
    now: AtomicI64,
}

impl SourceAdapter for Changing {
    type Error = StoreError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, StoreError> {
        let at = self.now.fetch_add(10, Ordering::SeqCst);
        let rows = if at < 12 { 2 } else { 3 };
        Ok(tables
            .iter()
            .map(|t| Poll {
                lost_since: None,
                table: t.clone(),
                requested_at: SourceInstant(at),
                observed_at: SourceInstant(at),
                confirms: true,
                observed: Observed::Present {
                    version: SourceVersion::new(vec![rows]),
                    rows: Some(rows.into()),
                },
            })
            .collect())
    }

    async fn full_copy(
        &self,
        _: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, StoreError> {
        let file = ObjectPath(format!("{}copy.json", staging.0));
        self.store
            .put(&file, b"[1,2,3]".to_vec(), PutMode::Create)
            .await?;
        Ok(CopyOutcome::Staged(StagedCopy {
            equal_at_read: true,
            withheld: Default::default(),
            lost_since: None,
            read_at: SourceInstant(13),
            before: SourceVersion::new(vec![2]),
            before_at: SourceInstant(11),
            after: SourceVersion::new(vec![3]),
            after_at: SourceInstant(14),
            columns: Vec::new(),
            rows: 3,
            bytes: 24,
            files: vec![file],
        }))
    }
}

async fn controller(
    store: &TestStore,
) -> Controller<Changing, FileCatalog<TestStore>, TestStore, FakeWriter> {
    Controller::start(
        table("A").source,
        Config::new("1".into()),
        BTreeMap::from([(table("A"), Layout::default())]),
        Changing {
            store: store.clone(),
            now: AtomicI64::new(10),
        },
        FileCatalog::new(store.clone()),
        store.clone(),
        FakeWriter {
            store: store.clone(),
            drop_row: Default::default(),
        },
    )
    .await
    .unwrap()
}

fn scenario() -> Env {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    Env::new(log, vec!["A".into()], 4, Faults::default())
}

#[tokio::test]
async fn no_guard_fire_if_a_correct_fixed_read_follows_a_dml_commit() {
    let env = scenario();
    let ctl = controller(&env.store).await;
    ctl.cycle().await.unwrap();
    assert_eq!(
        ctl.guard_events(),
        0,
        "the staged guard compared 3 at read_at=13 with 2 from the old opening version"
    );
    let snapshot = env.state("A").await.unwrap().copy.unwrap();
    assert_eq!(snapshot.read_at, SourceInstant(13));
    assert_eq!(snapshot.rows, 3);
    assert!(snapshot.source_version.is_none());
}

#[tokio::test]
async fn a_crash_between_withdrawal_and_verdict_does_not_leave_an_ineligible_copy() {
    async fn initial() -> Env {
        let env = scenario();
        env.controller(&env.store).await.cycle().await.unwrap();
        assert!(env.state("A").await.unwrap().copy.is_some());
        env.sim.set_faults(Faults {
            misjudge: true,
            ..Faults::default()
        });
        env
    }
    let config = Config::new("2".into());
    let baseline = initial().await;
    let traced = baseline.store.healthy();
    baseline
        .controller_with(&traced, config.clone())
        .await
        .cycle()
        .await
        .unwrap();
    assert!(baseline.state("A").await.unwrap().copy.is_none());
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

    let env = initial().await;
    let crashed = env.store.failing(refusal as u64, false, true);
    assert!(
        env.controller_with(&crashed, config.clone())
            .await
            .cycle()
            .await
            .is_err()
    );
    assert!(crashed.failed());
    let restarted = env.controller_with(&env.store.healthy(), config).await;
    for _ in 0..3 {
        restarted.cycle().await.unwrap();
    }
    assert!(
        env.state("A").await.unwrap().copy.is_none(),
        "the new rules persistently refuse A, but its old snapshot is still currently confirmed"
    );
}

#[tokio::test]
async fn recovery_does_not_demote_a_finalized_cost_record_after_withdrawal() {
    let baseline = scenario();
    baseline
        .controller(&baseline.store)
        .await
        .cycle()
        .await
        .unwrap();
    let writes = baseline.store.writes();
    let n = writes
        .iter()
        .rposition(|p| p.starts_with("_superheavy/pending-copies/"))
        .unwrap()
        + 1;
    assert_eq!(
        writes
            .iter()
            .filter(|p| p.starts_with("_superheavy/pending-copies/"))
            .count(),
        2
    );
    let env = scenario();
    let crashed = env.store.failing(n as u64, false, true);
    assert!(env.controller(&crashed).await.cycle().await.is_err());
    let record_path = env.objects("_superheavy/copies/").await.pop().unwrap();
    let get_record = async || -> CopyRecord {
        serde_json::from_slice(&env.store.get(&record_path).await.unwrap().bytes).unwrap()
    };
    assert_eq!(get_record().await.result, CopyResult::Committed);
    env.sim.set_faults(Faults {
        miscount: true,
        ..Faults::default()
    });
    env.controller(&env.store.healthy())
        .await
        .cycle()
        .await
        .unwrap();
    assert!(
        env.state("A").await.unwrap().copy.is_none(),
        "the poll guard should have withdrawn the original snapshot"
    );
    assert_eq!(
        get_record().await.result,
        CopyResult::Committed,
        "recovery overwrote an already finalized cost record"
    );
}

#[tokio::test]
async fn an_abandoned_claim_does_not_depose_the_only_live_poller() {
    let store = TestStore::new();
    let failing = store.failing(2, false, true);
    let dead = controller(&failing).await;
    let live = controller(&store).await;
    assert!(dead.poll().await.is_err());
    assert_eq!(failing.writes().len(), 2);
    assert!(failing.writes()[1].starts_with("_superheavy/polls/"));
    assert!(
        store
            .list(&ObjectPath("_superheavy/polls/".into()))
            .await
            .unwrap()
            .is_empty()
    );
    let _ = live.poll().await;
    assert!(
        live.poll().await.is_ok(),
        "the surviving poller must be able to publish at the next source tick"
    );
}
