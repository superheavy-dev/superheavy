//! The controller's host clock is off from the source's clock by five minutes either way. The
//! source's instants start from the host's wall clock plus the skew, and the controller runs
//! on its own interval timer. Every instant the controller compares or claims must come from
//! the source, so its claims hold, its polls keep their interval and its re-judgement of an
//! ineligible table keeps its period whichever way the host clock is off.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use superheavy_controller::{Config, Controller, CopyRecord, CopyResult, Layout};
use superheavy_core::{
    CopyOutcome, FileCatalog, Ident, Ineligible, ObjectPath, ObjectStore, Observed, Poll, PutMode,
    SourceAdapter, SourceInstant, StagedCopy, TableRef, Watermark,
};

use crate::sim::{CommitLog, Env, FakeWriter, Faults, Sim, SimError, TestStore, table, version};

const SECOND: i64 = 1_000_000_000;
const INTERVAL: Duration = Duration::from_secs(20);
const COPY_TAKES: Duration = Duration::from_secs(30);
const REJUDGE_AFTER: Duration = Duration::from_secs(60);
const RUN: i64 = 600;

/// The source's clock: the host's wall clock at the start, plus the skew, plus the time the
/// runtime's timer has advanced since.
#[derive(Clone)]
struct SourceClock {
    origin: i64,
    started: tokio::time::Instant,
}

impl SourceClock {
    fn now(&self) -> i64 {
        self.origin + i64::try_from(self.started.elapsed().as_nanos()).unwrap()
    }
}

struct SkewedSource {
    sim: Arc<Sim>,
    clock: SourceClock,
    store: TestStore,
    polled_at: Arc<Mutex<Vec<i64>>>,
}

fn name_of(table: &TableRef) -> &str {
    &table.path.last().unwrap().0
}

impl SourceAdapter for SkewedSource {
    type Error = SimError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, SimError> {
        let at = self.clock.now();
        self.polled_at.lock().unwrap().push(at);
        Ok(tables
            .iter()
            .map(|t| Poll {
                table: t.clone(),
                requested_at: SourceInstant(at),
                observed_at: SourceInstant(at),
                confirms: true,
                observed: match self.sim.log.at(name_of(t), at) {
                    Some(snap) => Observed::Present {
                        version: version(snap),
                        rows: snap.rows.len() as u64,
                    },
                    None => Observed::Missing,
                },
            })
            .collect())
    }

    async fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SimError> {
        let read_at = self.clock.now();
        let missing = || SimError("missing".into());
        let before = self
            .sim
            .log
            .at(name_of(table), read_at)
            .ok_or_else(missing)?
            .clone();
        if !before.eligible {
            return Ok(CopyOutcome::Ineligible {
                version: version(&before),
                reasons: vec![Ineligible::UnsupportedType {
                    column: Ident("G".into()),
                    source_type: "GEOGRAPHY".into(),
                }],
            });
        }
        let file = ObjectPath(format!("{}part-0.json", staging.0));
        self.store
            .put(
                &file,
                serde_json::to_vec(&before.rows).unwrap(),
                PutMode::Create,
            )
            .await
            .map_err(|e| SimError(e.to_string()))?;
        tokio::time::sleep(COPY_TAKES).await;
        let after_requested_at = self.clock.now();
        let after = self
            .sim
            .log
            .at(name_of(table), after_requested_at)
            .ok_or_else(missing)?;
        Ok(CopyOutcome::Staged(StagedCopy {
            read_at: SourceInstant(read_at),
            before: version(&before),
            before_at: SourceInstant(read_at),
            after: version(after),
            after_at: SourceInstant(after_requested_at),
            columns: Vec::new(),
            rows: before.rows.len() as u64,
            bytes: 8 * before.rows.len() as u64,
            files: vec![file],
        }))
    }
}

async fn records(env: &Env, name: &str) -> Vec<CopyRecord> {
    let mut records = Vec::new();
    for path in env
        .objects(&format!("_superheavy/copies/{}/", table(name).key()))
        .await
    {
        let object = env.store.healthy().get(&path).await.unwrap();
        records.push(serde_json::from_slice(&object.bytes).unwrap());
    }
    records
}

async fn run_with_host_skew(host_ahead_by: i64) {
    let host = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let origin = host - host_ahead_by * SECOND;
    let clock = SourceClock {
        origin,
        started: tokio::time::Instant::now(),
    };
    let mut log = CommitLog::default();
    log.create(origin, "A", vec![1], true);
    log.create(origin, "B", vec![2], false);
    for (n, at) in (45..RUN - 60).step_by(45).enumerate() {
        log.write(origin + at * SECOND, "A", vec![1; n + 2]);
    }
    let env = Env::new(log, vec!["A".into(), "B".into()], 1, Faults::default());
    let polled_at = Arc::new(Mutex::new(Vec::new()));
    let ctl = Controller::start(
        table("A").source,
        Config {
            rejudge_ineligible_after: REJUDGE_AFTER,
            ..Config::new("1".into())
        },
        [
            (table("A"), Layout::default()),
            (table("B"), Layout::default()),
        ]
        .into_iter()
        .collect(),
        SkewedSource {
            sim: env.sim.clone(),
            clock: clock.clone(),
            store: env.store.clone(),
            polled_at: polled_at.clone(),
        },
        FileCatalog::new(env.store.clone()),
        env.store.clone(),
        FakeWriter {
            store: env.store.clone(),
            drop_row: env.drop_row.clone(),
        },
    )
    .await
    .unwrap();

    let source_range = |at: i64| (origin..=clock.now()).contains(&at);
    let checks = async {
        for _ in 0..RUN / 20 {
            tokio::time::sleep(INTERVAL).await;
            env.assert_claims_hold().await;
            if let Some(Watermark::Copied { equal_at, .. }) = env.watermark("A").await {
                for at in equal_at {
                    assert!(source_range(at.0), "claimed {} off the source clock", at.0);
                }
            }
        }
    };
    tokio::select! {
        stopped = ctl.run(INTERVAL) => panic!("the controller stopped: {stopped}"),
        () = checks => {}
    }

    let polled_at = polled_at.lock().unwrap().clone();
    assert!(
        polled_at.len() as i64 >= RUN / 20 - 1,
        "{} polls",
        polled_at.len()
    );
    for gap in polled_at.windows(2).map(|w| w[1] - w[0]) {
        assert_eq!(gap, 20 * SECOND, "polls drifted off their interval");
    }
    let a = records(&env, "A").await;
    assert!(
        a.iter()
            .filter(|r| r.result == CopyResult::Committed)
            .count()
            >= 5,
        "copies stopped: {a:?}"
    );
    assert!(
        a.iter().flat_map(|r| r.read_at).all(source_range),
        "a copy read off the source clock"
    );
    let mut judged: Vec<i64> = Vec::new();
    for path in env
        .objects(&format!("_superheavy/copies/{}/", table("B").key()))
        .await
    {
        let object = env.store.healthy().get(&path).await.unwrap();
        let record: CopyRecord = serde_json::from_slice(&object.bytes).unwrap();
        assert_eq!(record.result, CopyResult::Ineligible);
        let name = path.0.rsplit('/').next().unwrap();
        judged.push(name.split('-').next().unwrap().parse().unwrap());
    }
    judged.sort();
    let period = i64::try_from(REJUDGE_AFTER.as_secs()).unwrap() * SECOND;
    let round = (INTERVAL + COPY_TAKES).as_secs() as i64 * SECOND;
    assert!(
        judged.iter().copied().all(source_range),
        "judged off the source clock: {judged:?}"
    );
    let first = judged.first().copied().unwrap() - origin;
    let last = clock.now() - judged.last().copied().unwrap();
    assert!(
        first <= round && last <= period + round,
        "judged at {judged:?}"
    );
    for gap in judged.windows(2).map(|w| w[1] - w[0]) {
        assert!(
            (period..=period + round).contains(&gap),
            "B judged again after {} s with a {} s re-judgement interval",
            gap / SECOND,
            period / SECOND
        );
    }
    let verdict = env
        .store
        .healthy()
        .get(&ObjectPath(format!(
            "_superheavy/eligibility/{}.json",
            table("B").key()
        )))
        .await
        .unwrap();
    let verdict: serde_json::Value = serde_json::from_slice(&verdict.bytes).unwrap();
    assert!(source_range(verdict["judged_at"].as_i64().unwrap()));
    env.assert_claims_hold().await;
}

#[tokio::test(start_paused = true)]
async fn a_host_clock_five_minutes_ahead_of_the_source_changes_nothing() {
    run_with_host_skew(300).await;
}

#[tokio::test(start_paused = true)]
async fn a_host_clock_five_minutes_behind_the_source_changes_nothing() {
    run_with_host_skew(-300).await;
}
