//! Two controller processes, a deposed copier whose copy finishes late, a conditional publish
//! retried after it landed, copies slower than the poll interval, and tightened eligibility
//! rules. The commit log is the oracle, as in the schedules tests.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use superheavy_controller::{Config, Controller, ControllerError, Layout};
use superheavy_core::{
    CopyOutcome, ETag, FileCatalog, Object, ObjectPath, ObjectStore, Observed, Poll, PutMode,
    SourceAdapter, SourceInstant, StagedCopy, StoreError, TableRef,
};

use crate::sim::{CommitLog, Env, FakeWriter, Faults, SimAdapter, TestStore, table, version};

#[derive(Debug)]
struct Failed(String);

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failed {}

#[derive(Clone, Default)]
struct Gate {
    entered: Arc<AtomicBool>,
    release: Arc<AtomicBool>,
}

impl Gate {
    async fn entered(&self) {
        while !self.entered.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    }

    fn open(&self) {
        self.release.store(true, Ordering::SeqCst);
    }
}

enum Step {
    Fail,
    Gated {
        before: i64,
        read: i64,
        after: i64,
        gate: Gate,
    },
}

/// A source whose clock the test sets. Polls read the commit log at `now`. Copies follow the
/// scripted steps, then read at `now + 1` and take `copy_time`: they move the clock on, or
/// with `wait` they wait for the test to move it.
struct Scripted {
    env_log: Arc<crate::sim::Sim>,
    now: Arc<Mutex<i64>>,
    copy_time: i64,
    wait: bool,
    steps: Mutex<VecDeque<Step>>,
    store: TestStore,
    copies: Arc<AtomicU64>,
}

impl Scripted {
    fn new(env: &Env, now: &Arc<Mutex<i64>>, steps: Vec<Step>) -> Self {
        Self {
            env_log: env.sim.clone(),
            now: now.clone(),
            copy_time: 5,
            wait: false,
            steps: Mutex::new(steps.into()),
            store: env.store.clone(),
            copies: Arc::default(),
        }
    }

    fn log(&self) -> &CommitLog {
        &self.env_log.log
    }
}

fn name_of(table: &TableRef) -> &str {
    &table.path.last().unwrap().0
}

impl SourceAdapter for Scripted {
    type Error = Failed;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, Failed> {
        let at = *self.now.lock().unwrap();
        Ok(tables
            .iter()
            .map(|t| Poll {
                table: t.clone(),
                requested_at: SourceInstant(at),
                observed_at: SourceInstant(at),
                confirms: true,
                observed: match self.log().at(name_of(t), at) {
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
    ) -> Result<CopyOutcome, Failed> {
        self.copies.fetch_add(1, Ordering::SeqCst);
        let step = self.steps.lock().unwrap().pop_front();
        let (before, read, after) = match step {
            Some(Step::Fail) => return Err(Failed("copy failed".into())),
            Some(Step::Gated {
                before,
                read,
                after,
                gate,
            }) => {
                gate.entered.store(true, Ordering::SeqCst);
                while !gate.release.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
                (before, read, after)
            }
            None => {
                let before = *self.now.lock().unwrap();
                let read = before + 1;
                let after = read + self.copy_time;
                if !self.wait {
                    *self.now.lock().unwrap() = after + 1;
                }
                while *self.now.lock().unwrap() < after {
                    tokio::task::yield_now().await;
                }
                (before, read, after)
            }
        };
        let name = name_of(table);
        let (Some(b), Some(r), Some(a)) = (
            self.log().at(name, before).cloned(),
            self.log().at(name, read).cloned(),
            self.log().at(name, after).cloned(),
        ) else {
            return Err(Failed("missing".into()));
        };
        let file = ObjectPath(format!("{}part-0.json", staging.0));
        self.store
            .put(&file, serde_json::to_vec(&r.rows).unwrap(), PutMode::Create)
            .await
            .map_err(|e| Failed(e.to_string()))?;
        Ok(CopyOutcome::Staged(StagedCopy {
            read_at: SourceInstant(read),
            before: version(&b),
            before_at: SourceInstant(before),
            after: version(&a),
            after_at: SourceInstant(after),
            columns: Vec::new(),
            rows: r.rows.len() as u64,
            bytes: 8 * r.rows.len() as u64,
            files: vec![file],
        }))
    }
}

type ScriptedCtl = Controller<Scripted, FileCatalog<TestStore>, TestStore, FakeWriter>;

async fn scripted(env: &Env, adapter: Scripted, names: &[&str], config: Config) -> ScriptedCtl {
    Controller::start(
        table("x").source,
        config,
        names
            .iter()
            .map(|n| (table(n), Layout::default()))
            .collect(),
        adapter,
        FileCatalog::new(env.store.clone()),
        env.store.clone(),
        FakeWriter {
            store: env.store.clone(),
            drop_row: env.drop_row.clone(),
        },
    )
    .await
    .unwrap()
}

fn set(now: &Arc<Mutex<i64>>, t: i64) {
    *now.lock().unwrap() = t;
}

/// Controller A is deposed while its copy of T is in flight. Controller B polls during that
/// copy and sees T swapped away (a round trip a poll saw, which the design says makes the copy
/// unconfirmable), fails its own copy of T, and begins another copy in its next cycle. A's copy
/// then lands: its commit conflicts, reloads, and commits on B's copy-in-progress, so it is
/// recorded with a known version although it holds the swapped-in content. Every later poll
/// confirms it.
#[tokio::test]
async fn a_deposed_copier_never_commits_on_another_copiers_copy_in_progress() {
    let mut log = CommitLog::default();
    log.create(0, "T", vec![1], true);
    log.create(0, "U", vec![2], true);
    log.swap(100, "T", "U");
    log.swap(120, "T", "U");
    let env = Env::new(log, vec!["T".into()], 1, Faults::default());
    let now = Arc::new(Mutex::new(50));
    let gate = Gate::default();

    let a_adapter = Scripted::new(
        &env,
        &now,
        vec![Step::Gated {
            before: 90,
            read: 110,
            after: 130,
            gate: gate.clone(),
        }],
    );
    let a = scripted(&env, a_adapter, &["T"], Config::new("1".into())).await;

    let driver = async {
        gate.entered().await;
        let b_adapter = Scripted::new(&env, &now, vec![Step::Fail, Step::Fail]);
        let b = scripted(&env, b_adapter, &["T"], Config::new("1".into())).await;
        set(&now, 110);
        b.cycle().await.unwrap();
        set(&now, 140);
        b.cycle().await.unwrap();
        gate.open();
        b
    };
    let (a_result, b) = tokio::join!(a.cycle(), driver);
    a_result.unwrap();

    for t in [160, 180, 200] {
        set(&now, t);
        b.cycle().await.unwrap();
    }
    let state = env.state("T").await.unwrap();
    let copy = state.copy.as_ref().unwrap();
    eprintln!(
        "T at 200: copy read at {} with a known version: {}; needs a copy: {}; latest poll at {:?}",
        copy.read_at.0,
        copy.source_version.is_some(),
        state.needs_copy(),
        env.latest().await.map(|r| r.requested_at.0)
    );
    env.assert_claims_hold().await;
}

/// object_store 0.14 retries a conditional PUT on 5xx, 408 and 429 even though it is not
/// idempotent (client/retry.rs). When the first attempt landed, the retry fails its If-Match
/// and S3Store returns PreconditionFailed, which the catalog documents as possibly the
/// caller's own write. This store models that for one poll-record publish.
#[derive(Clone)]
struct RetriedPublish {
    inner: TestStore,
    publishes: Arc<AtomicU64>,
    retry_at: u64,
}

impl ObjectStore for RetriedPublish {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.inner.get(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        let is_publish =
            path.0.starts_with("_superheavy/polls/") && matches!(mode, PutMode::Update(_));
        let result = self.inner.put(path, bytes, mode).await;
        if is_publish && self.publishes.fetch_add(1, Ordering::SeqCst) + 1 == self.retry_at {
            result?;
            return Err(StoreError::PreconditionFailed(path.clone()));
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
async fn a_publish_retried_after_it_landed_does_not_stop_the_only_poller() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1], true);
    log.write(300, "A", vec![1, 2]);
    let env = Env::new(log, vec!["A".into()], 5, Faults::default());
    let store = RetriedPublish {
        inner: env.store.clone(),
        publishes: Arc::default(),
        retry_at: 3,
    };
    let ctl = Controller::start(
        table("x").source,
        Config::new("1".into()),
        [(table("A"), Layout::default())].into_iter().collect(),
        SimAdapter {
            sim: env.sim.clone(),
            store: env.store.clone(),
        },
        FileCatalog::new(store),
        env.store.clone(),
        FakeWriter {
            store: env.store.clone(),
            drop_row: env.drop_row.clone(),
        },
    )
    .await
    .unwrap();
    let mut results = Vec::new();
    while env.sim.now() <= 400 {
        let r = ctl.cycle().await;
        results.push(format!("{r:?}"));
        if matches!(r, Err(ControllerError::AnotherPoller)) && results.len() > 12 {
            break;
        }
    }
    let latest = env.latest().await.unwrap();
    eprintln!(
        "cycles: {results:?}\nlatest record at {} with sim now {}",
        latest.requested_at.0,
        env.sim.now()
    );
    assert!(
        !results.iter().any(|r| r.contains("AnotherPoller")),
        "the only poller deposed itself"
    );
    env.assert_converged().await;
}

/// Polls run every 20 units beside copies that take 600, so every table keeps getting newer
/// confirmed instants while the slow copy runs.
#[tokio::test]
async fn polls_continue_while_a_slow_copy_runs() {
    let mut log = CommitLog::default();
    log.create(0, "BIG", vec![1], true);
    log.create(0, "SMALL", vec![2], true);
    log.write(100, "BIG", vec![1, 1]);
    let env = Env::new(
        log,
        vec!["BIG".into(), "SMALL".into()],
        2,
        Faults::default(),
    );
    let now = Arc::new(Mutex::new(0));
    let mut adapter = Scripted::new(&env, &now, Vec::new());
    adapter.copy_time = 600;
    adapter.wait = true;
    let ctl = scripted(&env, adapter, &["BIG", "SMALL"], Config::new("1".into())).await;
    let polling_done = AtomicBool::new(false);
    let copying = async {
        while !polling_done.load(Ordering::SeqCst) {
            let _ = ctl.copy().await;
            tokio::task::yield_now().await;
        }
    };
    let polling = async {
        let mut published = Vec::new();
        while *now.lock().unwrap() < 4000 {
            *now.lock().unwrap() += 20;
            ctl.poll().await.unwrap();
            published.push(env.latest().await.unwrap().requested_at.0);
            env.assert_claims_hold().await;
            tokio::task::yield_now().await;
        }
        polling_done.store(true, Ordering::SeqCst);
        published
    };
    let ((), published) = tokio::join!(copying, polling);
    let gap = published.windows(2).map(|w| w[1] - w[0]).max().unwrap();
    assert_eq!(gap, 20, "no poll for {gap} units while a copy ran");
    env.assert_converged().await;
}

/// A table mirrored under rules "1" is judged ineligible by rules "2": the controller copies it
/// again under the new rules, records the verdict and withdraws the old copy.
#[tokio::test]
async fn new_rules_are_applied_to_tables_already_mirrored() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    let env = Env::new(log, vec!["A".into()], 4, Faults::default());
    let old = env.controller(&env.store).await;
    for _ in 0..3 {
        old.cycle().await.unwrap();
    }
    env.assert_converged().await;
    drop(old);
    env.sim.set_faults(Faults {
        misjudge: true,
        ..Faults::default()
    });
    let new = env
        .controller_with(
            &env.store,
            Config {
                rejudge_ineligible_after: Duration::from_nanos(500),
                ..Config::new("2".into())
            },
        )
        .await;
    let start = env.sim.now();
    while env.sim.now() < start + 2000 {
        new.cycle().await.unwrap();
    }
    let verdict = env
        .store
        .get(&ObjectPath(format!(
            "_superheavy/eligibility/{}.json",
            table("A").key()
        )))
        .await
        .unwrap();
    let verdict: serde_json::Value = serde_json::from_slice(&verdict.bytes).unwrap();
    assert_eq!(verdict["rules"], "2");
    assert!(
        !verdict["reasons"].as_array().unwrap().is_empty(),
        "rules 2 never refused A"
    );
    assert!(
        env.state("A").await.unwrap().copy.is_none(),
        "the copy rules 2 refuse is still served"
    );
}

/// TRUNCATE and DELETE of every row move the version, so the poll guard compares nothing and
/// stays quiet; the copies converge on the empty table and back.
#[tokio::test]
async fn deletes_and_truncates_keep_the_guard_quiet() {
    let mut log = CommitLog::default();
    log.create(0, "T", vec![1, 2, 3], true);
    log.write(100, "T", vec![]);
    log.write(200, "T", vec![]);
    log.write(300, "T", vec![4]);
    log.write(400, "T", vec![]);
    let env = Env::new(log, vec!["T".into()], 6, Faults::default());
    let ctl = env.controller(&env.store).await;
    while env.sim.now() <= 500 {
        ctl.cycle().await.unwrap();
        env.assert_claims_hold().await;
    }
    ctl.cycle().await.unwrap();
    env.assert_converged().await;
    assert_eq!(ctl.guard_events(), 0);
}
