//! One controller polling beside its own copy. A poll sent while a copy runs sees
//! the table swapped away; its answer arrives after the copy committed.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use superheavy_controller::{Config, Controller, Layout};
use superheavy_core::{
    CopyOutcome, FileCatalog, ObjectPath, ObjectStore, Observed, Poll, PutMode, SourceAdapter,
    SourceInstant, StagedCopy, TableRef,
};

use crate::sim::{CommitLog, Env, FakeWriter, Faults, Sim, TestStore, table, version};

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

    async fn pass(&self) {
        self.entered.store(true, Ordering::SeqCst);
        while !self.release.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    }

    fn open(&self) {
        self.release.store(true, Ordering::SeqCst);
    }
}

/// A scripted copy's before, read and after instants, and the gate it may wait at.
type CopyStep = (i64, i64, i64, Option<Gate>);

/// Polls read the log at the scripted instant, or at `now`, and may wait at a gate before
/// they answer. Copies read before, at and after scripted instants and may wait at a gate.
struct Gated {
    sim: Arc<Sim>,
    now: Arc<Mutex<i64>>,
    polls: Mutex<VecDeque<(i64, Option<Gate>)>>,
    copies: Mutex<VecDeque<CopyStep>>,
    store: TestStore,
}

fn name_of(table: &TableRef) -> &str {
    &table.path.last().unwrap().0
}

impl SourceAdapter for Gated {
    type Error = Failed;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, Failed> {
        let step = self.polls.lock().unwrap().pop_front();
        let (at, gate) = step.unwrap_or((*self.now.lock().unwrap(), None));
        let polls = tables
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
            .collect();
        if let Some(gate) = gate {
            gate.pass().await;
        }
        Ok(polls)
    }

    async fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, Failed> {
        let step = self.copies.lock().unwrap().pop_front();
        let (before, read, after, gate) = step.unwrap_or_else(|| {
            let now = *self.now.lock().unwrap();
            (now, now + 1, now + 2, None)
        });
        if let Some(gate) = gate {
            gate.pass().await;
        }
        let name = name_of(table);
        let (Some(b), Some(r), Some(a)) = (
            self.sim.log.at(name, before).cloned(),
            self.sim.log.at(name, read).cloned(),
            self.sim.log.at(name, after).cloned(),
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

/// T is swapped with U from 100 to 120. The copy reads before at 90, its snapshot at 110 and
/// after at 130, so its two version reads agree. A poll sent at `poll_at` sees U's content in
/// T and answers only after the copy committed.
async fn late_poll_run(poll_at: i64) {
    let mut log = CommitLog::default();
    log.create(0, "T", vec![1], true);
    log.create(0, "U", vec![2], true);
    log.swap(100, "T", "U");
    log.swap(120, "T", "U");
    let env = Env::new(log, vec!["T".into()], 1, Faults::default());
    let now = Arc::new(Mutex::new(50));
    let copy_gate = Gate::default();
    let poll_gate = Gate::default();
    let adapter = Gated {
        sim: env.sim.clone(),
        now: now.clone(),
        polls: Mutex::new(VecDeque::from([
            (50, None),
            (poll_at, Some(poll_gate.clone())),
        ])),
        copies: Mutex::new(VecDeque::from([(90, 110, 130, Some(copy_gate.clone()))])),
        store: env.store.clone(),
    };
    let ctl = Controller::start(
        table("x").source,
        Config::new("1".into()),
        [(table("T"), Layout::default())].into_iter().collect(),
        adapter,
        FileCatalog::new(env.store.clone()),
        env.store.clone(),
        FakeWriter {
            store: env.store.clone(),
            drop_row: env.drop_row.clone(),
        },
    )
    .await
    .unwrap();
    ctl.poll().await.unwrap();

    let driver = async {
        copy_gate.entered().await;
        let late_poll = async {
            ctl.poll().await.unwrap();
        };
        let release = async {
            poll_gate.entered().await;
            copy_gate.open();
            while env.state("T").await.and_then(|s| s.copy).is_none() {
                tokio::task::yield_now().await;
            }
            poll_gate.open();
        };
        tokio::join!(late_poll, release);
    };
    let (copied, ()) = tokio::join!(ctl.copy(), driver);
    copied.unwrap();

    for t in [140, 160] {
        *now.lock().unwrap() = t;
        ctl.poll().await.unwrap();
    }
    let state = env.state("T").await.unwrap();
    let copy = state.copy.as_ref().unwrap();
    eprintln!(
        "poll sent at {poll_at}: copy read at {}, known version {}, needs a copy {}, latest poll {:?}",
        copy.read_at.0,
        copy.source_version.is_some(),
        state.needs_copy(),
        env.latest().await.map(|r| r.requested_at.0)
    );
    env.assert_claims_hold().await;
}

#[tokio::test]
async fn a_poll_sent_during_the_copy_after_its_read_is_not_lost() {
    late_poll_run(115).await;
}

#[tokio::test]
async fn a_poll_sent_during_the_copy_before_its_read_is_not_lost() {
    late_poll_run(105).await;
}
