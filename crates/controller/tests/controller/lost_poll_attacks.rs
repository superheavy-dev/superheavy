use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use superheavy_controller::{Config, Controller, Layout};
use superheavy_core::{
    Catalog, CopyOutcome, FileCatalog, ObjectPath, ObjectStore, Observed, Poll, PutMode,
    SourceAdapter, SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef, TableState,
    Watermark,
};

use crate::sim::{FakeWriter, Rng, TestStore, table};

const LIMIT: i64 = 100;

#[derive(Clone, Copy, Debug)]
enum Step {
    Answer {
        at: i64,
        version: u8,
        lost: Option<i64>,
    },
    Fail {
        at: i64,
    },
    Hang {
        at: i64,
    },
    Restart {
        at: i64,
    },
    Sleep,
    FailNextCopy,
}

#[derive(Default)]
struct Census {
    loss: Option<i64>,
    claimed: bool,
}

#[derive(Clone)]
struct Lossy {
    store: TestStore,
    steps: Arc<Mutex<VecDeque<Step>>>,
    last: Arc<Mutex<(i64, u8)>>,
    now: Arc<Mutex<i64>>,
    copies: Arc<AtomicUsize>,
    fail_next_copy: Arc<AtomicBool>,
    census: Arc<Mutex<Census>>,
    gate: Arc<Mutex<Option<Arc<tokio::sync::Notify>>>>,
}

impl Lossy {
    fn new(store: &TestStore) -> Self {
        Self {
            store: store.clone(),
            steps: Arc::default(),
            last: Arc::new(Mutex::new((0, 1))),
            now: Arc::default(),
            copies: Arc::default(),
            fail_next_copy: Arc::default(),
            census: Arc::default(),
            gate: Arc::default(),
        }
    }
    fn then(&self, step: Step) {
        self.steps.lock().unwrap().push_back(step);
    }
    fn copies(&self) -> usize {
        self.copies.load(Ordering::SeqCst)
    }
}

impl SourceAdapter for Lossy {
    type Error = StoreError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, StoreError> {
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("a scripted step");
        let (at, version, lost) = match step {
            Step::Answer { at, version, lost } => (at, version, lost),
            Step::Fail { at } => {
                *self.now.lock().unwrap() = at;
                return Err(StoreError::Other("the poll failed".into()));
            }
            Step::Hang { at } => {
                *self.now.lock().unwrap() = at;
                std::future::pending().await
            }
            other => panic!("not a poll step: {other:?}"),
        };
        *self.last.lock().unwrap() = (at, version);
        *self.now.lock().unwrap() = at;
        let lost_since = {
            let mut census = self.census.lock().unwrap();
            if let Some(l) = lost {
                census.loss = Some(census.loss.map_or(l, |c| c.min(l)));
                census.claimed = false;
            }
            census.loss.filter(|_| !census.claimed).map(SourceInstant)
        };
        Ok(tables
            .iter()
            .map(|t| Poll {
                lost_since,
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
        Some(Duration::from_nanos(LIMIT as u64))
    }

    async fn full_copy(
        &self,
        _: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, StoreError> {
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        if self.fail_next_copy.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Other("the copy failed".into()));
        }
        self.copies.fetch_add(1, Ordering::SeqCst);
        let (_, version) = *self.last.lock().unwrap();
        let at = *self.now.lock().unwrap();
        let lost_since = {
            let mut census = self.census.lock().unwrap();
            census.claimed = census.loss.is_some();
            census.loss.map(SourceInstant)
        };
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
            lost_since,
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

    fn copy_ended(&self, _: &TableRef, committed: bool) {
        let mut census = self.census.lock().unwrap();
        if census.claimed {
            census.claimed = false;
            if committed {
                census.loss = None;
            }
        }
    }
}

type Ctl = Controller<Lossy, FileCatalog<TestStore>, TestStore, FakeWriter>;

async fn controller(store: &TestStore, adapter: &Lossy) -> Ctl {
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

async fn state(store: &TestStore) -> TableState {
    FileCatalog::new(store.healthy())
        .load(&table("A"))
        .await
        .unwrap()
        .unwrap()
        .0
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

async fn answer(c: &Ctl, a: &Lossy, at: i64, version: u8) {
    a.then(Step::Answer {
        at,
        version,
        lost: None,
    });
    let _ = c.cycle().await;
}

async fn lose(c: &Ctl, a: &Lossy, at: i64) {
    a.then(Step::Fail { at });
    let _ = c.poll().await;
    let _ = c.copy().await;
}

async fn copied(store: &TestStore, a: &Lossy) -> Ctl {
    let c = controller(store, a).await;
    answer(&c, a, 10, 1).await;
    answer(&c, a, 20, 1).await;
    assert_eq!(a.copies(), 1);
    assert_eq!(equal_at(store).await, [11, 20]);
    c
}

/// Bound equality: the bounding poll sent at 30 bounds reads at 130. A read at exactly 130
/// must not clear; 131 clears.
#[tokio::test(start_paused = true)]
async fn adv_bound_is_strict() {
    let store = TestStore::new();
    let a = Lossy::new(&store);
    let c = copied(&store, &a).await;
    lose(&c, &a, 25).await;
    answer(&c, &a, 30, 1).await;
    answer(&c, &a, 130, 1).await;
    assert_eq!(equal_at(&store).await, [11]);
    assert!(state(&store).await.changed_at.is_some());
    answer(&c, &a, 131, 1).await;
    assert_eq!(equal_at(&store).await, [11, 131]);
    assert_eq!(a.copies(), 1);
}

/// A second loss after the bound was set but before any clearing read: the later bound wins.
#[tokio::test(start_paused = true)]
async fn adv_second_loss_with_later_bound() {
    let store = TestStore::new();
    let a = Lossy::new(&store);
    let c = copied(&store, &a).await;
    lose(&c, &a, 25).await;
    answer(&c, &a, 30, 1).await;
    lose(&c, &a, 60).await;
    answer(&c, &a, 90, 1).await;
    for at in [131, 150, 190] {
        answer(&c, &a, at, 1).await;
        assert_eq!(
            equal_at(&store).await,
            [11],
            "{at} is before the second bound 190"
        );
    }
    answer(&c, &a, 191, 1).await;
    assert_eq!(equal_at(&store).await, [11, 191]);
    assert_eq!(a.copies(), 1);
}

/// A lost poll, then a real change and a revert to the copy's version: the change was read, so
/// the copy must be replaced and never confirmed after the change.
#[tokio::test(start_paused = true)]
async fn adv_change_and_revert_after_loss() {
    for change_at in [28, 60, 131, 200] {
        let store = TestStore::new();
        let a = Lossy::new(&store);
        let c = copied(&store, &a).await;
        lose(&c, &a, 25).await;
        a.fail_next_copy.store(true, Ordering::SeqCst);
        answer(&c, &a, change_at, 2).await;
        assert!(state(&store).await.needs_copy(), "{change_at}");
        a.fail_next_copy.store(true, Ordering::SeqCst);
        answer(&c, &a, change_at + 1, 1).await;
        for at in [change_at + 150, change_at + 300] {
            a.fail_next_copy.store(true, Ordering::SeqCst);
            answer(&c, &a, at, 1).await;
            let s = state(&store).await;
            assert!(s.needs_copy(), "{change_at}/{at}: {s:?}");
            assert_eq!(equal_at(&store).await, [11], "{change_at}/{at}");
        }
    }
}

/// A controller restart while the table already has a real change seen (copy of it failed):
/// the takeover's loss must not turn it into an unanswered-only change.
#[tokio::test(start_paused = true)]
async fn adv_takeover_keeps_a_real_change() {
    let store = TestStore::new();
    let a = Lossy::new(&store);
    {
        let c = copied(&store, &a).await;
        a.fail_next_copy.store(true, Ordering::SeqCst);
        answer(&c, &a, 30, 2).await;
        assert!(state(&store).await.needs_copy());
    }
    let c = controller(&store, &a).await;
    for at in [40, 50] {
        a.fail_next_copy.store(true, Ordering::SeqCst);
        answer(&c, &a, at, 1).await;
    }
    tokio::time::sleep(Duration::from_millis(60)).await;
    for at in [60, 70, 300, 400] {
        a.fail_next_copy.store(true, Ordering::SeqCst);
        answer(&c, &a, at, 1).await;
        let s = state(&store).await;
        assert!(s.needs_copy(), "{at}: {s:?}");
        assert!(s.unanswered.is_none(), "{at}: {s:?}");
        assert!(equal_at(&store).await.iter().all(|t| *t < 30), "{at}");
    }
}

/// A source-found loss overlapping an unanswered-only change: no read may clear it.
#[tokio::test(start_paused = true)]
async fn adv_census_loss_overlapping_unanswered() {
    for order in 0..3 {
        let store = TestStore::new();
        let a = Lossy::new(&store);
        let c = copied(&store, &a).await;
        if order == 0 {
            lose(&c, &a, 25).await;
            a.fail_next_copy.store(true, Ordering::SeqCst);
            a.then(Step::Answer {
                at: 30,
                version: 1,
                lost: Some(22),
            });
            let _ = c.cycle().await;
        } else if order == 1 {
            a.fail_next_copy.store(true, Ordering::SeqCst);
            a.then(Step::Answer {
                at: 23,
                version: 1,
                lost: Some(22),
            });
            let _ = c.cycle().await;
            a.fail_next_copy.store(true, Ordering::SeqCst);
            lose(&c, &a, 25).await;
            a.fail_next_copy.store(true, Ordering::SeqCst);
            answer(&c, &a, 30, 1).await;
        } else {
            lose(&c, &a, 25).await;
            answer(&c, &a, 30, 1).await;
            a.fail_next_copy.store(true, Ordering::SeqCst);
            a.then(Step::Answer {
                at: 35,
                version: 1,
                lost: Some(33),
            });
            let _ = c.cycle().await;
        }
        a.census.lock().unwrap().loss = None;
        for at in [140, 200, 400] {
            a.fail_next_copy.store(true, Ordering::SeqCst);
            answer(&c, &a, at, 1).await;
            let s = state(&store).await;
            assert!(s.needs_copy(), "order {order} at {at}: {s:?}");
            let claimed = equal_at(&store).await;
            assert!(
                claimed.iter().all(|t| *t < 22),
                "order {order} at {at}: {claimed:?}"
            );
        }
    }
}

/// A poll lost while a copy is in flight, for a copy that then commits or fails.
#[tokio::test(start_paused = true)]
async fn adv_loss_during_an_inflight_copy() {
    for commits in [true, false] {
        let store = TestStore::new();
        let a = Lossy::new(&store);
        let c = Arc::new(copied(&store, &a).await);
        a.then(Step::Answer {
            at: 30,
            version: 2,
            lost: None,
        });
        c.poll().await.unwrap();
        let gate = Arc::new(tokio::sync::Notify::new());
        *a.gate.lock().unwrap() = Some(gate.clone());
        a.fail_next_copy.store(!commits, Ordering::SeqCst);
        let copier = {
            let c = c.clone();
            tokio::spawn(async move { c.copy().await })
        };
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        a.then(Step::Fail { at: 40 });
        let _ = c.poll().await;
        *a.gate.lock().unwrap() = None;
        gate.notify_one();
        let _ = copier.await.unwrap();
        let s = state(&store).await;
        assert!(
            s.needs_copy(),
            "a copy a lost poll overlapped is copied again: {s:?}"
        );
        for at in [45, 150, 300] {
            answer(&c, &a, at, 2).await;
        }
        let s = state(&store).await;
        let claimed = equal_at(&store).await;
        assert!(
            s.copy.as_ref().unwrap().source_version == Some(SourceVersion::new(vec![2])),
            "commits {commits}: {s:?}"
        );
        let opened = s.copy.as_ref().unwrap().opened_at.0;
        assert!(
            opened > 40,
            "the copy that settles the loss opened after it: {s:?}"
        );
        assert!(
            claimed.iter().all(|t| *t >= opened),
            "commits {commits}: {claimed:?}"
        );
        assert!(
            claimed.last().is_some_and(|t| *t == 300),
            "commits {commits}: {claimed:?} {s:?}"
        );
    }
}

#[derive(Clone, Copy, Debug)]
struct Episode {
    sent: i64,
    end: Option<i64>,
}

struct Oracle {
    reads: Vec<(i64, u8)>,
    census: Vec<i64>,
    episodes: Vec<Episode>,
}

fn violation(o: &Oracle, s: &TableState, claimed: &[i64]) -> Option<String> {
    let copy = s.copy.as_ref()?;
    let opened = copy.opened_at.0;
    for &c in claimed {
        if c == copy.read_at.0 {
            continue;
        }
        let Some(v) = copy.source_version.as_ref().map(|v| v.as_bytes()[0]) else {
            return Some(format!("claim {c} on a copy of unknown version"));
        };
        if !o.reads.contains(&(c, v)) {
            return Some(format!("claim {c} is no read of version {v}"));
        }
        if let Some(r) = o
            .reads
            .iter()
            .find(|(at, ver)| *at > opened && *at <= c && *ver != v)
        {
            return Some(format!(
                "claim {c} after read {r:?} saw another version (copy opened {opened})"
            ));
        }
        for &l in &o.census {
            if l > opened && c >= l {
                return Some(format!(
                    "claim {c} at or after source-found loss {l} (copy opened {opened})"
                ));
            }
        }
        for e in &o.episodes {
            if e.sent <= opened {
                continue;
            }
            let clear = e
                .end
                .and_then(|end| {
                    o.reads
                        .iter()
                        .find(|(at, ver)| *at > end && *ver == v)
                        .map(|r| r.0)
                })
                .unwrap_or(i64::MAX);
            if c >= e.sent && c < clear {
                return Some(format!(
                    "claim {c} inside lost window [{}, {clear}) (end {:?})",
                    e.sent, e.end
                ));
            }
        }
    }
    let stale = o.reads.iter().any(|(at, ver)| {
        *at > opened
            && copy
                .source_version
                .as_ref()
                .is_none_or(|v| v.as_bytes()[0] != *ver)
    }) || o.census.iter().any(|l| *l > opened);
    if stale && !s.needs_copy() {
        return Some(format!(
            "copy opened {opened} went stale but no copy is needed: {s:?}"
        ));
    }
    None
}

fn script(seed: u64, len: usize) -> Vec<Step> {
    let mut rng = Rng::new(seed);
    let mut at = 10;
    let mut version = 1u8;
    let mut steps = vec![Step::Answer {
        at: 10,
        version: 1,
        lost: None,
    }];
    for _ in 0..len {
        at += 3 + rng.below(70) as i64;
        let roll = rng.below(100);
        steps.push(match roll {
            0..=11 => Step::Fail { at },
            12..=15 => Step::Hang { at },
            16..=18 => Step::Restart { at },
            19..=23 => Step::Sleep,
            24..=28 => Step::FailNextCopy,
            _ => {
                if rng.chance(10) {
                    version = if rng.chance(50) {
                        version.wrapping_add(1)
                    } else {
                        1 + rng.below(3) as u8
                    };
                }
                let lost = rng.chance(4).then(|| at - rng.below(60) as i64);
                Step::Answer { at, version, lost }
            }
        });
    }
    steps
}

async fn run_script(seed: u64, steps: &[Step]) -> Result<(usize, usize), String> {
    let store = TestStore::new();
    let a = Lossy::new(&store);
    let mut c = controller(&store, &a).await;
    let mut o = Oracle {
        reads: Vec::new(),
        census: Vec::new(),
        episodes: Vec::new(),
    };
    let mut clears = 0;
    let mut all_census: Vec<i64> = Vec::new();
    let mut was_changed = false;
    for (i, step) in steps.iter().enumerate() {
        let poll_at = match *step {
            Step::Answer { at, .. } | Step::Fail { at } | Step::Hang { at } => Some(at),
            _ => None,
        };
        if let Some(at) = poll_at {
            for e in o.episodes.iter_mut().filter(|e| e.end.is_none()) {
                e.end = Some(at + LIMIT);
            }
        }
        match *step {
            Step::Answer { at, version, lost } => {
                a.then(*step);
                let _ = c.cycle().await;
                o.reads.push((at, version));
                if let Some(l) = lost {
                    o.census.push(l);
                    all_census.push(l);
                }
            }
            Step::Fail { at } | Step::Hang { at } => {
                a.then(*step);
                let _ = c.poll().await;
                let _ = c.copy().await;
                o.episodes.push(Episode {
                    sent: at,
                    end: None,
                });
            }
            Step::Restart { at } => {
                drop(c);
                *a.now.lock().unwrap() = at;
                c = controller(&store, &a).await;
                let mut census = a.census.lock().unwrap();
                census.claimed = false;
                if std::env::var("ADV_CENSUS_RESETS").is_ok() {
                    census.loss = None;
                }
                drop(census);
                o.episodes.push(Episode {
                    sent: at,
                    end: None,
                });
            }
            Step::Sleep => tokio::time::sleep(Duration::from_millis(60)).await,
            Step::FailNextCopy => a.fail_next_copy.store(true, Ordering::SeqCst),
        }
        let Some((s, _)) = FileCatalog::new(store.healthy())
            .load(&table("A"))
            .await
            .unwrap()
        else {
            continue;
        };
        if s.copy.is_none() {
            continue;
        }
        let claimed = equal_at(&store).await;
        if was_changed && s.changed_at.is_none() && s.unclaimed.is_some() {
            clears += 1;
        }
        was_changed = s.changed_at.is_some();
        if std::env::var("ADV_TRACE").is_ok() {
            eprintln!(
                "{i} {step:?} copy={:?} changed={:?} unanswered={:?} unclaimed={:?} copying={:?} claimed={claimed:?}",
                s.copy.as_ref().map(|k| (
                    k.opened_at.0,
                    k.source_version.as_ref().map(|v| v.as_bytes()[0]),
                    k.confirmed_at
                )),
                s.changed_at,
                s.unanswered,
                s.unclaimed,
                s.copying.as_ref().map(|c| (c.begun_at.0, c.lost_since))
            );
        }
        {
            let reading = FileCatalog::new(store.healthy())
                .reading(&table("A"))
                .await
                .unwrap()
                .unwrap();
            if let Some((retired, at)) = reading.retired() {
                let mut r = s.clone();
                r.copy = Some(retired.clone());
                let full = Oracle {
                    reads: o.reads.clone(),
                    census: all_census.clone(),
                    episodes: o.episodes.clone(),
                };
                let at: Vec<i64> = at.into_iter().map(|t| t.0).collect();
                if let Some(v) = violation(&full, &r, &at).filter(|v| v.starts_with("claim")) {
                    return Err(format!(
                        "replaced copy: seed {seed} step {i} {step:?}: {v}\nclaimed {at:?}\nsteps {:?}",
                        &steps[..=i]
                    ));
                }
            }
        }
        if let Some(v) = violation(&o, &s, &claimed) {
            return Err(format!(
                "seed {seed} step {i} {step:?}: {v}\nclaimed {claimed:?}\nsteps {:?}",
                &steps[..=i]
            ));
        }
        let _ = &mut o
            .census
            .retain(|l| s.copy.as_ref().is_some_and(|k| *l > k.opened_at.0));
    }
    Ok((a.copies(), clears))
}

/// Randomized sweep: lost, hung and restart-orphaned polls with hidden reads, real changes and
/// reverts, source-found losses and failing copies, checked against an oracle that knows when
/// each lost poll's statements ended. ADV_SEEDS sets how many seeds run.
#[tokio::test(start_paused = true)]
async fn adv_randomized_sweep() {
    let seeds: u64 = std::env::var("ADV_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let first: u64 = std::env::var("ADV_FIRST")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let (mut copies, mut clears, mut failures) = (0, 0, Vec::new());
    for seed in first..first + seeds {
        let steps = script(seed, 120);
        match run_script(seed, &steps).await {
            Ok((n, k)) => {
                copies += n;
                clears += k;
            }
            Err(e) => failures.push(e),
        }
    }
    eprintln!(
        "seeds {seeds} copies {copies} clears {clears} failures {}",
        failures.len()
    );
    assert!(clears > 0, "the sweep never cleared a lost poll");
    assert!(
        failures.is_empty(),
        "{}",
        failures
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n\n")
    );
}
