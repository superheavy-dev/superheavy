//! A simulated source driven by a commit log, an object store that can fail its Nth write,
//! and a writer that writes real objects. The commit log is the oracle: it says what every
//! table held at every instant, independently of the controller.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use superheavy_controller::{Config, Controller, Layout, SnapshotWriter, Written};
use superheavy_core::{
    Catalog, CopyOutcome, ETag, FileCatalog, IcebergLocation, Ident, Ineligible, MirrorTable,
    Object, ObjectPath, ObjectStore, Observed, Poll, PutMode, SnapshotId, SourceAdapter, SourceId,
    SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef, TableState, Watermark,
};
use superheavy_store::MemoryStore;

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed ^ 0x9e37_79b9_7f4a_7c15)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// One table's content and version. Every commit, even one that changes no row, makes a new
/// id, and a swap moves a whole snap to another name, as Snowflake moves the change token and
/// created_on with the table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snap {
    pub id: u64,
    pub rows: Vec<i64>,
    pub eligible: bool,
}

/// What every table name held from each instant on.
#[derive(Clone, Default)]
pub struct CommitLog {
    entries: BTreeMap<String, Vec<(i64, Option<Snap>)>>,
    current: BTreeMap<String, Option<Snap>>,
    next_id: u64,
    pub last_commit: i64,
}

impl CommitLog {
    pub fn set(&mut self, at: i64, name: &str, snap: Option<Snap>) {
        self.entries
            .entry(name.into())
            .or_default()
            .push((at, snap.clone()));
        self.current.insert(name.into(), snap);
        self.last_commit = self.last_commit.max(at);
    }

    pub fn create(&mut self, at: i64, name: &str, rows: Vec<i64>, eligible: bool) {
        self.next_id += 1;
        let snap = Snap {
            id: self.next_id,
            rows,
            eligible,
        };
        self.set(at, name, Some(snap));
    }

    pub fn write(&mut self, at: i64, name: &str, rows: Vec<i64>) {
        let Some(Some(old)) = self.current.get(name).cloned() else {
            return;
        };
        self.create(at, name, rows, old.eligible);
    }

    pub fn swap(&mut self, at: i64, a: &str, b: &str) {
        let (Some(Some(x)), Some(Some(y))) =
            (self.current.get(a).cloned(), self.current.get(b).cloned())
        else {
            return;
        };
        self.set(at, a, Some(y));
        self.set(at, b, Some(x));
    }

    pub fn current(&self, name: &str) -> Option<&Snap> {
        self.current.get(name).and_then(Option::as_ref)
    }

    pub fn at(&self, name: &str, t: i64) -> Option<&Snap> {
        self.entries
            .get(name)?
            .iter()
            .take_while(|(at, _)| *at <= t)
            .last()
            .and_then(|(_, snap)| snap.as_ref())
    }

    /// A random log: writes, writes that change nothing, CREATE OR REPLACE, swaps followed by
    /// swaps back, drops and creates, spread over `horizon`.
    pub fn random(rng: &mut Rng, names: &[String], horizon: i64) -> Self {
        let mut log = Self::default();
        let rows = |rng: &mut Rng| -> Vec<i64> {
            (0..rng.below(6)).map(|_| rng.below(4) as i64).collect()
        };
        for name in names {
            if rng.chance(85) {
                let r = rows(rng);
                log.create(0, name, r, rng.chance(85));
            }
        }
        let mut t = 0;
        loop {
            t += 1 + rng.below(horizon as u64 / 8) as i64;
            if t > horizon {
                break;
            }
            let name = &names[rng.below(names.len() as u64) as usize];
            let current = log.current(name).cloned();
            match (rng.below(6), current) {
                (0, Some(old)) => {
                    let mut r = old.rows.clone();
                    if rng.chance(50) && !r.is_empty() {
                        r.remove(rng.below(r.len() as u64) as usize);
                    } else {
                        r.push(rng.below(4) as i64);
                    }
                    log.write(t, name, r);
                }
                (1, Some(old)) => log.write(t, name, old.rows),
                (2, _) => {
                    let r = rows(rng);
                    log.create(t, name, r, rng.chance(80));
                }
                (3, Some(_)) => {
                    let other = &names[rng.below(names.len() as u64) as usize];
                    if other != name && log.current(other).is_some() {
                        log.swap(t, name, other);
                        t += 1 + rng.below(horizon as u64 / 16) as i64;
                        log.swap(t, name, other);
                    }
                }
                (4, Some(_)) => log.set(t, name, None),
                _ => {}
            }
        }
        log
    }
}

pub fn table(name: &str) -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: vec![Ident("DB".into()), Ident("S".into()), Ident(name.into())],
    }
}

fn name_of(table: &TableRef) -> &str {
    &table.path.last().expect("tables have a name").0
}

pub fn version(snap: &Snap) -> SourceVersion {
    SourceVersion::new(snap.id.to_be_bytes().to_vec())
}

#[derive(Clone, Copy, Default)]
pub struct Faults {
    pub poll_fail_percent: u64,
    pub short_poll_percent: u64,
    pub copy_fail_percent: u64,
    /// Copies read the table this long before the instant they report, as an adapter whose
    /// AT time is wrong would.
    pub stale_read: i64,
    /// Eligibility is judged on what the table holds this long after the version read.
    pub judge_lag: i64,
    /// The version is read again at the judgement, and the copy fails if it moved, as the
    /// `Ineligible` contract requires.
    pub bracket: bool,
    /// Copies report the table ineligible at its own version, as an adapter that tags another
    /// table's verdict with this one would.
    pub misjudge: bool,
    /// Polls report one row more than the table holds, as a source whose metadata count
    /// drifted from its content would.
    pub miscount: bool,
    /// Polls report that their reads may not confirm a copy, as a source that cannot rule out
    /// another table sharing the read version would.
    pub unconfirmed: bool,
}

struct Clock {
    now: i64,
    rng: Rng,
    faults: Faults,
}

/// The source. Reads are atomic at their instant: a poll and a copy's closing read evaluate
/// at their send time, so every claim lands on an instant the source was read at.
pub struct Sim {
    pub log: CommitLog,
    clock: Mutex<Clock>,
}

impl Sim {
    pub fn new(log: CommitLog, seed: u64, faults: Faults) -> Arc<Self> {
        Arc::new(Self {
            log,
            clock: Mutex::new(Clock {
                now: 0,
                rng: Rng::new(seed),
                faults,
            }),
        })
    }

    pub fn now(&self) -> i64 {
        self.clock.lock().unwrap().now
    }

    pub fn set_faults(&self, faults: Faults) {
        self.clock.lock().unwrap().faults = faults;
    }
}

#[derive(Debug)]
pub struct SimError(pub String);

impl std::fmt::Display for SimError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SimError {}

pub struct SimAdapter {
    pub sim: Arc<Sim>,
    pub store: TestStore,
}

enum Plan {
    Fail,
    Ineligible(SourceVersion),
    Stage {
        staged: StagedCopy,
        chunks: Vec<Vec<i64>>,
        fail_after_first: bool,
    },
}

impl SourceAdapter for SimAdapter {
    type Error = SimError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, SimError> {
        let mut clock = self.sim.clock.lock().unwrap();
        clock.now += 1 + clock.rng.below(30) as i64;
        let faults = clock.faults;
        if clock.rng.chance(faults.poll_fail_percent) {
            return Err(SimError("poll failed".into()));
        }
        let at = clock.now;
        let mut polls: Vec<Poll> = tables
            .iter()
            .map(|t| Poll {
                table: t.clone(),
                requested_at: SourceInstant(at),
                observed_at: SourceInstant(at),
                confirms: !faults.unconfirmed,
                observed: match self.sim.log.at(name_of(t), at) {
                    Some(snap) => Observed::Present {
                        version: version(snap),
                        rows: snap.rows.len() as u64 + u64::from(faults.miscount),
                    },
                    None => Observed::Missing,
                },
            })
            .collect();
        if clock.rng.chance(faults.short_poll_percent) {
            polls.pop();
        }
        Ok(polls)
    }

    async fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SimError> {
        let plan = {
            let mut clock = self.sim.clock.lock().unwrap();
            clock.now += 1 + clock.rng.below(5) as i64;
            let read_at = clock.now;
            let name = name_of(table);
            let before = self.sim.log.at(name, read_at).cloned();
            let read = self
                .sim
                .log
                .at(name, read_at - clock.faults.stale_read)
                .cloned();
            let judged = self
                .sim
                .log
                .at(name, read_at + clock.faults.judge_lag)
                .cloned();
            let moved = judged.as_ref().map(|j| j.id) != before.as_ref().map(|b| b.id);
            clock.now += 1 + clock.rng.below(40) as i64;
            clock.now = clock.now.max(read_at + clock.faults.judge_lag + 1);
            let after_requested_at = clock.now;
            let after = self.sim.log.at(name, after_requested_at).cloned();
            let percent = clock.faults.copy_fail_percent;
            let fail = clock.rng.chance(percent);
            match (before, read, after) {
                (Some(_), _, _) if clock.faults.bracket && moved => Plan::Fail,
                (Some(before), _, _)
                    if clock.faults.misjudge || judged.as_ref().is_some_and(|j| !j.eligible) =>
                {
                    Plan::Ineligible(version(&before))
                }
                (Some(before), Some(read), Some(after)) if !fail || clock.rng.chance(50) => {
                    let split = clock.rng.below(read.rows.len() as u64 + 1) as usize;
                    let chunks = vec![read.rows[..split].to_vec(), read.rows[split..].to_vec()];
                    let files = (0..chunks.len())
                        .map(|i| ObjectPath(format!("{}part-{i}.json", staging.0)))
                        .collect();
                    Plan::Stage {
                        staged: StagedCopy {
                            read_at: SourceInstant(read_at),
                            before: version(&before),
                            before_at: SourceInstant(read_at),
                            after: version(&after),
                            after_at: SourceInstant(after_requested_at),
                            columns: Vec::new(),
                            rows: read.rows.len() as u64,
                            bytes: 8 * read.rows.len() as u64,
                            files,
                        },
                        chunks,
                        fail_after_first: fail,
                    }
                }
                _ => Plan::Fail,
            }
        };
        match plan {
            Plan::Fail => Err(SimError("copy failed".into())),
            Plan::Ineligible(version) => Ok(CopyOutcome::Ineligible {
                version,
                reasons: vec![Ineligible::Precision {
                    column: Ident("TS".into()),
                    detail: "values below a microsecond".into(),
                }],
            }),
            Plan::Stage {
                staged,
                chunks,
                fail_after_first,
            } => {
                for (path, chunk) in staged.files.iter().zip(&chunks) {
                    let bytes = serde_json::to_vec(chunk).unwrap();
                    self.store
                        .put(path, bytes, PutMode::Create)
                        .await
                        .map_err(|e| SimError(e.to_string()))?;
                    if fail_after_first {
                        return Err(SimError("copy failed after staging a file".into()));
                    }
                }
                Ok(CopyOutcome::Staged(staged))
            }
        }
    }
}

#[derive(Default)]
struct FailPlan {
    writes: u64,
    fail_at: Option<u64>,
    lost: bool,
    dies: bool,
    retried: bool,
    failed: bool,
    dead: bool,
    paths: Vec<String>,
}

/// A shared handle to one memory store. A failing handle fails its Nth write (put or delete);
/// with `dies` it fails every operation after it too, as a process killed at that write would.
/// With `lost` the write lands first and only its response is lost. A retrying handle lands its
/// Nth write and then sends it again unchanged, as a transport that retries after a lost
/// response does, and answers with the retry's result.
#[derive(Clone)]
pub struct TestStore {
    inner: Arc<MemoryStore>,
    plan: Arc<Mutex<FailPlan>>,
}

impl TestStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(MemoryStore::default()),
            plan: Arc::default(),
        }
    }

    pub fn failing(&self, fail_at: u64, lost: bool, dies: bool) -> Self {
        Self {
            inner: self.inner.clone(),
            plan: Arc::new(Mutex::new(FailPlan {
                fail_at: Some(fail_at),
                lost,
                dies,
                ..FailPlan::default()
            })),
        }
    }

    pub fn retrying(&self, at: u64) -> Self {
        Self {
            inner: self.inner.clone(),
            plan: Arc::new(Mutex::new(FailPlan {
                fail_at: Some(at),
                retried: true,
                ..FailPlan::default()
            })),
        }
    }

    pub fn healthy(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            plan: Arc::default(),
        }
    }

    pub fn writes(&self) -> Vec<String> {
        self.plan.lock().unwrap().paths.clone()
    }

    pub fn failed(&self) -> bool {
        self.plan.lock().unwrap().failed
    }

    fn check(&self) -> Result<(), StoreError> {
        if self.plan.lock().unwrap().dead {
            return Err(StoreError::Other("the process is dead".into()));
        }
        Ok(())
    }

    /// Counts a write; returns whether to apply it, whether to fail it, and whether to send it
    /// twice.
    fn count(&self, path: &ObjectPath) -> Result<(bool, bool, bool), StoreError> {
        let mut plan = self.plan.lock().unwrap();
        if plan.dead {
            return Err(StoreError::Other("the process is dead".into()));
        }
        plan.writes += 1;
        plan.paths.push(path.0.clone());
        if plan.fail_at == Some(plan.writes) {
            plan.failed = true;
            plan.dead = plan.dies;
            if plan.retried {
                return Ok((true, false, true));
            }
            return Ok((plan.lost, true, false));
        }
        Ok((true, false, false))
    }
}

impl ObjectStore for TestStore {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.check()?;
        self.inner.get(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        let (apply, fail, twice) = self.count(path)?;
        if twice {
            let _ = self.inner.put(path, bytes.clone(), mode.clone()).await;
        }
        let result = if apply {
            self.inner.put(path, bytes, mode).await
        } else {
            Ok(ETag(String::new()))
        };
        if fail {
            return Err(StoreError::Other("killed at this write".into()));
        }
        result
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.check()?;
        self.inner.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let (apply, fail, twice) = self.count(path)?;
        if twice {
            let _ = self.inner.delete(path).await;
        }
        let result = if apply {
            self.inner.delete(path).await
        } else {
            Ok(())
        };
        if fail {
            return Err(StoreError::Other("killed at this write".into()));
        }
        result
    }
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    files: Vec<String>,
    rows: u64,
}

/// Rewrites staged files into one data file per staged file, then writes metadata naming
/// them. With `drop_row` it loses one row, as a wrong multiset delete would, and reports
/// the rows it actually wrote.
pub struct FakeWriter {
    pub store: TestStore,
    pub drop_row: Arc<AtomicBool>,
}

impl SnapshotWriter for FakeWriter {
    type Error = StoreError;

    async fn write(
        &self,
        staged: &StagedCopy,
        _layout: &Layout,
        table: &TableRef,
    ) -> Result<Written, StoreError> {
        let mut dropping = self.drop_row.load(Ordering::SeqCst);
        let mut files = Vec::new();
        let mut rows = 0;
        for path in &staged.files {
            let mut chunk: Vec<i64> =
                serde_json::from_slice(&self.store.get(path).await?.bytes).unwrap();
            if dropping && !chunk.is_empty() {
                chunk.pop();
                dropping = false;
            }
            rows += chunk.len() as u64;
            let file = format!("mirror/{}/data/{}.json", table.key(), uuid::Uuid::new_v4());
            self.store
                .put(
                    &ObjectPath(file.clone()),
                    serde_json::to_vec(&chunk).unwrap(),
                    PutMode::Create,
                )
                .await?;
            files.push(file);
        }
        let metadata = ObjectPath(format!(
            "mirror/{}/metadata/{}.json",
            table.key(),
            uuid::Uuid::new_v4()
        ));
        self.store
            .put(
                &metadata,
                serde_json::to_vec(&Metadata { files, rows }).unwrap(),
                PutMode::Create,
            )
            .await?;
        Ok(Written {
            mirror: MirrorTable {
                table: table.clone(),
                iceberg: IcebergLocation(format!("mem://mirror/{}", table.key())),
                snapshot: SnapshotId(uuid::Uuid::new_v4().as_u64_pair().0 as i64),
            },
            metadata,
            rows,
        })
    }
}

/// Reads a snapshot the way a reader would: its metadata, then every file it names.
pub async fn read_mirror(store: &TestStore, metadata: &ObjectPath) -> Result<Vec<i64>, String> {
    let object = store
        .get(metadata)
        .await
        .map_err(|e| format!("metadata: {e}"))?;
    let metadata: Metadata = serde_json::from_slice(&object.bytes).map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for file in &metadata.files {
        let object = store
            .get(&ObjectPath(file.clone()))
            .await
            .map_err(|e| format!("data file: {e}"))?;
        rows.extend(serde_json::from_slice::<Vec<i64>>(&object.bytes).unwrap());
    }
    rows.sort();
    Ok(rows)
}

pub type Ctl = Controller<SimAdapter, FileCatalog<TestStore>, TestStore, FakeWriter>;

pub struct Env {
    pub sim: Arc<Sim>,
    pub store: TestStore,
    pub names: Vec<String>,
    pub drop_row: Arc<AtomicBool>,
}

impl Env {
    pub fn new(log: CommitLog, names: Vec<String>, seed: u64, faults: Faults) -> Self {
        Self {
            sim: Sim::new(log, seed, faults),
            store: TestStore::new(),
            names,
            drop_row: Arc::default(),
        }
    }

    pub async fn controller(&self, store: &TestStore) -> Ctl {
        self.controller_with(store, Config::new("1".into())).await
    }

    /// A controller with `config`, except that it gives up on polls at once: the simulated
    /// source answers every poll before it returns.
    pub async fn controller_with(&self, store: &TestStore, config: Config) -> Ctl {
        self.controller_timed(
            store,
            Config {
                poll_timeout: Duration::ZERO,
                ..config
            },
        )
        .await
    }

    pub async fn controller_timed(&self, store: &TestStore, config: Config) -> Ctl {
        let approved = self
            .names
            .iter()
            .map(|n| (table(n), Layout::default()))
            .collect();
        Controller::start(
            table("x").source,
            config,
            approved,
            SimAdapter {
                sim: self.sim.clone(),
                store: store.clone(),
            },
            FileCatalog::new(store.clone()),
            store.clone(),
            FakeWriter {
                store: store.clone(),
                drop_row: self.drop_row.clone(),
            },
        )
        .await
        .unwrap()
    }

    pub fn catalog(&self) -> FileCatalog<TestStore> {
        FileCatalog::new(self.store.healthy())
    }

    pub async fn state(&self, name: &str) -> Option<TableState> {
        self.catalog()
            .load(&table(name))
            .await
            .unwrap()
            .map(|(s, _)| s)
    }

    pub async fn watermark(&self, name: &str) -> Option<Watermark> {
        self.catalog()
            .reading(&table(name))
            .await
            .unwrap()
            .map(|r| r.watermark())
    }

    pub async fn latest(&self) -> Option<superheavy_core::PollRecord> {
        self.catalog()
            .latest_poll(&table("x").source)
            .await
            .unwrap()
            .map(|(r, _)| r)
    }

    /// Every table's committed snapshot is readable, holds what the source held at its read,
    /// and every instant its watermark names holds the same content per the commit log.
    pub async fn assert_claims_hold(&self) -> usize {
        let mut claims = 0;
        for name in &self.names {
            let Some(reading) = self.catalog().reading(&table(name)).await.unwrap() else {
                continue;
            };
            let Some(copy) = &reading.state().copy else {
                continue;
            };
            let rows = read_mirror(&self.store.healthy(), &copy.metadata)
                .await
                .unwrap_or_else(|e| panic!("{name}: the state points at a missing {e}"));
            assert_eq!(rows.len() as u64, copy.rows, "{name}: row count");
            let Watermark::Copied { equal_at, .. } = reading.watermark() else {
                unreachable!()
            };
            for t in equal_at {
                let mut held = self
                    .sim
                    .log
                    .at(name, t.0)
                    .unwrap_or_else(|| panic!("{name}: claimed at {} but missing", t.0))
                    .rows
                    .clone();
                held.sort();
                assert_eq!(held, rows, "{name}: claimed equal at {}", t.0);
                claims += 1;
            }
        }
        claims
    }

    pub async fn objects(&self, prefix: &str) -> Vec<ObjectPath> {
        self.store
            .healthy()
            .list(&ObjectPath(prefix.into()))
            .await
            .unwrap()
    }

    /// Every table that exists and is eligible at the end of the log holds a copy of its final
    /// version, confirmed by the latest published poll.
    pub async fn assert_converged(&self) {
        let latest = self.latest().await.expect("a poll was published");
        for name in &self.names {
            let Some(snap) = self.sim.log.current(name) else {
                continue;
            };
            if !snap.eligible {
                continue;
            }
            let state = self
                .state(name)
                .await
                .unwrap_or_else(|| panic!("{name}: no state"));
            let copy = state
                .copy
                .as_ref()
                .unwrap_or_else(|| panic!("{name}: no copy"));
            assert_eq!(copy.source_version, Some(version(snap)), "{name}: version");
            let Some(Watermark::Copied { equal_at, .. }) = self.watermark(name).await else {
                unreachable!()
            };
            assert!(
                equal_at.contains(&latest.requested_at),
                "{name}: not confirmed by the latest poll"
            );
        }
    }
}
