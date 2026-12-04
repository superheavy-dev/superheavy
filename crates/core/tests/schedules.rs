//! Exhaustive schedules over small timelines. A source table is written and swapped; one or
//! two pollers send, read, apply and publish polls; a copier begins, brackets, reads and commits
//! a copy; readers pair poll records and table states. At every step, every instant a watermark
//! names must hold the copy's content, unless the version reads nearest to it, or to the copy's
//! data read, taken by any statement whether or not its answer ever arrived, both saw the copy's
//! version: a round trip no statement saw. A poller holds back confirmations at or after the
//! send of its oldest unanswered poll, and one that takes over publishes a fence holding back
//! everything from its start or the earlier record's mark, whichever is earlier, and keeps that
//! hold, since the earlier poller's polls may still be unanswered.

use std::collections::BTreeMap;
use std::future::Future;

use superheavy_core::{
    Catalog, CatalogError, CommitToken, ETag, IcebergLocation, Ident, MirrorTable, ObjectPath,
    Observation, Observed, Poll, PollRecord as Record, PollRecord, Reading, Sighting, SnapshotId,
    SourceId, SourceInstant, SourceVersion, StagedCopy, TableRef, TableState, Watermark,
};

/// A catalog that answers with one fixed record and one fixed state, so a reading can pair a
/// record loaded earlier with the state stored now, as a record-first reader does.
struct View(Option<Record>, TableState);

impl Catalog for View {
    async fn load(&self, _: &TableRef) -> Result<Option<(TableState, CommitToken)>, CatalogError> {
        Ok(Some((self.1.clone(), CommitToken(ETag(String::new())))))
    }
    async fn commit(
        &self,
        _: &TableState,
        _: Option<&CommitToken>,
    ) -> Result<CommitToken, CatalogError> {
        unreachable!()
    }
    async fn tables(&self) -> Result<Vec<TableRef>, CatalogError> {
        unreachable!()
    }
    async fn latest_poll(
        &self,
        _: &SourceId,
    ) -> Result<Option<(Record, CommitToken)>, CatalogError> {
        Ok(self
            .0
            .clone()
            .map(|r| (r, CommitToken(ETag(String::new())))))
    }
    async fn publish_poll(
        &self,
        _: &Record,
        _: Option<&CommitToken>,
    ) -> Result<CommitToken, CatalogError> {
        unreachable!()
    }
}

fn reading(state: &TableState, record: Option<&PollRecord>) -> Reading {
    let view = View(record.cloned(), state.clone());
    let table = table();
    let mut fut = std::pin::pin!(view.reading(&table));
    match fut
        .as_mut()
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
    {
        std::task::Poll::Ready(r) => r.unwrap().unwrap(),
        std::task::Poll::Pending => unreachable!(),
    }
}

fn table() -> TableRef {
    TableRef {
        source: SourceId("sim".into()),
        path: vec![Ident("T".into())],
    }
}

fn ver(n: u64) -> SourceVersion {
    SourceVersion::new(n.to_be_bytes().to_vec())
}

fn staged(before_at: i64, read_at: i64, before: u64, after: u64, after_at: i64) -> StagedCopy {
    StagedCopy {
        read_at: SourceInstant(read_at),
        before: ver(before),
        before_at: SourceInstant(before_at),
        after: ver(after),
        after_at: SourceInstant(after_at),
        columns: Vec::new(),
        rows: 0,
        bytes: 0,
        files: Vec::new(),
    }
}

fn opened(at: i64, version: u64) -> Sighting {
    Sighting {
        at: SourceInstant(at),
        version: Some(ver(version)),
        confirms: false,
    }
}

fn initial() -> TableState {
    let mut s = TableState::new(table(), SourceInstant(0));
    s.begin_copy(SourceInstant(-1));
    s.open_copy(opened(-1, 1)).unwrap();
    s.commit(&staged(-1, 0, 1, 1, 0), mirror(0), ObjectPath("m".into()))
        .unwrap();
    s
}

fn mirror(snapshot: i64) -> MirrorTable {
    MirrorTable {
        table: table(),
        iceberg: IcebergLocation("sim".into()),
        snapshot: SnapshotId(snapshot),
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Sequential,
    Pipelined,
    TwoPollers,
}

#[derive(Clone, Copy)]
struct Config {
    name: &'static str,
    mode: Mode,
    polls: usize,
    source_events: usize,
    /// Whether a source event may write to the table, besides swapping it with another.
    writes: bool,
    /// Whether every poll is sent before anything else happens.
    sends_first: bool,
    copier: bool,
    split_load: bool,
}

#[derive(Clone, Copy, Debug)]
enum Act {
    Write,
    Swap,
    Start(usize),
    Send(usize),
    Read(usize),
    Process(usize),
    Load(usize),
    Store(usize),
    Publish(usize),
    Copy(usize),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Sent,
    Read,
    Loaded,
    Stored,
    Done,
}

#[derive(Clone)]
struct InFlight {
    poller: usize,
    sent: i64,
    read_at: i64,
    version: u64,
    stage: Stage,
    loaded: Option<(TableState, Option<PollRecord>)>,
}

#[derive(Clone)]
struct Poller {
    started: bool,
    token: Option<u64>,
    issued: usize,
    floor: Option<i64>,
}

#[derive(Clone, Default)]
struct Copier {
    stage: usize,
    before_at: i64,
    before: u64,
    read_at: i64,
    content: u64,
    after_at: i64,
    after: u64,
}

#[derive(Clone)]
struct World {
    now: i64,
    cur: (u64, u64),
    shadow: (u64, u64),
    next: u64,
    history: Vec<(i64, u64, u64)>,
    source_left: usize,
    stored: TableState,
    latest: Option<(PollRecord, u64)>,
    seq: u64,
    polls: Vec<InFlight>,
    pollers: Vec<Poller>,
    copier: Option<Copier>,
    contents: BTreeMap<i64, u64>,
    reads: Vec<(i64, u64)>,
    states: Vec<TableState>,
    records: Vec<PollRecord>,
}

const KINDS: [&str; 3] = ["fresh", "record-then-state", "state-then-record"];

impl World {
    fn new(cfg: &Config) -> Self {
        let s = initial();
        let poller = |started| Poller {
            started,
            token: None,
            issued: 0,
            floor: None,
        };
        World {
            now: 0,
            cur: (1, 1),
            shadow: (2, 2),
            next: 3,
            history: vec![(0, 1, 1)],
            source_left: cfg.source_events,
            stored: s.clone(),
            latest: None,
            seq: 0,
            polls: Vec::new(),
            pollers: match cfg.mode {
                Mode::TwoPollers => vec![poller(true), poller(false)],
                _ => vec![poller(true)],
            },
            copier: cfg.copier.then(Copier::default),
            contents: BTreeMap::from([(0, 1)]),
            reads: vec![(0, 1)],
            states: vec![s],
            records: Vec::new(),
        }
    }

    fn content_at(&self, t: i64) -> u64 {
        self.history
            .iter()
            .rev()
            .find(|(at, _, _)| *at <= t)
            .unwrap()
            .1
    }

    fn enabled(&self, cfg: &Config) -> Vec<Act> {
        let mut acts = Vec::new();
        if cfg.sends_first
            && let Some(p) = self
                .pollers
                .iter()
                .position(|p| p.started && p.issued < cfg.polls)
        {
            return vec![Act::Send(p)];
        }
        if self.source_left > 0 {
            if cfg.writes {
                acts.push(Act::Write);
            }
            acts.push(Act::Swap);
        }
        for (p, poller) in self.pollers.iter().enumerate() {
            if !poller.started {
                acts.push(Act::Start(p));
                continue;
            }
            let active = self
                .polls
                .iter()
                .filter(|q| q.poller == p && q.stage != Stage::Done)
                .count();
            let room = match cfg.mode {
                Mode::Pipelined => active < 2,
                _ => active == 0,
            };
            if poller.issued < cfg.polls && room {
                acts.push(Act::Send(p));
            }
        }
        for (i, q) in self.polls.iter().enumerate() {
            acts.push(match q.stage {
                Stage::Sent => Act::Read(i),
                Stage::Read if cfg.split_load => Act::Load(i),
                Stage::Read => Act::Process(i),
                Stage::Loaded => Act::Store(i),
                Stage::Stored => Act::Publish(i),
                Stage::Done => continue,
            });
        }
        if let Some(c) = &self.copier
            && c.stage < 6
        {
            acts.push(Act::Copy(c.stage));
        }
        acts
    }

    fn store(&mut self, s: TableState) {
        self.stored = s;
        self.states.push(self.stored.clone());
    }

    fn poll_of(&self, i: usize) -> Poll {
        Poll {
            table: table(),
            requested_at: SourceInstant(self.polls[i].sent),
            observed_at: SourceInstant(self.polls[i].read_at),
            confirms: true,
            observed: Observed::Present {
                version: ver(self.polls[i].version),
                rows: 0,
            },
        }
    }

    fn latest_record(&self) -> Option<PollRecord> {
        self.latest.as_ref().map(|(r, _)| r.clone())
    }

    fn apply(&mut self, act: Act) -> String {
        self.now += 1;
        let now = self.now;
        match act {
            Act::Write => {
                self.cur = (self.next, self.next);
                self.next += 1;
                self.source_left -= 1;
                self.history.push((now, self.cur.0, self.cur.1));
                format!("t{now} write -> v{}", self.cur.1)
            }
            Act::Swap => {
                std::mem::swap(&mut self.cur, &mut self.shadow);
                self.source_left -= 1;
                self.history.push((now, self.cur.0, self.cur.1));
                format!("t{now} swap -> v{}", self.cur.1)
            }
            Act::Start(p) => {
                self.pollers[p].started = true;
                self.pollers[p].floor = Some(
                    self.latest
                        .as_ref()
                        .and_then(|(r, _)| r.in_flight_since)
                        .map_or(now, |c| c.0.min(now)),
                );
                if let Some((previous, _)) = &self.latest {
                    let fence = PollRecord::new(
                        previous.source.clone(),
                        previous.requested_at,
                        previous
                            .in_flight_since
                            .into_iter()
                            .chain([SourceInstant(now)])
                            .min(),
                        previous.tables.clone(),
                        Some(previous),
                    );
                    self.seq += 1;
                    self.latest = Some((fence.clone(), self.seq));
                    self.records.push(fence);
                }
                self.pollers[p].token = self.latest.as_ref().map(|(_, s)| *s);
                format!(
                    "t{now} poller{p} starts holding record token {:?}",
                    self.pollers[p].token
                )
            }
            Act::Send(p) => {
                self.pollers[p].issued += 1;
                self.polls.push(InFlight {
                    poller: p,
                    sent: now,
                    read_at: 0,
                    version: 0,
                    stage: Stage::Sent,
                    loaded: None,
                });
                format!("t{now} poller{p} sends poll#{}", self.polls.len() - 1)
            }
            Act::Read(i) => {
                self.polls[i].read_at = now;
                self.polls[i].version = self.cur.1;
                self.polls[i].stage = Stage::Read;
                self.reads.push((now, self.cur.1));
                format!("t{now} source evaluates poll#{i}: v{}", self.cur.1)
            }
            Act::Process(i) => {
                let latest = self.latest_record();
                let mut s = self.stored.clone();
                let o = s.observe(&self.poll_of(i), latest.as_ref());
                if o == Observation::Changed {
                    self.store(s);
                }
                self.polls[i].stage = Stage::Stored;
                format!(
                    "t{now} poll#{i} applied ({o:?}), changed_at={:?}",
                    self.stored.changed_at.map(|b| b.0)
                )
            }
            Act::Load(i) => {
                self.polls[i].loaded = Some((self.stored.clone(), self.latest_record()));
                self.polls[i].stage = Stage::Loaded;
                format!("t{now} poll#{i} loads state rev {}", self.stored.revision)
            }
            Act::Store(i) => {
                let (snap, latest) = self.polls[i].loaded.clone().unwrap();
                let poll = self.poll_of(i);
                let mut s = snap.clone();
                let mut what = "unchanged, nothing stored";
                if s.observe(&poll, latest.as_ref()) == Observation::Changed {
                    if self.stored.revision == snap.revision {
                        self.store(s);
                        what = "stored";
                    } else {
                        let mut fresh = self.stored.clone();
                        what = "conflict, reloaded";
                        if fresh.observe(&poll, latest.as_ref()) == Observation::Changed {
                            self.store(fresh);
                            what = "conflict, reloaded and stored";
                        }
                    }
                }
                self.polls[i].stage = Stage::Stored;
                format!(
                    "t{now} poll#{i} applies: {what}, changed_at={:?}",
                    self.stored.changed_at.map(|b| b.0)
                )
            }
            Act::Publish(i) => {
                let q = self.polls[i].clone();
                self.polls[i].stage = Stage::Done;
                let current = self.latest.as_ref().map(|(_, s)| *s);
                let in_flight = self
                    .polls
                    .iter()
                    .enumerate()
                    .filter(|(j, p)| *j != i && p.poller == q.poller && p.stage != Stage::Done)
                    .map(|(_, p)| p.sent)
                    .chain(self.pollers[q.poller].floor)
                    .min()
                    .map(SourceInstant);
                let poller = &mut self.pollers[q.poller];
                if poller.token != current {
                    poller.token = current;
                    return format!(
                        "t{now} poll#{i} publish conflicts; poller{} reloads",
                        q.poller
                    );
                }
                let record = PollRecord::new(
                    table().source,
                    SourceInstant(q.sent),
                    in_flight,
                    BTreeMap::from([(
                        table(),
                        Sighting {
                            at: SourceInstant(q.read_at),
                            version: Some(ver(q.version)),
                            confirms: true,
                        },
                    )]),
                    self.latest.as_ref().map(|(r, _)| r),
                );
                self.seq += 1;
                poller.token = Some(self.seq);
                self.latest = Some((record.clone(), self.seq));
                self.records.push(record);
                format!(
                    "t{now} poll#{i} published (sent t{}, read t{}, v{})",
                    q.sent, q.read_at, q.version
                )
            }
            Act::Copy(stage) => {
                let mut c = self.copier.take().unwrap();
                c.stage += 1;
                let label = match stage {
                    0 => {
                        let mut s = self.stored.clone();
                        s.begin_copy(SourceInstant(now));
                        self.store(s);
                        format!("t{now} copy begins")
                    }
                    1 => {
                        c.before_at = now;
                        c.before = self.cur.1;
                        self.reads.push((now, c.before));
                        let mut s = self.stored.clone();
                        s.open_copy(opened(now, c.before)).unwrap();
                        self.store(s);
                        format!("t{now} copy opening read v{} recorded", c.before)
                    }
                    2 => {
                        c.read_at = now;
                        c.content = self.cur.0;
                        format!("t{now} copy reads AT t{now} (v{})", self.cur.1)
                    }
                    3 => format!("t{now} copy sends its closing read"),
                    4 => {
                        c.after_at = now;
                        c.after = self.cur.1;
                        self.reads.push((now, c.after));
                        format!("t{now} copy after-read v{}", c.after)
                    }
                    _ => {
                        let st = staged(c.before_at, c.read_at, c.before, c.after, c.after_at);
                        let mut s = self.stored.clone();
                        s.commit(&st, mirror(now), ObjectPath("m".into())).unwrap();
                        self.store(s);
                        self.contents.insert(now, c.content);
                        let what = "committed";
                        format!(
                            "t{now} copy {what}: version {:?}, changed_at={:?}",
                            self.stored.copy.as_ref().unwrap().source_version.is_some(),
                            self.stored.changed_at.map(|b| b.0)
                        )
                    }
                };
                self.copier = Some(c);
                label
            }
        }
    }

    fn excused(&self, c: i64, sv: &Option<SourceVersion>) -> bool {
        let prev = self
            .reads
            .iter()
            .filter(|(t, _)| *t < c)
            .max_by_key(|(t, _)| *t);
        let next = self
            .reads
            .iter()
            .filter(|(t, _)| *t > c)
            .min_by_key(|(t, _)| *t);
        match (prev, next, sv) {
            (Some(p), Some(n), Some(sv)) => ver(p.1) == *sv && ver(n.1) == *sv,
            _ => false,
        }
    }

    fn check(&self, state: &TableState, record: Option<&PollRecord>) -> Option<String> {
        let Watermark::Copied {
            equal_at,
            source_version,
        } = reading(state, record).watermark()
        else {
            return None;
        };
        let content = self.contents[&state.copy.as_ref().unwrap().mirror.snapshot.0];
        for c in equal_at {
            if c.0 > self.now {
                return Some(format!("claimed future instant t{}", c.0));
            }
            let read_at = state.copy.as_ref().unwrap().read_at.0;
            if self.content_at(c.0) != content
                && !self.excused(c.0, &source_version)
                && !(self.excused(read_at, &source_version)
                    && self
                        .history
                        .iter()
                        .find(|(_, _, v)| Some(ver(*v)) == source_version)
                        .map(|x| x.1)
                        == Some(self.content_at(c.0)))
            {
                return Some(format!(
                    "claimed t{} (record read t{:?}) for a copy read at t{}, but the source held other content",
                    c.0,
                    record
                        .and_then(|r| r.tables.values().next())
                        .map(|s| s.at.0),
                    state.copy.as_ref().unwrap().read_at.0
                ));
            }
        }
        None
    }

    fn violations(&self, skip: u8) -> Vec<(usize, String)> {
        let mut out = Vec::new();
        let latest = self.latest_record();
        if skip & 1 == 0
            && let Some(m) = self.check(&self.stored, latest.as_ref())
        {
            out.push((0, m));
        }
        if skip & 2 == 0
            && let Some(m) = self
                .records
                .iter()
                .find_map(|r| self.check(&self.stored, Some(r)))
        {
            out.push((1, m));
        }
        if skip & 4 == 0
            && let Some(m) = self
                .states
                .iter()
                .find_map(|s| self.check(s, latest.as_ref()))
        {
            out.push((2, m));
        }
        out
    }
}

#[derive(Default)]
struct Stats {
    pub schedules: u64,
    pub failing: [u64; 3],
    pub shortest: [Option<Vec<String>>; 3],
}

fn dfs(w: &World, cfg: &Config, path: &mut Vec<String>, found: u8, st: &mut Stats) {
    let mut found = found;
    for (k, msg) in w.violations(found) {
        found |= 1 << k;
        if st.shortest[k]
            .as_ref()
            .is_none_or(|p| p.len() > path.len() + 1)
        {
            let mut trace = path.clone();
            trace.push(format!("VIOLATION ({}): {msg}", KINDS[k]));
            st.shortest[k] = Some(trace);
        }
    }
    let acts = w.enabled(cfg);
    if acts.is_empty() {
        st.schedules += 1;
        for k in 0..2 {
            if found & (1 << k) != 0 {
                st.failing[k] += 1;
            }
        }
        return;
    }
    for a in acts {
        let mut n = w.clone();
        path.push(n.apply(a));
        dfs(&n, cfg, path, found, st);
        path.pop();
    }
}

fn explore(cfg: &Config) -> Stats {
    let mut st = Stats::default();
    dfs(&World::new(cfg), cfg, &mut Vec::new(), 4, &mut st);
    println!(
        "== {} (run with {} polls per poller): {} complete schedules; failing: fresh {}, record-then-state {}",
        cfg.name, cfg.polls, st.schedules, st.failing[0], st.failing[1]
    );
    for (k, trace) in st.shortest.iter().enumerate() {
        if let Some(trace) = trace {
            println!("-- shortest {} counterexample:", KINDS[k]);
            for line in trace {
                println!("   {line}");
            }
        }
    }
    st
}

const CONFIGS: [Config; 7] = [
    Config {
        name: "sequential poller, 4 polls, 3 source events",
        mode: Mode::Sequential,
        polls: 4,
        source_events: 3,
        writes: true,
        sends_first: false,
        copier: false,
        split_load: false,
    },
    Config {
        name: "sequential poller with a copy, 3 polls, 2 source events",
        mode: Mode::Sequential,
        polls: 3,
        source_events: 2,
        writes: true,
        sends_first: false,
        copier: true,
        split_load: false,
    },
    Config {
        name: "sequential poller, load and store split, with a copy, 2 polls, 2 source events",
        mode: Mode::Sequential,
        polls: 2,
        source_events: 2,
        writes: true,
        sends_first: false,
        copier: true,
        split_load: true,
    },
    Config {
        name: "pipelined poller (two polls in flight), 3 polls, 2 source events",
        mode: Mode::Pipelined,
        polls: 3,
        source_events: 2,
        writes: true,
        sends_first: false,
        copier: false,
        split_load: false,
    },
    Config {
        name: "two pollers on one source (takeover), 2 polls each, 2 source events",
        mode: Mode::TwoPollers,
        polls: 2,
        source_events: 2,
        writes: true,
        sends_first: false,
        copier: false,
        split_load: false,
    },
    Config {
        name: "pipelined poller with a copy, 2 polls, 2 source events",
        mode: Mode::Pipelined,
        polls: 2,
        source_events: 2,
        writes: true,
        sends_first: false,
        copier: true,
        split_load: false,
    },
    Config {
        name: "pipelined poller with a copy, 2 polls sent first, 2 swaps",
        mode: Mode::Pipelined,
        polls: 2,
        source_events: 2,
        writes: false,
        sends_first: true,
        copier: true,
        split_load: false,
    },
];

/// Polls per poller in each family when SUPERHEAVY_FULL_SWEEP is unset.
const CI_POLLS: [usize; 7] = [4, 2, 1, 3, 1, 1, 2];

#[test]
fn schedules() {
    let only: Option<usize> = std::env::var("SCHEDULES_ONLY")
        .ok()
        .map(|s| s.parse().unwrap());
    let full = std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some();
    let mut failed = Vec::new();
    for (i, cfg) in CONFIGS.iter().enumerate() {
        if only.is_some_and(|o| o != i) {
            continue;
        }
        let cfg = Config {
            polls: if full { cfg.polls } else { CI_POLLS[i] },
            ..*cfg
        };
        let st = explore(&cfg);
        if st.failing[0] + st.failing[1] > 0 {
            failed.push(cfg.name);
        }
    }
    assert!(
        failed.is_empty(),
        "poll-first readers saw false claims in: {failed:?}"
    );
}

fn poll_at(sent: i64, read: i64, v: u64) -> Poll {
    Poll {
        table: table(),
        requested_at: SourceInstant(sent),
        observed_at: SourceInstant(read),
        confirms: true,
        observed: Observed::Present {
            version: ver(v),
            rows: 0,
        },
    }
}

fn record_at(sent: i64, read: i64, v: u64) -> PollRecord {
    PollRecord::new(
        table().source,
        SourceInstant(sent),
        None,
        BTreeMap::from([(
            table(),
            Sighting {
                at: SourceInstant(read),
                version: Some(ver(v)),
                confirms: true,
            },
        )]),
        None,
    )
}

fn claims(state: &TableState, record: &PollRecord) -> Vec<i64> {
    match reading(state, Some(record)).watermark() {
        Watermark::Copied { equal_at, .. } => equal_at.iter().map(|t| t.0).collect(),
        Watermark::Unknown { .. } => panic!("not copied"),
    }
}

/// Copy at v1 read at 0. A poll sent at 1 reads v1 at 1 and is published. The table is swapped
/// to v2 at 2. A poll is sent at 3. A new copy begins at 4 and its opening read at 5 sees v2.
/// The table is swapped back to v1 at 6, and the poll sent at 3 reads v1 at 7. Nothing after
/// the opening read that saw v2 may be claimed.
#[test]
fn a_copy_s_opening_read_of_another_version_does_not_stop_confirmation() {
    let mut s = initial();
    assert_eq!(s.observe(&poll_at(1, 1, 1), None), Observation::Unchanged);
    let first = record_at(1, 1, 1);
    s.begin_copy(SourceInstant(4));
    s.open_copy(opened(5, 2)).unwrap();
    s.observe(&poll_at(3, 7, 1), Some(&first));
    let claimed = claims(&s, &record_at(3, 7, 1));
    assert!(
        claimed.iter().all(|t| *t < 2),
        "claimed {claimed:?} while the table held v2 from 2 to 6"
    );
}

/// Copy at v1 read at 0. The table is swapped to v2 at 1. Poller A sends at 2, poller B (taking
/// over) sends at 4. A's poll reads v2 at 5; the table is swapped back to v1 at 6; B's poll reads
/// v1 at 7, is applied (unchanged) and published. A's poll is applied after it and stores the
/// change. Nothing at or after A's read may be claimed.
#[test]
fn a_record_sent_after_the_poll_that_saw_the_change_does_not_confirm() {
    let mut s = initial();
    let b = record_at(4, 7, 1);
    assert_eq!(s.observe(&poll_at(4, 7, 1), None), Observation::Unchanged);
    assert_eq!(s.observe(&poll_at(2, 5, 2), Some(&b)), Observation::Changed);
    let claimed = claims(&s, &b);
    assert!(
        claimed.iter().all(|t| *t < 1),
        "claimed {claimed:?} while the table held v2 from 1 to 5"
    );
}
