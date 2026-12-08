//! The sync controller: it polls a source on an interval, records what each poll saw, copies
//! the tables that changed into the mirror and checks every copy's row count against the source.
//!
//! [`Controller::poll`] and [`Controller::copy`] run concurrently, so a slow copy never delays
//! the polls that confirm every other table: [`Controller::run`] polls on an interval while one
//! copy round at a time runs beside it. One poll and one copy round run at a time per controller.
//! A round first stages every copy it makes, one at a time, and only then writes and commits
//! them, so the source's work for the round runs back to back.
//!
//! Besides the approved tables, the controller polls and copies the tables
//! [`Controller::derive`] names, each laid out as the approved table it derives from: an
//! adapter answers for a derived table as for a table of its own.
//!
//! A poll that fails or goes unanswered past the poll timeout may still have read the source,
//! so every table counts as changed from the send of the last answered poll. A controller that
//! takes over publishes its records with the replaced poller's in-flight mark until a poll
//! timeout after its first publish, then gives up on those polls the same way. When the adapter
//! limits how long the source runs a poll statement, the next answered poll bounds those reads
//! at its [`Poll::requested_at`] plus that limit, and a table nothing else changed is not copied
//! again: a later read of its copy's version clears the change, and a read of another version
//! makes it a change to copy (see [`TableState::observe`]).
//!
//! Besides the catalog, the controller writes these objects:
//! - `_superheavy/staging/<key>/<attempt>/`: a copy attempt's staged files, deleted once the
//!   copy ends. A committed snapshot never refers to them. After each copy round the controller
//!   that holds the epoch deletes every staging directory of its source, since none of its own
//!   copies is running then and no other poller may copy, except those of a table whose state
//!   it cannot read;
//! - `_superheavy/copies/<key>/<instant>-<attempt>.json`: one [`CopyRecord`] per copy attempt;
//! - `_superheavy/pending-copies/<key>/<instant>-<attempt>.json`: the record of a copy whose
//!   state commit is in flight. If the controller stopped before it learned the outcome, the
//!   next controller to publish a poll record settles it: Committed when the table's state holds
//!   its snapshot, otherwise Interrupted after rewriting the state so the attempt can no longer
//!   commit;
//! - `_superheavy/guard/<key>/<instant>-<check>.json`: one [`GuardEvent`] per guard fire;
//! - `_superheavy/publishes/<source key>/<instant>.json`: the poller that publishes the poll
//!   record sent at that instant, claimed create-only before the publish, so a stored record equal
//!   to the one this controller tried to publish was published by this controller. The
//!   controller that published the latest poll record holds the epoch: only it copies, commits
//!   copies and settles pending records;
//! - `_superheavy/eligibility/<key>.json`: the adapter's latest verdict on the table, with the
//!   version and the revision of its eligibility rules it was judged at. A table judged
//!   ineligible is skipped while its version and the rules are unchanged, for at most the
//!   configured re-judgement interval. A mirrored table judged under other rules is copied again
//!   so the current rules judge it, and a copy the current rules refuse is withdrawn. A table the
//!   current rules refuse is left out of every poll record, so no poll confirms its copy.
//!
//! The row-count guard compares counts that equal versions make equal: the staged count with
//! the count of the poll the copy began from when the copy read that version, the writer's count
//! with the staged count, and the count of every later poll that sees a committed copy's version
//! with the copy's. A mismatch discards the copy, or withdraws a committed one so it is never
//! served or confirmed again, and the table is copied anew. None of the checks fires while the
//! source and the writer are right.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use superheavy_core::{
    Catalog, CatalogError, CommitToken, CopyOutcome, CopyOwner, Ident, Ineligible, MirrorTable,
    ObjectPath, ObjectStore, Observation, Observed, Poll, PollRecord, PutMode, Sighting,
    SnapshotId, SourceAdapter, SourceId, SourceInstant, SourceVersion, StagedCopy, StoreError,
    TableRef, TableState, Watermark,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Layout {
    /// The columns the files are sorted on, in order.
    pub sort: Vec<Ident>,
    /// The columns point lookups filter on.
    pub index: Vec<Ident>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Written {
    pub mirror: MirrorTable,
    pub metadata: ObjectPath,
    /// The number of rows in the data files the writer wrote, counted from what it wrote.
    pub rows: u64,
}

pub trait SnapshotWriter {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Writes the snapshot of `staged` for `table`. When this returns, the metadata and every
    /// file it names are durable, and nothing refers to them until the controller commits the
    /// table's state. The staged files are not deleted.
    fn write(
        &self,
        staged: &StagedCopy,
        layout: &Layout,
        table: &TableRef,
    ) -> impl Future<Output = Result<Written, Self::Error>> + Send;
}

#[derive(Debug, thiserror::Error)]
pub enum ControllerError {
    /// Another poller published a poll record for this source after this controller's last
    /// one. This controller stops; every later cycle returns this error.
    #[error("another poller publishes for this source")]
    AnotherPoller,
    #[error("the poll failed: {0}")]
    Poll(Box<dyn std::error::Error + Send + Sync>),
    /// The poll answered for other tables than it was asked for, or its tables do not share
    /// one send time. Nothing from it is stored or published.
    #[error("the poll answered for other tables than it was asked for, or at several times")]
    UnexpectedPoll,
    /// Another poller claimed this poll's send time, perhaps without publishing. Nothing was
    /// published, and the next poll tries again.
    #[error("another poller claimed this poll's send time")]
    ClaimTaken,
    #[error("the poll went unanswered past the poll timeout")]
    PollTimedOut,
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyResult {
    Committed,
    Ineligible,
    SourceFailed,
    WriterFailed,
    /// A row count disagreed: the staged one with the poll's for the same version, or the
    /// writer's with the staged one.
    Guard,
    /// The table's stored state no longer holds this copy attempt, because another copier
    /// committed it or began another.
    Refused,
    /// The table's stored state disappeared after the copy began.
    Conflict,
    /// The state commit is in flight; only pending records hold this result.
    Pending,
    /// The controller stopped during the state commit, and the table's state does not hold the
    /// copy's snapshot.
    Interrupted,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CopyRecord {
    pub source: String,
    pub table: Vec<String>,
    pub attempt: String,
    /// The instant the copy read, in nanoseconds since the Unix epoch.
    pub read_at: Option<i64>,
    pub staged_rows: Option<u64>,
    pub staged_bytes: Option<u64>,
    /// Wall seconds of the source's full copy.
    pub copy_seconds: f64,
    /// Wall seconds of the writer.
    pub write_seconds: Option<f64>,
    /// The Iceberg snapshot the copy wrote, once the writer finished.
    pub snapshot: Option<i64>,
    pub result: CopyResult,
    pub error: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GuardCheck {
    /// The writer wrote another number of rows than the source staged.
    Commit,
    /// The source staged another number of rows than the poll the copy began from reported
    /// for the version the copy read.
    Staged,
    /// A poll that saw the committed copy's version reported another row count.
    Poll,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardEvent {
    pub source: String,
    pub table: Vec<String>,
    pub check: GuardCheck,
    /// The copy's read instant for a commit or staged check, the poll's send time for a poll
    /// check.
    pub at: i64,
    pub expected_rows: u64,
    pub actual_rows: u64,
}

/// Something the controller did, reported as it happens to the sink set with
/// [`Controller::with_events`].
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    /// A poll record was published.
    Poll {
        source: String,
        requested_at: i64,
        /// Where the record holds back confirmations after a takeover, from this instant on.
        held_since: Option<i64>,
        tables: Vec<PolledTable>,
    },
    /// Every approved table counts as changed from `since`.
    Lost {
        source: String,
        since: i64,
        reason: LostReason,
    },
    /// A row-count check ran.
    Guard {
        #[serde(flatten)]
        check: GuardEvent,
        fired: bool,
    },
    /// A copy attempt ended, or the pending record of one was settled after a restart, marked
    /// `recovered`. Either is reported before its copy record is stored and its pending record is
    /// deleted, so a controller that stops at any point leaves the report or the pending record
    /// that reports it again. The record's `attempt` names the copy, so a sink that keeps one
    /// report per attempt drops a recovered one for an attempt it already holds.
    Copy {
        #[serde(flatten)]
        record: CopyRecord,
        recovered: bool,
    },
    /// A copy's snapshot became the table's mirror.
    Commit {
        source: String,
        table: Vec<String>,
        snapshot: i64,
        read_at: i64,
    },
    /// The staging sweep kept the staged files of the table with this key because its state
    /// could not be read, or, with no key, skipped this round because the stored tables could
    /// not be listed.
    StagingKept {
        source: String,
        key: Option<String>,
        error: String,
    },
}

/// What one poll read of one table, and what the catalog claims for it once the poll record
/// is published.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PolledTable {
    pub table: Vec<String>,
    pub observed_at: i64,
    /// The source's row count, absent when the table is missing.
    pub rows: Option<u64>,
    /// The latest instant at which the catalog claims the mirror equals the source, absent
    /// while it claims none.
    pub confirmed_at: Option<i64>,
    /// Whether this poll's read is that instant: the poll moved the claim forward.
    pub confirmed_now: bool,
}

/// Why polls were given up on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LostReason {
    PollFailed,
    PollTimedOut,
    UnexpectedPoll,
    /// The polls of the poller this controller took over from may still have read the source.
    Takeover,
}

#[derive(Serialize, Deserialize)]
struct Verdict {
    source: String,
    table: Vec<String>,
    version: String,
    rules: String,
    judged_at: i64,
    reasons: Vec<IneligibleReason>,
}

#[derive(Serialize, Deserialize)]
struct IneligibleReason {
    kind: String,
    column: Option<String>,
    detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// The revision of the rules the adapter judges eligibility by. Change it whenever the
    /// adapter starts or stops mirroring something, so every table is judged again.
    pub rules: String,
    /// How long, on the source's clock, a verdict that a table cannot be mirrored stands before
    /// the table is judged again.
    pub rejudge_ineligible_after: Duration,
    /// How long a poll may go unanswered before the poller gives up on it. A poller that takes
    /// over holds back confirmations until the polls of the poller it replaced have timed out.
    pub poll_timeout: Duration,
}

impl Config {
    /// Judges ineligible tables again after 24 hours and gives up on a poll after 2 minutes.
    pub fn new(rules: String) -> Self {
        Self {
            rules,
            rejudge_ineligible_after: Duration::from_secs(24 * 60 * 60),
            poll_timeout: Duration::from_secs(120),
        }
    }
}

pub struct Controller<A, C, S, W> {
    source: SourceId,
    config: Config,
    approved: Mutex<BTreeMap<TableRef, Layout>>,
    adapter: A,
    catalog: C,
    store: S,
    writer: W,
    publisher: String,
    poller: tokio::sync::Mutex<Poller>,
    copier: tokio::sync::Mutex<()>,
    published: Mutex<BTreeMap<TableRef, Polled>>,
    guard_events: AtomicU64,
    events: Box<dyn Fn(&Event) + Send + Sync>,
    withdrawing: Box<WithdrawalHook>,
    derived: Mutex<BTreeMap<TableRef, TableRef>>,
}

type WithdrawalHook = dyn Fn(&TableRef, SnapshotId) + Send + Sync;

struct Poller {
    record_token: Option<CommitToken>,
    unsure_publish: Option<PollRecord>,
    claimed: Option<ObjectPath>,
    deposed: bool,
    last_sent: Option<SourceInstant>,
    hold: Option<Hold>,
    unbounded: bool,
}

struct Hold {
    mark: SourceInstant,
    until: Option<tokio::time::Instant>,
}

#[derive(Clone)]
struct Polled {
    version: SourceVersion,
    rows: Option<u64>,
    at: SourceInstant,
}

enum Stored {
    Yes(Box<TableState>, CommitToken),
    Refused,
    Replaced,
}

impl<A, C, S, W> Controller<A, C, S, W>
where
    A: SourceAdapter,
    C: Catalog + Sync,
    S: ObjectStore,
    W: SnapshotWriter,
{
    /// Takes over polling of `source` from its latest published poll record. Every table in
    /// `approved` must belong to `source`.
    pub async fn start(
        source: SourceId,
        config: Config,
        approved: BTreeMap<TableRef, Layout>,
        adapter: A,
        catalog: C,
        store: S,
        writer: W,
    ) -> Result<Self, ControllerError> {
        assert!(approved.keys().all(|t| t.source == source));
        let latest = catalog.latest_poll(&source).await?;
        let hold = latest.as_ref().map(|(record, _)| Hold {
            mark: record
                .in_flight_since
                .map_or(record.requested_at, |m| m.min(record.requested_at)),
            until: None,
        });
        let last_sent = latest.as_ref().map(|(record, _)| record.requested_at);
        let record_token = latest.map(|(_, token)| token);
        Ok(Self {
            source,
            config,
            approved: Mutex::new(approved),
            adapter,
            catalog,
            store,
            writer,
            publisher: uuid::Uuid::new_v4().to_string(),
            poller: tokio::sync::Mutex::new(Poller {
                record_token,
                unsure_publish: None,
                claimed: None,
                deposed: false,
                last_sent,
                hold,
                unbounded: false,
            }),
            copier: tokio::sync::Mutex::new(()),
            published: Mutex::default(),
            guard_events: AtomicU64::new(0),
            events: Box::new(|_| {}),
            withdrawing: Box::new(|_, _| {}),
            derived: Mutex::default(),
        })
    }

    /// Reports every [`Event`] to `sink`, on the task that caused it.
    pub fn with_events(mut self, sink: impl Fn(&Event) + Send + Sync + 'static) -> Self {
        self.events = Box::new(sink);
        self
    }

    /// Calls `hook` with a table and its committed snapshot before every write that withdraws
    /// that snapshot, on the task that withdraws it. The snapshot stays committed until the hook
    /// returns, so a hook that takes the snapshot out of service is done before any reader of
    /// the catalog can see it withdrawn. A write retried after a conflict calls it again.
    pub fn with_withdrawals(
        mut self,
        hook: impl Fn(&TableRef, SnapshotId) + Send + Sync + 'static,
    ) -> Self {
        self.withdrawing = Box::new(hook);
        self
    }

    /// Polls and copies `derived` from the next poll and copy round on, in place of the tables
    /// derived before: each derived table maps to the approved table whose layout its copies
    /// take. A table no longer derived keeps its stored state; [`Controller::withdraw`] takes
    /// its copy out of service.
    /// A derived table whose base is no longer tracked is left out.
    pub fn derive(&self, mut derived: BTreeMap<TableRef, TableRef>) {
        let approved = self.approved.lock().expect("lock poisoned");
        assert!(
            derived
                .keys()
                .all(|table| table.source == self.source && !approved.contains_key(table))
        );
        derived.retain(|_, base| approved.contains_key(base));
        *self.derived.lock().expect("lock poisoned") = derived;
    }

    /// Polls and copies `table`, laid out as `layout`, from the next poll and copy round on.
    pub fn track(&self, table: TableRef, layout: Layout) {
        assert!(table.source == self.source);
        self.approved
            .lock()
            .expect("lock poisoned")
            .insert(table, layout);
    }

    /// Stops polling and copying `table` and the tables derived from it, then withdraws their
    /// committed copies as [`Controller::withdraw`] does, all between two copy rounds, so no
    /// round copies them again once withdrawn. Returns the tables whose copy it withdrew. When
    /// another poller holds the epoch, or a withdrawal fails, the tables stay tracked and it
    /// returns the error.
    pub async fn untrack(&self, table: &TableRef) -> Result<Vec<TableRef>, ControllerError> {
        let _copying = self.copier.lock().await;
        if !self.holds_epoch().await? {
            return Err(ControllerError::AnotherPoller);
        }
        let layout = self.approved.lock().expect("lock poisoned").remove(table);
        let derived: Vec<(TableRef, TableRef)> = {
            let mut derived = self.derived.lock().expect("lock poisoned");
            let gone: Vec<(TableRef, TableRef)> = derived
                .iter()
                .filter(|(_, base)| *base == table)
                .map(|(t, b)| (t.clone(), b.clone()))
                .collect();
            for (t, _) in &gone {
                derived.remove(t);
            }
            gone
        };
        let mut withdrawn = Vec::new();
        for each in std::iter::once(table).chain(derived.iter().map(|(t, _)| t)) {
            match self.withdraw_between_rounds(each).await {
                Ok(true) => withdrawn.push(each.clone()),
                Ok(false) => {}
                Err(e) => {
                    if let Some(layout) = layout {
                        self.approved
                            .lock()
                            .expect("lock poisoned")
                            .insert(table.clone(), layout);
                    }
                    self.derived.lock().expect("lock poisoned").extend(derived);
                    return Err(e);
                }
            }
        }
        Ok(withdrawn)
    }

    /// Withdraws `table`'s committed copy, so no reader serves it and no poll confirms it
    /// again, after the withdrawal hook took it out of service, and returns whether it held
    /// one. Only the controller that holds the epoch withdraws, and never during its own copy
    /// round.
    pub async fn withdraw(&self, table: &TableRef) -> Result<bool, ControllerError> {
        let _copying = self.copier.lock().await;
        self.withdraw_between_rounds(table).await
    }

    async fn withdraw_between_rounds(&self, table: &TableRef) -> Result<bool, ControllerError> {
        loop {
            if !self.holds_epoch().await? {
                return Ok(false);
            }
            let Some((mut state, token)) = self.catalog.load(table).await? else {
                return Ok(false);
            };
            let Some(copy) = &state.copy else {
                return Ok(false);
            };
            (self.withdrawing)(table, copy.mirror.snapshot);
            state.withdraw();
            match self.catalog.commit(&state, Some(&token)).await {
                Ok(_) => return Ok(true),
                Err(CatalogError::Conflict(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }

    fn tables(&self) -> Vec<(TableRef, Layout)> {
        let approved = self.approved.lock().expect("lock poisoned");
        let derived = self.derived.lock().expect("lock poisoned");
        let mut tables: BTreeMap<TableRef, Layout> = approved.clone();
        for (table, base) in derived.iter() {
            if let Some(layout) = approved.get(base) {
                tables.insert(table.clone(), layout.clone());
            }
        }
        tables.into_iter().collect()
    }

    /// The number of guard events this controller recorded. An event detected again after a
    /// conflict or a restart is recorded and counted once.
    pub fn guard_events(&self) -> u64 {
        self.guard_events.load(Ordering::Relaxed)
    }

    /// Polls every `interval` and copies beside the polls until another poller takes over.
    pub async fn run(&self, interval: Duration) -> ControllerError {
        let polling = async {
            loop {
                let next = tokio::time::Instant::now() + interval;
                if let Err(ControllerError::AnotherPoller) = self.poll().await {
                    return ControllerError::AnotherPoller;
                }
                tokio::time::sleep_until(next).await;
            }
        };
        let copying = async {
            loop {
                let next = tokio::time::Instant::now() + interval;
                let _ = self.copy().await;
                tokio::time::sleep_until(next).await;
            }
        };
        tokio::select! {
            stopped = polling => stopped,
            () = copying => unreachable!("the copy loop never ends"),
        }
    }

    /// One poll, then one round of copies.
    pub async fn cycle(&self) -> Result<(), ControllerError> {
        self.poll().await?;
        self.copy().await
    }

    /// Polls every approved table, stores what changed and publishes the poll record. A table
    /// whose state cannot be read is left out of the record, and the poll returns that error
    /// after publishing the rest.
    pub async fn poll(&self) -> Result<(), ControllerError> {
        let mut poller = self.poller.lock().await;
        if poller.deposed {
            return Err(ControllerError::AnotherPoller);
        }
        let latest = self.catalog.latest_poll(&self.source).await?;
        let stored_token = latest.as_ref().map(|(_, token)| token.clone());
        if stored_token != poller.record_token {
            match (&poller.unsure_publish, &latest) {
                (Some(ours), Some((stored, _))) if ours == stored => {
                    poller.record_token = stored_token;
                }
                _ => {
                    poller.deposed = true;
                    return Err(ControllerError::AnotherPoller);
                }
            }
        }
        poller.unsure_publish = None;
        let latest = latest.map(|(record, _)| record);

        let tables: Vec<TableRef> = self.tables().into_iter().map(|(t, _)| t).collect();
        let sent = poller.last_sent.unwrap_or(SourceInstant(i64::MIN));
        let bounding = std::mem::take(&mut poller.unbounded);
        let polls = match tokio::time::timeout(self.config.poll_timeout, self.adapter.poll(&tables))
            .await
        {
            Ok(Ok(polls)) => polls,
            Ok(Err(e)) => {
                poller.unbounded = true;
                self.lose(sent, latest.as_ref(), LostReason::PollFailed)
                    .await?;
                return Err(ControllerError::Poll(e.into()));
            }
            Err(_) => {
                poller.unbounded = true;
                self.lose(sent, latest.as_ref(), LostReason::PollTimedOut)
                    .await?;
                return Err(ControllerError::PollTimedOut);
            }
        };
        let Some(requested_at) = polls.first().map(|p| p.requested_at) else {
            poller.unbounded = bounding;
            return Ok(());
        };
        if polls.len() != tables.len()
            || polls
                .iter()
                .zip(&tables)
                .any(|(p, t)| p.table != *t || p.requested_at != requested_at)
        {
            poller.unbounded = true;
            self.lose(sent, latest.as_ref(), LostReason::UnexpectedPoll)
                .await?;
            return Err(ControllerError::UnexpectedPoll);
        }
        poller.last_sent = Some(requested_at);
        let ended_by = self
            .adapter
            .poll_statement_limit()
            .filter(|_| bounding)
            .map(|limit| {
                SourceInstant(
                    requested_at
                        .0
                        .saturating_add(i64::try_from(limit.as_nanos()).unwrap_or(i64::MAX)),
                )
            });
        let mut failed = None;
        let mut unreadable = BTreeSet::new();
        for poll in &polls {
            match self.apply(poll, latest.as_ref(), ended_by).await {
                Ok(()) => {}
                Err(e @ ControllerError::Catalog(CatalogError::Corrupt { .. })) => {
                    unreadable.insert(poll.table.clone());
                    failed.get_or_insert(e);
                }
                Err(e) => {
                    poller.unbounded |= bounding;
                    return Err(e);
                }
            }
        }
        let polls: Vec<&Poll> = polls
            .iter()
            .filter(|p| !unreadable.contains(&p.table))
            .collect();
        let mut tables = BTreeMap::new();
        for poll in &polls {
            let refused = self.verdict(&poll.table).await.map_or(true, |verdict| {
                verdict.is_some_and(|v| v.rules == self.config.rules && !v.reasons.is_empty())
            });
            if !refused {
                tables.insert(
                    poll.table.clone(),
                    Sighting {
                        at: poll.observed_at,
                        version: seen(poll).cloned(),
                        confirms: poll.confirms,
                    },
                );
            }
        }

        if let Some(Hold {
            mark,
            until: Some(until),
        }) = poller.hold
            && tokio::time::Instant::now() >= until
        {
            poller.unbounded = true;
            self.lose(mark, latest.as_ref(), LostReason::Takeover)
                .await?;
            poller.hold = None;
        }
        let held_since = poller.hold.as_ref().map(|h| h.mark.0);
        let record = PollRecord::new(
            self.source.clone(),
            requested_at,
            poller.hold.as_ref().map(|h| h.mark),
            tables,
            latest.as_ref(),
        );
        let claim = self.claim(requested_at).await?;
        let token = match self
            .catalog
            .publish_poll(&record, poller.record_token.as_ref())
            .await
        {
            Ok(token) => token,
            Err(CatalogError::Conflict(_)) => match self.catalog.latest_poll(&self.source).await? {
                Some((stored, token)) if stored == record => token,
                _ => {
                    poller.deposed = true;
                    return Err(ControllerError::AnotherPoller);
                }
            },
            Err(e) => {
                poller.unsure_publish = Some(record);
                return Err(e.into());
            }
        };
        poller.record_token = Some(token);
        if let Some(hold) = &mut poller.hold {
            hold.until
                .get_or_insert(tokio::time::Instant::now() + self.config.poll_timeout);
        }
        *self.published.lock().expect("lock poisoned") = polls
            .iter()
            .filter_map(|p| match &p.observed {
                Observed::Present { version, rows } => Some((
                    p.table.clone(),
                    Polled {
                        version: version.clone(),
                        rows: *rows,
                        at: requested_at,
                    },
                )),
                Observed::Missing => None,
            })
            .collect();
        if let Some(previous) = poller.claimed.replace(claim.clone())
            && previous != claim
        {
            self.delete(&previous).await?;
        }
        let mut polled = Vec::with_capacity(polls.len());
        for poll in &polls {
            let confirmed_at = match self.catalog.reading(&poll.table).await {
                Ok(reading) => reading.and_then(|reading| match reading.watermark() {
                    Watermark::Copied { equal_at, .. } => equal_at.last().map(|at| at.0),
                    Watermark::Unknown { .. } => None,
                }),
                Err(e) => {
                    failed.get_or_insert(e.into());
                    None
                }
            };
            polled.push(PolledTable {
                table: names(&poll.table),
                observed_at: poll.observed_at.0,
                rows: match &poll.observed {
                    Observed::Present { rows, .. } => *rows,
                    Observed::Missing => None,
                },
                confirmed_at,
                confirmed_now: confirmed_at == Some(poll.observed_at.0),
            });
        }
        (self.events)(&Event::Poll {
            source: self.source.0.clone(),
            requested_at: requested_at.0,
            held_since,
            tables: polled,
        });
        failed.map_or(Ok(()), Err)
    }

    /// Copies every table that needs a copy, against the latest poll this controller
    /// published. The round stages the copies one at a time, reports to the adapter that it
    /// staged its last one, and then writes and commits them in the same order. A table whose
    /// copy fails is skipped until the next round, and the round returns the first such error
    /// after every other table had its turn. Whatever the round did, it then calls
    /// [`SourceAdapter::tidy`].
    pub async fn copy(&self) -> Result<(), ControllerError> {
        let _copying = self.copier.lock().await;
        let copied = self.copy_round().await;
        self.adapter.tidy().await;
        copied
    }

    async fn copy_round(&self) -> Result<(), ControllerError> {
        if !self.holds_epoch().await? {
            return Ok(());
        }
        self.settle_pending_copies().await?;
        let tables = self.tables();
        let mut failed = None;
        let mut begun = Vec::new();
        for (table, layout) in &tables {
            let polled = self
                .published
                .lock()
                .expect("lock poisoned")
                .get(table)
                .cloned();
            let Some(polled) = polled else {
                continue;
            };
            match self.stage(table, layout, &polled).await {
                Ok(Some(copy)) => begun.push(copy),
                Ok(None) => {}
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        if !begun.is_empty() {
            self.adapter.round_staged().await;
        }
        for copy in begun {
            if let Err(e) = self.finish(copy).await {
                failed.get_or_insert(e);
            }
        }
        if let Err(e) = self.remove_abandoned_staging().await {
            failed.get_or_insert(e);
        }
        failed.map_or(Ok(()), Err)
    }

    async fn claim(&self, requested_at: SourceInstant) -> Result<ObjectPath, ControllerError> {
        let path = self.claim_path(requested_at);
        let ours = self.publisher.as_bytes().to_vec();
        match self.store.put(&path, ours.clone(), PutMode::Create).await {
            Ok(_) => return Ok(path),
            Err(StoreError::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        if self.store.get(&path).await?.bytes == ours {
            return Ok(path);
        }
        Err(ControllerError::ClaimTaken)
    }

    fn claim_path(&self, requested_at: SourceInstant) -> ObjectPath {
        let key = TableRef {
            source: self.source.clone(),
            path: Vec::new(),
        }
        .key();
        ObjectPath(format!(
            "_superheavy/publishes/{key}/{}.json",
            requested_at.0
        ))
    }

    async fn holds_epoch(&self) -> Result<bool, ControllerError> {
        Ok(self.epoch_holder().await?.as_deref() == Some(self.publisher.as_bytes()))
    }

    async fn epoch_holder(&self) -> Result<Option<Vec<u8>>, ControllerError> {
        loop {
            let Some((record, _)) = self.catalog.latest_poll(&self.source).await? else {
                return Ok(None);
            };
            match self.store.get(&self.claim_path(record.requested_at)).await {
                Ok(claim) => return Ok(Some(claim.bytes)),
                Err(StoreError::NotFound(_)) => {}
                Err(e) => return Err(e.into()),
            }
            let moved = self
                .catalog
                .latest_poll(&self.source)
                .await?
                .is_some_and(|(latest, _)| latest.requested_at != record.requested_at);
            if !moved {
                return Ok(None);
            }
        }
    }

    async fn fence(&self, table: &TableRef, snapshot: i64) -> Result<bool, ControllerError> {
        loop {
            let Some((mut state, token)) = self.catalog.load(table).await? else {
                return Ok(false);
            };
            if state
                .copy
                .as_ref()
                .is_some_and(|copy| copy.mirror.snapshot.0 == snapshot)
            {
                return Ok(true);
            }
            state.revision += 1;
            match self.catalog.commit(&state, Some(&token)).await {
                Ok(_) => return Ok(false),
                Err(CatalogError::Conflict(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }

    async fn apply(
        &self,
        poll: &Poll,
        latest: Option<&PollRecord>,
        ended_by: Option<SourceInstant>,
    ) -> Result<(), ControllerError> {
        loop {
            let Some((mut state, token)) = self.catalog.load(&poll.table).await? else {
                return Ok(());
            };
            let committed = state.copy.as_ref().map(|copy| copy.mirror.snapshot);
            let bounded = state.end_unanswered(ended_by, &self.publisher) == Observation::Changed;
            let checked = self.poll_guard(&mut state, poll);
            let fired = checked.as_ref().filter(|(_, fired)| *fired);
            let observed = state.observe(poll, latest);
            if observed == Observation::Unchanged && !bounded && fired.is_none() {
                self.report_check(checked);
                return Ok(());
            }
            if let Some((event, _)) = fired {
                if let Some(snapshot) = committed {
                    (self.withdrawing)(&poll.table, snapshot);
                }
                self.record_guard(&poll.table, event).await?;
            }
            match self.catalog.commit(&state, Some(&token)).await {
                Ok(_) => {
                    self.report_check(checked);
                    return Ok(());
                }
                Err(CatalogError::Conflict(_)) => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    async fn lose(
        &self,
        sent: SourceInstant,
        latest: Option<&PollRecord>,
        reason: LostReason,
    ) -> Result<(), ControllerError> {
        (self.events)(&Event::Lost {
            source: self.source.0.clone(),
            since: sent.0,
            reason,
        });
        for (table, _) in self.tables() {
            self.lose_table(&table, sent, latest, true).await?;
        }
        Ok(())
    }

    async fn lose_table(
        &self,
        table: &TableRef,
        sent: SourceInstant,
        latest: Option<&PollRecord>,
        unanswered: bool,
    ) -> Result<(), ControllerError> {
        loop {
            let (mut state, token) = match self.catalog.load(table).await {
                Ok(Some(loaded)) => loaded,
                Ok(None) | Err(CatalogError::Corrupt { .. }) => return Ok(()),
                Err(e) => return Err(e.into()),
            };
            let lost = match self.adapter.poll_statement_limit() {
                Some(_) if unanswered => state.lose_bounded(sent, latest, &self.publisher),
                _ => state.lose(sent, latest),
            };
            if lost == Observation::Unchanged {
                return Ok(());
            }
            match self.catalog.commit(&state, Some(&token)).await {
                Ok(_) => return Ok(()),
                Err(CatalogError::Conflict(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }

    fn poll_guard(&self, state: &mut TableState, poll: &Poll) -> Option<(GuardEvent, bool)> {
        let Observed::Present {
            version,
            rows: Some(rows),
        } = &poll.observed
        else {
            return None;
        };
        let copy = state.copy.as_ref()?;
        if copy.source_version.as_ref() != Some(version) {
            return None;
        }
        let event = guard_event(
            &state.table,
            GuardCheck::Poll,
            poll.requested_at,
            copy.rows,
            *rows,
        );
        let fired = copy.rows != *rows;
        if fired {
            state.copy = None;
            state.retired = None;
            state.revision += 1;
        }
        Some((event, fired))
    }

    fn report_check(&self, checked: Option<(GuardEvent, bool)>) {
        if let Some((check, fired)) = checked {
            (self.events)(&Event::Guard { check, fired });
        }
    }

    async fn stage<'a>(
        &'a self,
        table: &'a TableRef,
        layout: &'a Layout,
        polled: &Polled,
    ) -> Result<Option<Begun<'a, A>>, ControllerError> {
        let (mut state, token) = match self.catalog.load(table).await? {
            Some((state, token)) => (state, Some(token)),
            None => (TableState::new(table.clone(), polled.at), None),
        };
        let verdict = self.verdict(table).await?;
        let judged_now = verdict
            .as_ref()
            .is_some_and(|v| v.rules == self.config.rules);
        let refusal = judged_now && verdict.as_ref().is_some_and(|v| !v.reasons.is_empty());
        let unwithdrawn = refusal && state.copy.is_some();
        let refused_now = verdict.as_ref().is_some_and(|v| {
            refusal
                && v.version == hex(polled.version.as_bytes())
                && polled.at.0
                    < v.judged_at.saturating_add(
                        i64::try_from(self.config.rejudge_ineligible_after.as_nanos())
                            .unwrap_or(i64::MAX),
                    )
        });
        if !unwithdrawn && (refused_now || (!state.needs_copy() && judged_now)) {
            return Ok(None);
        }
        if !self.holds_epoch().await? {
            return Ok(None);
        }
        let id = uuid::Uuid::new_v4().to_string();
        state.begin_copy(polled.at);
        if let Some(copying) = &mut state.copying {
            copying.owner = Some(CopyOwner {
                attempt: id.clone(),
                publisher: self.publisher.clone(),
            });
        }
        let token = match self.catalog.commit(&state, token.as_ref()).await {
            Ok(token) => token,
            Err(CatalogError::Conflict(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        let staging = ObjectPath(format!("{STAGING}{}/{id}/", table.key()));
        let attempt = Attempt {
            id,
            polled: polled.clone(),
            token,
        };
        let mut record = CopyRecord {
            source: table.source.0.clone(),
            table: names(table),
            attempt: attempt.id.clone(),
            read_at: None,
            staged_rows: None,
            staged_bytes: None,
            copy_seconds: 0.0,
            write_seconds: None,
            snapshot: None,
            result: CopyResult::SourceFailed,
            error: None,
        };
        let ended = CopyEnded {
            adapter: &self.adapter,
            table,
            committed: false,
        };
        let opened = self
            .open(table, &attempt, &staging, state, &mut record)
            .await;
        Ok(Some(Begun {
            table,
            layout,
            attempt,
            staging,
            record,
            ended,
            opened,
        }))
    }

    async fn finish(&self, begun: Begun<'_, A>) -> Result<(), ControllerError> {
        let Begun {
            table,
            layout,
            attempt,
            staging,
            mut record,
            mut ended,
            opened,
        } = begun;
        let finished = match opened {
            Ok(Some(opened)) => {
                self.write(table, layout, &attempt, opened, &mut record)
                    .await
            }
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        };
        ended.committed = record.result == CopyResult::Committed;
        drop(ended);
        let cleaned = self.delete_prefix(&staging).await;
        finished?;
        cleaned?;
        (self.events)(&Event::Copy {
            record: record.clone(),
            recovered: false,
        });
        if record.result != CopyResult::Committed && !self.holds_epoch().await? {
            return Ok(());
        }
        let instant = record.read_at.unwrap_or(attempt.polled.at.0);
        self.put_record(COPIES, &record, instant).await?;
        if record.snapshot.is_some() {
            self.delete(&record_path(PENDING_COPIES, table, instant, &attempt.id))
                .await?;
        }
        Ok(())
    }

    async fn open(
        &self,
        table: &TableRef,
        attempt: &Attempt,
        staging: &ObjectPath,
        state: TableState,
        record: &mut CopyRecord,
    ) -> Result<Option<Opened>, ControllerError> {
        let started = Instant::now();
        let copied = self.adapter.full_copy(table, staging).await;
        record.copy_seconds = started.elapsed().as_secs_f64();
        let staged = match copied {
            Err(e) => {
                record.error = Some(e.to_string());
                return Ok(None);
            }
            Ok(CopyOutcome::Ineligible { version, reasons }) => {
                record.result = CopyResult::Ineligible;
                if state.copy.is_some() {
                    let withdraw = |s: &mut TableState| {
                        if let Some(copy) = &s.copy {
                            (self.withdrawing)(table, copy.mirror.snapshot);
                        }
                        s.withdraw();
                        true
                    };
                    self.store_attempt(
                        table,
                        attempt,
                        state,
                        attempt.token.clone(),
                        withdraw,
                        |_| false,
                    )
                    .await?;
                }
                self.record_verdict(table, &version, attempt.polled.at, &reasons)
                    .await?;
                return Ok(None);
            }
            Ok(CopyOutcome::Staged(staged)) => staged,
        };
        let opened = Sighting {
            at: staged.before_at,
            version: Some(staged.before.clone()),
            confirms: false,
        };
        let latest = match staged.lost_since {
            Some(_) => self
                .catalog
                .latest_poll(&self.source)
                .await?
                .map(|(record, _)| record),
            None => None,
        };
        let open = |s: &mut TableState| {
            if let Some(since) = staged.lost_since {
                s.lose_committed(since, latest.as_ref());
            }
            s.open_copy(opened.clone()).is_ok()
        };
        let recorded = |s: &TableState| {
            s.copying
                .as_ref()
                .is_some_and(|c| c.opened.as_ref() == Some(&opened))
        };
        let Stored::Yes(state, token) = self
            .store_attempt(table, attempt, state, attempt.token.clone(), open, recorded)
            .await?
        else {
            if let Some(since) = staged.lost_since {
                self.lose_table(table, since, latest.as_ref(), false)
                    .await?;
            }
            record.result = CopyResult::Refused;
            return Ok(None);
        };
        record.read_at = Some(staged.read_at.0);
        record.staged_rows = Some(staged.rows);
        record.staged_bytes = Some(staged.bytes);
        if let Some(polled_rows) = attempt.polled.rows
            && staged.before == attempt.polled.version
            && staged.after == attempt.polled.version
        {
            let check = guard_event(
                table,
                GuardCheck::Staged,
                staged.read_at,
                polled_rows,
                staged.rows,
            );
            let fired = staged.rows != polled_rows;
            if fired {
                self.record_guard(table, &check).await?;
                record.result = CopyResult::Guard;
            }
            self.report_check(Some((check, fired)));
            if fired {
                return Ok(None);
            }
        }
        Ok(Some(Opened {
            staged,
            state: *state,
            token,
        }))
    }

    async fn write(
        &self,
        table: &TableRef,
        layout: &Layout,
        attempt: &Attempt,
        opened: Opened,
        record: &mut CopyRecord,
    ) -> Result<(), ControllerError> {
        let Opened {
            staged,
            state,
            token,
        } = opened;
        let started = Instant::now();
        let written = self.writer.write(&staged, layout, table).await;
        record.write_seconds = Some(started.elapsed().as_secs_f64());
        let written = match written {
            Ok(written) => written,
            Err(e) => {
                record.result = CopyResult::WriterFailed;
                record.error = Some(e.to_string());
                return Ok(());
            }
        };
        let check = guard_event(
            table,
            GuardCheck::Commit,
            staged.read_at,
            staged.rows,
            written.rows,
        );
        let fired = written.rows != staged.rows;
        if fired {
            self.record_guard(table, &check).await?;
            record.result = CopyResult::Guard;
        }
        self.report_check(Some((check, fired)));
        if fired {
            return Ok(());
        }
        let snapshot = written.mirror.snapshot;
        record.snapshot = Some(snapshot.0);
        record.result = CopyResult::Pending;
        self.put_record(PENDING_COPIES, record, staged.read_at.0)
            .await?;
        let commit = |s: &mut TableState| {
            s.commit(&staged, written.mirror.clone(), written.metadata.clone())
                .is_ok()
        };
        let landed = |s: &TableState| {
            s.copy
                .as_ref()
                .is_some_and(|copy| copy.mirror.snapshot == snapshot)
        };
        record.result = match self
            .store_attempt(table, attempt, state, token, commit, landed)
            .await?
        {
            Stored::Yes(..) => {
                (self.events)(&Event::Commit {
                    source: self.source.0.clone(),
                    table: names(table),
                    snapshot: snapshot.0,
                    read_at: staged.read_at.0,
                });
                self.record_verdict(table, &staged.before, attempt.polled.at, &[])
                    .await?;
                CopyResult::Committed
            }
            Stored::Refused | Stored::Replaced => CopyResult::Refused,
        };
        Ok(())
    }
    async fn store_attempt(
        &self,
        table: &TableRef,
        attempt: &Attempt,
        mut state: TableState,
        mut token: CommitToken,
        change: impl Fn(&mut TableState) -> bool,
        landed: impl Fn(&TableState) -> bool,
    ) -> Result<Stored, ControllerError> {
        loop {
            if !change(&mut state) {
                return Ok(Stored::Refused);
            }
            if !self.holds_epoch().await? {
                return Ok(Stored::Replaced);
            }
            match self.catalog.commit(&state, Some(&token)).await {
                Ok(token) => return Ok(Stored::Yes(Box::new(state), token)),
                Err(CatalogError::Conflict(_)) => {}
                Err(e) => return Err(e.into()),
            }
            let Some(reloaded) = self.catalog.load(table).await? else {
                return Ok(Stored::Replaced);
            };
            if landed(&reloaded.0) {
                return Ok(Stored::Yes(Box::new(reloaded.0), reloaded.1));
            }
            if !owns(&reloaded.0, &attempt.id) {
                return Ok(Stored::Replaced);
            }
            (state, token) = reloaded;
        }
    }

    async fn put_record(
        &self,
        prefix: &str,
        record: &CopyRecord,
        instant: i64,
    ) -> Result<(), ControllerError> {
        let table = TableRef {
            source: SourceId(record.source.clone()),
            path: record.table.iter().cloned().map(Ident).collect(),
        };
        let bytes = serde_json::to_vec(record).expect("copy records always serialize");
        self.store
            .put(
                &record_path(prefix, &table, instant, &record.attempt),
                bytes,
                PutMode::Overwrite,
            )
            .await?;
        Ok(())
    }

    async fn settle_pending_copies(&self) -> Result<(), ControllerError> {
        for path in self.store.list(&ObjectPath(PENDING_COPIES.into())).await? {
            let object = match self.store.get(&path).await {
                Ok(object) => object,
                Err(StoreError::NotFound(_)) => continue,
                Err(e) => return Err(e.into()),
            };
            let Ok(mut record) = serde_json::from_slice::<CopyRecord>(&object.bytes) else {
                continue;
            };
            let (Some(read_at), Some(snapshot)) = (record.read_at, record.snapshot) else {
                continue;
            };
            if record.source != self.source.0 {
                continue;
            }
            let table = TableRef {
                source: self.source.clone(),
                path: record.table.iter().cloned().map(Ident).collect(),
            };
            let mode = if self.fence(&table, snapshot).await? {
                record.result = CopyResult::Committed;
                PutMode::Overwrite
            } else {
                record.result = CopyResult::Interrupted;
                PutMode::Create
            };
            let bytes = serde_json::to_vec(&record).expect("copy records always serialize");
            let settled = record_path(COPIES, &table, read_at, &record.attempt);
            (self.events)(&Event::Copy {
                record,
                recovered: true,
            });
            match self.store.put(&settled, bytes, mode).await {
                Ok(_) | Err(StoreError::PreconditionFailed(_)) => {}
                Err(e) => return Err(e.into()),
            }
            self.delete(&path).await?;
        }
        Ok(())
    }

    async fn remove_abandoned_staging(&self) -> Result<(), ControllerError> {
        let staged = self.store.list(&ObjectPath(STAGING.into())).await?;
        if staged.is_empty() {
            return Ok(());
        }
        let holder = self.epoch_holder().await?;
        if holder.as_deref() != Some(self.publisher.as_bytes()) {
            return Ok(());
        }
        let tables = match self.catalog.tables().await {
            Ok(tables) => tables,
            Err(e) => {
                (self.events)(&Event::StagingKept {
                    source: self.source.0.clone(),
                    key: None,
                    error: e.to_string(),
                });
                return Ok(());
            }
        };
        let mut kept = BTreeSet::new();
        for (key, table) in tables {
            match table {
                Ok(table) if table.source == self.source => {}
                Ok(_) => {
                    kept.insert(key);
                }
                Err(e) => {
                    (self.events)(&Event::StagingKept {
                        source: self.source.0.clone(),
                        key: Some(key.clone()),
                        error: e.to_string(),
                    });
                    kept.insert(key);
                }
            }
        }
        let mut failed = None;
        for path in staged {
            let mut parts = path.0[STAGING.len()..].splitn(3, '/');
            let (Some(key), Some(_)) = (parts.next(), parts.next()) else {
                continue;
            };
            if !kept.contains(key)
                && let Err(e) = self.delete(&path).await
            {
                failed.get_or_insert(e);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    async fn record_guard(
        &self,
        table: &TableRef,
        event: &GuardEvent,
    ) -> Result<(), ControllerError> {
        let check = match event.check {
            GuardCheck::Commit => "commit",
            GuardCheck::Staged => "staged",
            GuardCheck::Poll => "poll",
        };
        let path = ObjectPath(format!(
            "_superheavy/guard/{}/{}-{check}.json",
            table.key(),
            event.at
        ));
        let bytes = serde_json::to_vec(event).expect("guard events always serialize");
        match self.store.put(&path, bytes, PutMode::Create).await {
            Ok(_) => {
                self.guard_events.fetch_add(1, Ordering::Relaxed);
            }
            Err(StoreError::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    async fn verdict(&self, table: &TableRef) -> Result<Option<Verdict>, ControllerError> {
        let object = match self.store.get(&verdict_path(table)).await {
            Ok(object) => object,
            Err(StoreError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(serde_json::from_slice::<Verdict>(&object.bytes)
            .ok()
            .filter(|v| v.source == table.source.0 && v.table == names(table)))
    }

    async fn record_verdict(
        &self,
        table: &TableRef,
        version: &SourceVersion,
        judged_at: SourceInstant,
        reasons: &[Ineligible],
    ) -> Result<(), ControllerError> {
        let reasons = reasons
            .iter()
            .map(|reason| {
                let (kind, column, detail) = match reason {
                    Ineligible::Precision { column, detail } => {
                        ("precision", Some(column), detail.clone())
                    }
                    Ineligible::Collation { column, collation } => {
                        ("collation", Some(column), collation.clone())
                    }
                    Ineligible::UnsupportedType {
                        column,
                        source_type,
                    } => ("unsupported_type", Some(column), source_type.clone()),
                    Ineligible::UnsupportedObject { kind } => {
                        ("unsupported_object", None, kind.clone())
                    }
                    Ineligible::CaseCollision { columns } => (
                        "case_collision",
                        None,
                        columns
                            .iter()
                            .map(|c| c.0.as_str())
                            .collect::<Vec<_>>()
                            .join(", "),
                    ),
                };
                IneligibleReason {
                    kind: kind.into(),
                    column: column.map(|c| c.0.clone()),
                    detail,
                }
            })
            .collect();
        let verdict = Verdict {
            source: table.source.0.clone(),
            table: names(table),
            version: hex(version.as_bytes()),
            rules: self.config.rules.clone(),
            judged_at: judged_at.0,
            reasons,
        };
        let bytes = serde_json::to_vec(&verdict).expect("verdicts always serialize");
        self.store
            .put(&verdict_path(table), bytes, PutMode::Overwrite)
            .await?;
        Ok(())
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), ControllerError> {
        match self.store.delete(path).await {
            Ok(()) | Err(StoreError::NotFound(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    async fn delete_prefix(&self, prefix: &ObjectPath) -> Result<(), ControllerError> {
        for path in self.store.list(prefix).await? {
            self.delete(&path).await?;
        }
        Ok(())
    }
}

struct CopyEnded<'a, A: SourceAdapter> {
    adapter: &'a A,
    table: &'a TableRef,
    committed: bool,
}

impl<A: SourceAdapter> Drop for CopyEnded<'_, A> {
    fn drop(&mut self) {
        self.adapter.copy_ended(self.table, self.committed);
    }
}

struct Attempt {
    id: String,
    polled: Polled,
    token: CommitToken,
}

struct Begun<'a, A: SourceAdapter> {
    table: &'a TableRef,
    layout: &'a Layout,
    attempt: Attempt,
    staging: ObjectPath,
    record: CopyRecord,
    ended: CopyEnded<'a, A>,
    opened: Result<Option<Opened>, ControllerError>,
}

struct Opened {
    staged: StagedCopy,
    state: TableState,
    token: CommitToken,
}

fn guard_event(
    table: &TableRef,
    check: GuardCheck,
    at: SourceInstant,
    expected_rows: u64,
    actual_rows: u64,
) -> GuardEvent {
    GuardEvent {
        source: table.source.0.clone(),
        table: names(table),
        check,
        at: at.0,
        expected_rows,
        actual_rows,
    }
}

fn owns(state: &TableState, attempt: &str) -> bool {
    state
        .copying
        .as_ref()
        .and_then(|c| c.owner.as_ref())
        .is_some_and(|o| o.attempt == attempt)
}

fn verdict_path(table: &TableRef) -> ObjectPath {
    ObjectPath(format!("_superheavy/eligibility/{}.json", table.key()))
}

const COPIES: &str = "_superheavy/copies/";
const PENDING_COPIES: &str = "_superheavy/pending-copies/";
const STAGING: &str = "_superheavy/staging/";

fn record_path(prefix: &str, table: &TableRef, instant: i64, attempt: &str) -> ObjectPath {
    ObjectPath(format!("{prefix}{}/{instant}-{attempt}.json", table.key()))
}

fn seen(poll: &Poll) -> Option<&SourceVersion> {
    match &poll.observed {
        Observed::Present { version, .. } => Some(version),
        Observed::Missing => None,
    }
}

fn names(table: &TableRef) -> Vec<String> {
    table.path.iter().map(|i| i.0.clone()).collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
