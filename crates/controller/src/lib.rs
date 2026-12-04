//! The sync controller: it polls a source on an interval, records what each poll saw, copies
//! the tables that changed into the mirror and checks every copy's row count against the source.
//!
//! [`Controller::poll`] and [`Controller::copy`] run concurrently, so a slow copy never delays
//! the polls that confirm every other table: [`Controller::run`] polls on an interval while one
//! copy at a time runs beside it. One poll and one copy run at a time per controller.
//!
//! A poll that fails or goes unanswered past the poll timeout may still have read the source,
//! so every table counts as changed from the send of the last answered poll and is copied again.
//! A controller that takes over publishes its records with the replaced poller's in-flight mark
//! until a poll timeout after its first publish, then gives up on those polls the same way.
//!
//! Besides the catalog, the controller writes these objects:
//! - `_superheavy/staging/<key>/<uuid>/`: a copy's staged files, deleted once the copy ends;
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
//! - `_superheavy/attempts/<key>.json`: the copy attempt that last began on the table, written
//!   before its `begin_copy`, so a copier whose state write conflicts commits only into its own
//!   attempt;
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
    Catalog, CatalogError, CommitToken, CopyOutcome, Ident, Ineligible, MirrorTable, ObjectPath,
    ObjectStore, Observation, Observed, Poll, PollRecord, PutMode, Sighting, SourceAdapter,
    SourceId, SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef, TableState,
};

/// How the writer lays out a table's data files.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Layout {
    /// The columns the files are sorted on, in order.
    pub sort: Vec<Ident>,
    /// The columns point lookups filter on.
    pub index: Vec<Ident>,
}

/// A snapshot the writer finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Written {
    pub mirror: MirrorTable,
    /// The snapshot's Iceberg metadata file.
    pub metadata: ObjectPath,
    /// The number of rows in the data files the writer wrote, counted from what it wrote.
    pub rows: u64,
}

/// Rewrites a staged copy into the mirror's data files and Iceberg metadata.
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

/// How one copy ended.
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

/// What one copy cost and how it ended, kept for the cost model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CopyRecord {
    pub source: String,
    pub table: Vec<String>,
    /// Names the copy attempt.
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

/// A row count that disagreed with the source.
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

/// The adapter's latest verdict on a table. No reasons means the table can be mirrored.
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

/// How the controller treats tables the adapter cannot mirror.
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
    approved: BTreeMap<TableRef, Layout>,
    adapter: A,
    catalog: C,
    store: S,
    writer: W,
    publisher: String,
    poller: tokio::sync::Mutex<Poller>,
    copier: tokio::sync::Mutex<()>,
    published: Mutex<BTreeMap<TableRef, Polled>>,
    guard_events: AtomicU64,
}

struct Poller {
    record_token: Option<CommitToken>,
    unsure_publish: Option<PollRecord>,
    claimed: Option<ObjectPath>,
    deposed: bool,
    /// The send instant of the latest poll answered; every later poll was sent after it.
    last_sent: Option<SourceInstant>,
    hold: Option<Hold>,
}

/// Confirmations held back after a takeover, from `mark` on, because the replaced poller's
/// polls may still be unanswered. It ends `poll_timeout` after this poller first published.
struct Hold {
    mark: SourceInstant,
    until: Option<tokio::time::Instant>,
}

/// What the latest published poll saw of one present table.
#[derive(Clone)]
struct Polled {
    version: SourceVersion,
    rows: u64,
    at: SourceInstant,
}

enum Stored {
    /// The change is stored, in this state under this token.
    Yes(Box<TableState>, CommitToken),
    /// The change no longer applies to the reloaded state.
    Refused,
    /// The table holds another attempt now, or its state is gone.
    Replaced,
}

impl<A, C, S, W> Controller<A, C, S, W>
where
    A: SourceAdapter,
    C: Catalog,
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
            approved,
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
            }),
            copier: tokio::sync::Mutex::new(()),
            published: Mutex::default(),
            guard_events: AtomicU64::new(0),
        })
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

        let tables: Vec<TableRef> = self.approved.keys().cloned().collect();
        let sent = poller.last_sent.unwrap_or(SourceInstant(i64::MIN));
        let polls = match tokio::time::timeout(self.config.poll_timeout, self.adapter.poll(&tables))
            .await
        {
            Ok(Ok(polls)) => polls,
            Ok(Err(e)) => {
                self.lose(sent, latest.as_ref()).await?;
                return Err(ControllerError::Poll(e.into()));
            }
            Err(_) => {
                self.lose(sent, latest.as_ref()).await?;
                return Err(ControllerError::PollTimedOut);
            }
        };
        let Some(requested_at) = polls.first().map(|p| p.requested_at) else {
            return Ok(());
        };
        if polls.len() != tables.len()
            || polls
                .iter()
                .zip(&tables)
                .any(|(p, t)| p.table != *t || p.requested_at != requested_at)
        {
            self.lose(sent, latest.as_ref()).await?;
            return Err(ControllerError::UnexpectedPoll);
        }
        poller.last_sent = Some(requested_at);
        let mut failed = None;
        let mut unreadable = BTreeSet::new();
        for poll in &polls {
            match self.apply(poll, latest.as_ref()).await {
                Ok(()) => {}
                Err(e @ ControllerError::Catalog(CatalogError::Corrupt { .. })) => {
                    unreadable.insert(poll.table.clone());
                    failed.get_or_insert(e);
                }
                Err(e) => return Err(e),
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
            self.lose(mark, latest.as_ref()).await?;
            poller.hold = None;
        }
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
        failed.map_or(Ok(()), Err)
    }

    /// Copies, one at a time, every table that needs a copy, against the latest poll this
    /// controller published. A table whose copy fails is skipped until the next round, and the
    /// round returns the first such error after every other table had its turn.
    pub async fn copy(&self) -> Result<(), ControllerError> {
        let _copying = self.copier.lock().await;
        if !self.holds_epoch().await? {
            return Ok(());
        }
        self.settle_pending_copies().await?;
        let mut failed = None;
        for table in self.approved.keys() {
            let polled = self
                .published
                .lock()
                .expect("lock poisoned")
                .get(table)
                .cloned();
            if let Some(polled) = polled
                && let Err(e) = self.copy_table(table, &polled).await
            {
                failed.get_or_insert(e);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Claims the right to publish the poll record sent at `requested_at`. Only the claim's
    /// holder publishes a record with that send time, so a stored record equal to ours is ours.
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

    /// Whether this controller published the source's latest poll record, and so holds the
    /// epoch its copy attempts run in.
    async fn holds_epoch(&self) -> Result<bool, ControllerError> {
        loop {
            let Some((record, _)) = self.catalog.latest_poll(&self.source).await? else {
                return Ok(false);
            };
            match self.store.get(&self.claim_path(record.requested_at)).await {
                Ok(claim) => return Ok(claim.bytes == self.publisher.as_bytes()),
                Err(StoreError::NotFound(_)) => {}
                Err(e) => return Err(e.into()),
            }
            let moved = self
                .catalog
                .latest_poll(&self.source)
                .await?
                .is_some_and(|(latest, _)| latest.requested_at != record.requested_at);
            if !moved {
                return Ok(false);
            }
        }
    }

    /// Whether the table's state holds `snapshot`. When it does not, the state is rewritten
    /// first, so an attempt that has not committed `snapshot` yet never can.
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

    async fn apply(&self, poll: &Poll, latest: Option<&PollRecord>) -> Result<(), ControllerError> {
        loop {
            let Some((mut state, token)) = self.catalog.load(&poll.table).await? else {
                return Ok(());
            };
            let event = self.poll_guard(&mut state, poll);
            if state.observe(poll, latest) == Observation::Unchanged && event.is_none() {
                return Ok(());
            }
            if let Some(event) = &event {
                self.record_guard(&poll.table, event).await?;
            }
            match self.catalog.commit(&state, Some(&token)).await {
                Ok(_) => return Ok(()),
                Err(CatalogError::Conflict(_)) => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Gives up, in every approved table, on a poll sent at `sent` whose answer never arrived.
    async fn lose(
        &self,
        sent: SourceInstant,
        latest: Option<&PollRecord>,
    ) -> Result<(), ControllerError> {
        for table in self.approved.keys() {
            loop {
                let (mut state, token) = match self.catalog.load(table).await {
                    Ok(Some(loaded)) => loaded,
                    Ok(None) | Err(CatalogError::Corrupt { .. }) => break,
                    Err(e) => return Err(e.into()),
                };
                if state.lose(sent, latest) == Observation::Unchanged {
                    break;
                }
                match self.catalog.commit(&state, Some(&token)).await {
                    Ok(_) => break,
                    Err(CatalogError::Conflict(_)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(())
    }

    fn poll_guard(&self, state: &mut TableState, poll: &Poll) -> Option<GuardEvent> {
        let Observed::Present { version, rows } = &poll.observed else {
            return None;
        };
        let copy = state.copy.as_ref()?;
        if copy.source_version.as_ref() != Some(version) || copy.rows == *rows {
            return None;
        }
        let event = guard_event(
            &state.table,
            GuardCheck::Poll,
            poll.requested_at,
            copy.rows,
            *rows,
        );
        state.copy = None;
        state.revision += 1;
        Some(event)
    }

    async fn copy_table(&self, table: &TableRef, polled: &Polled) -> Result<(), ControllerError> {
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
            return Ok(());
        }
        let id = uuid::Uuid::new_v4().to_string();
        self.store
            .put(
                &attempt_path(table),
                id.as_bytes().to_vec(),
                PutMode::Overwrite,
            )
            .await?;
        state.begin_copy(polled.at);
        let token = match self.catalog.commit(&state, token.as_ref()).await {
            Ok(token) => token,
            Err(CatalogError::Conflict(_)) => return Ok(()),
            Err(e) => return Err(e.into()),
        };

        let staging = ObjectPath(format!(
            "_superheavy/staging/{}/{}/",
            table.key(),
            uuid::Uuid::new_v4()
        ));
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
        let finished = self
            .copy_staged(table, &attempt, &staging, state, &mut record)
            .await;
        let cleaned = self.delete_prefix(&staging).await;
        finished?;
        cleaned?;
        if record.result != CopyResult::Committed && !self.holds_epoch().await? {
            return Ok(());
        }
        let instant = record.read_at.unwrap_or(polled.at.0);
        self.put_record(COPIES, &record, instant).await?;
        if record.snapshot.is_some() {
            self.delete(&record_path(PENDING_COPIES, table, instant, &attempt.id))
                .await?;
        }
        Ok(())
    }

    async fn copy_staged(
        &self,
        table: &TableRef,
        attempt: &Attempt,
        staging: &ObjectPath,
        state: TableState,
        record: &mut CopyRecord,
    ) -> Result<(), ControllerError> {
        let started = Instant::now();
        let copied = self.adapter.full_copy(table, staging).await;
        record.copy_seconds = started.elapsed().as_secs_f64();
        let staged = match copied {
            Err(e) => {
                record.error = Some(e.to_string());
                return Ok(());
            }
            Ok(CopyOutcome::Ineligible { version, reasons }) => {
                record.result = CopyResult::Ineligible;
                if state.copy.is_some() {
                    let withdraw = |s: &mut TableState| {
                        s.copy = None;
                        s.copying = None;
                        s.revision += 1;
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
                return self
                    .record_verdict(table, &version, attempt.polled.at, &reasons)
                    .await;
            }
            Ok(CopyOutcome::Staged(staged)) => staged,
        };
        let opened = Sighting {
            at: staged.before_at,
            version: Some(staged.before.clone()),
            confirms: false,
        };
        let open = |s: &mut TableState| s.open_copy(opened.clone()).is_ok();
        let recorded = |s: &TableState| {
            s.copying
                .as_ref()
                .is_some_and(|c| c.opened.as_ref() == Some(&opened))
        };
        let Stored::Yes(state, token) = self
            .store_attempt(table, attempt, state, attempt.token.clone(), open, recorded)
            .await?
        else {
            record.result = CopyResult::Refused;
            return Ok(());
        };
        record.read_at = Some(staged.read_at.0);
        record.staged_rows = Some(staged.rows);
        record.staged_bytes = Some(staged.bytes);
        if staged.before == attempt.polled.version
            && staged.after == attempt.polled.version
            && staged.rows != attempt.polled.rows
        {
            record.result = CopyResult::Guard;
            let event = guard_event(
                table,
                GuardCheck::Staged,
                staged.read_at,
                attempt.polled.rows,
                staged.rows,
            );
            return self.record_guard(table, &event).await;
        }

        let started = Instant::now();
        let written = self
            .writer
            .write(&staged, &self.approved[table], table)
            .await;
        record.write_seconds = Some(started.elapsed().as_secs_f64());
        let written = match written {
            Ok(written) => written,
            Err(e) => {
                record.result = CopyResult::WriterFailed;
                record.error = Some(e.to_string());
                return Ok(());
            }
        };
        if written.rows != staged.rows {
            record.result = CopyResult::Guard;
            let event = guard_event(
                table,
                GuardCheck::Commit,
                staged.read_at,
                staged.rows,
                written.rows,
            );
            return self.record_guard(table, &event).await;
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
            .store_attempt(table, attempt, *state, token, commit, landed)
            .await?
        {
            Stored::Yes(..) => {
                self.record_verdict(table, &staged.before, attempt.polled.at, &[])
                    .await?;
                CopyResult::Committed
            }
            Stored::Refused | Stored::Replaced => CopyResult::Refused,
        };
        Ok(())
    }

    /// Applies `change` to the attempt's state and stores it. After a conflict it reloads the
    /// state and applies `change` again while the table still holds this attempt, so polls that
    /// changed the state in between are kept. `landed` recognises a state that already holds
    /// the change, as after a retried write.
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
            if self.store.get(&attempt_path(table)).await?.bytes != attempt.id.as_bytes() {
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
            match self.store.put(&settled, bytes, mode).await {
                Ok(_) | Err(StoreError::PreconditionFailed(_)) => {}
                Err(e) => return Err(e.into()),
            }
            self.delete(&path).await?;
        }
        Ok(())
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

/// One copy attempt: what it was begun against and the state token its begin wrote.
struct Attempt {
    id: String,
    polled: Polled,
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

fn attempt_path(table: &TableRef) -> ObjectPath {
    ObjectPath(format!("_superheavy/attempts/{}.json", table.key()))
}

fn verdict_path(table: &TableRef) -> ObjectPath {
    ObjectPath(format!("_superheavy/eligibility/{}.json", table.key()))
}

const COPIES: &str = "_superheavy/copies/";
const PENDING_COPIES: &str = "_superheavy/pending-copies/";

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
