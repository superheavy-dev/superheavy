//! The sync controller: one loop that polls a source, records what each poll saw, copies the
//! tables that changed into the mirror and checks every copy's row count against the source.
//!
//! Besides the catalog, the controller writes these objects:
//! - `_superheavy/staging/<key>/<uuid>/`: a copy's staged files, deleted once the copy ends;
//! - `_superheavy/copies/<key>/<instant>.json`: one [`CopyRecord`] per copy;
//! - `_superheavy/pending-copies/<key>/<instant>.json`: the record of a copy whose state commit
//!   is in flight, settled into `copies/` by the next cycle if the controller stopped before it
//!   learned the outcome;
//! - `_superheavy/guard/<key>/<instant>-<check>.json`: one [`GuardEvent`] per guard fire;
//! - `_superheavy/publishes/<source key>/<instant>.json`: the poller that publishes the poll
//!   record sent at that instant, claimed create-only before the publish, so a stored record equal
//!   to the one this controller tried to publish was published by this controller;
//! - `_superheavy/attempts/<key>.json`: the copy attempt that last began on the table, written
//!   before its `begin_copy`, so a copier whose state write conflicts commits only into its own
//!   attempt;
//! - `_superheavy/ineligible/<key>.json`: why a table cannot be mirrored, at which version,
//!   under which revision of the adapter's eligibility rules, and when it was judged.
//!
//! The row-count guard runs at two points. After the writer finishes, its row count must equal
//! the staged row count, or the copy is discarded. At every poll that sees a committed copy's
//! source version, the source's row count must equal the copy's, or the copy is withdrawn from
//! the table's state, so it is never served or confirmed again and the table is copied anew.
//! Equal versions mean equal content, so neither check fires while the source and the writer
//! are right.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use superheavy_core::{
    Catalog, CatalogError, CommitToken, CopyOutcome, Ident, Ineligible, MirrorTable, ObjectPath,
    ObjectStore, Observation, Observed, Poll, PollRecord, PutMode, SourceAdapter, SourceId,
    SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef, TableState,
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

#[derive(Serialize, Deserialize)]
struct IneligibleRecord {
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
    /// The revision of the rules the adapter judges eligibility by. An adapter that starts
    /// mirroring something it refused before must change it.
    pub rules: String,
    /// How long, on the source's clock, a verdict that a table cannot be mirrored stands before
    /// the table is judged again.
    pub rejudge_ineligible_after: Duration,
}

impl Config {
    /// Judges ineligible tables again after 24 hours.
    pub fn new(rules: String) -> Self {
        Self {
            rules,
            rejudge_ineligible_after: Duration::from_secs(24 * 60 * 60),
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
    record_token: Option<CommitToken>,
    unsure_publish: Option<PollRecord>,
    publisher: String,
    claimed: Option<ObjectPath>,
    deposed: bool,
    guard_events: u64,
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
    /// A table recorded as ineligible is skipped only while its version and the config's rules
    /// are unchanged and the verdict is younger than the config's re-judgement interval.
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
        let record_token = catalog.latest_poll(&source).await?.map(|(_, token)| token);
        Ok(Self {
            source,
            config,
            approved,
            adapter,
            catalog,
            store,
            writer,
            record_token,
            unsure_publish: None,
            publisher: uuid::Uuid::new_v4().to_string(),
            claimed: None,
            deposed: false,
            guard_events: 0,
        })
    }

    /// The number of guard events this controller recorded. An event detected again after a
    /// conflict or a restart is recorded and counted once.
    pub fn guard_events(&self) -> u64 {
        self.guard_events
    }

    /// Polls every approved table, stores what changed, publishes the poll record, then
    /// copies the tables that need a copy, one at a time. A table whose copy fails is skipped
    /// until the next cycle, and the cycle returns the first such error after every other table
    /// had its turn.
    pub async fn cycle(&mut self) -> Result<(), ControllerError> {
        if self.deposed {
            return Err(ControllerError::AnotherPoller);
        }
        let latest = self.catalog.latest_poll(&self.source).await?;
        let stored_token = latest.as_ref().map(|(_, token)| token.clone());
        if stored_token != self.record_token {
            match (&self.unsure_publish, &latest) {
                (Some(ours), Some((stored, _))) if ours == stored => {
                    self.record_token = stored_token;
                }
                _ => {
                    self.deposed = true;
                    return Err(ControllerError::AnotherPoller);
                }
            }
        }
        self.unsure_publish = None;
        let latest = latest.map(|(record, _)| record);
        self.settle_pending_copies().await?;

        let tables: Vec<TableRef> = self.approved.keys().cloned().collect();
        let polls = self
            .adapter
            .poll(&tables)
            .await
            .map_err(|e| ControllerError::Poll(e.into()))?;
        let Some(requested_at) = polls.first().map(|p| p.requested_at) else {
            return Ok(());
        };
        if polls.len() != tables.len()
            || polls
                .iter()
                .zip(&tables)
                .any(|(p, t)| p.table != *t || p.requested_at != requested_at)
        {
            return Err(ControllerError::UnexpectedPoll);
        }
        for poll in &polls {
            self.apply(poll, latest.as_ref()).await?;
        }

        let record = PollRecord {
            source: self.source.clone(),
            requested_at,
            tables: polls
                .iter()
                .map(|p| (p.table.clone(), seen(p).cloned()))
                .collect(),
        };
        let claim = self.claim(requested_at).await?;
        let token = match self
            .catalog
            .publish_poll(&record, self.record_token.as_ref())
            .await
        {
            Ok(token) => token,
            Err(CatalogError::Conflict(_)) => match self.catalog.latest_poll(&self.source).await? {
                Some((stored, token)) if stored == record => token,
                _ => {
                    self.deposed = true;
                    return Err(ControllerError::AnotherPoller);
                }
            },
            Err(e) => {
                self.unsure_publish = Some(record);
                return Err(e.into());
            }
        };
        self.record_token = Some(token);
        if let Some(previous) = self.claimed.replace(claim.clone())
            && previous != claim
        {
            self.delete(&previous).await?;
        }

        let mut failed = None;
        for poll in &polls {
            if let Observed::Present { version, rows } = &poll.observed
                && let Err(e) = self.copy(&poll.table, version, *rows, requested_at).await
            {
                failed.get_or_insert(e);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Claims the right to publish the poll record sent at `requested_at`. Only the claim's
    /// holder publishes a record with that send time, so a stored record equal to ours is ours.
    async fn claim(&mut self, requested_at: SourceInstant) -> Result<ObjectPath, ControllerError> {
        let key = TableRef {
            source: self.source.clone(),
            path: Vec::new(),
        }
        .key();
        let path = ObjectPath(format!(
            "_superheavy/publishes/{key}/{}.json",
            requested_at.0
        ));
        let ours = self.publisher.as_bytes().to_vec();
        match self.store.put(&path, ours.clone(), PutMode::Create).await {
            Ok(_) => return Ok(path),
            Err(StoreError::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        if self.store.get(&path).await?.bytes == ours {
            return Ok(path);
        }
        self.deposed = true;
        Err(ControllerError::AnotherPoller)
    }

    async fn apply(
        &mut self,
        poll: &Poll,
        latest: Option<&PollRecord>,
    ) -> Result<(), ControllerError> {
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

    fn poll_guard(&self, state: &mut TableState, poll: &Poll) -> Option<GuardEvent> {
        let Observed::Present { version, rows } = &poll.observed else {
            return None;
        };
        let copy = state.copy.as_ref()?;
        if copy.source_version.as_ref() != Some(version) || copy.rows == *rows {
            return None;
        }
        let event = self.guard_event(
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

    async fn copy(
        &mut self,
        table: &TableRef,
        expected: &SourceVersion,
        polled_rows: u64,
        polled_at: SourceInstant,
    ) -> Result<(), ControllerError> {
        let (mut state, token) = match self.catalog.load(table).await? {
            Some((state, token)) => (state, Some(token)),
            None => (TableState::new(table.clone(), polled_at), None),
        };
        if !state.needs_copy() || self.ineligible_at(table, expected, polled_at).await? {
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
        state.begin_copy(Some(expected.clone()));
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
        let mut record = CopyRecord {
            source: table.source.0.clone(),
            table: names(table),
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
            .copy_staged(
                table,
                &Attempt {
                    id,
                    expected,
                    polled_rows,
                    polled_at,
                    token,
                },
                &staging,
                state,
                &mut record,
            )
            .await;
        let cleaned = self.delete_prefix(&staging).await;
        finished?;
        cleaned?;
        let instant = record.read_at.unwrap_or(polled_at.0);
        self.put_record(COPIES, &record, instant).await?;
        if record.snapshot.is_some() {
            self.delete(&record_path(PENDING_COPIES, table, instant))
                .await?;
        }
        Ok(())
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
                &record_path(prefix, &table, instant),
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
            let committed = self
                .catalog
                .load(&table)
                .await?
                .and_then(|(state, _)| state.copy)
                .is_some_and(|copy| copy.mirror.snapshot.0 == snapshot);
            record.result = if committed {
                CopyResult::Committed
            } else {
                CopyResult::Interrupted
            };
            self.put_record(COPIES, &record, read_at).await?;
            self.delete(&path).await?;
        }
        Ok(())
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), ControllerError> {
        match self.store.delete(path).await {
            Ok(()) | Err(StoreError::NotFound(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    async fn copy_staged(
        &mut self,
        table: &TableRef,
        attempt: &Attempt<'_>,
        staging: &ObjectPath,
        mut state: TableState,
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
                return self
                    .record_ineligible(table, &version, attempt.polled_at, &reasons)
                    .await;
            }
            Ok(CopyOutcome::Staged(staged)) => staged,
        };
        record.read_at = Some(staged.read_at.0);
        record.staged_rows = Some(staged.rows);
        record.staged_bytes = Some(staged.bytes);
        if staged.before == *attempt.expected && staged.rows != attempt.polled_rows {
            record.result = CopyResult::Guard;
            let event = self.guard_event(
                table,
                GuardCheck::Staged,
                staged.read_at,
                attempt.polled_rows,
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
            let event = self.guard_event(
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
        let mut token = attempt.token.clone();
        loop {
            if let Err(refused) =
                state.commit(&staged, written.mirror.clone(), written.metadata.clone())
            {
                record.result = CopyResult::Refused;
                record.error = Some(refused.to_string());
                return Ok(());
            }
            match self.catalog.commit(&state, Some(&token)).await {
                Ok(_) => {
                    record.result = CopyResult::Committed;
                    return Ok(());
                }
                Err(CatalogError::Conflict(_)) => {}
                Err(e) => return Err(e.into()),
            }
            let Some(reloaded) = self.catalog.load(table).await? else {
                record.result = CopyResult::Conflict;
                return Ok(());
            };
            if reloaded
                .0
                .copy
                .as_ref()
                .is_some_and(|copy| copy.mirror.snapshot == snapshot)
            {
                record.result = CopyResult::Committed;
                return Ok(());
            }
            if self.store.get(&attempt_path(table)).await?.bytes != attempt.id.as_bytes() {
                record.result = CopyResult::Refused;
                return Ok(());
            }
            (state, token) = reloaded;
        }
    }

    fn guard_event(
        &self,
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

    async fn record_guard(
        &mut self,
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
            Ok(_) => self.guard_events += 1,
            Err(StoreError::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    fn ineligible_path(table: &TableRef) -> ObjectPath {
        ObjectPath(format!("_superheavy/ineligible/{}.json", table.key()))
    }

    async fn ineligible_at(
        &self,
        table: &TableRef,
        version: &SourceVersion,
        now: SourceInstant,
    ) -> Result<bool, ControllerError> {
        let object = match self.store.get(&Self::ineligible_path(table)).await {
            Ok(object) => object,
            Err(StoreError::NotFound(_)) => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let Ok(stored) = serde_json::from_slice::<IneligibleRecord>(&object.bytes) else {
            return Ok(false);
        };
        Ok(stored.source == table.source.0
            && stored.table == names(table)
            && stored.version == hex(version.as_bytes())
            && stored.rules == self.config.rules
            && now.0
                < stored.judged_at.saturating_add(
                    i64::try_from(self.config.rejudge_ineligible_after.as_nanos())
                        .unwrap_or(i64::MAX),
                ))
    }

    async fn record_ineligible(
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
                };
                IneligibleReason {
                    kind: kind.into(),
                    column: column.map(|c| c.0.clone()),
                    detail,
                }
            })
            .collect();
        let record = IneligibleRecord {
            source: table.source.0.clone(),
            table: names(table),
            version: hex(version.as_bytes()),
            rules: self.config.rules.clone(),
            judged_at: judged_at.0,
            reasons,
        };
        let bytes = serde_json::to_vec(&record).expect("ineligible records always serialize");
        self.store
            .put(&Self::ineligible_path(table), bytes, PutMode::Overwrite)
            .await?;
        Ok(())
    }

    async fn delete_prefix(&self, prefix: &ObjectPath) -> Result<(), ControllerError> {
        for path in self.store.list(prefix).await? {
            self.delete(&path).await?;
        }
        Ok(())
    }
}

/// One copy attempt: what it was begun against and the state token its begin wrote.
struct Attempt<'a> {
    id: String,
    expected: &'a SourceVersion,
    polled_rows: u64,
    polled_at: SourceInstant,
    token: CommitToken,
}

fn attempt_path(table: &TableRef) -> ObjectPath {
    ObjectPath(format!("_superheavy/attempts/{}.json", table.key()))
}

const COPIES: &str = "_superheavy/copies/";
const PENDING_COPIES: &str = "_superheavy/pending-copies/";

fn record_path(prefix: &str, table: &TableRef, instant: i64) -> ObjectPath {
    ObjectPath(format!("{prefix}{}/{instant}.json", table.key()))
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
