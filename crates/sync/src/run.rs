use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde_json::{Value as Json, json};
use superheavy_controller::{
    Config, Controller, ControllerError, Event, Layout, SnapshotWriter, Written,
};
use superheavy_core::policy::PolicyStates;
use superheavy_core::{
    Catalog, CatalogError, CommittedCopy, FileCatalog, IcebergLocation, MirrorTable, ObjectPath,
    ObjectStore, SnapshotId, StagedCopy, TableRef,
};
use superheavy_core::{ETag, SourceAdapter, SourceId};
use superheavy_mirror::{
    Base, Destination, LocalCopy, Resources, Snapshot, append_snapshot, build_local_copy,
    local_copy, local_copy_holds, lock_local_copies, read_snapshot, write_snapshot,
};
use superheavy_snowflake::{
    Cancellation, Cancelled, SnowflakeSource, SourceError, Statements, parse_table_name, table_name,
};
use superheavy_store::{DirectoryStore, S3Store};

use crate::auto::{CacheState, Change, Deleting, Proposal, decide};
use crate::changes::{Pending, record_lineage};
use crate::classes::{Adoptions, DaemonSource, Serving};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

const ELIGIBILITY_RULES: &str = "snowflake-1";

pub(crate) struct Timing {
    pub poll_every: Duration,
    pub poll_timeout: Duration,
}

pub(crate) trait MirrorStore: ObjectStore + Clone + Send + Sync + 'static {
    fn url(&self) -> String;
}

impl MirrorStore for DirectoryStore {
    fn url(&self) -> String {
        DirectoryStore::url(self)
    }
}

impl MirrorStore for S3Store {
    fn url(&self) -> String {
        S3Store::url(self)
    }
}

struct Dirs {
    lock: PathBuf,
    local: PathBuf,
    work: PathBuf,
    log: PathBuf,
}

impl Dirs {
    fn new(root: &Path) -> Self {
        Self {
            local: root.join("local"),
            work: root.join("work"),
            log: root.join("events.jsonl"),
            lock: root.join("lock"),
        }
    }
}

#[cfg(test)]
pub(crate) fn shutdown() -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

/// Resolves on SIGTERM or SIGINT, after which a second one exits the process at once. The
/// handlers are installed before this returns, so a signal sent after it returns is never lost.
pub fn shutdown_or_exit() -> std::io::Result<impl Future<Output = ()> + Send> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        tokio::spawn(async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
            eprintln!("superheavy: a second signal arrived; exiting without waiting");
            std::process::exit(1);
        });
    })
}

pub(crate) struct Stop<F> {
    pub signal: F,
    pub statements: Statements,
    pub within: Duration,
}

impl<F: Future<Output = ()>> Stop<F> {
    #[cfg(test)]
    fn on(signal: F) -> Self {
        Self {
            signal,
            statements: Statements::default(),
            within: Duration::from_secs(20),
        }
    }
}

pub(crate) const EXIT_MARGIN: Duration = Duration::from_secs(1);

pub(crate) fn stop_deadline(within: Duration) -> Instant {
    Instant::now() + within.saturating_sub(EXIT_MARGIN).max(within / 2)
}

#[cfg(test)]
type NoReplan = fn(BTreeSet<TableRef>) -> std::future::Ready<Result<Proposal, String>>;

#[cfg(test)]
pub(crate) async fn run<S: MirrorStore>(
    root: &Path,
    approved: BTreeMap<TableRef, Layout>,
    store: S,
    source: impl FnOnce(S) -> SnowflakeSource<S>,
    serving: Serving,
    timing: Timing,
    stop: Stop<impl Future<Output = ()>>,
) -> Result<(), Box<dyn Error>> {
    let source_id = approved
        .keys()
        .next()
        .ok_or("no tables to copy")?
        .source
        .clone();
    run_selecting(
        root,
        source_id,
        approved,
        store,
        source,
        serving,
        timing,
        stop,
        None::<Selector<NoReplan>>,
    )
    .await
}

pub(crate) struct Selector<R> {
    pub every: Duration,
    pub dwell: Duration,
    pub delete_delay: Duration,
    pub replan: R,
}

#[allow(
    clippy::too_many_arguments,
    reason = "each argument is one outside dependency that tests replace"
)]
pub(crate) async fn run_selecting<
    S: MirrorStore,
    R: AsyncFnMut(BTreeSet<TableRef>) -> Result<Proposal, String>,
>(
    root: &Path,
    source_id: SourceId,
    approved: BTreeMap<TableRef, Layout>,
    store: S,
    source: impl FnOnce(S) -> SnowflakeSource<S>,
    serving: Serving,
    timing: Timing,
    stop: Stop<impl Future<Output = ()>>,
    selector: Option<Selector<R>>,
) -> Result<(), Box<dyn Error>> {
    let Stop {
        signal,
        statements,
        within,
    } = stop;
    let mut signal = std::pin::pin!(signal);
    let stopped_starting = async || {
        statements.stop();
        statements.cancel(stop_deadline(within)).await;
        Ok(())
    };
    std::fs::create_dir_all(root)?;
    let dirs = Dirs::new(&root.canonicalize()?);
    let mut cache = CacheState::default();
    let mut etag = None;
    let approved = match &selector {
        None => approved,
        Some(_) => {
            let (state, read) = tokio::select! {
                loaded = CacheState::load(&store, &source_id) => loaded?,
                () = &mut signal => return stopped_starting().await,
            };
            (cache, etag) = (state, read);
            if etag.is_none() && !approved.is_empty() {
                let at = SystemTime::now();
                for (table, layout) in &approved {
                    cache.add(table, layout, at);
                }
                tokio::select! {
                    saved = cache.save(&store, &mut etag) => saved?,
                    () = &mut signal => return stopped_starting().await,
                }
            }
            cache
                .tables(&source_id)?
                .into_iter()
                .map(|(t, (_, layout))| (t, layout))
                .collect()
        }
    };
    std::fs::create_dir_all(&dirs.local)?;
    let url = store.url();
    let (log, truncated) = Log::open(&dirs.lock, &dirs.log)?;
    match std::fs::remove_dir_all(&dirs.work) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => std::fs::create_dir_all(&dirs.work)?,
    }
    let reported = Mutex::new(reported_copies(&dirs.log)?);
    let log = Arc::new(log);
    if let Some(bytes) = truncated {
        log.write(json!({ "event": "log_truncated", "bytes": bytes }));
    }

    let catalog = FileCatalog::new(store.clone());
    for table in approved.keys() {
        let loaded = tokio::select! {
            loaded = catalog.load(table) => loaded?,
            () = &mut signal => return stopped_starting().await,
        };
        let Some(copy) = loaded.and_then(|(state, _)| state.copy) else {
            continue;
        };
        if copy.mirror.iceberg != location(&url, &history(&copy.metadata)) {
            return Err(format!(
                "{} is copied at {}, not under {url}; run on the store it was copied to",
                names(table).join("."),
                copy.mirror.iceberg.0,
            )
            .into());
        }
    }
    let Serving {
        policies,
        serve_as,
        warehouse,
    } = serving;
    let adopted = Adoptions::default();
    let pending = Pending::default();
    let source = DaemonSource::new(source(store.clone()), store.clone(), serve_as, warehouse, {
        let log = log.clone();
        move |line| log.write(line)
    })
    .serving_in_place(url.clone(), adopted.clone())
    .syncing_changes(pending.clone());
    let (source, mut round_reads) = match &policies {
        Some(_) => {
            let (requests, received) = tokio::sync::mpsc::channel(1);
            (
                source.reading_policies_in_copy_rounds(requests),
                Some(received),
            )
        }
        None => (source, None),
    };
    let tables: Vec<TableRef> = approved.keys().cloned().collect();
    let tracked: Arc<Mutex<BTreeMap<TableRef, Layout>>> = Arc::new(Mutex::new(approved.clone()));
    let snapshot = || tracked.lock().expect("lock poisoned").clone();
    let resumed_from = tokio::select! {
        latest = catalog.latest_poll(&source_id) => latest?,
        () = &mut signal => return stopped_starting().await,
    }
    .map(|(record, _)| record.requested_at.0);
    log.write(json!({
        "event": "started",
        "source": source_id.0,
        "tables": tables.iter().map(names).collect::<Vec<_>>(),
        "resumed_from": resumed_from,
    }));

    let written: Arc<Mutex<BTreeMap<i64, (Snapshot, superheavy_mirror::Layout)>>> = Arc::default();
    let withdrawn: Arc<Mutex<BTreeSet<i64>>> = Arc::default();
    let committed: Arc<Mutex<Vec<i64>>> = Arc::default();
    let latest: Latest = Arc::default();
    let writer = MirrorWriter {
        store: store.clone(),
        catalog: FileCatalog::new(store.clone()),
        url: url.clone(),
        work: dirs.work.clone(),
        written: written.clone(),
        adopted: adopted.clone(),
        pending: pending.clone(),
    };
    let mut config = Config::new(ELIGIBILITY_RULES.into());
    config.poll_timeout = timing.poll_timeout;
    let controller = tokio::select! {
        started = Controller::start(
            source_id.clone(),
            config,
            approved,
            &source,
            catalog,
            store.clone(),
            writer,
        ) => started?,
        () = &mut signal => return stopped_starting().await,
    }
    .with_events({
        let (log, written, committed, latest) = (
            log.clone(),
            written.clone(),
            committed.clone(),
            latest.clone(),
        );
        move |event| {
            let mut line = serde_json::to_value(event).expect("events always serialize");
            if let Event::Copy { record, recovered } = event {
                let new = reported
                    .lock()
                    .expect("lock poisoned")
                    .insert(record.attempt.clone());
                if new || !recovered {
                    log.write_synced(line);
                }
                return;
            }
            if let Event::Commit {
                snapshot, table, ..
            } = event
            {
                latest
                    .lock()
                    .expect("lock poisoned")
                    .insert(table.clone(), *snapshot);
                line["sequence"] = json!(
                    written
                        .lock()
                        .expect("lock poisoned")
                        .get(snapshot)
                        .map(|(s, _)| s.sequence_number)
                );
                committed.lock().expect("lock poisoned").push(*snapshot);
            }
            log.write(line);
        }
    })
    .with_withdrawals({
        let (log, withdrawn) = (log.clone(), withdrawn.clone());
        let local = dirs.local.clone();
        move |table, snapshot| {
            withdrawn.lock().expect("lock poisoned").insert(snapshot.0);
            log.write_some(remove_local_copies(&local, table, None));
        }
    });

    let local_catalog = Arc::new(FileCatalog::new(store.clone()));
    let (stopping, stopped) = watch::channel(false);
    let (polled, first_poll) = watch::channel(false);
    let polling = async {
        let mut stopped = stopped.clone();
        let outcome = loop {
            let next = Instant::now() + timing.poll_every;
            match controller.poll().await {
                Err(ControllerError::AnotherPoller) => break Err(ControllerError::AnotherPoller),
                Err(e) => {
                    log.write(json!({ "event": "error", "during": "poll", "error": e.to_string() }))
                }
                Ok(()) => {
                    polled.send_replace(true);
                }
            }
            if rest(&mut stopped, next).await {
                break Ok(());
            }
        };
        stopping.send_replace(true);
        outcome
    };
    let local_copies = LocalCopies {
        store: &store,
        catalog: &local_catalog,
        url: &url,
        dirs: &dirs,
        withdrawn: &withdrawn,
        latest: &latest,
    };
    let copying = async {
        let mut stopped = stopped.clone();
        for (table, layout) in &snapshot() {
            for line in local_copies.converge(table, layout).await {
                log.write(line);
            }
        }
        loop {
            let next = Instant::now() + timing.poll_every;
            let layouts = snapshot();
            let tables: Vec<TableRef> = layouts.keys().cloned().collect();
            source.copy_round_starts().await;
            let refreshed = Box::pin(source.refresh(&tables)).await;
            controller.derive(refreshed.derived.clone());
            for table in &refreshed.retired {
                match controller.withdraw(table).await {
                    Ok(false) => {}
                    Ok(true) => {
                        log.write(json!({ "event": "class_withdrawn", "table": names(table) }))
                    }
                    Err(e) => log.write(json!({
                        "event": "error",
                        "during": "classes",
                        "table": names(table),
                        "error": e.to_string(),
                    })),
                }
            }
            if let Err(e) = Box::pin(controller.copy()).await {
                log.write(json!({ "event": "error", "during": "copy", "error": e.to_string() }));
            }
            source.copy_round_ended();
            adopted.lock().expect("lock poisoned").clear();
            let built: Vec<(Snapshot, superheavy_mirror::Layout)> = {
                let ids = std::mem::take(&mut *committed.lock().expect("lock poisoned"));
                let mut written = written.lock().expect("lock poisoned");
                let built = ids.iter().filter_map(|id| written.remove(id)).collect();
                written.clear();
                built
            };
            for (snapshot, layout) in built {
                let built = build_local_copy(
                    &store,
                    &snapshot,
                    &layout,
                    &dirs.local.join(snapshot.mirror.table.key()),
                    &dirs.work,
                    Resources::default(),
                    still_committed(&local_catalog, &withdrawn, &latest, &snapshot.mirror),
                )
                .await;
                log.write(local_copy_event(&snapshot.mirror, built));
            }
            let tracked_now = snapshot();
            for (table, base) in tables.iter().map(|t| (t, t)).chain(&refreshed.derived) {
                let Some(layout) = tracked_now.get(base) else {
                    continue;
                };
                for line in local_copies.converge(table, layout).await {
                    log.write(line);
                }
            }
            if rest(&mut stopped, next).await {
                return;
            }
        }
    };
    let census = async {
        loop {
            let next = Instant::now() + source.snowflake().sibling_check_interval();
            let tables: Vec<TableRef> = snapshot().into_keys().collect();
            log.write(match source.snowflake().check_siblings(&tables).await {
                Ok(()) => json!({ "event": "census" }),
                Err(e) => {
                    let mut line = json!({ "event": "census", "error": e.to_string() });
                    if let Err(SourceError::ContainersUnlisted { since, .. }) =
                        source.snowflake().require_containers_listed()
                    {
                        line["copies_held_since"] = json!(since);
                    }
                    line
                }
            });
            tokio::time::sleep_until(next).await;
        }
    };

    let policy_states = PolicyStates::new(&store);
    let policies = async {
        let (Some(poller), Some(round_reads)) = (&policies, &mut round_reads) else {
            return std::future::pending().await;
        };
        let read = async |in_copy_round: bool| {
            let tables: Vec<TableRef> = snapshot().into_keys().collect();
            let mut poll = crate::policies::poll(poller, &policy_states, &tables).await;
            if in_copy_round {
                poll.line["copy_round"] = json!(true);
            }
            log.write(poll.line.take());
            poll
        };
        read_policies_on_schedule(poller.every(), round_reads, read, async || {
            source.policies_read().await
        })
        .await
    };
    let census = async { tokio::join!(census, policies).0 };

    let selecting = async {
        let Some(mut selector) = selector else {
            return Ok(());
        };
        let mut stopped = stopped.clone();
        let mut first_poll = first_poll.clone();
        tokio::select! {
            _ = stopped.wait_for(|s| *s) => return Ok(()),
            _ = first_poll.wait_for(|p| *p) => {}
        }
        let lost = loop {
            let next = Instant::now() + selector.every;
            let mut selection = Selection {
                controller: &controller,
                tracked: &tracked,
                cache: &mut cache,
                etag: &mut etag,
                store: &store,
                log: &log,
                delete_delay: selector.delete_delay,
            };
            if let Err(e) = selection.resume(&source_id).await {
                break e;
            }
            let cached = selection.cached(&source_id);
            match (selector.replan)(cached.keys().cloned().collect()).await {
                Err(e) => log.write(json!({ "event": "error", "during": "replan", "error": e })),
                Ok(proposal) => {
                    let changes = decide(
                        &cached,
                        &proposal,
                        SystemTime::now(),
                        selector.dwell,
                        free_bytes(&dirs.local),
                    );
                    log.write(json!({
                        "event": "replan",
                        "window": { "from": proposal.window.0, "to": proposal.window.1 },
                        "copied": cached.keys().map(table_name).collect::<Vec<_>>(),
                        "changes": changes.len(),
                    }));
                    let mut applied = Ok(());
                    for change in changes {
                        applied = selection.apply(change, &proposal).await;
                        if applied.is_err() {
                            break;
                        }
                    }
                    if let Err(e) = applied {
                        break e;
                    }
                }
            }
            if rest(&mut stopped, next).await {
                return Ok(());
            }
        };
        stopping.send_replace(true);
        Err(lost)
    };

    let mut work = Box::pin(async {
        match tokio::join!(polling, copying, selecting) {
            (_, _, Err(lost)) => Err::<(), Box<dyn Error>>(lost.into()),
            (polled, _, Ok(())) => polled.map_err(Into::into),
        }
    });
    let mut census = Box::pin(census);
    let signal = async {
        tokio::select! {
            () = signal => {}
            () = log.broken.notified() => {}
        }
    };
    let ended = tokio::select! {
        outcome = &mut work => Some(outcome),
        () = signal => None,
        _ = &mut census => unreachable!("the census never ends"),
    };
    let outcome = match ended {
        Some(outcome) => outcome,
        None => {
            let deadline = stop_deadline(within);
            log.write(json!({ "event": "stopping", "within_seconds": within.as_secs_f64() }));
            statements.stop();
            drop(work);
            drop(census);
            for cancelled in statements.cancel(deadline).await {
                log.write(cancelled_event(cancelled));
            }
            Ok(())
        }
    };
    log.write(json!({
        "event": "stopped",
        "error": outcome.as_ref().err().map(ToString::to_string),
    }));
    if let Some(e) = log.failure() {
        return Err(
            format!("the event log could not be written, so the trace is incomplete: {e}").into(),
        );
    }
    outcome
}

fn cancelled_event(cancelled: Cancelled) -> Json {
    let (outcome, error) = match cancelled.outcome {
        Cancellation::Confirmed => ("confirmed", None),
        Cancellation::Failed(error) => ("failed", Some(error)),
        Cancellation::TimedOut => ("timed_out", None),
    };
    json!({
        "event": "cancelled",
        "statement": cancelled.statement,
        "handle": cancelled.handle,
        "outcome": outcome,
        "error": error,
    })
}

struct LocalCopies<'a, S> {
    store: &'a S,
    catalog: &'a Arc<FileCatalog<S>>,
    url: &'a str,
    dirs: &'a Dirs,
    withdrawn: &'a Arc<Mutex<BTreeSet<i64>>>,
    latest: &'a Latest,
}

impl<S: MirrorStore> LocalCopies<'_, S> {
    async fn converge(&self, table: &TableRef, layout: &Layout) -> Vec<Json> {
        let committed = match self.catalog.load(table).await {
            Ok(state) => state.and_then(|(state, _)| state.copy),
            Err(e) => {
                return vec![json!({
                    "event": "error",
                    "during": "local_copy",
                    "table": names(table),
                    "error": e.to_string(),
                })];
            }
        };
        let dir = self.dirs.local.join(table.key());
        let mut lines = Vec::new();
        if let Some(copy) = &committed
            && copy
                .metadata
                .0
                .starts_with(&format!("mirror/{}/", table.key()))
            && !blocking({
                let (dir, snapshot) = (dir.clone(), copy.mirror.snapshot);
                move || {
                    installed(&dir)
                        .iter()
                        .any(|held| held.snapshot == snapshot && local_copy_holds(held))
                }
            })
            .await
            && !self
                .withdrawn
                .lock()
                .expect("lock poisoned")
                .contains(&copy.mirror.snapshot.0)
        {
            let built = self.rebuild(copy, layout, &dir).await;
            lines.push(local_copy_event(&copy.mirror, built));
        }
        lines.extend(
            blocking({
                let (local, table) = (self.dirs.local.clone(), table.clone());
                let keep = committed.map(|copy| copy.mirror.snapshot);
                move || remove_local_copies(&local, &table, keep)
            })
            .await,
        );
        lines
    }

    async fn rebuild(
        &self,
        copy: &CommittedCopy,
        layout: &Layout,
        dir: &Path,
    ) -> Result<LocalCopy, superheavy_mirror::Error> {
        let root = history(&copy.metadata);
        let destination = Destination {
            table: copy.mirror.table.clone(),
            location: location(self.url, &root),
            root,
        };
        let snapshot = read_snapshot(
            self.store,
            &destination,
            &copy.metadata,
            copy.mirror.snapshot,
            copy.columns.clone(),
        )
        .await?;
        blocking({
            let (dir, table_uuid) = (dir.to_path_buf(), snapshot.table_uuid);
            move || -> Result<(), superheavy_mirror::Error> {
                let broken = match local_copy(&dir, table_uuid) {
                    Ok(held) => held.is_some_and(|held| !local_copy_holds(&held)),
                    Err(_) => true,
                };
                if broken {
                    let _lock = lock_local_copies(&dir)?;
                    std::fs::remove_dir_all(dir.join(table_uuid.to_string()))?;
                }
                Ok(())
            }
        })
        .await?;
        let withheld = layout
            .sort
            .iter()
            .chain(&layout.index)
            .filter(|ident| !copy.columns.iter().any(|column| column.name == **ident))
            .cloned()
            .collect();
        build_local_copy(
            self.store,
            &snapshot,
            &copy_layout(layout, &withheld),
            dir,
            &self.dirs.work,
            Resources::default(),
            still_committed(self.catalog, self.withdrawn, self.latest, &copy.mirror),
        )
        .await
    }
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
}

fn installed(dir: &Path) -> Vec<LocalCopy> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| {
            let uuid = uuid::Uuid::parse_str(entry.ok()?.file_name().to_str()?).ok()?;
            local_copy(dir, uuid).ok().flatten()
        })
        .collect()
}

type Latest = Arc<Mutex<BTreeMap<Vec<String>, i64>>>;

async fn still_committed<S: MirrorStore>(
    catalog: &FileCatalog<S>,
    withdrawn: &Arc<Mutex<BTreeSet<i64>>>,
    latest: &Latest,
    mirror: &MirrorTable,
) -> impl FnOnce() -> bool + Send + 'static {
    let id = mirror.snapshot.0;
    let committed = catalog
        .load(&mirror.table)
        .await
        .ok()
        .flatten()
        .and_then(|(state, _)| state.copy)
        .is_some_and(|copy| copy.mirror.snapshot.0 == id);
    let (withdrawn, latest, table) = (withdrawn.clone(), latest.clone(), names(&mirror.table));
    move || {
        committed
            && !withdrawn.lock().expect("lock poisoned").contains(&id)
            && latest
                .lock()
                .expect("lock poisoned")
                .get(&table)
                .is_none_or(|latest| *latest == id)
    }
}

fn local_copy_event(
    mirror: &MirrorTable,
    built: Result<LocalCopy, superheavy_mirror::Error>,
) -> Json {
    match built {
        Ok(copy) => json!({
            "event": "local_copy",
            "table": names(&mirror.table),
            "snapshot": copy.snapshot.0,
            "sequence": copy.sequence_number,
            "path": copy.path,
        }),
        Err(e) => json!({
            "event": "local_copy",
            "table": names(&mirror.table),
            "snapshot": mirror.snapshot.0,
            "error": e.to_string(),
        }),
    }
}

fn remove_local_copies(local: &Path, table: &TableRef, keep: Option<SnapshotId>) -> Option<Json> {
    let dir = local.join(table.key());
    let removed = (|| -> Result<Vec<PathBuf>, superheavy_mirror::Error> {
        let _lock = lock_local_copies(&dir)?;
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut removed = Vec::new();
        for entry in entries {
            let path = entry?.path();
            let Some(uuid) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| uuid::Uuid::parse_str(name).ok())
            else {
                continue;
            };
            let holds = local_copy(&dir, uuid)
                .ok()
                .flatten()
                .map(|copy| copy.snapshot);
            if keep.is_none() || holds != keep {
                std::fs::remove_dir_all(&path)?;
                removed.push(path);
                continue;
            }
            for entry in std::fs::read_dir(&path)? {
                let path = entry?.path();
                let unfinished =
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| {
                            name.contains(".building")
                                || (name.starts_with("current.") && name.ends_with(".tmp"))
                        });
                if unfinished {
                    std::fs::remove_file(&path)?;
                    removed.push(path);
                }
            }
        }
        Ok(removed)
    })();
    match removed {
        Ok(removed) if removed.is_empty() => None,
        Ok(removed) => Some(json!({
            "event": "local_copy_removed",
            "table": names(table),
            "paths": removed,
        })),
        Err(e) => Some(json!({
            "event": "error",
            "during": "local_copy",
            "table": names(table),
            "error": e.to_string(),
        })),
    }
}

pub(crate) fn history(metadata: &ObjectPath) -> ObjectPath {
    ObjectPath(
        metadata
            .0
            .rsplit_once("/metadata/")
            .map_or(metadata.0.as_str(), |(root, _)| root)
            .to_owned(),
    )
}

#[cfg(test)]
pub(crate) fn directory_store(root: &Path) -> std::io::Result<DirectoryStore> {
    std::fs::create_dir_all(root)?;
    DirectoryStore::open(&root.canonicalize()?.join("store"))
}

fn location(url: &str, history: &ObjectPath) -> IcebergLocation {
    IcebergLocation(format!("{url}{}", history.0))
}

async fn rest(stopped: &mut watch::Receiver<bool>, until: Instant) -> bool {
    tokio::select! {
        _ = stopped.wait_for(|s| *s) => true,
        () = tokio::time::sleep_until(until) => false,
    }
}

fn names(table: &TableRef) -> Vec<String> {
    table.path.iter().map(|i| i.0.clone()).collect()
}

struct Log {
    _lock: File,
    file: Mutex<File>,
    failed: Mutex<Option<String>>,
    broken: Notify,
}

impl Log {
    fn open(lock: &Path, path: &Path) -> std::io::Result<(Self, Option<u64>)> {
        let lock_file = File::create(lock)?;
        if let Err(e) = lock_file.try_lock() {
            return Err(match e {
                std::fs::TryLockError::WouldBlock => std::io::Error::other(format!(
                    "another sync daemon holds {}; run one sync daemon per work_dir",
                    lock.display()
                )),
                std::fs::TryLockError::Error(e) => e,
            });
        }
        let truncated = match std::fs::metadata(path) {
            Ok(metadata) if metadata.is_file() => {
                let mut file = OpenOptions::new().read(true).write(true).open(path)?;
                let complete = complete_lines(&mut file, metadata.len())?;
                (complete < metadata.len())
                    .then(|| -> std::io::Result<u64> {
                        file.set_len(complete)?;
                        Ok(metadata.len() - complete)
                    })
                    .transpose()?
            }
            _ => None,
        };
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok((
            Self {
                _lock: lock_file,
                file: Mutex::new(file),
                failed: Mutex::default(),
                broken: Notify::new(),
            },
            truncated,
        ))
    }

    fn write(&self, line: Json) {
        self.append(line, false);
    }

    fn write_synced(&self, line: Json) {
        self.append(line, true);
    }

    fn append(&self, mut line: Json, sync: bool) {
        line["logged_at"] = json!(humantime::format_rfc3339_millis(SystemTime::now()).to_string());
        let mut bytes = line.to_string().into_bytes();
        bytes.push(b'\n');
        let mut file = self.file.lock().expect("lock poisoned");
        let written = file
            .write_all(&bytes)
            .and_then(|()| if sync { file.sync_data() } else { Ok(()) });
        if let Err(e) = written {
            let mut failed = self.failed.lock().expect("lock poisoned");
            if failed.is_none() {
                *failed = Some(e.to_string());
                self.broken.notify_one();
            }
        }
    }

    fn write_some(&self, line: Option<Json>) {
        if let Some(line) = line {
            self.write(line);
        }
    }

    fn failure(&self) -> Option<String> {
        self.failed.lock().expect("lock poisoned").clone()
    }
}

fn reported_copies(path: &Path) -> std::io::Result<HashSet<String>> {
    if !std::fs::metadata(path)?.is_file() {
        return Ok(HashSet::new());
    }
    let text = std::fs::read(path)?;
    Ok(text
        .split(|b| *b == b'\n')
        .filter_map(|line| serde_json::from_slice::<Json>(line).ok())
        .filter(|line| line["event"] == "copy")
        .filter_map(|line| line["attempt"].as_str().map(String::from))
        .collect())
}

fn complete_lines(file: &mut File, len: u64) -> std::io::Result<u64> {
    let mut end = len;
    let mut chunk = vec![0; 64 * 1024];
    while end > 0 {
        let start = end.saturating_sub(chunk.len() as u64);
        let part = &mut chunk[..usize::try_from(end - start).expect("at most a chunk")];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(part)?;
        if let Some(newline) = part.iter().rposition(|b| *b == b'\n') {
            return Ok(start + newline as u64 + 1);
        }
        end = start;
    }
    Ok(0)
}

fn copy_layout(
    layout: &Layout,
    withheld: &BTreeSet<superheavy_core::Ident>,
) -> superheavy_mirror::Layout {
    let kept = |ident: &&superheavy_core::Ident| !withheld.contains(*ident);
    superheavy_mirror::Layout {
        sort_by: layout.sort.iter().filter(kept).cloned().collect(),
        index_on: layout.index.iter().filter(kept).cloned().collect(),
    }
}

#[derive(Debug, thiserror::Error)]
enum WriteError {
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Mirror(#[from] superheavy_mirror::Error),
    #[error(transparent)]
    Store(#[from] superheavy_core::StoreError),
    #[error("the copy a delta extends is no longer the table's committed copy")]
    BaseMoved,
}

struct MirrorWriter<S> {
    store: S,
    catalog: FileCatalog<S>,
    url: String,
    work: PathBuf,
    written: Arc<Mutex<BTreeMap<i64, (Snapshot, superheavy_mirror::Layout)>>>,
    adopted: Adoptions,
    pending: Pending,
}

impl<S: MirrorStore> SnapshotWriter for MirrorWriter<S> {
    type Error = WriteError;

    async fn write(
        &self,
        staged: &StagedCopy,
        layout: &Layout,
        table: &TableRef,
    ) -> Result<Written, WriteError> {
        let adopted = self
            .adopted
            .lock()
            .expect("lock poisoned")
            .remove(&(table.clone(), staged.read_at));
        if let Some(adopted) = adopted.filter(|_| staged.files.is_empty()) {
            return Ok(Written {
                mirror: adopted.mirror,
                metadata: adopted.metadata,
                rows: adopted.rows,
            });
        }
        let staged_as = self
            .pending
            .lock()
            .expect("lock poisoned")
            .remove(&(table.clone(), staged.read_at));
        let owned = format!("mirror/{}/", table.key());
        let committed = self
            .catalog
            .load(table)
            .await?
            .and_then(|(state, _)| state.copy);
        let previous = committed
            .as_ref()
            .map(|copy| copy.metadata.clone())
            .filter(|metadata| metadata.0.starts_with(&owned));
        let root = previous.as_ref().map_or_else(
            || ObjectPath(format!("{owned}{}", uuid::Uuid::new_v4())),
            history,
        );
        let destination = Destination {
            table: table.clone(),
            location: location(&self.url, &root),
            root,
        };
        let layout = copy_layout(layout, &staged.withheld);
        let delta = staged_as.as_ref().and_then(|s| s.delta.as_ref());
        let snapshot = match delta {
            Some(delta) => {
                if committed.as_ref().is_none_or(|copy| {
                    copy.metadata != delta.metadata
                        || copy.mirror.snapshot != delta.snapshot
                        || copy.rows != delta.base_rows
                }) {
                    return Err(WriteError::BaseMoved);
                }
                append_snapshot(
                    &self.store,
                    &delta.staged,
                    &layout,
                    &destination,
                    &self.work,
                    Base {
                        metadata: &delta.metadata,
                        rows: delta.base_rows,
                    },
                    Resources::default(),
                )
                .await?
            }
            None => {
                write_snapshot(
                    &self.store,
                    staged,
                    &layout,
                    &destination,
                    &self.work,
                    previous.as_ref(),
                    Resources::default(),
                )
                .await?
            }
        };
        if let Some(staged_as) = &staged_as {
            record_lineage(
                &self.store,
                &snapshot.metadata,
                snapshot.mirror.snapshot,
                &staged_as.anchor,
            )
            .await?;
        }
        let written = Written {
            mirror: snapshot.mirror.clone(),
            metadata: snapshot.metadata.clone(),
            rows: snapshot.files.iter().map(|f| f.rows).sum(),
        };
        self.written
            .lock()
            .expect("lock poisoned")
            .insert(snapshot.mirror.snapshot.0, (snapshot, layout));
        Ok(written)
    }
}

struct Selection<'a, A, C, S, W, St> {
    controller: &'a Controller<A, C, S, W>,
    tracked: &'a Arc<Mutex<BTreeMap<TableRef, Layout>>>,
    cache: &'a mut CacheState,
    etag: &'a mut Option<ETag>,
    store: &'a St,
    log: &'a Log,
    delete_delay: Duration,
}

impl<A, C, S, W, St> Selection<'_, A, C, S, W, St>
where
    A: SourceAdapter,
    C: Catalog + Sync,
    S: ObjectStore,
    W: SnapshotWriter,
    St: MirrorStore,
{
    async fn persist(&mut self) -> Result<(), String> {
        self.cache
            .save(self.store, self.etag)
            .await
            .inspect_err(|e| {
                self.log.write(json!({
                    "event": "error",
                    "during": "copied_state",
                    "error": e,
                }));
            })
    }

    fn cached(&self, source: &SourceId) -> BTreeMap<TableRef, SystemTime> {
        match self.cache.tables(source) {
            Ok(tables) => tables
                .into_iter()
                .filter(|(t, _)| !self.cache.tables[&table_name(t)].evicting)
                .map(|(t, (at, _))| (t, at))
                .collect(),
            Err(e) => {
                self.log
                    .write(json!({ "event": "error", "during": "copied_state", "error": e }));
                BTreeMap::new()
            }
        }
    }

    async fn resume(&mut self, source: &SourceId) -> Result<(), String> {
        let evicting: Vec<TableRef> = self
            .cache
            .tables
            .iter()
            .filter(|(_, c)| c.evicting)
            .filter_map(|(name, _)| parse_table_name(source, name).ok())
            .collect();
        for table in evicting {
            self.evict(&table).await?;
        }
        let now = SystemTime::now();
        let tracked: BTreeSet<String> = self
            .tracked
            .lock()
            .expect("lock poisoned")
            .keys()
            .map(table_name)
            .collect();
        let (due, kept): (Vec<Deleting>, Vec<Deleting>) = std::mem::take(&mut self.cache.deleting)
            .into_iter()
            .partition(|deleting| {
                humantime::parse_rfc3339(&deleting.after).is_ok_and(|after| after <= now)
                    && !tracked.contains(&deleting.table)
            });
        self.cache.deleting = kept;
        self.persist().await?;
        let mut failed = Vec::new();
        for deleting in due {
            match self.holds_copy(source, &deleting.table).await {
                Ok(false) => {}
                Ok(true) => continue,
                Err(e) => {
                    self.log.write(json!({
                        "event": "error",
                        "during": "copy_delete",
                        "table": deleting.table,
                        "error": e,
                    }));
                    failed.push(deleting);
                    continue;
                }
            }
            let deleted = delete_prefix(self.store, &deleting.prefix, self.etag)
                .await
                .inspect_err(|e| {
                    self.log.write(json!({
                        "event": "error",
                        "during": "copied_state",
                        "error": e,
                    }));
                })?;
            match deleted {
                Ok(objects) => self.log.write(json!({
                    "event": "copy_deleted",
                    "table": deleting.table,
                    "objects": objects,
                })),
                Err(e) => {
                    self.log.write(json!({
                        "event": "error",
                        "during": "copy_delete",
                        "table": deleting.table,
                        "error": e,
                    }));
                    failed.push(deleting);
                }
            }
        }
        if failed.is_empty() {
            return Ok(());
        }
        self.cache.deleting.extend(failed);
        self.persist().await
    }

    async fn holds_copy(&self, source: &SourceId, name: &str) -> Result<bool, String> {
        let table = parse_table_name(source, name).map_err(|e| format!("{name}: {e}"))?;
        let state = FileCatalog::new(self.store.clone())
            .load(&table)
            .await
            .map_err(|e| e.to_string())?;
        Ok(state.is_some_and(|(state, _)| state.copy.is_some()))
    }

    async fn apply(&mut self, change: Change, proposal: &Proposal) -> Result<(), String> {
        self.log.write(change.event(proposal));
        match change {
            Change::Add { table, layout, .. } => {
                self.cache.add(&table, &layout, SystemTime::now());
                self.persist().await?;
                self.tracked
                    .lock()
                    .expect("lock poisoned")
                    .insert(table.clone(), layout.clone());
                self.controller.track(table, layout);
            }
            Change::Evict { table, .. } => {
                let Some(cached) = self.cache.tables.get_mut(&table_name(&table)) else {
                    return Ok(());
                };
                cached.evicting = true;
                self.persist().await?;
                self.evict(&table).await?;
            }
            Change::Skip { .. } => {}
        }
        Ok(())
    }

    async fn evict(&mut self, table: &TableRef) -> Result<(), String> {
        match self.controller.untrack(table).await {
            Ok(withdrawn) => {
                self.tracked.lock().expect("lock poisoned").remove(table);
                self.cache.tables.remove(&table_name(table));
                let after =
                    humantime::format_rfc3339_seconds(SystemTime::now() + self.delete_delay)
                        .to_string();
                for gone in std::iter::once(table).chain(withdrawn.iter().filter(|w| *w != table)) {
                    self.cache.deleting.push(Deleting {
                        table: table_name(gone),
                        prefix: format!("mirror/{}/", gone.key()),
                        after: after.clone(),
                    });
                }
                let persisted = self.persist().await;
                self.log.write(json!({
                    "event": "copy_evicted",
                    "table": table_name(table),
                    "withdrawn": withdrawn.iter().map(table_name).collect::<Vec<_>>(),
                    "delete_after": after,
                }));
                persisted
            }
            Err(e) => {
                self.log.write(json!({
                    "event": "error",
                    "during": "copy_evict",
                    "table": table_name(table),
                    "error": e.to_string(),
                }));
                Ok(())
            }
        }
    }
}

async fn delete_prefix<St: ObjectStore + Sync>(
    store: &St,
    prefix: &str,
    etag: &Option<ETag>,
) -> Result<Result<usize, String>, String> {
    let objects = match store.list(&ObjectPath(prefix.to_string())).await {
        Ok(objects) => objects,
        Err(e) => return Ok(Err(e.to_string())),
    };
    CacheState::unchanged(store, etag).await?;
    for object in &objects {
        if let Err(e) = store.delete(object).await {
            return Ok(Err(e.to_string()));
        }
    }
    Ok(Ok(objects.len()))
}

fn free_bytes(dir: &Path) -> Option<u64> {
    let stat = rustix::fs::statvfs(dir).ok()?;
    Some(stat.f_bavail.saturating_mul(stat.f_frsize))
}

async fn read_policies_on_schedule(
    every: Duration,
    round_reads: &mut tokio::sync::mpsc::Receiver<tokio::sync::oneshot::Sender<()>>,
    read: impl AsyncFn(bool) -> crate::policies::Poll,
    policies_read: impl AsyncFn(),
) {
    let mut next = Instant::now();
    loop {
        let mut rounds = Vec::new();
        let in_copy_round = tokio::select! {
            () = tokio::time::sleep_until(next) => false,
            Some(done) = round_reads.recv() => {
                if Instant::now() + every / 2 < next {
                    let _ = done.send(());
                    continue;
                }
                rounds.push(done);
                true
            }
        };
        let started = Instant::now();
        let cycle = read(in_copy_round);
        tokio::pin!(cycle);
        let poll = loop {
            tokio::select! {
                poll = &mut cycle => break poll,
                Some(done) = round_reads.recv() => rounds.push(done),
            }
        };
        while let Ok(done) = round_reads.try_recv() {
            rounds.push(done);
        }
        if poll.published || !in_copy_round {
            next = started + every;
        }
        for done in rounds {
            let _ = done.send(());
        }
        if !in_copy_round && poll.used_warehouse {
            policies_read().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use arrow_array::{ArrayRef, Decimal128Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use superheavy_core::policy::{PolicyState, ReadPolicies, TablePolicies};
    use superheavy_core::{Ident, ObjectStore, PutMode, SourceId, StoreError};
    use superheavy_snowflake::{Rows, Stage, StageKind, class_table};

    use super::*;

    const CLOCK: &str = "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";
    const CASE: &str = "SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE' IN SESSION";
    const TARGET: &str = "COPY INTO @\"D\".\"S\".\"STAGE\"/";
    const ROWS: [(i128, &str); 3] = [(1, "Austin"), (2, "Boston"), (3, "Chicago")];
    const CHANGED_ROWS: [(i128, &str); 3] = [(1, "Denver"), (2, "Boston"), (3, "Chicago")];

    fn rows(columns: &[&str], rows: &[&[Option<&str>]]) -> Rows {
        Rows {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|v| v.map(String::from)).collect())
                .collect(),
        }
    }

    fn show_tables(history: bool) -> Rows {
        let mut columns = vec![
            "created_on",
            "name",
            "database_name",
            "schema_name",
            "kind",
            "comment",
            "cluster_by",
            "rows",
            "bytes",
            "owner",
            "retention_time",
            "automatic_clustering",
            "change_tracking",
            "search_optimization",
            "search_optimization_progress",
            "search_optimization_bytes",
            "is_external",
            "enable_schema_evolution",
            "owner_role_type",
            "is_event",
            "is_hybrid",
            "is_iceberg",
            "is_dynamic",
            "is_immutable",
            "is_interactive",
            "row_timestamp",
            "error_logging",
        ];
        let mut row = vec![
            Some("1796344995.933"),
            Some("T"),
            Some("D"),
            Some("S"),
            Some("TABLE"),
            Some(""),
            Some(""),
            Some("3"),
            Some("1024"),
            Some("OWNER"),
            Some("1"),
            Some("OFF"),
            Some("OFF"),
            Some("OFF"),
            None,
            None,
            Some("N"),
            Some("N"),
            Some("ROLE"),
            Some("N"),
            Some("N"),
            Some("N"),
            Some("N"),
            Some("N"),
            Some("N"),
            Some("OFF"),
            Some("OFF"),
        ];
        if history {
            columns.push("dropped_on");
            row.push(None);
        }
        rows(&columns, &[&row])
    }

    fn with_others(mut listed: Rows, others: &[&str]) -> Rows {
        for (n, name) in others.iter().enumerate() {
            let mut row = listed.rows[0].clone();
            row[0] = Some(format!("17963450{:02}.933", n + 10));
            row[1] = Some(name.to_string());
            row[7] = Some("3".into());
            listed.rows.push(row);
        }
        listed
    }

    fn show_columns(projected: Option<&str>) -> Rows {
        let column = |name, ty| {
            [
                Some("T"),
                Some("S"),
                Some(name),
                Some(ty),
                Some("true"),
                Some(""),
                Some("COLUMN"),
                Some(""),
                Some(""),
                Some("D"),
                Some(""),
                None,
                None,
            ]
        };
        let mut listed = rows(
            &[
                "table_name",
                "schema_name",
                "column_name",
                "data_type",
                "null?",
                "default",
                "kind",
                "expression",
                "comment",
                "database_name",
                "autoincrement",
                "schema_evolution_record",
                "write_default",
            ],
            &[
                &column(
                    "ID",
                    r#"{"type":"FIXED","precision":38,"scale":0,"nullable":true}"#,
                ),
                &column(
                    "NAME",
                    r#"{"type":"TEXT","length":16777216,"byteLength":16777216,"nullable":true,"fixed":false}"#,
                ),
            ],
        );
        if let Some(name) = projected {
            let mut extra = listed.rows[1].clone();
            extra[2] = Some(name.into());
            listed.rows.push(extra);
        }
        listed
    }

    fn staged_file(data: &[(i128, &str)]) -> Vec<u8> {
        staged_file_with_prior_name(data, false)
    }

    fn staged_file_with_prior_name(data: &[(i128, &str)], prior_name: bool) -> Vec<u8> {
        let ids: ArrayRef = std::sync::Arc::new(
            data.iter()
                .map(|(id, _)| Some(*id))
                .collect::<Decimal128Array>()
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let names: ArrayRef =
            std::sync::Arc::new(data.iter().map(|(_, n)| Some(*n)).collect::<StringArray>());
        let mut fields = vec![
            Field::new("ID", DataType::Decimal128(38, 0), true),
            Field::new("NAME", DataType::Utf8, true),
        ];
        let mut arrays = vec![ids, names];
        if prior_name {
            fields.push(Field::new("PRIOR_NAME", DataType::Utf8, true));
            arrays.push(std::sync::Arc::new(StringArray::from(vec![
                Some("Reno"),
                None,
                Some("Boise"),
            ])));
        }
        let batch = RecordBatch::try_new(std::sync::Arc::new(Schema::new(fields)), arrays).unwrap();
        let mut out = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        out
    }

    fn now() -> i64 {
        i64::try_from(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap()
    }

    async fn account(
        store: PathBuf,
        unexpected: Arc<Mutex<Vec<String>>>,
    ) -> superheavy_snowflake::Client {
        account_with(store, unexpected, Knobs::new()).await
    }

    #[derive(Clone)]
    struct Knobs {
        token: Arc<AtomicU64>,
        rows: Arc<AtomicU64>,
        renamed: Arc<AtomicBool>,
        fail_copy: Arc<AtomicBool>,
        others: &'static [&'static str],
        unload_to: Option<Unload>,
        roles: Option<Roles>,
        deny_role: Arc<AtomicBool>,
        suspend: Option<Result<(), String>>,
        trace: Option<Trace>,
        mapping_token: Option<Arc<AtomicU64>>,
        undropped: Option<Arc<AtomicBool>>,
        fail_copy_from: Option<&'static str>,
        history_fails: Option<Arc<AtomicBool>>,
        iceberg: Option<Iceberg>,
        feed: Option<Feed>,
        projected_column: Option<&'static str>,
        hold: Option<Hold>,
        arrivals: Option<PathBuf>,
        presigned: Option<String>,
        failed_removes: Arc<AtomicU64>,
    }

    #[derive(Clone)]
    struct Hold {
        matches: Arc<dyn Fn(&str) -> bool + Send + Sync>,
        held: Arc<Notify>,
    }

    type Row = (i128, &'static str);
    type LaggedEnd = (i64, Vec<Row>);

    #[derive(Clone, Default)]
    struct Feed {
        current: Arc<Mutex<Vec<Row>>>,
        copied: Arc<Mutex<Vec<Row>>>,
        tracking: Arc<AtomicBool>,
        fail_changes: Arc<AtomicBool>,
        fail_held_at: Arc<AtomicBool>,
        fail_delta_unload: Arc<AtomicBool>,
        skew: Arc<AtomicU64>,
        narrow: Arc<AtomicBool>,
        corrupt_delta: Arc<AtomicBool>,
        lagged_end: Arc<Mutex<Option<LaggedEnd>>>,
        monotone_lag: Arc<AtomicBool>,
        zero_retention: Arc<AtomicBool>,
        read_by: Arc<Mutex<HashMap<String, Vec<Row>>>>,
    }

    fn minus(a: &[Row], b: &[Row]) -> Vec<Row> {
        let mut left = b.to_vec();
        a.iter()
            .filter(|row| match left.iter().position(|r| r == *row) {
                Some(at) => {
                    left.remove(at);
                    false
                }
                None => true,
            })
            .copied()
            .collect()
    }

    impl Feed {
        fn tracked(rows: &[Row]) -> Self {
            let feed = Self::default();
            *feed.current.lock().unwrap() = rows.to_vec();
            feed.tracking.store(true, Ordering::SeqCst);
            feed
        }

        fn read(&self, handle: &str) {
            let current = self.current.lock().unwrap().clone();
            self.read_by
                .lock()
                .unwrap()
                .insert(handle.to_owned(), current);
        }

        fn at(&self, sql: &str, clause: &str) -> Option<Result<Vec<Row>, String>> {
            let rest = sql.split(&format!("{clause}(STATEMENT => '")).nth(1)?;
            let id = rest.split('\'').next().unwrap();
            Some(
                self.read_by
                    .lock()
                    .unwrap()
                    .get(id)
                    .cloned()
                    .ok_or_else(|| format!("000709 Statement {id} not found")),
            )
        }

        fn counts(&self, sql: &str) -> Result<[u64; 4], String> {
            let current = self
                .at(sql, "END")
                .unwrap_or_else(|| Ok(self.rows_at_end()))?;
            let copied = self
                .at(sql, "AT")
                .unwrap_or_else(|| Ok(self.copied.lock().unwrap().clone()))?;
            let len = |rows: &[Row]| u64::try_from(rows.len()).unwrap();
            Ok([
                len(&minus(&copied, &current)),
                len(&minus(&current, &copied)),
                len(&copied) + self.skew.load(Ordering::SeqCst),
                len(&current),
            ])
        }

        fn unload(&self, sql: &str, delta: bool) -> Result<(Vec<u8>, usize), String> {
            let current = match (delta, self.at(sql, if delta { "END" } else { "AT" })) {
                (_, Some(read)) => read?,
                (true, None) => self.rows_at_end(),
                (false, None) if sql.contains(" AT(TIMESTAMP =>") => self.rows_at_end(),
                (false, None) => self.current.lock().unwrap().clone(),
            };
            let base = match self.at(sql, "AT").filter(|_| delta) {
                Some(read) => read?,
                None => self.copied.lock().unwrap().clone(),
            };
            let rows = if delta {
                minus(&current, &base)
            } else {
                current.clone()
            };
            *self.copied.lock().unwrap() = current;
            let file = if delta && self.corrupt_delta.swap(false, Ordering::SeqCst) {
                b"not a parquet file".to_vec()
            } else if self.narrow.load(Ordering::SeqCst) {
                ids_file(&rows)
            } else {
                staged_file(&rows)
            };
            Ok((file, rows.len()))
        }

        fn rows_at_end(&self) -> Vec<Row> {
            self.lagged_end
                .lock()
                .unwrap()
                .as_ref()
                .map_or_else(|| self.current.lock().unwrap().clone(), |(_, r)| r.clone())
        }

        fn clock_sample(&self, reads_token: bool) -> Option<i64> {
            let mut lagged = self.lagged_end.lock().unwrap();
            let (at, _) = lagged.as_mut()?;
            if self.monotone_lag.load(Ordering::SeqCst) {
                *at += 1_000_000;
            } else if reads_token {
                return None;
            }
            Some(*at)
        }
    }

    fn ids_file(data: &[Row]) -> Vec<u8> {
        let ids: ArrayRef = std::sync::Arc::new(
            data.iter()
                .map(|(id, _)| Some(*id))
                .collect::<Decimal128Array>()
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let schema = Schema::new(vec![Field::new("ID", DataType::Decimal128(38, 0), true)]);
        let batch = RecordBatch::try_new(std::sync::Arc::new(schema), vec![ids]).unwrap();
        let mut out = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        out
    }

    fn rewrite(knobs: &Knobs, rows: &[Row]) {
        *knobs.feed.as_ref().unwrap().current.lock().unwrap() = rows.to_vec();
        knobs.token.fetch_add(1, Ordering::SeqCst);
    }

    fn served_rows(root: &Path, narrow: bool) -> Vec<(i64, Option<String>)> {
        let copies = local_copies(&root.join("local").join(table().key()));
        let newest = copies.iter().max_by_key(|c| c.sequence_number).unwrap();
        let db = duckdb::Connection::open(&newest.path).unwrap();
        let sql = if narrow {
            "SELECT CAST(ID AS BIGINT), NULL FROM T ORDER BY ID"
        } else {
            "SELECT CAST(ID AS BIGINT), NAME FROM T ORDER BY ID"
        };
        let mut statement = db.prepare(sql).unwrap();
        statement
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn expected(rows: &[Row]) -> Vec<(i64, Option<String>)> {
        let mut rows: Vec<(i64, Option<String>)> = rows
            .iter()
            .map(|(id, name)| (i64::try_from(*id).unwrap(), Some((*name).to_owned())))
            .collect();
        rows.sort();
        rows
    }

    fn copies_from(requests: &superheavy_snowflake::fake::Requests) -> (usize, usize) {
        let all = requests.lock().unwrap();
        let unloads: Vec<&String> = all.iter().filter(|s| s.starts_with("COPY INTO")).collect();
        let deltas = unloads.iter().filter(|s| s.contains(" CHANGES(")).count();
        (unloads.len() - deltas, deltas)
    }

    async fn tracked_daemon(
        root: &Path,
        knobs: &Knobs,
        steps: impl Future<Output = ()>,
    ) -> superheavy_snowflake::fake::Requests {
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let (client, requests) =
            account_recording(root.join("store"), unexpected.clone(), knobs.clone()).await;
        tokio::time::timeout(Duration::from_secs(60), drive(root, client, steps))
            .await
            .expect("the daemon stops in time")
            .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        requests
    }

    async fn committed_locally(root: &Path, copies: usize) {
        wait_for(root, |log| {
            kind(log, "local_copy")
                .iter()
                .filter(|c| c["error"].is_null())
                .count()
                >= copies
        })
        .await;
    }

    #[derive(Clone)]
    struct Iceberg {
        on: Arc<AtomicBool>,
        metadata: String,
    }

    type Trace = Arc<Mutex<Vec<String>>>;

    #[derive(Clone)]
    struct Roles {
        current: Arc<Mutex<String>>,
        in_session: fn(current: &str, tested: &str) -> bool,
        rows: fn(current: &str) -> Vec<(i128, &'static str)>,
    }

    type Unload = Arc<dyn Fn(&str, &[u8]) + Send + Sync>;

    impl Knobs {
        fn new() -> Self {
            Self {
                token: Arc::new(AtomicU64::new(7)),
                rows: Arc::new(AtomicU64::new(3)),
                renamed: Arc::default(),
                fail_copy: Arc::default(),
                others: &[],
                unload_to: None,
                roles: None,
                deny_role: Arc::default(),
                suspend: None,
                trace: None,
                mapping_token: None,
                undropped: None,
                fail_copy_from: None,
                history_fails: None,
                iceberg: None,
                feed: None,
                projected_column: None,
                hold: None,
                arrivals: None,
                presigned: None,
                failed_removes: Arc::default(),
            }
        }
    }

    async fn account_with(
        store: PathBuf,
        unexpected: Arc<Mutex<Vec<String>>>,
        knobs: Knobs,
    ) -> superheavy_snowflake::Client {
        account_recording(store, unexpected, knobs).await.0
    }

    async fn account_recording(
        store: PathBuf,
        unexpected: Arc<Mutex<Vec<String>>>,
        knobs: Knobs,
    ) -> (
        superheavy_snowflake::Client,
        superheavy_snowflake::fake::Requests,
    ) {
        let account = fake_account(store, unexpected, knobs).await;
        (account.client, account.requests)
    }

    async fn fake_account(
        store: PathBuf,
        unexpected: Arc<Mutex<Vec<String>>>,
        knobs: Knobs,
    ) -> superheavy_snowflake::fake::FakeAccount {
        let loaded = staged_file(&ROWS);
        let changed = staged_file(&CHANGED_ROWS);
        let (hold, arrivals) = (knobs.hold.clone(), knobs.arrivals.clone());
        let before = move |sql: String| -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
            if let Some(path) = &arrivals {
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .unwrap();
                writeln!(file, "{}", json!([now(), sql])).unwrap();
            }
            match &hold {
                Some(hold) if (hold.matches)(&sql) => {
                    hold.held.notify_one();
                    Box::pin(std::future::pending())
                }
                _ => Box::pin(std::future::ready(())),
            }
        };
        let answer = move |sql: &str, handle: &str| -> Result<Rows, String> {
            if let Some(trace) = &knobs.trace {
                trace.lock().unwrap().push(format!("sql:{sql}"));
            }
            let unloading = sql.starts_with("COPY INTO");
            let delta = sql.contains(" CHANGES(");
            if unloading
                && delta
                && knobs
                    .feed
                    .as_ref()
                    .is_some_and(|f| f.fail_delta_unload.swap(false, Ordering::SeqCst))
            {
                return Err("000604".into());
            }
            let feed_file = knobs
                .feed
                .as_ref()
                .filter(|_| unloading)
                .map(|feed| feed.unload(sql, delta))
                .transpose()?;
            let class_file = knobs.roles.as_ref().filter(|_| unloading).map(|roles| {
                let rows = (roles.rows)(&roles.current.lock().unwrap());
                (staged_file(&rows), rows.len())
            });
            let (file, copied_rows) = match (&feed_file, &class_file) {
                (Some((file, rows)), _) | (None, Some((file, rows))) => (file, *rows),
                (None, None) if knobs.renamed.load(Ordering::SeqCst) => (&changed, 3),
                (None, None) => (&loaded, 3),
            };
            Ok(if sql == CLOCK {
                if let Some(feed) = &knobs.feed {
                    feed.read(handle);
                }
                let time = knobs
                    .feed
                    .as_ref()
                    .and_then(|f| f.clock_sample(false))
                    .unwrap_or_else(now);
                rows(&["NOW"], &[&[Some(&time.to_string())]])
            } else if sql == CASE {
                rows(
                    &["key", "value"],
                    &[&[Some("QUOTED_IDENTIFIERS_IGNORE_CASE"), Some("false")]],
                )
            } else if sql.starts_with("SHOW TABLES IN SCHEMA") {
                let mut listed = with_others(show_tables(false), knobs.others);
                listed.rows[0][7] = Some(knobs.rows.load(Ordering::SeqCst).to_string());
                if knobs
                    .iceberg
                    .as_ref()
                    .is_some_and(|i| i.on.load(Ordering::SeqCst))
                {
                    listed.rows[0][21] = Some("Y".into());
                }
                if let Some(feed) = &knobs.feed {
                    let tracking = feed.tracking.load(Ordering::SeqCst);
                    listed.rows[0][12] = Some(if tracking { "ON" } else { "OFF" }.into());
                    listed.rows[0][7] = Some(feed.current.lock().unwrap().len().to_string());
                    if feed.zero_retention.load(Ordering::SeqCst) {
                        listed.rows[0][10] = Some("0".into());
                    }
                }
                listed
            } else if let (Some(feed), true) = (&knobs.feed, sql.ends_with(") AS MOVED")) {
                if feed.fail_held_at.load(Ordering::SeqCst) {
                    return Err("091003".into());
                }
                let read = feed.at(sql, "END").expect("the check reads a statement")?;
                let at_instant = feed.rows_at_end();
                let moved = minus(&read, &at_instant).len() + minus(&at_instant, &read).len();
                rows(&["MOVED"], &[&[Some(&moved.to_string())]])
            } else if let (Some(feed), true) =
                (&knobs.feed, sql.starts_with("SELECT C.REMOVED, C.INSERTED"))
            {
                if feed.fail_changes.load(Ordering::SeqCst) {
                    return Err("091003".into());
                }
                let counts = feed.counts(sql)?;
                let encoded = counts.map(|n| n.to_string());
                let mut row: Vec<Option<&str>> = encoded.iter().map(|n| Some(n.as_str())).collect();
                if counts[..2] == [0, 0] {
                    row[0] = None;
                    row[1] = None;
                }
                rows(&["REMOVED", "INSERTED", "N", "N"], &[&row])
            } else if let (Some(_), true) = (
                &knobs.iceberg,
                sql == "SHOW ICEBERG TABLES LIKE 'T' IN SCHEMA \"D\".\"S\"",
            ) {
                rows(
                    &["name", "catalog_name", "iceberg_table_type", "name_mapping"],
                    &[&[Some("T"), Some("SNOWFLAKE"), Some("NOT ICEBERG"), None]],
                )
            } else if let (Some(iceberg), true) = (
                &knobs.iceberg,
                sql == r#"SELECT SYSTEM$GET_ICEBERG_TABLE_INFORMATION('"D"."S"."T"')"#,
            ) {
                let information =
                    json!({ "metadataLocation": iceberg.metadata, "status": "success" })
                        .to_string();
                rows(&["INFO"], &[&[Some(&information)]])
            } else if sql.starts_with("SHOW TABLES HISTORY IN SCHEMA")
                || sql == "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000"
            {
                with_others(show_tables(true), knobs.others)
            } else if sql == "SHOW SCHEMAS IN ACCOUNT LIMIT 10000" {
                rows(&["database_name", "name"], &[&[Some("D"), Some("S")]])
            } else if sql.starts_with("SHOW DATABASES HISTORY")
                && knobs
                    .history_fails
                    .as_ref()
                    .is_some_and(|f| f.load(Ordering::SeqCst))
            {
                return Err("000606 No active warehouse selected".into());
            } else if sql.starts_with("SHOW DATABASES HISTORY") {
                rows(
                    &["created_on", "name", "dropped_on", "retention_time"],
                    &[&[Some("1796344000.000"), Some("D"), None, Some("1")]],
                )
            } else if sql == "SHOW SCHEMAS HISTORY IN ACCOUNT LIMIT 10000"
                && knobs
                    .undropped
                    .as_ref()
                    .is_some_and(|u| u.load(Ordering::SeqCst))
            {
                rows(
                    &[
                        "created_on",
                        "name",
                        "database_name",
                        "dropped_on",
                        "retention_time",
                    ],
                    &[
                        &[
                            Some("1796344001.000"),
                            Some("S"),
                            Some("D"),
                            None,
                            Some("1"),
                        ],
                        &[
                            Some("1796344001.000"),
                            Some("S_RENAMED"),
                            Some("D"),
                            None,
                            Some("1"),
                        ],
                    ],
                )
            } else if sql == "SHOW SCHEMAS HISTORY IN ACCOUNT LIMIT 10000" {
                rows(
                    &[
                        "created_on",
                        "name",
                        "database_name",
                        "dropped_on",
                        "retention_time",
                    ],
                    &[&[
                        Some("1796344001.000"),
                        Some("S"),
                        Some("D"),
                        None,
                        Some("1"),
                    ]],
                )
            } else if sql.starts_with("SHOW COLUMNS IN TABLE") {
                let mut listed = show_columns(knobs.projected_column);
                if knobs
                    .feed
                    .as_ref()
                    .is_some_and(|f| f.narrow.load(Ordering::SeqCst))
                {
                    listed.rows.truncate(1);
                }
                if let Some(name) = sql.split('"').rev().nth(1) {
                    for row in &mut listed.rows {
                        row[0] = Some(name.into());
                    }
                }
                listed
            } else if sql.starts_with("SHOW COLUMNS IN SCHEMA") {
                let mut listed = show_columns(knobs.projected_column);
                let sample = listed.rows.clone();
                for name in knobs.others {
                    listed.rows.extend(sample.iter().cloned().map(|mut row| {
                        row[0] = Some(name.to_string());
                        row
                    }));
                }
                listed
            } else if let Some(calls) = sql.strip_prefix(&format!("{CLOCK}, ")) {
                let time = knobs
                    .feed
                    .as_ref()
                    .and_then(|f| f.clock_sample(true))
                    .unwrap_or_else(now);
                let mut row = vec![time.to_string()];
                row.extend(calls.split(", ").map(|call| {
                    match (&knobs.mapping_token, call.contains("\"M\"")) {
                        (Some(mapping), true) => mapping.load(Ordering::SeqCst).to_string(),
                        _ => knobs.token.load(Ordering::SeqCst).to_string(),
                    }
                }));
                let row: Vec<Option<&str>> = row.iter().map(|v| Some(v.as_str())).collect();
                rows(&["NOW"], &[&row])
            } else if sql.starts_with("REMOVE @")
                && knobs
                    .failed_removes
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok()
            {
                return Err("000604".into());
            } else if sql.starts_with("LIST @") {
                rows(&["name", "size", "md5", "last_modified"], &[])
            } else if sql.starts_with("ALTER SESSION SET") || sql.starts_with("REMOVE @") {
                rows(&["status"], &[])
            } else if let Some(target) = sql
                .strip_prefix(TARGET)
                .and_then(|rest| rest.split_once("/ FROM "))
                .map(|(target, _)| target)
            {
                if knobs.fail_copy.load(Ordering::SeqCst)
                    || knobs
                        .fail_copy_from
                        .is_some_and(|name| sql.contains(&format!("\"S\".\"{name}\"")))
                {
                    return Err("000604".into());
                }
                if let Some(unload_to) = &knobs.unload_to {
                    unload_to(&format!("{target}/data_0_0_0.snappy.parquet"), file);
                } else {
                    let dir = store.join("objects").join(target);
                    std::fs::create_dir_all(&dir).unwrap();
                    std::fs::write(dir.join(".unloading"), file).unwrap();
                    std::fs::rename(
                        dir.join(".unloading"),
                        dir.join("data_0_0_0.snappy.parquet"),
                    )
                    .unwrap();
                }
                let size = file.len().to_string();
                let count = copied_rows.to_string();
                rows(
                    &["FILE_NAME", "FILE_SIZE", "ROW_COUNT"],
                    &[&[Some("data_0_0_0.snappy.parquet"), Some(&size), Some(&count)]],
                )
            } else if let (Some(roles), Some(role)) = (&knobs.roles, sql.strip_prefix("USE ROLE "))
            {
                if knobs.deny_role.load(Ordering::SeqCst) {
                    return Err("003001 role is unavailable".into());
                }
                *roles.current.lock().unwrap() = role.trim_matches('"').to_string();
                rows(&["status"], &[])
            } else if knobs.roles.is_some() && sql == "USE SECONDARY ROLES NONE" {
                rows(&["status"], &[])
            } else if let (Some(roles), Some(tests)) =
                (&knobs.roles, sql.strip_prefix("SELECT CURRENT_ROLE()"))
            {
                let current = roles.current.lock().unwrap().clone();
                let mut row = vec![current.clone()];
                for tested in tests.split("IS_ROLE_IN_SESSION('").skip(1) {
                    let tested = tested.split('\'').next().unwrap();
                    row.push((roles.in_session)(&current, tested).to_string());
                }
                let row: Vec<Option<&str>> = row.iter().map(|v| Some(v.as_str())).collect();
                rows(&["CURRENT_ROLE()"], &[&row])
            } else if knobs.suspend.is_some() && sql == "SHOW WAREHOUSES LIKE 'SYNC_WH'" {
                rows(
                    &[
                        "name",
                        "state",
                        "type",
                        "size",
                        "running",
                        "queued",
                        "auto_resume",
                    ],
                    &[&[
                        Some("SYNC_WH"),
                        Some("STARTED"),
                        Some("STANDARD"),
                        Some("X-Small"),
                        Some("0"),
                        Some("0"),
                        Some("true"),
                    ]],
                )
            } else if let (Some(answer), "ALTER WAREHOUSE \"SYNC_WH\" SUSPEND") =
                (&knobs.suspend, sql)
            {
                answer.clone()?;
                rows(&["status"], &[&[Some("Statement executed successfully.")]])
            } else if sql == "select current_organization_name() || '-' || current_account_name()" {
                rows(&["ACCOUNT"], &[&[Some("acct")]])
            } else if sql.starts_with("CREATE STAGE IF NOT EXISTS") {
                rows(&["status"], &[&[Some("created")]])
            } else if let (Some(base), Some(calls)) = (
                &knobs.presigned,
                sql.strip_prefix("SELECT GET_PRESIGNED_URL("),
            ) {
                let urls: Vec<String> = calls
                    .split("GET_PRESIGNED_URL(")
                    .map(|call| format!("{base}/{}", call.split('\'').nth(1).unwrap()))
                    .collect();
                let row: Vec<Option<&str>> = urls.iter().map(|url| Some(url.as_str())).collect();
                let columns: Vec<String> = (0..urls.len()).map(|i| format!("URL{i}")).collect();
                let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
                rows(&columns, &[&row])
            } else {
                unexpected.lock().unwrap().push(sql.to_string());
                return Err("000904".into());
            })
        };
        superheavy_snowflake::fake::fake_account_before(answer, before).await
    }

    fn table() -> TableRef {
        TableRef {
            source: SourceId("acct".into()),
            path: ["D", "S", "T"].map(|p| Ident(p.into())).to_vec(),
        }
    }

    fn events(root: &Path) -> Vec<Json> {
        std::fs::read_to_string(root.join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    fn kind<'a>(events: &'a [Json], kind: &str) -> Vec<&'a Json> {
        events.iter().filter(|e| e["event"] == kind).collect()
    }

    fn confirmed_after_commit(events: &[Json], commits: usize) -> bool {
        let Some((commit, read_at)) = events
            .iter()
            .enumerate()
            .filter(|(_, e)| e["event"] == "commit")
            .nth(commits - 1)
            .map(|(i, e)| (i, e["read_at"].as_i64().unwrap()))
        else {
            return false;
        };
        events[commit..].iter().any(|e| {
            e["event"] == "poll"
                && e["tables"][0]["confirmed_now"] == true
                && e["tables"][0]["confirmed_at"].as_i64() > Some(read_at)
        })
    }

    async fn equal_at(root: &Path, table: &TableRef, snapshot: i64) -> Vec<i64> {
        use superheavy_core::Watermark;
        let reading = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap())
            .reading(table)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reading.state().copy.as_ref().map(|c| c.mirror.snapshot.0),
            Some(snapshot)
        );
        match reading.watermark() {
            Watermark::Copied { equal_at, .. } => equal_at.iter().map(|at| at.0).collect(),
            Watermark::Unknown { .. } => Vec::new(),
        }
    }

    async fn run_until(
        root: &Path,
        unexpected: &Arc<Mutex<Vec<String>>>,
        done: fn(&[Json]) -> bool,
    ) {
        let layout = Layout {
            sort: vec![Ident("ID".into())],
            index: vec![Ident("ID".into())],
        };
        run_with_layout_until(root, unexpected, layout, done).await;
    }

    async fn run_with_layout_until(
        root: &Path,
        unexpected: &Arc<Mutex<Vec<String>>>,
        layout: Layout,
        done: fn(&[Json]) -> bool,
    ) {
        let client = account(root.join("store"), unexpected.clone()).await;
        let stage = Stage {
            database: Ident("D".into()),
            schema: Ident("S".into()),
            name: Ident("STAGE".into()),
            kind: StageKind::External {
                url: "s3://unused/".into(),
                integration: Ident("I".into()),
            },
        };
        let approved = BTreeMap::from([(table(), layout)]);
        let timing = Timing {
            poll_every: Duration::from_millis(200),
            poll_timeout: Duration::from_secs(2),
        };
        let stop = shutdown().unwrap();
        let signal = async {
            while !done(&events(root)) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let sent = std::process::Command::new("kill")
                .args(["-TERM", &std::process::id().to_string()])
                .status()
                .unwrap();
            assert!(sent.success());
        };
        let daemon = run(
            root,
            approved,
            directory_store(root).unwrap(),
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, stage)
                    .with_poll_statement_limit(1)
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            timing,
            Stop::on(stop),
        );
        let (ran, ()) = tokio::time::timeout(Duration::from_secs(120), async {
            tokio::join!(daemon, signal)
        })
        .await
        .expect("the daemon stops in time");
        ran.unwrap();
    }

    fn confirmed_after_takeover(events: &[Json]) -> Option<usize> {
        let takeover = events
            .iter()
            .position(|e| e["event"] == "lost" && e["reason"] == "takeover")?;
        events[takeover..]
            .iter()
            .position(|e| e["event"] == "poll" && e["tables"][0]["confirmed_now"] == true)
            .map(|at| takeover + at)
    }

    #[test]
    fn only_layout_columns_a_policy_keeps_out_of_the_copy_are_left_out() {
        let ids = |names: &[&str]| names.iter().map(|n| Ident((*n).into())).collect::<Vec<_>>();
        let layout = Layout {
            sort: ids(&["ID", "EMAIL", "GONE"]),
            index: ids(&["EMAIL", "ID"]),
        };
        let withheld: BTreeSet<Ident> = ids(&["EMAIL", "PHONE"]).into_iter().collect();
        let written = copy_layout(&layout, &withheld);
        assert_eq!(written.sort_by, ids(&["ID", "GONE"]));
        assert_eq!(written.index_on, ids(&["ID"]));
        let unprotected = copy_layout(&layout, &BTreeSet::new());
        assert_eq!(unprotected.sort_by, layout.sort);
        assert_eq!(unprotected.index_on, layout.index);
    }

    #[tokio::test]
    async fn a_layout_column_a_policy_withholds_is_left_out_and_the_copy_commits() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = directory_store(root).unwrap();
        let mut state = policies_now(None);
        let TablePolicies::Read(read) = &mut state.policies else {
            unreachable!()
        };
        read.columns
            .push((Ident("SSN".into()), "VARCHAR(16777216)".into()));
        read.excluded.insert(Ident("SSN".into()));
        PolicyStates::new(&store).write(&state).await.unwrap();

        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(
            root.join("store"),
            unexpected.clone(),
            Knobs {
                projected_column: Some("SSN"),
                ..Knobs::new()
            },
        )
        .await;
        let layout = Layout {
            sort: vec![Ident("ID".into()), Ident("SSN".into())],
            index: vec![Ident("SSN".into()), Ident("ID".into())],
        };
        let stop = async {
            loop {
                let all = events(root);
                if confirmed_after_commit(&all, 1)
                    || kind(&all, "copy")
                        .iter()
                        .any(|e| e["result"] != "committed")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        };
        tokio::time::timeout(
            Duration::from_secs(10),
            run(
                root,
                BTreeMap::from([(state.table.clone(), layout)]),
                store,
                |store| {
                    SnowflakeSource::new(
                        client,
                        state.table.source.clone(),
                        store,
                        external_stage(),
                    )
                    .with_policy_states()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{:#?}", events(root)))
        .unwrap();
        let all = events(root);
        assert!(confirmed_after_commit(&all, 1), "{all:#?}");
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
    }

    #[test]
    fn a_withheld_layout_column_is_left_out_even_when_a_generated_column_reuses_its_name() {
        let alias = Ident("TS$offset".into());
        let layout = Layout {
            sort: vec![alias.clone()],
            index: vec![alias.clone()],
        };
        let effective = copy_layout(&layout, &[alias].into());
        assert!(
            effective.sort_by.is_empty(),
            "retained {:?}",
            effective.sort_by
        );
        assert!(
            effective.index_on.is_empty(),
            "retained {:?}",
            effective.index_on
        );
    }

    #[tokio::test]
    async fn a_policy_state_written_after_staging_does_not_excuse_a_missing_layout_column() {
        use superheavy_core::{CopyOutcome, SourceAdapter};

        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = directory_store(root).unwrap();
        let states = PolicyStates::new(&store);
        let mut state = policies_now(None);
        states.write(&state).await.unwrap();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account(root.join("store"), unexpected.clone()).await;
        let source = SnowflakeSource::new(
            client,
            state.table.source.clone(),
            store.clone(),
            external_stage(),
        )
        .with_policy_states();
        let outcome = source
            .full_copy(&state.table, &ObjectPath("staging/review".into()))
            .await
            .unwrap();
        let CopyOutcome::Staged(staged) = outcome else {
            panic!("{outcome:?}")
        };
        source.round_staged().await;
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        assert_eq!(
            staged
                .columns
                .iter()
                .map(|c| c.name.0.as_str())
                .collect::<Vec<_>>(),
            ["ID", "NAME"]
        );

        let writer = MirrorWriter {
            url: store.url(),
            store: store.clone(),
            catalog: FileCatalog::new(store.clone()),
            work: root.to_path_buf(),
            written: Arc::default(),
            adopted: Adoptions::default(),
            pending: Pending::default(),
        };
        let layout = Layout {
            sort: vec![Ident("SSN".into())],
            index: vec![],
        };
        let first = writer.write(&staged, &layout, &state.table).await;
        assert!(
            matches!(
                first,
                Err(WriteError::Mirror(superheavy_mirror::Error::UnknownColumn(
                    _
                )))
            ),
            "{first:?}"
        );

        let TablePolicies::Read(read) = &mut state.policies else {
            unreachable!()
        };
        read.created_on = now();
        read.columns
            .push((Ident("SSN".into()), "VARCHAR(16777216)".into()));
        read.excluded.insert(Ident("SSN".into()));
        state.read_from.0 = read.created_on + 1;
        state.read_until.0 = read.created_on + 2;
        assert!(state.read_from.0 > staged.after_at.0);
        states.write(&state).await.unwrap();

        let after = writer.write(&staged, &layout, &state.table).await;
        assert!(
            matches!(
                after,
                Err(WriteError::Mirror(superheavy_mirror::Error::UnknownColumn(
                    _
                )))
            ),
            "{after:?}"
        );
    }

    #[tokio::test]
    async fn a_layout_column_the_copy_lacks_without_a_policy_still_fails_the_copy() {
        let root = tempfile::tempdir().unwrap();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let layout = Layout {
            sort: vec![Ident("ID".into()), Ident("SSN".into())],
            index: vec![Ident("ID".into())],
        };
        run_with_layout_until(root.path(), &unexpected, layout, |events| {
            kind(events, "copy")
                .iter()
                .any(|e| e["result"] == "writer_failed")
        })
        .await;
        let all = events(root.path());
        assert!(kind(&all, "commit").is_empty(), "{all:#?}");
        let failed = kind(&all, "copy");
        assert!(
            failed.iter().any(|e| e["error"].as_str().is_some_and(
                |m| m.contains("layout column Ident(\"SSN\") is not a column of the copy")
            )),
            "{failed:#?}"
        );
    }

    #[tokio::test]
    async fn the_daemon_commits_and_confirms_stops_on_sigterm_and_resumes_after_a_restart_without_a_copy()
     {
        let root = tempfile::tempdir().unwrap();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        run_until(root.path(), &unexpected, |events| {
            confirmed_after_commit(events, 1) && !kind(events, "local_copy").is_empty()
        })
        .await;
        let first = events(root.path());
        assert_eq!(kind(&first, "stopped").len(), 1, "{first:#?}");
        assert_eq!(first.last().unwrap()["event"], "stopped");
        assert_eq!(first.last().unwrap()["error"], Json::Null);

        run_until(root.path(), &unexpected, |events| {
            confirmed_after_takeover(events).is_some()
        })
        .await;
        let all = events(root.path());
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");

        let started = kind(&all, "started");
        assert_eq!(started.len(), 2);
        assert_eq!(started[0]["resumed_from"], Json::Null);
        assert!(started[1]["resumed_from"].is_i64());
        assert!(!kind(&all, "census").is_empty());
        assert!(kind(&all, "census").iter().all(|e| e["error"].is_null()));

        let commits = kind(&all, "commit");
        assert_eq!(commits.len(), 1, "{all:#?}");
        assert_eq!(commits[0]["sequence"].as_i64(), Some(1));
        assert_eq!(commits[0]["table"], json!(["D", "S", "T"]));
        assert!(
            commits
                .iter()
                .all(|c| c["read_at"].is_i64() && c["snapshot"].is_i64())
        );

        let lost = kind(&all, "lost");
        assert_eq!(
            lost.iter()
                .map(|l| l["reason"].as_str())
                .collect::<Vec<_>>(),
            [Some("takeover")],
            "only the restart gives up on polls"
        );
        let restart = all.iter().position(|e| e == started[1]).unwrap();
        let takeover = all.iter().position(|e| e == lost[0]).unwrap();
        let confirmed = confirmed_after_takeover(&all).unwrap();
        assert!(restart < takeover && takeover < confirmed);

        let copies = kind(&all, "copy");
        assert_eq!(copies.len(), 1, "{all:#?}");
        for copy in &copies {
            assert_eq!(copy["result"], "committed");
            assert_eq!(copy["staged_rows"], 3);
            assert!(copy["staged_bytes"].as_u64().unwrap() > 0);
            assert!(copy["read_at"].is_i64());
        }

        let guards = kind(&all, "guard");
        for check in ["commit", "poll"] {
            assert!(
                guards.iter().any(|g| g["check"] == check),
                "no {check} check in {guards:#?}"
            );
        }
        assert!(guards.iter().all(|g| g["fired"] == false));
        let polls = kind(&all, "poll");
        assert!(polls.iter().all(|p| p["tables"][0]["observed_at"].is_i64()));
        assert!(
            polls
                .iter()
                .all(|p| p["tables"][0]["rows"] == 3 || p["tables"][0]["rows"].is_null())
        );
        assert!(polls.iter().any(|p| p["tables"][0]["rows"] == 3));

        let local = kind(&all, "local_copy");
        assert_eq!(local.len(), 1);
        assert_eq!(local[0]["sequence"], 1);
        assert_eq!(local[0]["snapshot"], commits[0]["snapshot"]);
        let path = local[0]["path"].as_str().unwrap();
        let db = duckdb::Connection::open(path).unwrap();
        let mut mirrored: Vec<(String, String)> = db
            .prepare("SELECT CAST(\"ID\" AS VARCHAR), \"NAME\" FROM \"T\"")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        mirrored.sort();
        assert_eq!(
            mirrored,
            ROWS.map(|(id, name)| (id.to_string(), name.to_string()))
        );

        let state = FileCatalog::new(DirectoryStore::open(&root.path().join("store")).unwrap())
            .load(&table())
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(
            state.copy.map(|c| c.mirror.snapshot.0),
            commits[0]["snapshot"].as_i64()
        );
        assert_eq!(state.changed_at, None);
        let since = lost[0]["since"].as_i64().unwrap();
        let claimed = equal_at(
            root.path(),
            &table(),
            commits[0]["snapshot"].as_i64().unwrap(),
        )
        .await;
        assert!(claimed.iter().any(|at| *at > since), "{claimed:?}");
    }

    fn approved_table() -> BTreeMap<TableRef, Layout> {
        BTreeMap::from([(
            table(),
            Layout {
                sort: vec![Ident("ID".into())],
                index: vec![Ident("ID".into())],
            },
        )])
    }

    fn external_stage() -> Stage {
        Stage {
            database: Ident("D".into()),
            schema: Ident("S".into()),
            name: Ident("STAGE".into()),
            kind: StageKind::External {
                url: "s3://unused/".into(),
                integration: Ident("I".into()),
            },
        }
    }

    async fn drive(
        root: &Path,
        client: superheavy_snowflake::Client,
        stop: impl Future<Output = ()>,
    ) -> Result<(), Box<dyn Error>> {
        let ran = run(
            root,
            approved_table(),
            directory_store(root).unwrap(),
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(2),
            },
            Stop::on(stop),
        )
        .await;
        settled(root).await;
        ran
    }

    async fn settled(root: &Path) {
        fn files(dir: &Path, found: &mut Vec<(PathBuf, u64, SystemTime)>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let Ok(metadata) = entry.metadata() else {
                    continue;
                };
                if metadata.is_dir() {
                    files(&entry.path(), found);
                } else {
                    found.push((entry.path(), metadata.len(), metadata.modified().unwrap()));
                }
            }
        }
        let mut last = Vec::new();
        let mut quiet = 0;
        while quiet < 5 {
            let mut now = Vec::new();
            files(root, &mut now);
            now.sort();
            if now == last {
                quiet += 1;
            } else {
                quiet = 0;
                last = now;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn wait_for(root: &Path, condition: impl Fn(&[Json]) -> bool) {
        while !condition(&events(root)) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn first(root: &Path) {
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account(root.join("store"), unexpected.clone()).await;
        let stop = wait_for(root, |log| {
            confirmed_after_commit(log, 1) && !kind(log, "local_copy").is_empty()
        });
        tokio::time::timeout(Duration::from_secs(20), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
        assert!(unexpected.lock().unwrap().is_empty());
        assert!(kind(&events(root), "local_copy")[0]["error"].is_null());
    }

    fn local_copies(dir: &Path) -> Vec<superheavy_mirror::LocalCopy> {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return Vec::new();
        };
        entries
            .filter_map(|entry| uuid::Uuid::parse_str(entry.unwrap().file_name().to_str()?).ok())
            .filter_map(|uuid| local_copy(dir, uuid).unwrap())
            .collect()
    }

    fn unloads(requests: &superheavy_snowflake::fake::Requests) -> usize {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.starts_with("COPY INTO"))
            .count()
    }

    fn held(log: &[Json]) -> Vec<&Json> {
        kind(log, "census")
            .into_iter()
            .filter(|e| e["copies_held_since"].is_i64())
            .collect()
    }

    #[tokio::test]
    async fn failing_container_history_holds_copies_until_it_lists_and_copies_settle_after() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let commits_before = kind(&events(root), "commit").len();
        let failing = Arc::new(AtomicBool::new(true));
        let knobs = Knobs {
            history_fails: Some(failing.clone()),
            ..Knobs::new()
        };
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let (client, requests) =
            account_recording(root.join("store"), unexpected.clone(), knobs).await;
        let unloaded_while_held = Arc::new(Mutex::new(None));
        let stop = async {
            wait_for(root, |log| held(log).len() >= 5).await;
            *unloaded_while_held.lock().unwrap() = Some(unloads(&requests));
            failing.store(false, Ordering::SeqCst);
            wait_for(root, |log| confirmed_after_commit(log, commits_before + 1)).await;
            let polls = kind(&events(root), "poll").len();
            wait_for(root, |log| kind(log, "poll").len() > polls + 10).await;
        };
        tokio::time::timeout(Duration::from_secs(30), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        assert_eq!(*unloaded_while_held.lock().unwrap(), Some(0));

        let all = events(root);
        let held = held(&all);
        let since = held[0]["copies_held_since"].as_i64().unwrap();
        assert!(held.iter().all(|e| e["copies_held_since"] == since));
        assert!(held.iter().all(|e| {
            e["error"]
                .as_str()
                .is_some_and(|m| m.contains("databases and schemas could not be listed"))
        }));
        let last_held = all
            .iter()
            .rposition(|e| e == *held.last().unwrap())
            .unwrap();
        let first_held = all.iter().position(|e| e == held[0]).unwrap();
        let commits: Vec<usize> = all
            .iter()
            .enumerate()
            .filter(|(_, e)| e["event"] == "commit")
            .map(|(i, _)| i)
            .collect();
        assert!(commits.len() > commits_before, "{all:#?}");
        assert!(commits[commits_before] > last_held);
        assert_eq!(unloads(&requests), commits.len() - commits_before);
        let confirmed_at = all[last_held..]
            .iter()
            .find(|e| e["event"] == "poll" && e["tables"][0]["confirmed_now"] == true)
            .unwrap()["tables"][0]["confirmed_at"]
            .as_i64()
            .unwrap();
        assert!(
            commits
                .iter()
                .all(|commit| all[*commit]["read_at"].as_i64().unwrap() < confirmed_at),
            "no copy after polls confirm one: {all:#?}"
        );
        assert!(
            !all[first_held..last_held]
                .iter()
                .any(|e| e["event"] == "poll" && e["tables"][0]["confirmed_now"] == true),
            "no poll confirms while history fails"
        );
    }

    #[tokio::test]
    async fn a_guard_withdrawal_takes_the_rows_off_local_disk_until_the_replacement_lands() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let local = root.join("local").join(table().key());
        let knobs = Knobs::new();
        knobs.rows.store(4, Ordering::SeqCst);
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs.clone()).await;
        let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
        let stop = async {
            wait_for(root, |log| {
                kind(log, "guard")
                    .iter()
                    .any(|g| g["check"] == "poll" && g["fired"] == true && g["actual_rows"] == 4)
            })
            .await;
            assert!(
                catalog
                    .load(&table())
                    .await
                    .unwrap()
                    .unwrap()
                    .0
                    .copy
                    .is_none()
            );
            assert!(
                local_copies(&local).is_empty(),
                "the withdrawn rows are still on local disk"
            );
            knobs.rows.store(3, Ordering::SeqCst);
            knobs.renamed.store(true, Ordering::SeqCst);
            knobs.token.store(8, Ordering::SeqCst);
            wait_for(root, |log| kind(log, "local_copy").len() == 2).await;
        };
        let daemon = run(
            root,
            approved_table(),
            directory_store(root).unwrap(),
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(60),
            },
            Stop::on(stop),
        );
        tokio::time::timeout(Duration::from_secs(30), daemon)
            .await
            .unwrap()
            .unwrap();
        assert!(unexpected.lock().unwrap().is_empty());
        let all = events(root);
        let commits = kind(&all, "commit");
        let locals = kind(&all, "local_copy");
        assert_eq!(commits.len(), 2, "{all:#?}");
        assert_ne!(commits[0]["snapshot"], commits[1]["snapshot"]);
        let committed = catalog
            .load(&table())
            .await
            .unwrap()
            .unwrap()
            .0
            .copy
            .unwrap()
            .mirror
            .snapshot;
        assert_eq!(commits[1]["snapshot"], committed.0);
        assert_eq!(locals.len(), 2, "{all:#?}");
        assert!(locals[1]["error"].is_null(), "{all:#?}");
        assert_eq!(locals[1]["snapshot"], committed.0, "{all:#?}");
        assert!(!Path::new(locals[0]["path"].as_str().unwrap()).exists());
        let copies = local_copies(&local);
        assert_eq!(
            copies.iter().map(|c| c.snapshot).collect::<Vec<_>>(),
            [committed]
        );
        let name: String = duckdb::Connection::open(&copies[0].path)
            .unwrap()
            .query_row("SELECT NAME FROM T WHERE ID = 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(name, "Denver");
    }

    async fn copied_state(root: &Path) -> CacheState {
        let store = DirectoryStore::open(&root.join("store")).unwrap();
        CacheState::load(&store, &SourceId("acct".into()))
            .await
            .unwrap()
            .0
    }

    async fn write_copied_state(root: &Path, state: &CacheState) {
        let store = DirectoryStore::open(&root.join("store")).unwrap();
        let mut etag = CacheState::load(&store, &SourceId("acct".into()))
            .await
            .unwrap()
            .1;
        state.save(&store, &mut etag).await.unwrap();
    }

    fn proposal(hot: bool) -> Proposal {
        let layout = approved_table().remove(&table()).unwrap();
        Proposal {
            window: ("from".into(), "to".into()),
            credit_price_usd: 4.0,
            max_usd_per_day: 1.0,
            add: if hot {
                BTreeMap::from([(table(), layout)])
            } else {
                BTreeMap::new()
            },
            keep: if hot {
                BTreeSet::from([table()])
            } else {
                BTreeSet::new()
            },
            blocked: BTreeMap::new(),
            unread: BTreeSet::new(),
            pins: BTreeSet::new(),
            numbers: BTreeMap::new(),
        }
    }

    async fn mirror_objects(root: &Path) -> usize {
        DirectoryStore::open(&root.join("store"))
            .unwrap()
            .list(&ObjectPath(format!("mirror/{}/", table().key())))
            .await
            .unwrap()
            .len()
    }

    #[tokio::test]
    async fn a_table_that_turns_hot_is_copied_and_served_then_withdrawn_before_its_files_go_when_it_turns_cold()
     {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let local = root.join("local").join(table().key());
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account(root.join("store"), unexpected.clone()).await;
        let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
        let hot = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let stop = async {
            wait_for(root, |log| {
                confirmed_after_commit(log, 1) && !kind(log, "local_copy").is_empty()
            })
            .await;
            assert!(
                catalog
                    .load(&table())
                    .await
                    .unwrap()
                    .unwrap()
                    .0
                    .copy
                    .is_some()
            );
            assert_eq!(local_copies(&local).len(), 1);
            assert!(mirror_objects(root).await > 0);
            hot.store(false, Ordering::SeqCst);
            wait_for(root, |log| !kind(log, "copy_evicted").is_empty()).await;
            assert!(
                catalog
                    .load(&table())
                    .await
                    .unwrap()
                    .unwrap()
                    .0
                    .copy
                    .is_none()
            );
            assert!(local_copies(&local).is_empty());
            wait_for(root, |log| !kind(log, "copy_deleted").is_empty()).await;
            assert_eq!(mirror_objects(root).await, 0);
            let replans = kind(&events(root), "replan").len();
            wait_for(root, |log| kind(log, "replan").len() >= replans + 3).await;
        };
        let daemon = run_selecting(
            root,
            SourceId("acct".into()),
            BTreeMap::new(),
            directory_store(root).unwrap(),
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(60),
            },
            Stop::on(stop),
            Some(Selector {
                every: Duration::from_millis(300),
                dwell: Duration::ZERO,
                delete_delay: Duration::from_millis(300),
                replan: async |_| Ok(proposal(hot.load(Ordering::SeqCst))),
            }),
        );
        tokio::time::timeout(Duration::from_secs(60), daemon)
            .await
            .unwrap()
            .unwrap();
        assert!(unexpected.lock().unwrap().is_empty());
        let all = events(root);
        let at = |name: &str| all.iter().position(|e| e["event"] == name).unwrap();
        let evicting = at("copy_evict");
        assert!(at("copy_add") < at("commit"));
        assert!(evicting < at("copy_evicted"));
        assert!(at("copy_evicted") < at("copy_deleted"));
        assert!(
            all[at("copy_evicted")..]
                .iter()
                .all(|e| e["event"] != "commit"
                    && !(e["event"] == "local_copy" && e["error"].is_null())),
            "{all:#?}"
        );
        let name = serde_json::json!(names(&table()));
        let polls: Vec<&Json> = all[at("copy_evicted")..]
            .iter()
            .filter(|e| e["event"] == "poll")
            .collect();
        assert!(
            polls.iter().all(|e| e["tables"]
                .as_array()
                .unwrap()
                .iter()
                .all(|t| t["table"] != name || t["confirmed_now"] == false)),
            "{all:#?}"
        );
        let state = copied_state(root).await;
        assert!(state.tables.is_empty() && state.deleting.is_empty());
    }

    #[tokio::test]
    async fn an_eviction_cut_short_by_a_restart_finishes_before_anything_else_on_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let mut state = CacheState::default();
        let (t, layout) = approved_table().into_iter().next().unwrap();
        state.add(&t, &layout, SystemTime::now());
        state.tables.values_mut().for_each(|c| c.evicting = true);
        write_copied_state(root, &state).await;
        let local = root.join("local").join(table().key());
        assert_eq!(local_copies(&local).len(), 1);

        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account(root.join("store"), unexpected.clone()).await;
        let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
        let stop = wait_for(root, |log| !kind(log, "copy_evicted").is_empty());
        let daemon = run_selecting(
            root,
            SourceId("acct".into()),
            BTreeMap::new(),
            directory_store(root).unwrap(),
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(60),
            },
            Stop::on(stop),
            Some(Selector {
                every: Duration::from_secs(60),
                dwell: Duration::ZERO,
                delete_delay: Duration::from_secs(60),
                replan: async |_| Err::<Proposal, String>("no access logs in this test".into()),
            }),
        );
        tokio::time::timeout(Duration::from_secs(30), daemon)
            .await
            .unwrap()
            .unwrap();
        assert!(
            catalog
                .load(&table())
                .await
                .unwrap()
                .unwrap()
                .0
                .copy
                .is_none()
        );
        assert!(local_copies(&local).is_empty());
        let state = copied_state(root).await;
        assert!(state.tables.is_empty());
        assert_eq!(state.deleting.len(), 1);
    }

    #[tokio::test]
    async fn a_snapshot_withdrawn_while_its_local_copy_waits_to_be_built_is_never_installed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            others: &["U", "V", "W", "X", "Y", "Z"],
            ..Knobs::new()
        };
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs.clone()).await;
        let mut approved = approved_table();
        for name in knobs.others {
            let mut other = table();
            other.path[2] = Ident(name.to_string());
            approved.insert(other, approved[&table()].clone());
        }
        let target = json!(["D", "S", "T"]);
        let committed = |log: &[Json]| {
            kind(log, "commit")
                .iter()
                .find(|line| line["table"] == target)
                .map(|line| line["snapshot"].as_i64().unwrap())
        };
        let fired = |log: &[Json]| {
            kind(log, "guard").iter().any(|line| {
                line["table"] == target && line["check"] == "poll" && line["fired"] == true
            })
        };
        let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
        let copies = root.join("local").join(table().key());
        let stop = async {
            wait_for(root, |log| committed(log).is_some()).await;
            assert!(local_copies(&copies).is_empty());
            knobs.rows.store(4, Ordering::SeqCst);
            wait_for(root, |log| {
                fired(log) && kind(log, "local_copy").len() > knobs.others.len()
            })
            .await;
        };
        let daemon = run(
            root,
            approved,
            directory_store(root).unwrap(),
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            Timing {
                poll_every: Duration::from_millis(40),
                poll_timeout: Duration::from_secs(2),
            },
            Stop::on(stop),
        );
        let reader = async {
            let mut checked = 0;
            loop {
                let log = events(root);
                if let Some(withdrawn) = committed(&log)
                    && fired(&log)
                    && catalog
                        .load(&table())
                        .await
                        .unwrap()
                        .unwrap()
                        .0
                        .copy
                        .is_none()
                {
                    checked += 1;
                    let visible: Vec<_> = local_copies(&copies)
                        .into_iter()
                        .filter(|copy| copy.snapshot.0 == withdrawn)
                        .collect();
                    assert!(
                        visible.is_empty(),
                        "the catalog withdrew {withdrawn}, but a reader can open {visible:?}"
                    );
                }
                if !kind(&log, "stopped").is_empty() {
                    return checked;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let (result, checked) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(daemon, reader)
        })
        .await
        .unwrap();
        result.unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        assert!(checked > 0);
        let log = events(root);
        let withdrew = log
            .iter()
            .position(|line| {
                line["event"] == "guard"
                    && line["table"] == target
                    && line["check"] == "poll"
                    && line["fired"] == true
            })
            .unwrap();
        let installed: Vec<_> = log[withdrew..]
            .iter()
            .filter(|line| {
                line["event"] == "local_copy" && line["table"] == target && line["error"].is_null()
            })
            .collect();
        assert!(installed.is_empty(), "{installed:?}");
        assert!(local_copies(&copies).is_empty());
        assert!(
            catalog
                .load(&table())
                .await
                .unwrap()
                .unwrap()
                .0
                .copy
                .is_none()
        );
    }

    const CENSUS: [&str; 3] = [
        "SHOW TABLES HISTORY IN ACCOUNT",
        "SHOW DATABASES HISTORY",
        "SHOW SCHEMAS HISTORY IN ACCOUNT",
    ];

    fn policy_poller(sql: &str) -> bool {
        sql == CLOCK
            || [
                "select current_role()",
                "show grants on account",
                "show grants to role",
                "SHOW COLUMNS IN ",
                "SELECT 0 AS T",
                "DESCRIBE ",
                "SHOW TABLES LIKE ",
                "SELECT DISTINCT ",
            ]
            .iter()
            .any(|p| sql.starts_with(p))
    }

    fn sent(requests: &superheavy_snowflake::fake::Requests, prefix: &str) -> usize {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.starts_with(prefix))
            .count()
    }

    async fn daemon_on(
        root: &Path,
        policy_role: Option<&'static str>,
        main: superheavy_snowflake::Client,
        policy: superheavy_snowflake::Client,
        stop: impl Future<Output = ()>,
    ) {
        let settings = daemon_settings(root, policy_role).await;
        let daemon = crate::daemon(&settings, || Ok((main, policy)), stop, |_| {});
        tokio::time::timeout(Duration::from_secs(20), daemon)
            .await
            .unwrap()
            .unwrap();
    }

    async fn daemon_settings(root: &Path, policy_role: Option<&'static str>) -> crate::Settings {
        let settings = sync_settings(root, policy_role);
        let mut copied = CacheState::default();
        copied.add(
            &parse_table_name(&SourceId("ACCT".into()), "D.S.T").unwrap(),
            &Layout {
                sort: vec![superheavy_core::Ident("ID".into())],
                index: vec![superheavy_core::Ident("ID".into())],
            },
            SystemTime::now(),
        );
        copied
            .save(
                &DirectoryStore::open(&root.join("store")).unwrap(),
                &mut None,
            )
            .await
            .unwrap();
        settings
    }

    fn sync_settings(root: &Path, policy_role: Option<&'static str>) -> crate::Settings {
        let store = root.join("store");
        let mut settings = crate::test_settings(&format!(
            "[copy]\nsource = \"ACCT\"\nstore = {:?}\nwork_dir = \"work\"\n\
             [sync]\ndatabases = [\"D\"]\nmax_usd_per_day = 1.0\ncredit_price = 1.0\n\
             account = \"a\"\nuser = \"u\"\nrole = \"r\"\nwarehouse = \"WH\"\n\
             database = \"D\"\nschema = \"S\"\nprivate_key_path = \"k.p8\"\n{}",
            store.to_str().unwrap(),
            policy_role.map_or(String::new(), |role| format!("policy_role = {role:?}\n")),
        ))
        .unwrap();
        settings.root = root.to_path_buf();
        settings.every.poll = Duration::from_secs(1);
        settings.every.census = Duration::from_secs(60);
        settings.every.policy = Duration::from_secs(60);
        settings
    }

    const CONNECTED: &str = "select current_organization_name() || '-' || current_account_name()";

    #[test]
    fn a_stop_while_the_runner_reads_the_copied_state_returns_within_the_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let mut settings = sync_settings(&root, None);
        settings.stop_within = Duration::from_secs(2);
        let state = root.join("store").join("objects").join(crate::auto::STATE);
        let reading = Arc::new(Notify::new());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Mutex::new(Some(released));
        let answer = {
            let (state, reading) = (state.clone(), reading.clone());
            move |sql: &str, _: &str| {
                if sql == CONNECTED {
                    return Ok(Rows {
                        columns: vec!["ACCOUNT".into()],
                        rows: vec![vec![Some("ACCT".into())]],
                    });
                }
                assert!(sql.starts_with("CREATE STAGE IF NOT EXISTS"), "{sql}");
                assert!(!state.exists());
                std::fs::create_dir_all(state.parent().unwrap()).unwrap();
                let made = std::process::Command::new("mkfifo")
                    .arg(&state)
                    .status()
                    .unwrap();
                assert!(made.success());
                let (path, reading) = (state.clone(), reading.clone());
                let released = released.lock().unwrap().take().unwrap();
                std::thread::spawn(move || {
                    let _writer = OpenOptions::new().write(true).open(path).unwrap();
                    reading.notify_one();
                    let _ = released.recv_timeout(Duration::from_secs(60));
                });
                Ok(Rows::default())
            }
        };
        let took = crate::block_on(async {
            let client = superheavy_snowflake::fake::fake_account_handled(answer)
                .await
                .0;
            let signalled = Arc::new(Mutex::new(None));
            let stop = {
                let signalled = signalled.clone();
                async move {
                    reading.notified().await;
                    *signalled.lock().unwrap() = Some(std::time::Instant::now());
                }
            };
            tokio::time::timeout(
                Duration::from_secs(30),
                crate::restarting(
                    &settings,
                    || Ok((client.clone(), client.clone())),
                    &superheavy_telemetry::Telemetry::off(superheavy_telemetry::Product::Sync),
                    stop,
                ),
            )
            .await
            .expect("the daemon stops while it reads the copied state");
            signalled
                .lock()
                .unwrap()
                .expect("stopped on the signal")
                .elapsed()
        });
        drop(release);
        assert!(took < Duration::from_secs(2), "{took:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_while_the_runner_reads_the_catalog_at_start_returns_promptly() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let main = account_with(root.join("store"), unexpected.clone(), Knobs::new()).await;
        let policy = account_with(root.join("store"), unexpected, Knobs::new()).await;
        let settings = daemon_settings(root, None).await;
        let table = parse_table_name(&SourceId("ACCT".into()), "D.S.T").unwrap();
        let fifo = root
            .join("store")
            .join("objects")
            .join(format!("_superheavy/tables/{}.json", table.key()));
        std::fs::create_dir_all(fifo.parent().unwrap()).unwrap();
        let made = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(made.success());
        let (reached, reading) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let _writer = OpenOptions::new().write(true).open(fifo).unwrap();
            let _ = reached.send(());
            let _ = released.recv_timeout(Duration::from_secs(60));
        });
        let signalled = Mutex::new(None);
        let stop = async {
            if reading.await.is_err() {
                std::future::pending::<()>().await;
            }
            *signalled.lock().unwrap() = Some(std::time::Instant::now());
        };
        let daemon = crate::daemon(&settings, || Ok((main, policy)), stop, |_| {});
        let ended = tokio::time::timeout(Duration::from_secs(10), daemon).await;
        let took = signalled.lock().unwrap().map(|s| s.elapsed());
        drop(release);
        assert!(ended.is_ok(), "the daemon still ran 10 s after it started");
        let took = took.expect("the daemon returned before the runner opened the catalog entry");
        assert!(took < Duration::from_secs(2), "{took:?}");
    }

    #[tokio::test]
    async fn a_stop_while_the_daemon_connects_cancels_the_statement_and_returns_promptly() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs::new();
        let held = holding(&mut knobs, |sql| sql == CONNECTED);
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let main = fake_account(root.join("store"), unexpected.clone(), knobs).await;
        let policy = account_with(root.join("store"), unexpected, Knobs::new()).await;
        let settings = daemon_settings(root, None).await;
        let signalled = Mutex::new(None);
        let stop = async {
            held.notified().await;
            *signalled.lock().unwrap() = Some(std::time::Instant::now());
        };
        let daemon = crate::daemon(
            &settings,
            || Ok((main.client.clone(), policy)),
            stop,
            |_| {},
        );
        tokio::time::timeout(Duration::from_secs(30), daemon)
            .await
            .expect("the daemon stops while it connects")
            .unwrap();
        let took = signalled.lock().unwrap().unwrap().elapsed();
        assert!(took < Duration::from_secs(2), "{took:?}");
        assert_eq!(main.cancels.lock().unwrap().len(), 1);
        assert!(events(root).is_empty(), "{:#?}", events(root));
    }

    #[tokio::test]
    async fn a_daemon_whose_connections_to_snowflake_stall_at_start_starts_again_once_it_can() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let stalled = superheavy_snowflake::fake::stalled_account();
        let main = account_with(root.join("store"), unexpected.clone(), Knobs::new()).await;
        let policy = account_with(root.join("store"), unexpected, Knobs::new()).await;
        let settings = daemon_settings(root, None).await;
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        let connect = || {
            let clients = match attempts.fetch_add(1, Ordering::SeqCst) {
                0 => (stalled.clone(), stalled.clone()),
                _ => (main.clone(), policy.clone()),
            };
            Ok(clients)
        };
        let started = std::time::Instant::now();
        let stop = wait_for(root, |log| !kind(log, "census").is_empty());
        tokio::time::timeout(
            Duration::from_secs(60),
            crate::restarting(
                &settings,
                connect,
                &superheavy_telemetry::Telemetry::off(superheavy_telemetry::Product::Sync),
                stop,
            ),
        )
        .await
        .expect("the daemon gives up on the stalled connection, starts again and stops in time");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        let took = started.elapsed();
        assert!(
            took >= Duration::from_secs(15) && took < Duration::from_secs(30),
            "{took:?}"
        );
        assert!(!kind(&events(root), "census").is_empty());
    }

    fn replan_read(sql: &str) -> bool {
        sql.starts_with("select to_varchar(dateadd(second,") || sql == "SHOW WAREHOUSES LIKE 'WH'"
    }

    #[tokio::test]
    async fn census_statements_run_under_the_policy_role_only_when_one_is_set() {
        for policy_role in [Some("POLICY_READER"), None] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let (main, main_sent) =
                account_recording(root.join("store"), unexpected.clone(), Knobs::new()).await;
            let (policy, policy_sent) =
                account_recording(root.join("store"), unexpected.clone(), Knobs::new()).await;
            let stop = wait_for(root, |log| {
                !kind(log, "census").is_empty() && !kind(log, "copy").is_empty()
            });
            daemon_on(root, policy_role, main, policy, stop).await;
            assert!(
                unexpected
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|sql| sql.starts_with(r#"COPY INTO @"D"."S"."SYNC_STAGE"/"#)
                        || policy_poller(sql)
                        || replan_read(sql)),
                "{unexpected:?}"
            );
            assert!(sent(&policy_sent, "select current_role()") > 0);
            let on_main: Vec<String> = main_sent
                .lock()
                .unwrap()
                .iter()
                .filter(|sql| {
                    [
                        "select current_role()",
                        "show grants to role",
                        "SELECT 0 AS T",
                    ]
                    .iter()
                    .any(|p| sql.starts_with(p))
                })
                .cloned()
                .collect();
            assert!(on_main.is_empty(), "{on_main:?}");
            let all = events(root);
            assert!(!kind(&all, "policies").is_empty(), "{all:#?}");
            for event in kind(&all, "policies") {
                assert_eq!(event["unknown"], event["tables"], "{event:#}");
                assert!(event["error"].is_null(), "{event:#}");
            }
            assert!(
                kind(&all, "census").iter().all(|e| e["error"].is_null()),
                "{all:#?}"
            );
            let (census_side, other) = if policy_role.is_some() {
                (&policy_sent, &main_sent)
            } else {
                (&main_sent, &policy_sent)
            };
            for prefix in CENSUS {
                assert!(sent(census_side, prefix) > 0, "{prefix} {policy_role:?}");
                assert_eq!(sent(other, prefix), 0, "{prefix} {policy_role:?}");
            }
            let census_only = |sql: &String| {
                policy_poller(sql)
                    || CENSUS.iter().any(|p| sql.starts_with(p))
                    || sql == CASE
                    || sql.starts_with(&format!("{CLOCK}, "))
            };
            let stray: Vec<String> = policy_sent
                .lock()
                .unwrap()
                .iter()
                .filter(|sql| !census_only(sql))
                .cloned()
                .collect();
            assert!(stray.is_empty(), "{stray:?}");
        }
    }

    #[tokio::test]
    async fn a_rejected_policy_role_fails_the_census_without_naming_the_role() {
        const ROLE: &str = "PAYROLL_POLICY_READER";
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let (main, main_sent) =
            account_recording(root.join("store"), unexpected.clone(), Knobs::new()).await;
        let (policy, policy_sent) = superheavy_snowflake::fake::fake_account(|_| {
            Err(format!(
                "003001 SQL access control error: Insufficient privileges to operate on \
                 account 'ACCT' as role '{ROLE}'"
            ))
        })
        .await;
        let stop = wait_for(root, |log| {
            !kind(log, "census").is_empty() && !kind(log, "copy").is_empty()
        });
        daemon_on(root, Some(ROLE), main, policy, stop).await;
        let log = std::fs::read_to_string(root.join("events.jsonl")).unwrap();
        assert!(!log.contains(ROLE), "{log}");
        assert!(!policy_sent.lock().unwrap().is_empty());
        let all = events(root);
        for event in kind(&all, "census").into_iter().chain(kind(&all, "copy")) {
            let error = event["error"].as_str().unwrap_or_default();
            assert!(error.contains("003001"), "{event:#}");
        }
        for prefix in CENSUS {
            assert_eq!(sent(&main_sent, prefix), 0, "{prefix}");
        }
    }

    async fn written_account(store: PathBuf) -> superheavy_snowflake::Client {
        let knobs = Knobs::new();
        knobs.token.store(8, Ordering::SeqCst);
        account_with(store, Arc::new(Mutex::new(Vec::new())), knobs).await
    }

    #[tokio::test]
    async fn a_different_spelling_of_the_same_root_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let alias = root.join(".");
        assert_ne!(root.as_os_str(), alias.as_os_str());
        let client = written_account(root.join("store")).await;
        let stop = wait_for(root, |log| kind(log, "copy").len() == 2);
        tokio::time::timeout(Duration::from_secs(20), drive(&alias, client, stop))
            .await
            .unwrap()
            .unwrap();
        let all = events(root);
        let copies = kind(&all, "copy");
        assert_eq!(copies[1]["result"], "committed", "{all:#?}");
        assert_eq!(kind(&all, "commit")[1]["sequence"], 2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlinked_store_keeps_the_committed_location() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("run");
        first(&root).await;
        let store = root.join("store");
        let volume = dir.path().join("volume");
        std::fs::rename(&store, &volume).unwrap();
        std::os::unix::fs::symlink(&volume, &store).unwrap();

        let client = written_account(store).await;
        let stop = wait_for(&root, |log| kind(log, "copy").len() == 2);
        tokio::time::timeout(Duration::from_secs(20), drive(&root, client, stop))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(kind(&events(&root), "commit")[1]["sequence"], 2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_store_behind_a_repointed_symlink_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        let volume_a = dir.path().join("volume-a");
        let volume_b = dir.path().join("volume-b");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&volume_a).unwrap();
        std::os::unix::fs::symlink(&volume_a, root.join("store")).unwrap();
        first(&root).await;
        std::fs::rename(&volume_a, &volume_b).unwrap();
        std::fs::remove_file(root.join("store")).unwrap();
        std::os::unix::fs::symlink(&volume_b, root.join("store")).unwrap();
        let client = written_account(root.join("store")).await;
        let stop = wait_for(&root, |log| kind(log, "copy").len() == 2);
        tokio::time::timeout(Duration::from_secs(20), drive(&root, client, stop))
            .await
            .unwrap()
            .unwrap();
        let all = events(&root);
        assert_eq!(kind(&all, "copy")[1]["result"], "committed", "{all:#?}");
    }

    #[tokio::test]
    async fn a_root_moved_after_mirroring_fails_at_start() {
        let dir = tempfile::tempdir().unwrap();
        let mirrored = dir.path().join("mirrored");
        first(&mirrored).await;
        let moved = dir.path().join("moved");
        std::fs::rename(&mirrored, &moved).unwrap();
        let client = account(moved.join("store"), Arc::new(Mutex::new(Vec::new()))).await;
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            drive(&moved, client, std::future::pending()),
        )
        .await
        .expect("the daemon fails at start")
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("run on the store it was copied to"),
            "{error}"
        );
        assert_eq!(kind(&events(&moved), "started").len(), 1);
    }

    #[tokio::test]
    async fn recovering_a_copy_already_in_the_log_reports_it_once() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let store = DirectoryStore::open(&root.join("store")).unwrap();
        let files = store
            .list(&ObjectPath("_superheavy/copies/".into()))
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        let mut pending: Json =
            serde_json::from_slice(&store.get(&files[0]).await.unwrap().bytes).unwrap();
        assert_eq!(pending["result"], "committed");
        let attempt = pending["attempt"].clone();
        pending["result"] = json!("pending");
        let pending_path = ObjectPath(files[0].0.replacen("/copies/", "/pending-copies/", 1));
        store
            .put(
                &pending_path,
                serde_json::to_vec(&pending).unwrap(),
                PutMode::Create,
            )
            .await
            .unwrap();
        let client = account(root.join("store"), Arc::new(Mutex::new(Vec::new()))).await;
        let stop = async {
            while store.get(&pending_path).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
        let all = events(root);
        let same: Vec<_> = kind(&all, "copy")
            .into_iter()
            .filter(|line| line["attempt"] == attempt)
            .collect();
        assert_eq!(same.len(), 1, "{same:#?}");
        assert_eq!(same[0]["recovered"], false);
    }

    #[tokio::test]
    async fn a_recovered_copy_whose_event_was_cut_from_the_log_is_reported_once() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let store = DirectoryStore::open(&root.join("store")).unwrap();
        let files = store
            .list(&ObjectPath("_superheavy/copies/".into()))
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        let mut pending: Json =
            serde_json::from_slice(&store.get(&files[0]).await.unwrap().bytes).unwrap();
        let attempt = pending["attempt"].clone();
        let snapshot = pending["snapshot"].clone();
        assert_eq!(pending["result"], "committed");
        pending["result"] = json!("pending");
        let pending_path = ObjectPath(files[0].0.replacen("/copies/", "/pending-copies/", 1));
        store
            .put(
                &pending_path,
                serde_json::to_vec(&pending).unwrap(),
                PutMode::Create,
            )
            .await
            .unwrap();
        let mut prior: String = events(root)
            .into_iter()
            .filter(|line| {
                line["event"] != "stopped"
                    && line["event"] != "stopping"
                    && !(line["event"] == "copy" && line["attempt"] == attempt)
            })
            .map(|line| format!("{line}\n"))
            .collect();
        prior.push_str(r#"{"event":"copy","recovered":"#);
        std::fs::write(root.join("events.jsonl"), prior).unwrap();
        let client = account(root.join("store"), Arc::default()).await;
        let stop = async {
            while store.get(&pending_path).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
        let all = events(root);
        assert_eq!(kind(&all, "log_truncated").len(), 1);
        assert_eq!(kind(&all, "commit")[0]["snapshot"], snapshot);
        assert_eq!(kind(&all, "stopped").last().unwrap()["error"], Json::Null);
        assert!(store.get(&files[0]).await.is_ok());
        let copies: Vec<_> = kind(&all, "copy")
            .into_iter()
            .filter(|line| line["attempt"] == attempt)
            .collect();
        assert_eq!(copies.len(), 1, "{copies:?}");
        assert_eq!(copies[0]["recovered"], true);
        assert_eq!(copies[0]["result"], "committed");
        assert_eq!(copies[0]["snapshot"], snapshot);
    }

    #[tokio::test]
    async fn an_event_write_error_fails_the_run() {
        use std::io::BufRead;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let log = root.join("events.jsonl");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&log)
                .status()
                .unwrap()
                .success()
        );
        let reader = std::thread::spawn(move || {
            let mut first = String::new();
            std::io::BufReader::new(File::open(log).unwrap())
                .read_line(&mut first)
                .unwrap();
            first
        });
        let client = account(root.join("store"), Arc::new(Mutex::new(Vec::new()))).await;
        let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
        let copied = async {
            while !catalog
                .load(&table())
                .await
                .unwrap()
                .is_some_and(|(state, _)| state.copy.is_some())
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let result = tokio::time::timeout(Duration::from_secs(20), drive(root, client, copied))
            .await
            .unwrap();
        let first: Json = serde_json::from_str(&reader.join().unwrap()).unwrap();
        assert_eq!(first["event"], "started");
        let error = result.expect_err("the daemon reported success with events missing");
        assert!(error.to_string().contains("event log"), "{error}");
    }

    #[tokio::test]
    async fn the_takeover_holds_catalog_coverage_even_when_a_log_sighting_can_confirm() {
        use superheavy_core::{SourceInstant, Watermark};
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
        let earlier = held_since(&catalog).await;
        let client = account(root.join("store"), Arc::new(Mutex::new(Vec::new()))).await;
        let stop = async {
            wait_for(root, |log| {
                kind(log, "poll").iter().any(|p| p["held_since"] == earlier)
            })
            .await;
            let all = events(root);
            let poll = kind(&all, "poll").last().unwrap().to_owned();
            assert_eq!(poll["tables"][0]["confirmed_now"], false);
            let seen = poll["tables"][0]["observed_at"].as_i64().unwrap();
            let read = catalog.reading(&table()).await.unwrap().unwrap();
            let Watermark::Copied { equal_at, .. } = read.watermark() else {
                panic!("expected the existing copy");
            };
            let latest = read.latest().unwrap();
            assert_eq!(
                latest.requested_at.0,
                poll["requested_at"].as_i64().unwrap()
            );
            assert_eq!(latest.in_flight_since, Some(SourceInstant(earlier)));
            assert!(!equal_at.contains(&SourceInstant(seen)));
        };
        tokio::time::timeout(Duration::from_secs(20), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn a_restart_cuts_an_incomplete_last_event_and_records_the_cut() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        let log = root.join("events.jsonl");
        let torn = br#"{"event":"#;
        OpenOptions::new()
            .append(true)
            .open(&log)
            .unwrap()
            .write_all(torn)
            .unwrap();
        let client = account(root.join("store"), Arc::new(Mutex::new(Vec::new()))).await;
        let stop = async {
            loop {
                let text = std::fs::read_to_string(&log).unwrap();
                if text
                    .lines()
                    .filter_map(|l| serde_json::from_str::<Json>(l).ok())
                    .any(|j| j["event"] == "poll" && j["held_since"].is_i64())
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
        let text = std::fs::read_to_string(&log).unwrap();
        let invalid: Vec<_> = text
            .lines()
            .filter(|l| serde_json::from_str::<Json>(l).is_err())
            .collect();
        assert!(invalid.is_empty(), "{invalid:?}");
        let all = events(root);
        let cut = kind(&all, "log_truncated");
        assert_eq!(cut.len(), 1);
        assert_eq!(cut[0]["bytes"], torn.len());
        let cut_at = all.iter().position(|e| e == cut[0]).unwrap();
        assert_eq!(all[cut_at + 1]["event"], "started");
        assert_eq!(kind(&all, "started").len(), 2);
    }

    #[test]
    fn a_second_daemon_on_the_root_fails_at_start_and_cuts_no_line_another_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let (lock, path) = (dir.path().join("lock"), dir.path().join("events.jsonl"));
        let (_log, cut) = Log::open(&lock, &path).unwrap();
        assert_eq!(cut, None);
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (path, stop) = (path.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut file = OpenOptions::new().append(true).open(&path).unwrap();
                let mut n = 0u64;
                while !stop.load(Ordering::SeqCst) {
                    file.write_all(format!("{{\"event\":\"poll\",\"n\":{n}}}\n").as_bytes())
                        .unwrap();
                    n += 1;
                    if n.is_multiple_of(64) {
                        std::thread::sleep(Duration::from_micros(50));
                    }
                }
                n
            })
        };
        for _ in 0..2_000 {
            let Err(e) = Log::open(&lock, &path) else {
                panic!("a second log opened on a locked root");
            };
            assert!(
                e.to_string().contains("one sync daemon per work_dir"),
                "{e}"
            );
        }
        stop.store(true, Ordering::SeqCst);
        let written = writer.join().unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        let present: BTreeSet<u64> = text
            .lines()
            .map(|l| {
                serde_json::from_str::<Json>(l).unwrap()["n"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(present, (0..written).collect());
    }

    #[tokio::test]
    async fn a_poll_reports_only_what_the_catalog_claims() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs::new();
        let client = account_with(root.join("store"), Arc::default(), knobs.clone()).await;
        let flipped = Mutex::new(i64::MAX);
        let observed_after = |log: &[Json], flipped: i64| -> Vec<Json> {
            kind(log, "poll")
                .into_iter()
                .filter(|p| p["tables"][0]["observed_at"].as_i64().unwrap() > flipped)
                .cloned()
                .collect()
        };
        let stop = async {
            wait_for(root, |log| confirmed_after_commit(log, 1)).await;
            knobs.fail_copy.store(true, Ordering::SeqCst);
            knobs.token.store(8, Ordering::SeqCst);
            let at = now();
            *flipped.lock().unwrap() = at;
            wait_for(root, |log| observed_after(log, at).len() >= 6).await;
        };
        tokio::time::timeout(Duration::from_secs(30), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
        let flipped = *flipped.lock().unwrap();
        let all = events(root);
        let commit = kind(&all, "commit")[0];
        let read_at = commit["read_at"].as_i64().unwrap();
        let claimed = equal_at(root, &table(), commit["snapshot"].as_i64().unwrap()).await;
        assert!(!claimed.contains(&read_at), "{claimed:?}");
        let reading = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap())
            .reading(&table())
            .await
            .unwrap()
            .unwrap();
        let state = reading.state();
        let kept = state.copy.as_ref().unwrap().confirmed_at;
        let capped = state
            .copying
            .as_ref()
            .is_some_and(|copying| kept.is_some_and(|at| copying.begun_at <= at));
        assert_eq!(claimed.is_empty(), capped, "{state:?}");
        let confirmed_before = kind(&all, "poll").into_iter().filter_map(|p| {
            let polled = &p["tables"][0];
            (polled["confirmed_now"] == true && polled["observed_at"].as_i64().unwrap() <= flipped)
                .then(|| polled["confirmed_at"].as_i64().unwrap())
        });
        let newest = claimed
            .iter()
            .copied()
            .chain(confirmed_before)
            .max()
            .unwrap();
        assert!(newest <= flipped, "{claimed:?} {all:#?}");
        let after = observed_after(&all, flipped);
        assert!(after.len() >= 6);
        for poll in &after {
            let polled = &poll["tables"][0];
            assert!(polled.get("confirms").is_none() && polled.get("source_confirms").is_none());
            assert_eq!(polled["confirmed_now"], false, "{poll}");
            let confirmed_at = polled["confirmed_at"].as_i64();
            assert!(
                confirmed_at.map_or(capped, |at| at > read_at && at <= newest),
                "{poll}"
            );
        }
    }

    #[derive(Clone)]
    struct HeldAfterUnload {
        store: S3Store,
        unloaded: Arc<Notify>,
        holding: Arc<AtomicBool>,
        released: watch::Receiver<bool>,
    }

    impl HeldAfterUnload {
        async fn hold_polls(&self, path: &ObjectPath) {
            if path.0.starts_with("_superheavy/polls/") && self.holding.load(Ordering::SeqCst) {
                let _ = self.released.clone().wait_for(|r| *r).await;
            }
        }
    }

    impl ObjectStore for HeldAfterUnload {
        async fn get(&self, path: &ObjectPath) -> Result<superheavy_core::Object, StoreError> {
            self.hold_polls(path).await;
            self.store.get(path).await
        }

        async fn put(
            &self,
            path: &ObjectPath,
            bytes: Vec<u8>,
            mode: PutMode,
        ) -> Result<superheavy_core::ETag, StoreError> {
            self.hold_polls(path).await;
            self.store.put(path, bytes, mode).await
        }

        async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
            if prefix.0.starts_with("_superheavy/staging/") && prefix.0 != "_superheavy/staging/" {
                self.holding.store(true, Ordering::SeqCst);
                self.unloaded.notify_one();
                let _ = self.released.clone().wait_for(|r| *r).await;
            }
            self.store.list(prefix).await
        }

        async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
            self.store.delete(path).await
        }
    }

    impl MirrorStore for HeldAfterUnload {
        fn url(&self) -> String {
            self.store.url()
        }
    }

    async fn s3_daemon<S: MirrorStore>(
        root: &Path,
        store: S,
        client: superheavy_snowflake::Client,
        stop: impl Future<Output = ()>,
    ) -> Result<(), Box<dyn Error>> {
        run(
            root,
            approved_table(),
            store,
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .with_poll_statement_limit(1)
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(2),
            },
            Stop::on(stop),
        )
        .await
    }

    #[tokio::test]
    async fn a_second_daemon_on_the_same_s3_prefix_takes_over_mid_copy() {
        takeover_mid_copy(false).await;
    }

    #[tokio::test]
    async fn a_daemon_that_dies_mid_copy_leaves_no_staged_files_once_another_takes_over() {
        takeover_mid_copy(true).await;
    }

    async fn takeover_mid_copy(first_dies: bool) {
        use futures_util::FutureExt as _;
        use object_store::ObjectStoreExt as _;

        let bucket: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store = S3Store::with_client(bucket.clone(), "bucket", "mirror/dev").unwrap();
        let unloaded = Arc::new(Notify::new());
        let (release, released) = watch::channel(false);
        let held = HeldAfterUnload {
            store: store.clone(),
            unloaded: unloaded.clone(),
            holding: Arc::default(),
            released,
        };
        let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (first, second) = (first.path(), second.path());
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let unload_to = move |key: &str, file: &[u8]| {
            bucket
                .put(
                    &object_store::path::Path::from(format!("mirror/dev/{key}")),
                    file.to_vec().into(),
                )
                .now_or_never()
                .expect("an in-memory write completes at once")
                .unwrap();
        };
        let knobs = Knobs {
            unload_to: Some(Arc::new(unload_to)),
            ..Knobs::new()
        };
        let first_client = account_with(PathBuf::new(), unexpected.clone(), knobs.clone()).await;
        let second_client = account_with(PathBuf::new(), unexpected.clone(), knobs).await;

        let dies = Notify::new();
        let (first_outcome, second_outcome) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(
                async {
                    tokio::select! {
                        outcome = s3_daemon(first, held, first_client, std::future::pending()) => {
                            Some(outcome)
                        }
                        () = dies.notified() => None,
                    }
                },
                async {
                    unloaded.notified().await;
                    s3_daemon(second, store.clone(), second_client, async {
                        wait_for(second, |log| confirmed_after_commit(log, 1)).await;
                        if first_dies {
                            dies.notify_one();
                        } else {
                            release.send_replace(true);
                            wait_for(first, |log| !kind(log, "stopped").is_empty()).await;
                        }
                        let polls = kind(&events(second), "poll").len();
                        wait_for(second, |log| kind(log, "poll").len() > polls + 3).await;
                    })
                    .await
                },
            )
        })
        .await
        .unwrap_or_else(|_| {
            let brief = |root: &Path| {
                events(root)
                    .iter()
                    .rev()
                    .take(40)
                    .map(|e| {
                        let mut line = format!("{} {} {}", e["event"], e["result"], e["error"]);
                        line.truncate(300);
                        line
                    })
                    .collect::<Vec<_>>()
                    .join(" | ")
            };
            panic!(
                "both daemons stop in time; newest events first: {} ;; second: {}",
                brief(first),
                brief(second)
            )
        });

        match first_outcome {
            None => assert!(first_dies),
            Some(outcome) => {
                let error = outcome.unwrap_err().to_string();
                assert!(error.contains("another poller"), "{error}");
            }
        }
        second_outcome.unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");

        let first_log = events(first);
        assert!(kind(&first_log, "commit").is_empty(), "{first_log:?}");
        assert!(
            kind(&first_log, "copy")
                .iter()
                .all(|copy| copy["result"] != "committed"),
            "{first_log:?}"
        );
        let second_log = events(second);
        let committed = kind(&second_log, "commit").last().unwrap()["snapshot"]
            .as_i64()
            .unwrap();
        let state = FileCatalog::new(store.clone())
            .load(&table())
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(
            state.copy.as_ref().map(|copy| copy.mirror.snapshot.0),
            Some(committed)
        );
        assert!(state.copying.is_none());
        let local = kind(&second_log, "local_copy");
        assert!(
            local
                .iter()
                .any(|l| l["snapshot"] == committed && l["error"].is_null()),
            "{local:?}"
        );
        assert_eq!(
            store
                .list(&ObjectPath("_superheavy/staging/".into()))
                .await
                .unwrap(),
            Vec::new()
        );
    }

    #[tokio::test]
    async fn an_s3_copy_fills_through_the_internal_stage_and_clears_each_unload_once_it_lands() {
        use futures_util::TryStreamExt as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let unloaded: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let fetched: Arc<Mutex<Vec<String>>> = Arc::default();
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        tokio::spawn({
            let (unloaded, fetched) = (unloaded.clone(), fetched.clone());
            async move {
                loop {
                    let (mut stream, _) = http.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        let mut byte = [0u8; 1];
                        stream.read_exact(&mut byte).await.unwrap();
                        request.push(byte[0]);
                    }
                    let request = String::from_utf8(request).unwrap();
                    let key = request.split(' ').nth(1).unwrap().trim_start_matches('/');
                    fetched.lock().unwrap().push(key.to_string());
                    let body = unloaded.lock().unwrap().get(key).cloned();
                    let head = match &body {
                        Some(body) => format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                            body.len()
                        ),
                        None => "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into(),
                    };
                    stream.write_all(head.as_bytes()).await.unwrap();
                    stream.write_all(&body.unwrap_or_default()).await.unwrap();
                }
            }
        });
        let bucket: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store = S3Store::with_client(bucket.clone(), "bucket", "mirror/dev").unwrap();
        let knobs = Knobs {
            unload_to: Some(Arc::new({
                let unloaded = unloaded.clone();
                move |key: &str, file: &[u8]| {
                    unloaded
                        .lock()
                        .unwrap()
                        .insert(key.to_string(), file.to_vec());
                }
            })),
            presigned: Some(base),
            failed_removes: Arc::new(AtomicU64::new(1)),
            ..Knobs::new()
        };
        let token = knobs.token.clone();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let (client, requests) = account_recording(PathBuf::new(), unexpected.clone(), knobs).await;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let internal = Stage {
            kind: StageKind::Internal,
            ..external_stage()
        };
        tokio::time::timeout(
            Duration::from_secs(30),
            run(
                root,
                approved_table(),
                store.clone(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, internal)
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(async {
                    wait_for(root, |log| confirmed_after_commit(log, 1)).await;
                    token.store(8, Ordering::SeqCst);
                    wait_for(root, |log| confirmed_after_commit(log, 2)).await;
                    token.store(9, Ordering::SeqCst);
                    wait_for(root, |log| confirmed_after_commit(log, 3)).await;
                }),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        let unloads: Vec<String> = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.starts_with("COPY INTO"))
            .cloned()
            .collect();
        assert!(
            !unloads.is_empty() && unloads.iter().all(|sql| sql.starts_with(TARGET)),
            "{unloads:?}"
        );
        let unloaded_keys: Vec<String> = unloaded.lock().unwrap().keys().cloned().collect();
        let mut fetched_keys = fetched.lock().unwrap().clone();
        fetched_keys.sort();
        fetched_keys.dedup();
        let mut expected = unloaded_keys.clone();
        expected.sort();
        assert_eq!(fetched_keys, expected);
        let sent = requests.lock().unwrap().clone();
        let prefixes: Vec<&str> = unloads
            .iter()
            .map(|sql| sql[TARGET.len()..].split('/').nth(1).unwrap())
            .collect();
        let at = |wanted: &str| -> Vec<usize> {
            sent.iter()
                .enumerate()
                .filter(|(_, sql)| *sql == wanted)
                .map(|(i, _)| i)
                .collect()
        };
        let unload_at = |prefix: &str| {
            sent.iter()
                .position(|sql| sql.starts_with(&format!("{TARGET}superheavy/{prefix}/")))
                .unwrap()
        };
        let remove = |prefix: &str| format!("REMOVE @\"D\".\"S\".\"STAGE\"/superheavy/{prefix}/");
        let signed_last = |prefix: &str| {
            sent.iter()
                .rposition(|sql| {
                    sql.starts_with("SELECT GET_PRESIGNED_URL(")
                        && sql.contains(&format!("'superheavy/{prefix}/"))
                })
                .unwrap()
        };
        assert_eq!(prefixes.len(), 3, "{sent:?}");
        for (i, prefix) in prefixes.iter().enumerate() {
            let removes = at(&remove(prefix));
            assert_eq!(removes.len(), if i == 0 { 2 } else { 1 }, "{sent:?}");
            assert!(removes[0] > signed_last(prefix), "{sent:?}");
            if let Some(next) = prefixes.get(i + 1) {
                assert!(removes.iter().all(|&r| r < unload_at(next)), "{sent:?}");
            }
        }

        let log = events(root);
        let committed = kind(&log, "commit").last().unwrap()["snapshot"]
            .as_i64()
            .unwrap();
        let state = FileCatalog::new(store.clone())
            .load(&table())
            .await
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(
            state.copy.as_ref().map(|copy| copy.mirror.snapshot.0),
            Some(committed)
        );
        assert_eq!(
            store
                .list(&ObjectPath("_superheavy/staging/".into()))
                .await
                .unwrap(),
            Vec::new()
        );
        let written: Vec<String> = bucket
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert!(
            written.iter().all(|key| key.starts_with("mirror/dev/"))
                && written.iter().any(|key| key.ends_with(".parquet")),
            "{written:?}"
        );
    }

    #[tokio::test]
    async fn an_unchanged_table_clears_its_last_unload_and_retries_a_failed_removal_while_idle() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let unloaded: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", http.local_addr().unwrap());
        tokio::spawn({
            let unloaded = unloaded.clone();
            async move {
                loop {
                    let (mut stream, _) = http.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        let mut byte = [0u8; 1];
                        stream.read_exact(&mut byte).await.unwrap();
                        request.push(byte[0]);
                    }
                    let request = String::from_utf8(request).unwrap();
                    let key = request.split(' ').nth(1).unwrap().trim_start_matches('/');
                    let body = unloaded
                        .lock()
                        .unwrap()
                        .get(key)
                        .cloned()
                        .unwrap_or_default();
                    let head = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    stream.write_all(head.as_bytes()).await.unwrap();
                    stream.write_all(&body).await.unwrap();
                }
            }
        });
        let bucket: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let store = S3Store::with_client(bucket, "bucket", "mirror/dev").unwrap();
        let knobs = Knobs {
            unload_to: Some(Arc::new({
                let unloaded = unloaded.clone();
                move |key: &str, file: &[u8]| {
                    unloaded
                        .lock()
                        .unwrap()
                        .insert(key.to_string(), file.to_vec());
                }
            })),
            presigned: Some(base),
            failed_removes: Arc::new(AtomicU64::new(1)),
            ..Knobs::new()
        };
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let (client, requests) = account_recording(PathBuf::new(), unexpected.clone(), knobs).await;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let internal = Stage {
            kind: StageKind::Internal,
            ..external_stage()
        };
        tokio::time::timeout(
            Duration::from_secs(30),
            run(
                root,
                approved_table(),
                store,
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, internal)
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(async {
                    wait_for(root, |log| confirmed_after_commit(log, 1)).await;
                    let polls = kind(&events(root), "poll").len();
                    wait_for(root, |log| kind(log, "poll").len() >= polls + 15).await;
                }),
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        let sent = requests.lock().unwrap().clone();
        let count = |start: &str| sent.iter().filter(|sql| sql.starts_with(start)).count();
        assert_eq!(count("COPY INTO"), 1, "{sent:?}");
        assert_eq!(kind(&events(root), "commit").len(), 1);
        let prefix = sent
            .iter()
            .find_map(|sql| sql.strip_prefix(TARGET))
            .unwrap()
            .split('/')
            .nth(1)
            .unwrap();
        let removes: Vec<usize> = sent
            .iter()
            .enumerate()
            .filter(|(_, sql)| {
                **sql == format!("REMOVE @\"D\".\"S\".\"STAGE\"/superheavy/{prefix}/")
            })
            .map(|(i, _)| i)
            .collect();
        let signed_last = sent
            .iter()
            .rposition(|sql| sql.starts_with("SELECT GET_PRESIGNED_URL("))
            .unwrap();
        assert_eq!(removes.len(), 2, "{sent:?}");
        assert!(removes[0] > signed_last, "{sent:?}");
        assert_eq!(count("REMOVE @"), 2, "{sent:?}");
        assert_eq!(count("LIST @"), 1, "{sent:?}");
    }

    #[tokio::test]
    async fn a_new_history_after_a_withdrawal_replaces_the_local_copy() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs::new();
        let client = account_with(root.join("store"), Arc::default(), knobs.clone()).await;
        let stop = async {
            wait_for(root, |log| kind(log, "local_copy").len() == 1).await;
            knobs.token.store(8, Ordering::SeqCst);
            wait_for(root, |log| kind(log, "local_copy").len() == 2).await;
            knobs.rows.store(4, Ordering::SeqCst);
            wait_for(root, |log| {
                kind(log, "guard")
                    .iter()
                    .any(|g| g["check"] == "poll" && g["fired"] == true)
            })
            .await;
            knobs.rows.store(3, Ordering::SeqCst);
            knobs.token.store(9, Ordering::SeqCst);
            wait_for(root, |log| kind(log, "local_copy").len() == 3).await;
        };
        tokio::time::timeout(Duration::from_secs(30), drive(root, client, stop))
            .await
            .unwrap()
            .unwrap();
        let all = events(root);
        let locals = kind(&all, "local_copy");
        assert_eq!(
            locals
                .iter()
                .map(|l| l["sequence"].as_i64())
                .collect::<Vec<_>>(),
            [Some(1), Some(2), Some(1)],
            "{all:#?}"
        );
        let committed = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap())
            .load(&table())
            .await
            .unwrap()
            .unwrap()
            .0
            .copy
            .unwrap()
            .mirror
            .snapshot;
        let copies = local_copies(&root.join("local").join(table().key()));
        assert_eq!(
            copies.iter().map(|c| c.snapshot).collect::<Vec<_>>(),
            [committed]
        );
    }

    #[tokio::test]
    #[ignore = "runs only as the child process of another test"]
    async fn child_daemon() {
        let Ok(root) = std::env::var("SUPERHEAVY_TEST_DAEMON_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let client = account(root.join("store"), Arc::default()).await;
        drive(&root, client, shutdown().unwrap()).await.unwrap();
    }

    fn spawn_daemon(root: &Path) -> std::process::Child {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["run::tests::child_daemon", "--exact", "--ignored"])
            .env("SUPERHEAVY_TEST_DAEMON_ROOT", root)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap()
    }

    fn signal(child: &std::process::Child, signal: &str) {
        assert!(
            std::process::Command::new("kill")
                .args([signal, &child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }

    #[test]
    fn a_daemon_killed_mid_line_leaves_valid_jsonl_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let log = root.join("events.jsonl");
        let lines = || -> Vec<Json> {
            std::fs::read_to_string(&log)
                .unwrap_or_default()
                .lines()
                .filter_map(|l| serde_json::from_str(l).ok())
                .collect()
        };
        let mut first = spawn_daemon(root);
        let start = std::time::Instant::now();
        while kind(&lines(), "commit").is_empty() {
            assert!(start.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(50));
        }
        let mut torn = false;
        for i in 0..2_000u64 {
            std::thread::sleep(Duration::from_micros(i % 7 * 300));
            signal(&first, "-STOP");
            if std::fs::read(&log).unwrap().last() != Some(&b'\n') {
                torn = true;
                break;
            }
            signal(&first, "-CONT");
        }
        signal(&first, "-KILL");
        first.wait().unwrap();
        let mut second = spawn_daemon(root);
        let start = std::time::Instant::now();
        while kind(&lines(), "started").len() < 2 || kind(&lines(), "poll").is_empty() {
            assert!(start.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(50));
        }
        let resumed = kind(&lines(), "poll").len();
        while kind(&lines(), "poll").len() < resumed + 3 {
            assert!(start.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(50));
        }
        signal(&second, "-TERM");
        assert!(second.wait().unwrap().success());
        let text = std::fs::read_to_string(&log).unwrap();
        let invalid: Vec<&str> = text
            .lines()
            .filter(|l| serde_json::from_str::<Json>(l).is_err())
            .collect();
        assert!(invalid.is_empty(), "{invalid:?}");
        assert_eq!(kind(&lines(), "log_truncated").len(), usize::from(torn));
    }

    async fn local_copy_for(root: &Path, commit: usize) -> (i64, String) {
        loop {
            let all = events(root);
            assert!(
                kind(&all, "local_copy")
                    .iter()
                    .all(|l| l["error"].is_null()),
                "{all:#?}"
            );
            let commits = kind(&all, "commit");
            if let Some(commit) = commits.get(commit - 1)
                && let Some(local) = kind(&all, "local_copy")
                    .into_iter()
                    .find(|l| l["snapshot"] == commit["snapshot"])
            {
                return (
                    commit["read_at"].as_i64().unwrap(),
                    local["path"].as_str().unwrap().to_string(),
                );
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn run_t() -> superheavy_testdata::Table {
        use superheavy_testdata::{Column, ColumnType};
        superheavy_testdata::Table {
            name: "RUN_T".into(),
            columns: vec![
                Column {
                    name: "ID".into(),
                    ty: ColumnType::Number {
                        precision: 38,
                        scale: 0,
                    },
                },
                Column {
                    name: "NAME".into(),
                    ty: ColumnType::Varchar,
                },
            ],
            rows: Vec::new(),
        }
    }

    fn mirrored_digest(path: &str) -> superheavy_testdata::Digest {
        use superheavy_testdata::Value;
        let db = duckdb::Connection::open_with_flags(
            path,
            duckdb::Config::default()
                .access_mode(duckdb::AccessMode::ReadOnly)
                .unwrap(),
        )
        .unwrap();
        let rows = db
            .prepare("SELECT CAST(\"ID\" AS VARCHAR), \"NAME\" FROM \"RUN_T\"")
            .unwrap()
            .query_map([], |r| {
                let id: Option<String> = r.get(0)?;
                let name: Option<String> = r.get(1)?;
                Ok(vec![
                    id.map_or(Value::Null, |id| Value::Number {
                        unscaled: id.parse().unwrap(),
                        scale: 0,
                    }),
                    name.map_or(Value::Null, Value::Varchar),
                ])
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        superheavy_testdata::digest(&superheavy_testdata::Table { rows, ..run_t() })
    }

    #[tokio::test]
    async fn live_a_change_is_copied_as_snowflake_holds_it_at_the_read_instant() {
        use superheavy_snowflake::{Client, Connection, KeyPair, connected_account};
        let Ok(account) = std::env::var("SNOWFLAKE_ACCOUNT") else {
            return;
        };
        let env = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
        let (database, schema) = (env("SNOWFLAKE_DATABASE"), env("SNOWFLAKE_SCHEMA"));
        let client = || {
            Client::new(
                Connection {
                    account: account.clone(),
                    user: env("SNOWFLAKE_USER"),
                    role: env("SNOWFLAKE_ROLE"),
                    warehouse: env("SNOWFLAKE_WAREHOUSE"),
                    database: database.clone(),
                    schema: None,
                },
                KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH").as_ref()).unwrap(),
            )
            .unwrap()
            .with_query_tag(env("SNOWFLAKE_QUERY_TAG"))
        };
        let admin = client();
        let qualified = format!("{database}.{schema}");
        let stage = Stage {
            database: Ident(database.clone()),
            schema: Ident(schema.clone()),
            name: Ident("SYNC_STAGE".into()),
            kind: StageKind::Internal,
        };
        let sql = |sql: String| {
            let admin = &admin;
            async move {
                admin
                    .query(&sql, &[])
                    .await
                    .unwrap_or_else(|e| panic!("{sql}: {e}"))
            }
        };
        sql(format!("CREATE SCHEMA IF NOT EXISTS {qualified}")).await;
        sql(stage.create_statement()).await;
        sql(format!(
            "CREATE OR REPLACE TABLE {qualified}.RUN_T (ID NUMBER(38,0), NAME VARCHAR)"
        ))
        .await;
        sql(format!(
            "INSERT INTO {qualified}.RUN_T VALUES (1, 'Austin'), (2, 'Boston'), (3, 'Chicago')"
        ))
        .await;
        let oracle = |at: i64| {
            let from = format!("FROM {qualified}.RUN_T");
            let digest = superheavy_testdata::snowflake::digest_sql(&qualified, &run_t());
            assert!(digest.contains(&from));
            let digest = digest.replace(
                &from,
                &format!("{from} AT(TIMESTAMP => TO_TIMESTAMP_LTZ({at}, 9))"),
            );
            let sql = &sql;
            async move { superheavy_testdata::snowflake::parse_digest(&sql(digest).await[0]).unwrap() }
        };

        let source = connected_account(&admin).await.unwrap();
        let table = TableRef {
            source: source.clone(),
            path: [database.as_str(), schema.as_str(), "RUN_T"]
                .map(|p| Ident(p.into()))
                .to_vec(),
        };
        let approved = BTreeMap::from([(
            table.clone(),
            Layout {
                sort: vec![Ident("ID".into())],
                index: vec![Ident("ID".into())],
            },
        )]);
        let root = tempfile::tempdir().unwrap().keep();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let daemon = run(
            &root,
            approved,
            directory_store(&root).unwrap(),
            |store| SnowflakeSource::new(client(), source, store, stage),
            Serving::default(),
            Timing {
                poll_every: Duration::from_secs(5),
                poll_timeout: Duration::from_secs(120),
            },
            Stop::on(async {
                let _ = stopped.await;
            }),
        );
        let check = async {
            let (read_at, path) = local_copy_for(&root, 1).await;
            let first = mirrored_digest(&path);
            assert_eq!(first.rows, 3);
            assert_eq!(first, oracle(read_at).await);

            sql(format!(
                "UPDATE {qualified}.RUN_T SET NAME = 'Denver' WHERE ID = 2"
            ))
            .await;
            sql(format!(
                "INSERT INTO {qualified}.RUN_T VALUES (4, 'El Paso')"
            ))
            .await;
            let (read_at, path) = local_copy_for(&root, 2).await;
            let second = mirrored_digest(&path);
            assert_eq!(second.rows, 4);
            assert_ne!(second, first);
            assert_eq!(second, oracle(read_at).await);
            stop.send(()).unwrap();
        };
        let (ran, ()) = tokio::time::timeout(Duration::from_secs(900), async {
            tokio::join!(daemon, check)
        })
        .await
        .expect("both copies land in time");
        ran.unwrap();
        let all = events(&root);
        assert!(kind(&all, "guard").iter().all(|g| g["fired"] == false));
        assert!(confirmed_after_commit(&all, 2), "{all:#?}");
        let commit = kind(&all, "commit")[1];
        let read_at = commit["read_at"].as_i64().unwrap();
        let claimed = equal_at(&root, &table, commit["snapshot"].as_i64().unwrap()).await;
        assert!(claimed.iter().any(|at| *at > read_at), "{claimed:?}");
        eprintln!("events: {}", root.join("events.jsonl").display());
        sql(format!("DROP TABLE {qualified}.RUN_T")).await;
    }

    #[derive(Clone)]
    struct Traced {
        store: DirectoryStore,
        trace: Trace,
    }

    impl ObjectStore for Traced {
        async fn get(&self, path: &ObjectPath) -> Result<superheavy_core::Object, StoreError> {
            if path.0.starts_with("_superheavy/staging/") && path.0.ends_with(".parquet") {
                self.trace.lock().unwrap().push(format!("get:{}", path.0));
            }
            self.store.get(path).await
        }

        async fn put(
            &self,
            path: &ObjectPath,
            bytes: Vec<u8>,
            mode: PutMode,
        ) -> Result<superheavy_core::ETag, StoreError> {
            self.trace.lock().unwrap().push(format!("put:{}", path.0));
            self.store.put(path, bytes, mode).await
        }

        async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
            self.store.list(prefix).await
        }

        async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
            self.store.delete(path).await
        }
    }

    impl MirrorStore for Traced {
        fn url(&self) -> String {
            self.store.url()
        }
    }

    fn approved_tables(names: &[&str]) -> BTreeMap<TableRef, Layout> {
        names
            .iter()
            .map(|name| {
                (
                    TableRef {
                        source: SourceId("acct".into()),
                        path: ["D", "S", name].map(|p| Ident(p.into())).to_vec(),
                    },
                    Layout {
                        sort: vec![Ident("ID".into())],
                        index: vec![Ident("ID".into())],
                    },
                )
            })
            .collect()
    }

    async fn serve<S: MirrorStore>(
        root: &Path,
        approved: BTreeMap<TableRef, Layout>,
        store: S,
        client: superheavy_snowflake::Client,
        serving: Serving,
        stop: impl Future<Output = ()>,
    ) -> Result<(), Box<dyn Error>> {
        run(
            root,
            approved,
            store,
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .with_policy_states()
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            serving,
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(2),
            },
            Stop::on(stop),
        )
        .await
    }

    fn first_round(trace: &[String]) -> &[String] {
        let start = trace
            .iter()
            .position(|t| t.starts_with("sql:COPY INTO"))
            .expect("a copy ran");
        let end = trace
            .iter()
            .position(|t| t.starts_with("put:mirror/"))
            .expect("a snapshot was written");
        &trace[start..=end]
    }

    async fn batched_round(suspend: Result<(), String>) -> (Vec<Json>, Vec<String>) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let trace = Trace::default();
        let mut knobs = Knobs::new();
        knobs.others = &["U"];
        knobs.suspend = Some(suspend);
        knobs.trace = Some(trace.clone());
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let serving = Serving {
            policies: None,
            serve_as: Vec::new(),
            warehouse: Some(crate::classes::Warehouse::new(
                client.clone(),
                "SYNC_WH".into(),
            )),
        };
        let store = Traced {
            store: directory_store(root).unwrap(),
            trace: trace.clone(),
        };
        let stop = wait_for(root, |log| {
            kind(log, "commit").len() >= 2 && !kind(log, "warehouse_suspend").is_empty()
        });
        tokio::time::timeout(
            Duration::from_secs(30),
            run(
                root,
                approved_tables(&["T", "U"]),
                store,
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                serving,
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        let trace = trace.lock().unwrap().clone();
        (events(root), trace)
    }

    #[tokio::test]
    async fn a_round_unloads_every_table_back_to_back_then_suspends_before_writing_the_mirror() {
        let (log, trace) = batched_round(Ok(())).await;
        let round = first_round(&trace);
        let unloads: Vec<&String> = round
            .iter()
            .filter(|t| t.starts_with("sql:COPY INTO"))
            .collect();
        assert_eq!(unloads.len(), 2, "{round:#?}");
        let suspend = round
            .iter()
            .position(|t| t == "sql:ALTER WAREHOUSE \"SYNC_WH\" SUSPEND")
            .expect("the round suspends the warehouse before writing the mirror");
        let last_unload = round
            .iter()
            .rposition(|t| t.starts_with("sql:COPY INTO"))
            .unwrap();
        assert!(last_unload < suspend, "{round:#?}");
        let suspended = kind(&log, "warehouse_suspend");
        assert_eq!(suspended[0]["suspended"], true, "{suspended:#?}");
        assert_eq!(suspended[0]["warehouse"], "SYNC_WH");
        let commits = kind(&log, "commit");
        let tables: BTreeSet<String> = commits.iter().map(|c| c["table"].to_string()).collect();
        assert_eq!(tables.len(), 2, "{commits:#?}");
    }

    #[tokio::test]
    async fn a_role_without_operate_is_told_once_and_the_copies_still_commit() {
        let (log, trace) = batched_round(Err(
            "003001 Insufficient privileges to operate on warehouse 'SYNC_WH'".into(),
        ))
        .await;
        let suspends = kind(&log, "warehouse_suspend");
        assert_eq!(suspends.len(), 1, "{suspends:#?}");
        assert_eq!(suspends[0]["suspended"], false);
        assert_eq!(suspends[0]["until_restart"], true);
        assert!(
            suspends[0]["error"]
                .as_str()
                .unwrap()
                .contains("Insufficient privileges")
        );
        assert!(kind(&log, "error").is_empty(), "{log:#?}");
        let tables: BTreeSet<String> = kind(&log, "commit")
            .iter()
            .map(|c| c["table"].to_string())
            .collect();
        assert_eq!(tables.len(), 2);
        assert!(
            kind(&log, "copy")
                .iter()
                .all(|c| c["result"] == "committed")
        );
        let tries = trace
            .iter()
            .filter(|t| t.starts_with("sql:ALTER WAREHOUSE"))
            .count();
        assert_eq!(tries, 1);
    }

    #[tokio::test]
    async fn a_round_reads_no_staged_file_before_its_last_unload() {
        let (_, trace) = batched_round(Ok(())).await;
        let round = first_round(&trace);
        let last_unload = round
            .iter()
            .rposition(|t| t.starts_with("sql:COPY INTO"))
            .expect("the round runs COPY INTO");
        let first_get = round
            .iter()
            .position(|t| t.starts_with("get:_superheavy/staging/"))
            .expect("the round reads staged Parquet");
        assert!(
            last_unload < first_get,
            "first staged Parquet read is event {first_get}; last COPY INTO is event {last_unload}: {round:#?}"
        );
    }

    #[tokio::test]
    async fn a_busy_warehouse_is_left_running_and_a_refused_suspend_is_not_retried() {
        use superheavy_core::SourceAdapter;

        let shows = Arc::new(AtomicU64::new(0));
        let alters = Arc::new(AtomicU64::new(0));
        let (client, _) = superheavy_snowflake::fake::fake_account({
            let (shows, alters) = (shows.clone(), alters.clone());
            move |sql| match sql {
                "SHOW WAREHOUSES LIKE 'SYNC_WH'" => {
                    let (running, queued) = match shows.fetch_add(1, Ordering::SeqCst) {
                        0 => ("1", "0"),
                        1 => ("0", "1"),
                        _ => ("0", "0"),
                    };
                    Ok(rows(
                        &["name", "state", "running", "queued", "auto_resume"],
                        &[&[
                            Some("SYNC_WH"),
                            Some("STARTED"),
                            Some(running),
                            Some(queued),
                            Some("true"),
                        ]],
                    ))
                }
                "ALTER WAREHOUSE \"SYNC_WH\" SUSPEND" => {
                    alters.fetch_add(1, Ordering::SeqCst);
                    Err("003001 Insufficient privileges to operate on warehouse 'SYNC_WH'".into())
                }
                other => panic!("unexpected statement: {other}"),
            }
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let store = directory_store(dir.path()).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let source = DaemonSource::new(
            SnowflakeSource::new(
                client.clone(),
                SourceId("acct".into()),
                store.clone(),
                external_stage(),
            ),
            store,
            Vec::new(),
            Some(crate::classes::Warehouse::new(client, "SYNC_WH".into())),
            {
                let events = events.clone();
                move |event| events.lock().unwrap().push(event)
            },
        );
        source.round_staged().await;
        source.round_staged().await;
        assert_eq!(alters.load(Ordering::SeqCst), 0);
        source.round_staged().await;
        source.round_staged().await;
        assert_eq!(shows.load(Ordering::SeqCst), 3);
        assert_eq!(alters.load(Ordering::SeqCst), 1);
        let events = events.lock().unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[2]["until_restart"], true);
    }

    #[tokio::test]
    async fn a_policy_read_suspends_the_warehouse_only_between_copy_rounds() {
        let alters = Arc::new(AtomicU64::new(0));
        let (client, sent) = superheavy_snowflake::fake::fake_account({
            let alters = alters.clone();
            move |sql| match sql {
                "SHOW WAREHOUSES LIKE 'SYNC_WH'" => Ok(rows(
                    &["name", "state", "running", "queued", "auto_resume"],
                    &[&[
                        Some("SYNC_WH"),
                        Some("STARTED"),
                        Some("0"),
                        Some("0"),
                        Some("true"),
                    ]],
                )),
                "ALTER WAREHOUSE \"SYNC_WH\" SUSPEND" => {
                    alters.fetch_add(1, Ordering::SeqCst);
                    Ok(rows(
                        &["status"],
                        &[&[Some("Statement executed successfully.")]],
                    ))
                }
                other => panic!("unexpected statement: {other}"),
            }
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let store = directory_store(dir.path()).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let source = DaemonSource::new(
            SnowflakeSource::new(
                client.clone(),
                SourceId("acct".into()),
                store.clone(),
                external_stage(),
            ),
            store,
            Vec::new(),
            Some(crate::classes::Warehouse::new(client, "SYNC_WH".into())),
            {
                let events = events.clone();
                move |event| events.lock().unwrap().push(event)
            },
        );
        source.copy_round_starts().await;
        source.policies_read().await;
        assert!(
            sent.lock().unwrap().is_empty(),
            "{:?}",
            sent.lock().unwrap()
        );
        source.copy_round_ended();
        source.policies_read().await;
        assert_eq!(alters.load(Ordering::SeqCst), 1);
        let events = events.lock().unwrap();
        assert_eq!(
            *events,
            [
                json!({ "event": "warehouse_suspend", "after": "policies", "warehouse": "SYNC_WH",
                        "suspended": false, "copying": true }),
                json!({ "event": "warehouse_suspend", "after": "policies", "warehouse": "SYNC_WH",
                        "suspended": true }),
            ]
        );
    }

    #[tokio::test]
    async fn policy_suspend_cannot_race_a_copy_round_start() {
        let (client, sent) = superheavy_snowflake::fake::fake_account(|sql| match sql {
            "SHOW WAREHOUSES LIKE 'SYNC_WH'" => Ok(rows(
                &["name", "state", "running", "queued", "auto_resume"],
                &[&[
                    Some("SYNC_WH"),
                    Some("STARTED"),
                    Some("0"),
                    Some("0"),
                    Some("true"),
                ]],
            )),
            "ALTER WAREHOUSE \"SYNC_WH\" SUSPEND" => Ok(rows(
                &["status"],
                &[&[Some("Statement executed successfully.")]],
            )),
            other => panic!("unexpected statement: {other}"),
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let store = directory_store(dir.path()).unwrap();
        let source = DaemonSource::new(
            SnowflakeSource::new(
                client.clone(),
                SourceId("acct".into()),
                store.clone(),
                external_stage(),
            ),
            store,
            Vec::new(),
            Some(crate::classes::Warehouse::new(client, "SYNC_WH".into())),
            |_| {},
        );
        let mut suspending = std::pin::pin!(source.policies_read());
        let mut starting = std::pin::pin!(source.copy_round_starts());
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(suspending.as_mut(), cx).is_pending());
            assert!(
                std::future::Future::poll(starting.as_mut(), cx).is_pending(),
                "a copy round started while a policy suspend was in flight"
            );
            std::task::Poll::Ready(())
        })
        .await;
        suspending.await;
        assert_eq!(
            *sent.lock().unwrap(),
            [
                "SHOW WAREHOUSES LIKE 'SYNC_WH'",
                "ALTER WAREHOUSE \"SYNC_WH\" SUSPEND"
            ]
        );
        starting.await;
        source.policies_read().await;
        assert_eq!(sent.lock().unwrap().len(), 2, "{:?}", sent.lock().unwrap());
    }

    #[tokio::test]
    async fn a_warehouse_without_auto_resume_is_never_suspended() {
        use superheavy_core::SourceAdapter;

        let (client, sent) = superheavy_snowflake::fake::fake_account(|sql| match sql {
            "SHOW WAREHOUSES LIKE 'SYNC_WH'" => Ok(rows(
                &["name", "state", "running", "queued", "auto_resume"],
                &[&[
                    Some("SYNC_WH"),
                    Some("STARTED"),
                    Some("0"),
                    Some("0"),
                    Some("false"),
                ]],
            )),
            other => panic!("unexpected statement: {other}"),
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let store = directory_store(dir.path()).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let source = DaemonSource::new(
            SnowflakeSource::new(
                client.clone(),
                SourceId("acct".into()),
                store.clone(),
                external_stage(),
            ),
            store,
            Vec::new(),
            Some(crate::classes::Warehouse::new(client, "SYNC_WH".into())),
            {
                let events = events.clone();
                move |event| events.lock().unwrap().push(event)
            },
        );
        source.policies_read().await;
        source.round_staged().await;
        assert_eq!(
            *sent.lock().unwrap(),
            [
                "SHOW WAREHOUSES LIKE 'SYNC_WH'",
                "SHOW WAREHOUSES LIKE 'SYNC_WH'"
            ]
        );
        let events = events.lock().unwrap();
        assert!(
            events
                .iter()
                .all(|e| e["suspended"] == false && e["auto_resume"] == false),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn an_already_suspended_warehouse_is_not_suspended_again_after_a_policy_read() {
        for listed in ["SUSPENDED", "STARTED"] {
            already_suspended_after_a_policy_read(listed).await;
        }
    }

    async fn already_suspended_after_a_policy_read(listed: &'static str) {
        let (client, sent) = superheavy_snowflake::fake::fake_account(move |sql| match sql {
            "SHOW WAREHOUSES LIKE 'SYNC_WH'" => Ok(rows(
                &["name", "state", "running", "queued", "auto_resume"],
                &[&[
                    Some("SYNC_WH"),
                    Some(listed),
                    Some("0"),
                    Some("0"),
                    Some("true"),
                ]],
            )),
            "ALTER WAREHOUSE \"SYNC_WH\" SUSPEND" if listed == "STARTED" => {
                Err("090064 Invalid state. Warehouse 'SYNC_WH' cannot be suspended.".into())
            }
            other => panic!("unexpected statement: {other}"),
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let store = directory_store(dir.path()).unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let source = DaemonSource::new(
            SnowflakeSource::new(
                client.clone(),
                SourceId("acct".into()),
                store.clone(),
                external_stage(),
            ),
            store,
            Vec::new(),
            Some(crate::classes::Warehouse::new(client, "SYNC_WH".into())),
            {
                let events = events.clone();
                move |event| events.lock().unwrap().push(event)
            },
        );
        source.policies_read().await;
        assert_eq!(sent.lock().unwrap()[0], "SHOW WAREHOUSES LIKE 'SYNC_WH'");
        let events = events.lock().unwrap();
        assert_eq!(events[0]["suspended"], false);
        assert_eq!(events[0]["state"], "SUSPENDED");
        assert!(events[0].get("error").is_none(), "{events:?}");
    }

    #[tokio::test]
    async fn a_copy_round_reads_policies_due_within_half_an_interval_before_it_suspends() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let trace = Trace::default();
        let mut knobs = Knobs::new();
        knobs.suspend = Some(Ok(()));
        knobs.trace = Some(trace.clone());
        let token = knobs.token.clone();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let every = Duration::from_secs(6);
        let serving = Serving {
            policies: Some(superheavy_snowflake::PolicyPoller::new(
                client.clone(),
                SourceId("acct".into()),
                every,
            )),
            serve_as: Vec::new(),
            warehouse: Some(crate::classes::Warehouse::new(
                client.clone(),
                "SYNC_WH".into(),
            )),
        };
        let store = Traced {
            store: directory_store(root).unwrap(),
            trace: trace.clone(),
        };
        let started = Instant::now();
        let stop = {
            let root = root.to_path_buf();
            async move {
                wait_for(&root, |log| !kind(log, "commit").is_empty()).await;
                tokio::time::sleep_until(started + every / 2 + Duration::from_millis(500)).await;
                token.fetch_add(1, Ordering::SeqCst);
                wait_for(&root, |log| {
                    kind(log, "policies")
                        .iter()
                        .any(|e| e["copy_round"] == true)
                })
                .await;
                tokio::time::sleep_until(started + every + Duration::from_secs(1)).await;
            }
        };
        tokio::time::timeout(
            Duration::from_secs(30),
            run(
                root,
                approved_tables(&["T"]),
                store,
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                serving,
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            unexpected
                .lock()
                .unwrap()
                .iter()
                .all(|sql| policy_poller(sql)),
            "{unexpected:?}"
        );
        let log = events(root);
        assert!(kind(&log, "commit").len() >= 2, "{log:#?}");
        let reads: Vec<bool> = kind(&log, "policies")
            .iter()
            .map(|e| e["copy_round"] == true)
            .collect();
        assert_eq!(reads, [false, true], "{log:#?}");
        let folded = log
            .iter()
            .position(|e| e["event"] == "policies" && e["copy_round"] == true)
            .unwrap();
        let suspends_after: Vec<&Json> = log[folded..]
            .iter()
            .filter(|e| e["event"] == "warehouse_suspend")
            .collect();
        assert_eq!(suspends_after[0]["after"], "copy_round", "{log:#?}");
        assert!(
            suspends_after.iter().all(|e| e["after"] != "policies"),
            "{log:#?}"
        );
        let trace = trace.lock().unwrap().clone();
        let references: Vec<usize> = trace
            .iter()
            .enumerate()
            .filter(|(_, t)| *t == "sql:select current_role()")
            .map(|(i, _)| i)
            .collect();
        let (first, last) = (references[0], *references.last().unwrap());
        let unloaded = trace[first..last]
            .iter()
            .rposition(|t| t.starts_with("sql:COPY INTO"))
            .expect("the folded read follows an unload of its round");
        let suspended = trace[last..]
            .iter()
            .position(|t| t == "sql:ALTER WAREHOUSE \"SYNC_WH\" SUSPEND")
            .expect("the round suspends after the folded read");
        let written = trace[first + unloaded..]
            .iter()
            .position(|t| t.starts_with("put:mirror/"))
            .expect("the round writes its snapshot");
        assert!(last - first - unloaded < written, "{trace:#?}");
        assert!(
            trace[last..last + suspended]
                .iter()
                .all(|t| !t.starts_with("put:mirror/")),
            "{trace:#?}"
        );
    }

    #[tokio::test]
    async fn a_failed_early_policy_read_does_not_postpone_the_scheduled_read() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs::new();
        knobs.suspend = Some(Ok(()));
        let token = knobs.token.clone();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected, knobs).await;
        let clocks = Arc::new(AtomicU64::new(0));
        let (policy_client, _) = superheavy_snowflake::fake::fake_account(move |sql| match sql {
            CLOCK if clocks.fetch_add(1, Ordering::SeqCst) == 2 => Err("000904".into()),
            CLOCK => Ok(rows(&["NOW"], &[&[Some("1750000000000000000")]])),
            "select current_role()" => Err("000904".into()),
            other => panic!("unexpected policy SQL: {other}"),
        })
        .await;
        let every = Duration::from_secs(6);
        let serving = Serving {
            policies: Some(superheavy_snowflake::PolicyPoller::new(
                policy_client,
                SourceId("acct".into()),
                every,
            )),
            serve_as: Vec::new(),
            warehouse: Some(crate::classes::Warehouse::new(
                client.clone(),
                "SYNC_WH".into(),
            )),
        };
        let stop = async {
            wait_for(root, |events| !kind(events, "policies").is_empty()).await;
            let original = Instant::now();
            wait_for(root, |events| !kind(events, "commit").is_empty()).await;
            tokio::time::sleep_until(original + every / 2 + Duration::from_millis(250)).await;
            token.fetch_add(1, Ordering::SeqCst);
            wait_for(root, |events| {
                kind(events, "policies")
                    .iter()
                    .any(|e| e["copy_round"] == true && e["error"].is_string())
            })
            .await;
            tokio::time::sleep_until(original + every + Duration::from_secs(1)).await;
        };
        tokio::time::timeout(
            Duration::from_secs(20),
            run(
                root,
                approved_tables(&["T"]),
                directory_store(root).unwrap(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                serving,
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let log = events(root);
        let reads = kind(&log, "policies");
        assert!(
            reads
                .iter()
                .any(|e| e["copy_round"] == true && e["error"].is_string()),
            "{reads:#?}"
        );
        assert!(
            reads.iter().skip(1).any(|e| e["copy_round"].is_null()),
            "the scheduled read did not run after the failed early attempt: {reads:#?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_round_queued_as_its_cycle_finishes_is_answered_by_that_cycle() {
        let every = Duration::from_secs(6);
        for _ in 0..64 {
            let (requests, mut round_reads) = tokio::sync::mpsc::channel(1);
            let (finish, finished) = tokio::sync::oneshot::channel::<()>();
            let finished = Mutex::new(Some(finished));
            let started = AtomicU64::new(0);
            let read = async |in_copy_round: bool| {
                if started.fetch_add(1, Ordering::SeqCst) > 0 {
                    assert!(in_copy_round);
                    return std::future::pending().await;
                }
                let finished = finished.lock().unwrap().take().unwrap();
                finished.await.unwrap();
                crate::policies::Poll {
                    line: Json::Null,
                    used_warehouse: false,
                    published: true,
                }
            };
            let mut schedule = std::pin::pin!(read_policies_on_schedule(
                every,
                &mut round_reads,
                read,
                async || {}
            ));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(schedule.as_mut().poll(&mut context).is_pending());
            assert_eq!(started.load(Ordering::SeqCst), 1);
            tokio::time::advance(Duration::from_secs(4)).await;
            let (done, mut answered) = tokio::sync::oneshot::channel();
            requests.try_send(done).unwrap();
            finish.send(()).unwrap();
            assert!(schedule.as_mut().poll(&mut context).is_pending());
            assert_eq!(started.load(Ordering::SeqCst), 1);
            assert_eq!(answered.try_recv(), Ok(()));
        }
    }

    #[tokio::test]
    async fn a_copy_round_does_not_wait_for_two_policy_cycles() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let trace = Trace::default();
        let mut knobs = Knobs::new();
        knobs.suspend = Some(Ok(()));
        knobs.trace = Some(trace.clone());
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected, knobs).await;
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let policy = superheavy_snowflake::fake::fake_account_before(
            |sql, _| match sql {
                CLOCK => Ok(rows(&["NOW"], &[&[Some("1750000000000000000")]])),
                "select current_role()" => Err("000904".into()),
                other => panic!("unexpected policy SQL: {other}"),
            },
            {
                let started = started.clone();
                let release = release.clone();
                let first = AtomicBool::new(true);
                move |sql| {
                    let started = started.clone();
                    let release = release.clone();
                    let hold = sql == CLOCK && first.swap(false, Ordering::SeqCst);
                    Box::pin(async move {
                        if hold {
                            started.notify_one();
                            release.notified().await;
                        }
                    })
                }
            },
        )
        .await;
        let every = Duration::from_secs(8);
        let serving = Serving {
            policies: Some(superheavy_snowflake::PolicyPoller::new(
                policy.client,
                SourceId("acct".into()),
                every,
            )),
            serve_as: Vec::new(),
            warehouse: Some(crate::classes::Warehouse::new(
                client.clone(),
                "SYNC_WH".into(),
            )),
        };
        let stop = async {
            started.notified().await;
            let original = Instant::now();
            tokio::time::timeout(every / 2, async {
                while !trace
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|t| t.starts_with("sql:COPY INTO"))
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the copy staged before the half-interval deadline");
            tokio::time::sleep_until(original + every / 2 + Duration::from_millis(500)).await;
            release.notify_one();
            wait_for(root, |events| !kind(events, "commit").is_empty()).await;
        };
        tokio::time::timeout(
            Duration::from_secs(20),
            run(
                root,
                approved_tables(&["T"]),
                directory_store(root).unwrap(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                serving,
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let log = events(root);
        let committed = log.iter().position(|e| e["event"] == "commit").unwrap();
        let reads = kind(&log[..committed], "policies");
        assert_eq!(reads.len(), 1, "copy waited for two reads: {reads:#?}");
    }

    #[tokio::test]
    async fn the_daemon_suspends_the_warehouse_after_each_policy_cycle() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs::new();
        knobs.suspend = Some(Ok(()));
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let serving = Serving {
            policies: Some(superheavy_snowflake::PolicyPoller::new(
                client.clone(),
                SourceId("acct".into()),
                Duration::from_millis(300),
            )),
            serve_as: Vec::new(),
            warehouse: Some(crate::classes::Warehouse::new(
                client.clone(),
                "SYNC_WH".into(),
            )),
        };
        let stop = wait_for(root, |log| {
            log.iter().any(|e| {
                e["event"] == "warehouse_suspend"
                    && e["after"] == "policies"
                    && e["suspended"] == true
            })
        });
        tokio::time::timeout(
            Duration::from_secs(30),
            serve(
                root,
                approved_tables(&["T"]),
                directory_store(root).unwrap(),
                client,
                serving,
                stop,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let log = events(root);
        let after_policies: Vec<&Json> = log
            .iter()
            .filter(|e| e["event"] == "warehouse_suspend" && e["after"] == "policies")
            .collect();
        assert!(
            after_policies
                .iter()
                .any(|e| e["suspended"] == true && e["warehouse"] == "SYNC_WH"),
            "{after_policies:#?}"
        );
        for suspend in &after_policies {
            let at = log.iter().position(|e| std::ptr::eq(e, *suspend)).unwrap();
            assert!(
                log[..at].iter().rev().any(|e| e["event"] == "policies"),
                "a policy suspend before any policy cycle: {log:#?}"
            );
        }
        assert!(
            unexpected
                .lock()
                .unwrap()
                .iter()
                .all(|sql| policy_poller(sql)),
            "{unexpected:?}"
        );
    }

    const REGION_ROLES: [&str; 2] = ["EAST", "WEST"];

    fn regions(current: &str, tested: &str) -> bool {
        matches!(
            (current, tested),
            ("BI_EAST" | "BI_EAST_2", "EAST") | ("BI_WEST", "WEST")
        )
    }

    fn region_rows(current: &str) -> Vec<(i128, &'static str)> {
        match current {
            "BI_WEST" => vec![(1, "Seattle"), (3, "Denver")],
            "BI_EAST" | "BI_EAST_2" => vec![(2, "Boston")],
            other => panic!("an unload ran as {other}"),
        }
    }

    fn by_region(body_hash: &str) -> superheavy_core::policy::RowAccess {
        use superheavy_core::policy::{Classification, RowAccess};
        RowAccess {
            policy: TableRef {
                source: SourceId("acct".into()),
                path: ["D", "S", "BY_REGION"].map(|p| Ident(p.into())).to_vec(),
            },
            body_hash: body_hash.into(),
            classification: Classification::RoleOnly {
                database_roles: Default::default(),
                roles: REGION_ROLES.map(String::from).into(),
                tests_current_role: false,
                mapping_tables: Vec::new(),
            },
        }
    }

    fn policies_now(access: Option<superheavy_core::policy::RowAccess>) -> PolicyState {
        let columns = [("ID", "NUMBER(38,0)"), ("NAME", "VARCHAR(16777216)")]
            .map(|(name, ty)| (Ident(name.into()), ty.into()))
            .to_vec();
        PolicyState {
            table: table(),
            read_from: superheavy_core::SourceInstant(now()),
            read_until: superheavy_core::SourceInstant(now() + 1),
            max_age_seconds: 150,
            policies: TablePolicies::Read(Box::new(ReadPolicies {
                created_on: 1_796_344_995_933_000_000,
                columns,
                excluded: BTreeSet::new(),
                live: BTreeSet::new(),
                row_access: access,
            })),
        }
    }

    fn class(held: &str) -> superheavy_snowflake::ClassKey {
        superheavy_snowflake::ClassKey {
            in_session: REGION_ROLES.map(|r| (r.to_string(), r == held)).into(),
            current_role: superheavy_snowflake::CurrentRole::Untested,
            database_roles_in_session: Default::default(),
        }
    }

    fn names_of(table: &TableRef) -> Json {
        json!(names(table))
    }

    fn confirmed(log: &[Json], table: &TableRef) -> bool {
        let names = names_of(table);
        let Some((at, read_at)) = log
            .iter()
            .enumerate()
            .rev()
            .find(|(_, e)| e["event"] == "commit" && e["table"] == names)
            .map(|(i, e)| (i, e["read_at"].as_i64().unwrap()))
        else {
            return false;
        };
        log[at..].iter().any(|e| {
            e["event"] == "poll"
                && e["tables"].as_array().unwrap().iter().any(|t| {
                    t["table"] == names
                        && t["confirmed_now"] == true
                        && t["confirmed_at"].as_i64() > Some(read_at)
                })
        })
    }

    fn rows_of(log: &[Json], table: &TableRef) -> Vec<(String, String)> {
        let names = names_of(table);
        let local = log
            .iter()
            .rev()
            .find(|e| e["event"] == "local_copy" && e["table"] == names && e["error"].is_null())
            .expect("a local copy of the class");
        let db = duckdb::Connection::open(local["path"].as_str().unwrap()).unwrap();
        let name = table.path.last().unwrap().0.clone();
        let mut rows: Vec<(String, String)> = db
            .prepare(&format!(
                "SELECT CAST(\"ID\" AS VARCHAR), \"NAME\" FROM \"{name}\""
            ))
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        rows.sort();
        rows
    }

    fn pairs(rows: &[(i128, &str)]) -> Vec<(String, String)> {
        rows.iter()
            .map(|(id, name)| (id.to_string(), name.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn a_class_whose_roles_cannot_be_probed_is_neither_polled_nor_confirmed() {
        use superheavy_core::{Observed, SourceAdapter};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = directory_store(root).unwrap();
        let access = by_region("h1");
        PolicyStates::new(&store)
            .write(&policies_now(Some(access.clone())))
            .await
            .unwrap();
        let mut knobs = Knobs::new();
        knobs.roles = Some(Roles {
            current: Arc::new(Mutex::new("R".into())),
            in_session: regions,
            rows: region_rows,
        });
        let deny_role = knobs.deny_role.clone();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let reported = Arc::new(Mutex::new(Vec::new()));
        let source = DaemonSource::new(
            SnowflakeSource::new(
                client,
                SourceId("acct".into()),
                store.clone(),
                external_stage(),
            )
            .with_policy_states(),
            store,
            vec![Ident("BI_WEST".into())],
            None,
            {
                let reported = reported.clone();
                move |event| reported.lock().unwrap().push(event)
            },
        );
        let base = table();
        source
            .snowflake()
            .check_siblings(std::slice::from_ref(&base))
            .await
            .unwrap();
        let class_table = class_table(&base, &access, &class("WEST"));
        let first = source.refresh(std::slice::from_ref(&base)).await;
        assert_eq!(first.derived.get(&class_table), Some(&base));
        let first = source
            .poll(std::slice::from_ref(&class_table))
            .await
            .unwrap();
        let Observed::Present { .. } = &first[0].observed else {
            panic!("class should be present before the role is unavailable");
        };
        assert!(first[0].confirms, "{first:?}");

        deny_role.store(true, Ordering::SeqCst);
        let refresh = source.refresh(std::slice::from_ref(&base)).await;
        assert!(
            reported
                .lock()
                .unwrap()
                .iter()
                .any(|event| event["during"] == "classes")
        );
        assert!(
            !refresh.derived.contains_key(&class_table),
            "a class whose K cannot be read is still polled: {:?}",
            refresh.derived
        );
        assert!(refresh.retired.is_empty(), "{:?}", refresh.retired);
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
    }

    #[tokio::test]
    async fn row_access_classes_are_copied_under_class_table_confirmed_and_withdrawn_on_a_policy_change()
     {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = directory_store(root).unwrap();
        let states = PolicyStates::new(&store);
        states
            .write(&policies_now(Some(by_region("h1"))))
            .await
            .unwrap();
        let trace = Trace::default();
        let mut knobs = Knobs::new();
        knobs.trace = Some(trace.clone());
        knobs.roles = Some(Roles {
            current: Arc::new(Mutex::new("R".into())),
            in_session: regions,
            rows: region_rows,
        });
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let serving = Serving {
            policies: None,
            serve_as: ["BI_WEST", "BI_EAST", "BI_EAST_2"]
                .map(|r| Ident(r.into()))
                .to_vec(),
            warehouse: None,
        };
        let old_west = class_table(&table(), &by_region("h1"), &class("WEST"));
        let old_east = class_table(&table(), &by_region("h1"), &class("EAST"));
        let new_west = class_table(&table(), &by_region("h2"), &class("WEST"));
        let new_east = class_table(&table(), &by_region("h2"), &class("EAST"));
        let first_log = Arc::new(Mutex::new(Vec::new()));
        let first_rows = Arc::new(Mutex::new(Vec::new()));
        let stop = {
            let (first_log, first_rows) = (first_log.clone(), first_rows.clone());
            let (old_west, old_east) = (old_west.clone(), old_east.clone());
            let (new_west, new_east) = (new_west.clone(), new_east.clone());
            let states_store = store.clone();
            async move {
                wait_for(root, |log| {
                    confirmed(log, &old_west)
                        && confirmed(log, &old_east)
                        && kind(log, "local_copy").len() >= 2
                })
                .await;
                let first = events(root);
                *first_rows.lock().unwrap() =
                    vec![rows_of(&first, &old_west), rows_of(&first, &old_east)];
                *first_log.lock().unwrap() = first;
                PolicyStates::new(&states_store)
                    .write(&policies_now(Some(by_region("h2"))))
                    .await
                    .unwrap();
                wait_for(root, |log| {
                    kind(log, "class_withdrawn").len() == 2
                        && confirmed(log, &new_west)
                        && confirmed(log, &new_east)
                        && [&new_west, &new_east].iter().all(|class| {
                            kind(log, "local_copy")
                                .iter()
                                .any(|e| e["table"] == names_of(class) && e["error"].is_null())
                        })
                })
                .await;
            }
        };
        tokio::time::timeout(
            Duration::from_secs(60),
            serve(root, approved_table(), store.clone(), client, serving, stop),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");

        let first = first_log.lock().unwrap().clone();
        assert_eq!(
            *first_rows.lock().unwrap(),
            [
                pairs(&region_rows("BI_WEST")),
                pairs(&region_rows("BI_EAST"))
            ]
        );
        let classes: BTreeSet<String> = kind(&first, "commit")
            .iter()
            .map(|c| c["table"].to_string())
            .collect();
        assert_eq!(
            classes,
            BTreeSet::from([
                names_of(&old_west).to_string(),
                names_of(&old_east).to_string()
            ]),
            "only the classes commit, never the table every role reads differently"
        );

        let all = events(root);
        let catalog = FileCatalog::new(store.clone());
        for retired in [&old_west, &old_east] {
            let state = catalog.load(retired).await.unwrap().unwrap().0;
            assert!(state.copy.is_none(), "{retired:?} still holds a copy");
            assert!(local_copies(&root.join("local").join(retired.key())).is_empty());
        }
        let withdrawn: BTreeSet<String> = kind(&all, "class_withdrawn")
            .iter()
            .map(|w| w["table"].to_string())
            .collect();
        assert_eq!(
            withdrawn,
            BTreeSet::from([
                names_of(&old_west).to_string(),
                names_of(&old_east).to_string()
            ])
        );
        assert_eq!(rows_of(&all, &new_west), pairs(&region_rows("BI_WEST")));
        assert_eq!(rows_of(&all, &new_east), pairs(&region_rows("BI_EAST")));
        let mut role = None;
        let mut unloaded_as = BTreeSet::new();
        for statement in trace.lock().unwrap().iter() {
            if let Some(name) = statement.strip_prefix("sql:USE ROLE ") {
                role = Some(name.to_string());
            }
            if statement.starts_with("sql:COPY INTO") {
                unloaded_as.insert(role.clone().expect("every class unload runs as a role"));
            }
        }
        assert_eq!(
            unloaded_as,
            BTreeSet::from(["\"BI_EAST\"".to_string(), "\"BI_WEST\"".to_string()]),
            "each class unloads once per copy under its first serve-as role alone"
        );
        assert!(
            catalog
                .load(&table())
                .await
                .unwrap()
                .unwrap()
                .0
                .copy
                .is_none()
        );
    }

    const M_CREATED_ON: i64 = 1_796_345_010_933_000_000;

    fn mapped_by_region(token: &str) -> superheavy_core::policy::RowAccess {
        use superheavy_core::policy::{Classification, MappingTable};
        let mut access = by_region("h1");
        if let Classification::RoleOnly { mapping_tables, .. } = &mut access.classification {
            mapping_tables.push(MappingTable {
                table: TableRef {
                    source: SourceId("acct".into()),
                    path: ["D", "S", "M"].map(|p| Ident(p.into())).to_vec(),
                },
                created_on: M_CREATED_ON,
                change_token: token.into(),
            });
        }
        access
    }

    fn confirmations_after(log: &[Json], table: &TableRef, after: i64) -> Vec<i64> {
        let names = names_of(table);
        log.iter()
            .filter(|e| e["event"] == "poll")
            .flat_map(|e| e["tables"].as_array().cloned().unwrap_or_default())
            .filter(|t| t["table"] == names && t["confirmed_now"] == true)
            .filter_map(|t| t["confirmed_at"].as_i64())
            .filter(|at| *at > after)
            .collect()
    }

    fn commits_of(log: &[Json], table: &TableRef) -> Vec<Json> {
        let names = names_of(table);
        kind(log, "commit")
            .into_iter()
            .filter(|c| c["table"] == names)
            .cloned()
            .collect()
    }

    fn regional_roles() -> Option<Roles> {
        Some(Roles {
            current: Arc::new(Mutex::new("R".into())),
            in_session: regions,
            rows: region_rows,
        })
    }

    fn west_and_east() -> Vec<Ident> {
        ["BI_WEST", "BI_EAST"].map(|r| Ident(r.into())).to_vec()
    }

    #[tokio::test]
    async fn a_mapping_table_write_ends_class_confirmations_before_the_next_policy_cycle() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = directory_store(root).unwrap();
        let access = mapped_by_region("7");
        PolicyStates::new(&store)
            .write(&policies_now(Some(access.clone())))
            .await
            .unwrap();
        let mapping = Arc::new(AtomicU64::new(7));
        let mut knobs = Knobs::new();
        knobs.others = &["M"];
        knobs.roles = regional_roles();
        knobs.mapping_token = Some(mapping.clone());
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let serving = Serving {
            policies: None,
            serve_as: west_and_east(),
            warehouse: None,
        };
        let west = class_table(&table(), &access, &class("WEST"));
        let changed_at = Arc::new(Mutex::new(0i64));
        let stop = {
            let (west, changed_at, mapping) = (west.clone(), changed_at.clone(), mapping.clone());
            async move {
                wait_for(root, |log| confirmed(log, &west)).await;
                mapping.store(8, Ordering::SeqCst);
                *changed_at.lock().unwrap() = now();
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        };
        tokio::time::timeout(
            Duration::from_secs(60),
            serve(root, approved_table(), store.clone(), client, serving, stop),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        let changed_at = *changed_at.lock().unwrap();
        let stale = confirmations_after(&events(root), &west, changed_at);
        assert!(
            stale.is_empty(),
            "{} polls confirmed the WEST class copy after its mapping table changed at {changed_at}: {stale:?}",
            stale.len()
        );
    }

    #[tokio::test]
    async fn a_plain_table_recovers_from_an_undropped_schema() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        PolicyStates::new(&directory_store(root).unwrap())
            .write(&policies_now(None))
            .await
            .unwrap();
        let undropped = Arc::new(AtomicBool::new(false));
        let mut knobs = Knobs::new();
        knobs.undropped = Some(undropped.clone());
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let stop = async {
            wait_for(root, |log| confirmed(log, &table())).await;
            undropped.store(true, Ordering::SeqCst);
            recovered_after(root, &table(), now()).await;
        };
        tokio::time::timeout(
            Duration::from_secs(60),
            serve(
                root,
                approved_table(),
                directory_store(root).unwrap(),
                client,
                Serving::default(),
                stop,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{}", never_recovered(root, &table())))
        .unwrap();
    }

    async fn recovered_after(root: &Path, table: &TableRef, lost_at: i64) {
        wait_for(root, |log| {
            commits_of(log, table)
                .iter()
                .any(|c| c["read_at"].as_i64() > Some(lost_at))
                && confirmed(log, table)
        })
        .await;
    }

    fn never_recovered(root: &Path, table: &TableRef) -> String {
        let commits = commits_of(&events(root), table);
        format!(
            "{} was not copied again and confirmed after the loss: {} commits, last {:?}",
            names_of(table),
            commits.len(),
            commits.last()
        )
    }

    #[tokio::test]
    async fn class_copies_recover_from_an_undropped_schema() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = directory_store(root).unwrap();
        let access = by_region("h1");
        PolicyStates::new(&store)
            .write(&policies_now(Some(access.clone())))
            .await
            .unwrap();
        let undropped = Arc::new(AtomicBool::new(false));
        let mut knobs = Knobs::new();
        knobs.roles = regional_roles();
        knobs.undropped = Some(undropped.clone());
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let serving = Serving {
            policies: None,
            serve_as: west_and_east(),
            warehouse: None,
        };
        let west = class_table(&table(), &access, &class("WEST"));
        let stop = async {
            wait_for(root, |log| confirmed(log, &west)).await;
            undropped.store(true, Ordering::SeqCst);
            recovered_after(root, &west, now()).await;
        };
        tokio::time::timeout(
            Duration::from_secs(60),
            serve(root, approved_table(), store.clone(), client, serving, stop),
        )
        .await
        .unwrap_or_else(|_| panic!("{}", never_recovered(root, &west)))
        .unwrap();
    }

    #[tokio::test]
    async fn an_unknown_policy_state_neither_confirms_nor_overwrites_a_class_copy() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = directory_store(root).unwrap();
        let access = by_region("h1");
        PolicyStates::new(&store)
            .write(&policies_now(Some(access.clone())))
            .await
            .unwrap();
        let mut knobs = Knobs::new();
        knobs.roles = regional_roles();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let serving = Serving {
            policies: None,
            serve_as: west_and_east(),
            warehouse: None,
        };
        let west = class_table(&table(), &access, &class("WEST"));
        let east = class_table(&table(), &access, &class("EAST"));
        let changed_at = Arc::new(Mutex::new(0i64));
        let before = Arc::new(Mutex::new(Vec::new()));
        let stop = {
            let (west, east, changed_at, before) = (
                west.clone(),
                east.clone(),
                changed_at.clone(),
                before.clone(),
            );
            let states_store = store.clone();
            async move {
                wait_for(root, |log| confirmed(log, &west) && confirmed(log, &east)).await;
                let catalog = FileCatalog::new(states_store.clone());
                for t in [&west, &east] {
                    let copy = catalog.load(t).await.unwrap().unwrap().0.copy.unwrap();
                    before.lock().unwrap().push(copy.mirror.snapshot.0);
                }
                let mut unknown = policies_now(None);
                unknown.policies = TablePolicies::Unknown {
                    reason: "privileges".into(),
                };
                *changed_at.lock().unwrap() = now();
                PolicyStates::new(&states_store)
                    .write(&unknown)
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        };
        tokio::time::timeout(
            Duration::from_secs(60),
            serve(root, approved_table(), store.clone(), client, serving, stop),
        )
        .await
        .unwrap()
        .unwrap();
        let log = events(root);
        let at = *changed_at.lock().unwrap();
        let catalog = FileCatalog::new(store.clone());
        let before = before.lock().unwrap().clone();
        for (t, snapshot) in [&west, &east].into_iter().zip(before.iter()) {
            assert!(confirmations_after(&log, t, at + 1_000_000_000).is_empty());
            let state = catalog.load(t).await.unwrap().unwrap().0;
            assert_eq!(state.copy.map(|c| c.mirror.snapshot.0), Some(*snapshot));
        }
        assert!(kind(&log, "class_withdrawn").is_empty());
    }

    #[derive(Clone)]
    struct FailingWrites {
        store: DirectoryStore,
        key: String,
    }

    impl ObjectStore for FailingWrites {
        async fn get(&self, path: &ObjectPath) -> Result<superheavy_core::Object, StoreError> {
            self.store.get(path).await
        }

        async fn put(
            &self,
            path: &ObjectPath,
            bytes: Vec<u8>,
            mode: PutMode,
        ) -> Result<superheavy_core::ETag, StoreError> {
            if path.0.starts_with("mirror/") && path.0.contains(&self.key) {
                return Err(StoreError::Other("injected mirror write failure".into()));
            }
            self.store.put(path, bytes, mode).await
        }

        async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
            self.store.list(prefix).await
        }

        async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
            self.store.delete(path).await
        }
    }

    impl MirrorStore for FailingWrites {
        fn url(&self) -> String {
            self.store.url()
        }
    }

    fn plain(name: &str) -> TableRef {
        TableRef {
            source: SourceId("acct".into()),
            path: ["D", "S", name].map(|p| Ident(p.into())).to_vec(),
        }
    }

    #[tokio::test]
    async fn one_failed_unload_leaves_the_rest_of_the_round_committed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let trace = Trace::default();
        let mut knobs = Knobs::new();
        knobs.others = &["U"];
        knobs.suspend = Some(Ok(()));
        knobs.trace = Some(trace.clone());
        knobs.fail_copy_from = Some("T");
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let serving = Serving {
            policies: None,
            serve_as: Vec::new(),
            warehouse: Some(crate::classes::Warehouse::new(
                client.clone(),
                "SYNC_WH".into(),
            )),
        };
        let stop = wait_for(root, |log| {
            confirmed(log, &plain("U"))
                && kind(log, "copy")
                    .iter()
                    .filter(|c| c["table"] == names_of(&plain("T")))
                    .count()
                    >= 2
        });
        tokio::time::timeout(
            Duration::from_secs(60),
            run(
                root,
                approved_tables(&["T", "U"]),
                directory_store(root).unwrap(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                serving,
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let log = events(root);
        let catalog = FileCatalog::new(directory_store(root).unwrap());
        assert!(
            catalog
                .load(&plain("T"))
                .await
                .unwrap()
                .unwrap()
                .0
                .copy
                .is_none()
        );
        assert!(commits_of(&log, &plain("T")).is_empty());
        assert!(
            kind(&log, "copy")
                .iter()
                .filter(|c| c["table"] == names_of(&plain("T")))
                .all(|c| c["result"] != "committed")
        );
        let staged = directory_store(root)
            .unwrap()
            .list(&ObjectPath("_superheavy/staging/".into()))
            .await
            .unwrap();
        assert!(staged.is_empty(), "{staged:?}");
        assert!(!kind(&log, "warehouse_suspend").is_empty());
        let trace = trace.lock().unwrap();
        let suspends = trace.iter().filter(|t| t.contains("SUSPEND")).count();
        assert!(suspends >= 1);
    }

    #[tokio::test]
    async fn a_failed_mirror_write_mid_round_confirms_nothing_uncommitted() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs::new();
        knobs.others = &["U"];
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let store = FailingWrites {
            store: directory_store(root).unwrap(),
            key: plain("T").key(),
        };
        let stop = wait_for(root, |log| {
            confirmed(log, &plain("U"))
                && kind(log, "copy")
                    .iter()
                    .filter(|c| c["table"] == names_of(&plain("T")))
                    .count()
                    >= 2
        });
        tokio::time::timeout(
            Duration::from_secs(60),
            run(
                root,
                approved_tables(&["T", "U"]),
                store,
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let log = events(root);
        let t = plain("T");
        let catalog = FileCatalog::new(directory_store(root).unwrap());
        assert!(catalog.load(&t).await.unwrap().unwrap().0.copy.is_none());
        assert!(commits_of(&log, &t).is_empty());
        assert!(confirmations_after(&log, &t, 0).is_empty());
        assert!(
            kind(&log, "copy")
                .iter()
                .filter(|c| c["table"] == names_of(&t))
                .all(|c| c["result"] != "committed"),
            "{:#?}",
            kind(&log, "copy")
        );
        let pending = directory_store(root)
            .unwrap()
            .list(&ObjectPath("_superheavy/pending-copies/".into()))
            .await
            .unwrap();
        assert!(pending.is_empty(), "{pending:?}");
    }

    async fn lake_table(root: &Path) -> Snapshot {
        lake_table_at(root, "lake/D/S/T.k1", false).await
    }

    async fn lake_table_at(root: &Path, key: &str, prior_name: bool) -> Snapshot {
        let store = directory_store(root).unwrap();
        let staged = ObjectPath("lake-staging/0.parquet".into());
        let bytes = staged_file_with_prior_name(&ROWS, prior_name);
        let size = u64::try_from(bytes.len()).unwrap();
        store.put(&staged, bytes, PutMode::Create).await.unwrap();
        let column = |name: &str, mirror_type, source_type: &str| superheavy_core::MirrorColumn {
            name: Ident(name.into()),
            mirror_type,
            source: Some(superheavy_core::ColumnSpec {
                name: Ident(name.into()),
                source_type: superheavy_core::SourceType(source_type.into()),
                nullable: true,
            }),
        };
        let version = superheavy_core::SourceVersion::new(vec![1]);
        let mut copy = StagedCopy {
            equal_at_read: true,
            withheld: Default::default(),
            lost_since: None,
            read_at: superheavy_core::SourceInstant(1),
            before: version.clone(),
            before_at: superheavy_core::SourceInstant(1),
            after: version,
            after_at: superheavy_core::SourceInstant(2),
            columns: vec![
                column(
                    "ID",
                    superheavy_core::MirrorType::Decimal {
                        precision: 38,
                        scale: 0,
                    },
                    "NUMBER(38,0)",
                ),
                column("NAME", superheavy_core::MirrorType::String, "VARCHAR"),
            ],
            rows: 3,
            bytes: size,
            files: vec![staged],
        };
        if prior_name {
            copy.columns.push(column(
                "PRIOR_NAME",
                superheavy_core::MirrorType::String,
                "VARCHAR",
            ));
        }
        let lake = ObjectPath(key.into());
        let work = root.join("lake-work");
        std::fs::create_dir_all(&work).unwrap();
        write_snapshot(
            &store,
            &copy,
            &superheavy_mirror::Layout::default(),
            &Destination {
                table: table(),
                location: location(&store.url(), &lake),
                root: lake,
            },
            &work,
            None,
            Resources::default(),
        )
        .await
        .unwrap()
    }

    async fn run_in_place(
        root: &Path,
        knobs: Knobs,
        stop: impl Future<Output = ()>,
    ) -> Vec<String> {
        let trace = Trace::default();
        let knobs = Knobs {
            trace: Some(trace.clone()),
            ..knobs
        };
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        tokio::time::timeout(
            Duration::from_secs(30),
            run(
                root,
                approved_tables(&["T"]),
                directory_store(root).unwrap(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(stop),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        trace.lock().unwrap().clone()
    }

    fn traced_unloads(trace: &[String]) -> usize {
        trace
            .iter()
            .filter(|t| t.starts_with("sql:COPY INTO"))
            .count()
    }

    fn iceberg_knobs(root: &Path, metadata: &ObjectPath) -> Knobs {
        let store = directory_store(root).unwrap();
        Knobs {
            iceberg: Some(Iceberg {
                on: Arc::new(AtomicBool::new(true)),
                metadata: format!("{}{}", store.url(), metadata.0),
            }),
            ..Knobs::new()
        }
    }

    async fn served(root: &Path, pin: &superheavy_core::MirrorTable) -> Vec<Option<String>> {
        use arrow_array::cast::AsArray;
        use futures_util::TryStreamExt;
        use superheavy_core::Engine;

        let store = directory_store(root).unwrap();
        let engine = superheavy_engine::DuckDbEngine::open(
            FileCatalog::new(store.clone()),
            store,
            &superheavy_engine::Resources {
                local_dir: root.join("engine"),
                cache_bytes: 1 << 20,
                memory_limit_bytes: 1 << 28,
                threads: 1,
            },
        )
        .unwrap();
        let sql = format!(
            "SELECT CAST(ID AS VARCHAR) || ':' || NAME FROM {} ORDER BY ID",
            superheavy_engine::relation(&pin.table)
        );
        let batches: Vec<RecordBatch> = engine
            .session("UTC")
            .execute(&sql, std::slice::from_ref(pin))
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.map(str::to_owned))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    #[tokio::test]
    async fn adopted_iceberg_projects_parquet_by_field_id() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let lake = lake_table_at(root, "lake/D/S/T.k1", true).await;
        let store = directory_store(root).unwrap();
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&store.get(&lake.metadata).await.unwrap().bytes).unwrap();
        let fields = metadata["schemas"][0]["fields"].as_array_mut().unwrap();
        fields.remove(1);
        fields[1]["name"] = json!("NAME");
        store
            .put(
                &lake.metadata,
                serde_json::to_vec(&metadata).unwrap(),
                PutMode::Overwrite,
            )
            .await
            .unwrap();
        let expected = [Some("1:Reno"), None, Some("3:Boise")].map(|r| r.map(str::to_owned));
        {
            let db = duckdb::Connection::open_in_memory().unwrap();
            db.execute_batch("INSTALL iceberg; LOAD iceberg;").unwrap();
            let sql = format!(
                "SELECT CAST(ID AS VARCHAR) || ':' || NAME FROM iceberg_scan('{}{}') ORDER BY ID",
                store.url(),
                lake.metadata.0,
            );
            let actual: Vec<Option<String>> = db
                .prepare(&sql)
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(actual, expected, "Iceberg oracle");
        }
        assert_refused_in_place(root, iceberg_knobs(root, &lake.metadata)).await;
        let refused = kind(&events(root), "in_place")[0]["refused"].clone();
        assert!(
            refused
                .as_str()
                .is_some_and(|r| r.starts_with("data file ")),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn a_snowflake_managed_iceberg_table_in_the_store_is_served_in_place_without_an_unload() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let lake = lake_table(root).await;
        let lake_files = directory_store(root)
            .unwrap()
            .list(&ObjectPath("lake/".into()))
            .await
            .unwrap();
        let trace = run_in_place(
            root,
            iceberg_knobs(root, &lake.metadata),
            wait_for(root, |log| confirmed_after_commit(log, 1)),
        )
        .await;
        let log = events(root);
        assert_eq!(traced_unloads(&trace), 0, "{trace:#?}");
        let in_place = kind(&log, "in_place");
        assert_eq!(
            in_place[0]["snapshot"], lake.mirror.snapshot.0,
            "{in_place:#?}"
        );
        assert!(
            in_place.iter().all(|e| e["refused"].is_null()),
            "{in_place:#?}"
        );
        let commits = kind(&log, "commit");
        assert_eq!(commits[0]["snapshot"], lake.mirror.snapshot.0);

        let store = directory_store(root).unwrap();
        let (state, _) = FileCatalog::new(store.clone())
            .load(&table())
            .await
            .unwrap()
            .unwrap();
        let copy = state.copy.unwrap();
        assert_eq!(copy.metadata, lake.metadata);
        assert_eq!(copy.mirror.iceberg, lake.mirror.iceberg);
        assert_eq!(copy.mirror.snapshot, lake.mirror.snapshot);
        assert_eq!(copy.rows, 3);
        assert!(copy.source_version.is_some());
        assert!(
            confirmations_after(&log, &table(), copy.read_at.0)
                .iter()
                .any(|at| *at > copy.read_at.0),
            "{log:#?}"
        );
        assert!(
            store
                .list(&ObjectPath("mirror/".into()))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.list(&ObjectPath("lake/".into())).await.unwrap(),
            lake_files
        );
        assert_eq!(
            served(root, &copy.mirror).await,
            ["1:Austin", "2:Boston", "3:Chicago"].map(|s| Some(s.to_owned()))
        );
    }

    async fn assert_refused_in_place(root: &Path, knobs: Knobs) {
        let trace = run_in_place(
            root,
            knobs,
            wait_for(root, |log| {
                kind(log, "copy")
                    .iter()
                    .filter(|c| c["result"] == "ineligible")
                    .count()
                    >= 1
            }),
        )
        .await;
        let log = events(root);
        assert_eq!(traced_unloads(&trace), 0, "{trace:#?}");
        assert!(kind(&log, "commit").is_empty(), "{log:#?}");
        let refused = kind(&log, "in_place");
        assert!(
            !refused.is_empty() && refused.iter().all(|e| e["refused"].is_string()),
            "{log:#?}"
        );
        let state = FileCatalog::new(directory_store(root).unwrap())
            .load(&table())
            .await
            .unwrap();
        assert!(state.and_then(|(s, _)| s.copy).is_none());
    }

    #[tokio::test]
    async fn an_iceberg_snapshot_that_differs_from_the_source_is_refused_in_place_and_never_unloaded()
     {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let lake = lake_table(root).await;
        let store = directory_store(root).unwrap();
        let mut json: Json =
            serde_json::from_slice(&store.get(&lake.metadata).await.unwrap().bytes).unwrap();
        let mut older = json["schemas"][0].clone();
        older["schema-id"] = json!(-1);
        older["fields"][1]["name"] = json!("CITY");
        json["schemas"].as_array_mut().unwrap().push(older);
        store
            .put(
                &lake.metadata,
                serde_json::to_vec(&json).unwrap(),
                PutMode::Overwrite,
            )
            .await
            .unwrap();
        assert_refused_in_place(root, iceberg_knobs(root, &lake.metadata)).await;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        lake_table(root).await;
        let mut knobs = iceberg_knobs(root, &lake.metadata);
        if let Some(iceberg) = &mut knobs.iceberg {
            iceberg.metadata = format!("s3://another-bucket/{}", lake.metadata.0);
        }
        assert_refused_in_place(root, knobs).await;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let lake = lake_table(root).await;
        let knobs = iceberg_knobs(root, &lake.metadata);
        knobs.rows.store(4, Ordering::SeqCst);
        assert_refused_in_place(root, knobs).await;
    }

    #[tokio::test]
    async fn an_iceberg_table_kept_under_keys_the_mirror_writes_is_refused_in_place() {
        for key in ["mirror/D/S/T.k1", "_superheavy/D/S/T.k1"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let lake = lake_table_at(root, key, false).await;
            assert_refused_in_place(root, iceberg_knobs(root, &lake.metadata)).await;
            let refused = kind(&events(root), "in_place")[0]["refused"].clone();
            assert_eq!(
                refused,
                json!("its files are under keys the copy writes"),
                "{key}"
            );
        }
    }

    #[tokio::test]
    async fn a_table_no_longer_served_in_place_is_copied_into_a_lineage_the_mirror_owns() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let lake = lake_table(root).await;
        let store = directory_store(root).unwrap();
        let lake_files = store.list(&ObjectPath("lake/".into())).await.unwrap();
        let knobs = iceberg_knobs(root, &lake.metadata);
        let (on, token) = (
            knobs.iceberg.as_ref().unwrap().on.clone(),
            knobs.token.clone(),
        );
        let stop = async {
            wait_for(root, |log| !kind(log, "commit").is_empty()).await;
            on.store(false, Ordering::SeqCst);
            token.fetch_add(1, Ordering::SeqCst);
            wait_for(root, |log| kind(log, "commit").len() >= 2).await;
        };
        let trace = run_in_place(root, knobs, stop).await;
        assert_eq!(traced_unloads(&trace), 1, "{trace:#?}");
        let (state, _) = FileCatalog::new(store.clone())
            .load(&table())
            .await
            .unwrap()
            .unwrap();
        let copy = state.copy.unwrap();
        assert!(
            copy.metadata
                .0
                .starts_with(&format!("mirror/{}/", table().key())),
            "{copy:?}"
        );
        assert_ne!(copy.mirror.iceberg, lake.mirror.iceberg);
        assert_eq!(
            store.list(&ObjectPath("lake/".into())).await.unwrap(),
            lake_files
        );
        assert_eq!(
            served(root, &copy.mirror).await,
            ["1:Austin", "2:Boston", "3:Chicago"].map(|s| Some(s.to_owned()))
        );
    }

    const APPENDED: [Row; 5] = [
        (1, "Austin"),
        (2, "Boston"),
        (3, "Chicago"),
        (4, "El Paso"),
        (5, "Fresno"),
    ];

    #[tokio::test]
    async fn appends_commit_as_deltas_that_serve_exactly_the_source_rows_across_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let mut six = APPENDED.to_vec();
        six.push((6, "Gary"));
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            rewrite(&knobs, &APPENDED);
            committed_locally(root, 2).await;
            rewrite(&knobs, &six);
            committed_locally(root, 3).await;
        })
        .await;
        assert_eq!(served_rows(root, false), expected(&six));
        assert_eq!(copies_from(&requests), (1, 2));
        let all = events(root);
        assert!(kind(&all, "full_copy").is_empty(), "{all:#?}");
        let deltas = kind(&all, "delta");
        assert_eq!(
            deltas
                .iter()
                .map(|d| d["rows"].as_u64())
                .collect::<Vec<_>>(),
            [Some(2), Some(1)]
        );
        let commits = kind(&all, "commit");
        assert_eq!(deltas[0]["since"], commits[0]["read_at"]);
        assert_eq!(deltas[1]["since"], commits[1]["read_at"]);

        let mut seven = six.clone();
        seven.push((7, "Hartford"));
        rewrite(&knobs, &seven);
        let requests = tracked_daemon(root, &knobs, committed_locally(root, 4)).await;
        assert_eq!(served_rows(root, false), expected(&seven));
        assert_eq!(copies_from(&requests), (0, 1));
        let all = events(root);
        assert_eq!(kind(&all, "delta").len(), 3, "{all:#?}");

        let store = DirectoryStore::open(&root.join("store")).unwrap();
        let copy = FileCatalog::new(store.clone())
            .load(&table())
            .await
            .unwrap()
            .unwrap()
            .0
            .copy
            .unwrap();
        assert_eq!(copy.rows, 7);
        let metadata: Json =
            serde_json::from_slice(&store.get(&copy.metadata).await.unwrap().bytes).unwrap();
        let summary = metadata["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["snapshot-id"] == metadata["current-snapshot-id"])
            .unwrap()["summary"]
            .clone();
        assert_eq!(summary["operation"], "append");
        assert_eq!(summary["total-records"], "7");
    }

    fn refused_behind_the_clock(all: &[Json]) {
        let copy = &kind(all, "copy")[1];
        assert_eq!(copy["result"], "source_failed", "{all:#?}");
        assert!(
            copy["error"]
                .as_str()
                .is_some_and(|e| e.contains("changed between the source clock's reading")),
            "{all:#?}"
        );
    }

    async fn equal_only_after(root: &Path, replaced_at: i64) {
        let reading = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap())
            .reading(&table())
            .await
            .unwrap()
            .unwrap();
        let superheavy_core::Watermark::Copied { equal_at, .. } = reading.watermark() else {
            panic!("the copy has no watermark");
        };
        assert!(
            equal_at.iter().all(|t| t.0 >= replaced_at),
            "the mirror holds the replacement made at {replaced_at}, but claims it equals the \
             source earlier: {equal_at:?}"
        );
    }

    #[tokio::test]
    async fn a_delta_must_not_confirm_rows_older_than_the_opening_token() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let feed = knobs.feed.as_ref().unwrap();
        let mut latest = APPENDED.to_vec();
        latest[0].1 = "Denver";
        tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            let end = now();
            *feed.lagged_end.lock().unwrap() = Some((end, APPENDED.to_vec()));
            rewrite(&knobs, &latest);
            tokio::time::timeout(
                Duration::from_secs(15),
                wait_for(root, |log| kind(log, "copy").len() >= 2),
            )
            .await
            .unwrap_or_else(|e| panic!("{e}: {:?}", events(root)));
            *feed.lagged_end.lock().unwrap() = None;
            refused_behind_the_clock(&events(root));
            committed_locally(root, 2).await;
            wait_for(root, |log| confirmed_after_commit(log, 2)).await;
            assert_eq!(served_rows(root, false), expected(&latest));
            equal_only_after(root, end).await;
        })
        .await;
    }

    #[tokio::test]
    async fn a_monotone_clock_does_not_anchor_the_delta_to_the_opening_version() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let feed = knobs.feed.as_ref().unwrap();
        let mut latest = APPENDED.to_vec();
        latest[0].1 = "Denver";
        tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            let all = events(root);
            let base = kind(&all, "commit")[0]["read_at"].as_i64().unwrap();
            let replacement_committed_at = now();
            let clock_start = (replacement_committed_at - 50_000_000).max(base);
            feed.monotone_lag.store(true, Ordering::SeqCst);
            *feed.lagged_end.lock().unwrap() =
                Some(((clock_start / 1_000_000 + 1) * 1_000_000, APPENDED.to_vec()));
            rewrite(&knobs, &latest);
            tokio::time::timeout(
                Duration::from_secs(15),
                wait_for(root, |log| kind(log, "copy").len() >= 2),
            )
            .await
            .unwrap_or_else(|e| panic!("{e}: {:?}", events(root)));
            *feed.lagged_end.lock().unwrap() = None;
            refused_behind_the_clock(&events(root));
            committed_locally(root, 2).await;
            wait_for(root, |log| confirmed_after_commit(log, 2)).await;
            assert_eq!(served_rows(root, false), expected(&latest));
            equal_only_after(root, replacement_committed_at).await;
        })
        .await;
    }

    #[tokio::test]
    async fn a_changes_error_fallback_must_not_confirm_rows_from_before_the_current_version() {
        a_full_copy_must_not_confirm_rows_from_before_the_current_version(Unproven::ChangesFailed)
            .await;
    }

    #[tokio::test]
    async fn an_untracked_copy_must_not_confirm_rows_from_before_the_current_version() {
        a_full_copy_must_not_confirm_rows_from_before_the_current_version(Unproven::Untracked)
            .await;
    }

    #[tokio::test]
    async fn a_copy_without_time_travel_must_not_confirm_rows_from_before_the_current_version() {
        a_full_copy_must_not_confirm_rows_from_before_the_current_version(Unproven::NoTimeTravel)
            .await;
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Unproven {
        ChangesFailed,
        Untracked,
        NoTimeTravel,
    }

    async fn a_full_copy_must_not_confirm_rows_from_before_the_current_version(unproven: Unproven) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let feed = knobs.feed.as_ref().unwrap();
        feed.tracking
            .store(unproven == Unproven::ChangesFailed, Ordering::SeqCst);
        feed.zero_retention
            .store(unproven == Unproven::NoTimeTravel, Ordering::SeqCst);
        let mut latest = APPENDED.to_vec();
        latest[0].1 = "Denver";
        tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            wait_for(root, |log| confirmed_after_commit(log, 1)).await;
        })
        .await;

        let all = events(root);
        let base = kind(&all, "commit")[0]["read_at"].as_i64().unwrap();
        let last_observed = kind(&all, "poll").last().unwrap()["tables"][0]["observed_at"]
            .as_i64()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(65)).await;
        let replacement_committed_at = now();
        let clock_start = (replacement_committed_at - 50_000_000).max(last_observed);
        feed.monotone_lag.store(true, Ordering::SeqCst);
        feed.fail_held_at.store(true, Ordering::SeqCst);
        *feed.lagged_end.lock().unwrap() =
            Some(((clock_start / 1_000_000 + 1) * 1_000_000, APPENDED.to_vec()));
        rewrite(&knobs, &latest);
        tracked_daemon(root, &knobs, async {
            tokio::time::timeout(
                Duration::from_secs(15),
                wait_for(root, |log| kind(log, "copy").len() >= 2),
            )
            .await
            .unwrap_or_else(|e| panic!("{e}: {:?}", events(root)));
            *feed.lagged_end.lock().unwrap() = None;
            committed_locally(root, 2).await;
            let end = kind(&events(root), "commit")[1]["read_at"]
                .as_i64()
                .unwrap();
            assert!(base < end && end < replacement_committed_at);
            assert_eq!(served_rows(root, false), expected(&latest));
            equal_only_after(root, replacement_committed_at).await;
            wait_for(root, |log| {
                if confirmed_after_commit(log, 2) || kind(log, "commit").len() > 2 {
                    return true;
                }
                let mut commits = log
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| e["event"] == "commit");
                commits.nth(1).is_some_and(|(i, _)| {
                    kind(&log[i + 1..], "poll")
                        .iter()
                        .filter(|poll| {
                            poll["tables"][0]["observed_at"].as_i64()
                                > Some(replacement_committed_at)
                        })
                        .count()
                        >= 5
                })
            })
            .await;
            let got = served_rows(root, false);
            if confirmed_after_commit(&events(root), 2) {
                if got != expected(&latest) {
                    assert!(base < end && end < replacement_committed_at);
                }
                assert_eq!(got, expected(&latest));
            }
            if got != expected(&latest) {
                let reading = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap())
                    .reading(&table())
                    .await
                    .unwrap()
                    .unwrap();
                let copy = reading.state().copy.as_ref().unwrap();
                let current = reading.latest().unwrap().tables[&table()]
                    .version
                    .as_ref()
                    .unwrap();
                assert_ne!(
                    copy.source_version.as_ref(),
                    Some(current),
                    "loaded {got:?}, but that source version contains {:?}",
                    expected(&latest)
                );
            }
        })
        .await;
    }

    fn recorded_statements(dir: &Path, found: &mut Vec<(PathBuf, Json)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                recorded_statements(&path, found);
            } else if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("lineage-") && n.ends_with(".json"))
            {
                let recorded = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                found.push((path, recorded));
            }
        }
    }

    fn statements_in(sql: &str, clause: &str) -> Vec<String> {
        sql.split(&format!("{clause}(STATEMENT => '"))
            .skip(1)
            .map(|rest| rest.split('\'').next().unwrap().to_owned())
            .collect()
    }

    #[tokio::test]
    async fn a_delta_reads_changes_between_the_statements_recorded_with_its_base_and_itself() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            rewrite(&knobs, &APPENDED);
            committed_locally(root, 2).await;
            assert_eq!(served_rows(root, false), expected(&APPENDED));
        })
        .await;
        assert_eq!(copies_from(&requests), (1, 1));
        let requests = requests.lock().unwrap();
        let full = requests
            .iter()
            .find(|sql| sql.starts_with("COPY INTO") && !sql.contains(" CHANGES("))
            .unwrap();
        let counts = requests
            .iter()
            .find(|sql| sql.starts_with("SELECT C.REMOVED, C.INSERTED"))
            .unwrap();
        let opened = statements_in(full, "AT");
        assert_eq!(opened.len(), 1, "{full}");
        assert_eq!(statements_in(counts, "AT")[0], opened[0], "{counts}");
        let closed = statements_in(counts, "END");
        assert_eq!(closed.len(), 1, "{counts}");
        assert_ne!(closed, opened);
        let mut found = Vec::new();
        recorded_statements(&root.join("store"), &mut found);
        let mut recorded: Vec<String> = found
            .iter()
            .map(|(_, r)| r["statement"].as_str().unwrap().to_owned())
            .collect();
        recorded.sort();
        let mut read = vec![opened[0].clone(), closed[0].clone()];
        read.sort();
        assert_eq!(recorded, read);
    }

    #[tokio::test]
    async fn a_base_that_records_no_statement_is_copied_in_full() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            let mut found = Vec::new();
            recorded_statements(&root.join("store"), &mut found);
            assert_eq!(found.len(), 1);
            for (path, mut recorded) in found {
                recorded
                    .as_object_mut()
                    .unwrap()
                    .remove("statement")
                    .unwrap();
                std::fs::write(path, serde_json::to_vec(&recorded).unwrap()).unwrap();
            }
            rewrite(&knobs, &APPENDED);
            committed_locally(root, 2).await;
            assert_eq!(served_rows(root, false), expected(&APPENDED));
        })
        .await;
        assert_eq!(copies_from(&requests), (2, 0));
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|sql| sql.starts_with("SELECT C.REMOVED"))
        );
        let all = events(root);
        assert_eq!(
            kind(&all, "full_copy")[0]["because"],
            "the committed copy records no statement that read it",
            "{all:#?}"
        );
    }

    #[tokio::test]
    async fn an_empty_default_change_set_advances_the_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            rewrite(&knobs, &ROWS);
            wait_for(root, |log| kind(log, "copy").len() >= 2).await;
        })
        .await;
        let all = events(root);
        let copies = kind(&all, "copy");
        assert_eq!(copies[1]["result"], "committed", "{copies:?}");
        assert_eq!(copies_from(&requests), (1, 0));
    }

    #[tokio::test]
    async fn compaction_replaces_all_files_after_appends_exceed_half_the_rows() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let mut seven = APPENDED.to_vec();
        seven.extend([(6, "Gary"), (7, "Hartford")]);
        let mut eight = seven.clone();
        eight.push((8, "Irvine"));
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            rewrite(&knobs, &seven);
            committed_locally(root, 2).await;
            assert_eq!(served_rows(root, false), expected(&seven));
            rewrite(&knobs, &eight);
            committed_locally(root, 3).await;
        })
        .await;
        assert_eq!(copies_from(&requests), (2, 1));
        assert_eq!(served_rows(root, false), expected(&eight));
        let all = events(root);
        let full = kind(&all, "full_copy");
        assert_eq!(full.len(), 1);
        assert_eq!(
            full[0]["because"],
            "appends since the last full copy grew past what one rewrite costs"
        );
    }

    #[tokio::test]
    async fn each_change_a_delta_cannot_express_falls_back_to_one_full_copy() {
        type Change = fn(&Knobs) -> Vec<Row>;
        let cases: [(&str, Change, &str); 8] = [
            (
                "update",
                |_| vec![(1, "Denver"), (2, "Boston"), (3, "Chicago")],
                "1 rows were updated or deleted",
            ),
            (
                "delete",
                |_| vec![(1, "Austin"), (2, "Boston")],
                "1 rows were updated or deleted",
            ),
            (
                "equal cardinality delete plus insert",
                |_| vec![(1, "Austin"), (3, "Chicago"), (7, "Irvine")],
                "1 rows were updated or deleted",
            ),
            (
                "truncate then insert",
                |_| vec![(7, "Irvine")],
                "3 rows were updated or deleted",
            ),
            (
                "change tracking off",
                |knobs| {
                    let feed = knobs.feed.as_ref().unwrap();
                    feed.tracking.store(false, Ordering::SeqCst);
                    APPENDED.to_vec()
                },
                "change tracking is off",
            ),
            (
                "CHANGES unavailable",
                |knobs| {
                    let feed = knobs.feed.as_ref().unwrap();
                    feed.fail_changes.store(true, Ordering::SeqCst);
                    APPENDED.to_vec()
                },
                "CHANGES failed with Snowflake error 091003",
            ),
            (
                "row counts disagree",
                |knobs| {
                    let feed = knobs.feed.as_ref().unwrap();
                    feed.skew.store(1, Ordering::SeqCst);
                    APPENDED.to_vec()
                },
                "but the table held 4 rows",
            ),
            (
                "column dropped",
                |knobs| {
                    let feed = knobs.feed.as_ref().unwrap();
                    feed.narrow.store(true, Ordering::SeqCst);
                    APPENDED.to_vec()
                },
                "its columns",
            ),
        ];
        for (case, change, because) in cases {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let knobs = Knobs {
                feed: Some(Feed::tracked(&ROWS)),
                ..Knobs::new()
            };
            let mut now = Vec::new();
            let requests = tracked_daemon(root, &knobs, async {
                committed_locally(root, 1).await;
                now = change(&knobs);
                rewrite(&knobs, &now);
                committed_locally(root, 2).await;
            })
            .await;
            let narrow = knobs.feed.as_ref().unwrap().narrow.load(Ordering::SeqCst);
            let mut want = expected(&now);
            if narrow {
                want.iter_mut().for_each(|row| row.1 = None);
            }
            assert_eq!(served_rows(root, narrow), want, "{case}");
            assert_eq!(copies_from(&requests), (2, 0), "{case}");
            let all = events(root);
            assert!(kind(&all, "delta").is_empty(), "{case}: {all:#?}");
            let full = kind(&all, "full_copy");
            assert!(
                full.iter()
                    .any(|e| e["because"].as_str().unwrap().contains(because)),
                "{case}: {all:#?}"
            );
        }
    }

    #[tokio::test]
    async fn a_failed_delta_is_retried_from_its_base_and_one_that_fails_after_staging_by_a_full_copy()
     {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let feed = knobs.feed.clone().unwrap();
        let mut six = APPENDED.to_vec();
        six.push((6, "Gary"));
        let mut seven = six.clone();
        seven.push((7, "Hartford"));
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            feed.fail_delta_unload.store(true, Ordering::SeqCst);
            rewrite(&knobs, &APPENDED);
            committed_locally(root, 2).await;
            assert_eq!(served_rows(root, false), expected(&APPENDED));
            feed.corrupt_delta.store(true, Ordering::SeqCst);
            rewrite(&knobs, &six);
            committed_locally(root, 3).await;
            assert_eq!(served_rows(root, false), expected(&six));
            rewrite(&knobs, &seven);
            committed_locally(root, 4).await;
        })
        .await;
        assert_eq!(served_rows(root, false), expected(&seven));
        let all = events(root);
        let results: Vec<&str> = kind(&all, "copy")
            .iter()
            .map(|c| c["result"].as_str().unwrap())
            .collect();
        assert_eq!(
            results,
            [
                "committed",
                "source_failed",
                "committed",
                "writer_failed",
                "committed",
                "committed"
            ],
            "{all:#?}"
        );
        let full: Vec<&Json> = kind(&all, "full_copy");
        assert_eq!(full.len(), 1, "{all:#?}");
        assert_eq!(
            full[0]["because"],
            "the last delta of the table did not commit"
        );
        assert_eq!(
            kind(&all, "delta")
                .iter()
                .map(|d| d["rows"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [2, 1, 1]
        );
        assert_eq!(copies_from(&requests), (2, 4));
    }

    #[tokio::test]
    async fn a_delete_and_insert_that_keep_the_row_count_fall_back_to_a_full_copy() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let swapped: Vec<Row> = vec![(1, "Austin"), (2, "Boston"), (4, "Dallas")];
        let mut grown = swapped.clone();
        grown.push((5, "El Paso"));
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            rewrite(&knobs, &swapped);
            committed_locally(root, 2).await;
            assert_eq!(served_rows(root, false), expected(&swapped));
            rewrite(&knobs, &grown);
            committed_locally(root, 3).await;
        })
        .await;
        assert_eq!(served_rows(root, false), expected(&grown));
        assert_eq!(copies_from(&requests), (2, 1));
        let all = events(root);
        let full = kind(&all, "full_copy");
        assert_eq!(full.len(), 1, "{all:#?}");
        assert!(
            full[0]["because"]
                .as_str()
                .unwrap()
                .contains("1 rows were updated or deleted"),
            "{all:#?}"
        );
    }

    #[tokio::test]
    async fn a_tracked_iceberg_table_served_in_place_never_reads_changes_or_writes_the_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let lake = lake_table(root).await;
        let lake_files = directory_store(root)
            .unwrap()
            .list(&ObjectPath("lake/".into()))
            .await
            .unwrap();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..iceberg_knobs(root, &lake.metadata)
        };
        let bump = knobs.clone();
        let trace = run_in_place(root, knobs, async {
            wait_for(root, |log| confirmed_after_commit(log, 1)).await;
            rewrite(&bump, &ROWS);
            wait_for(root, |log| kind(log, "copy").len() >= 2).await;
        })
        .await;
        let changes: Vec<&String> = trace.iter().filter(|s| s.contains("CHANGES(")).collect();
        assert!(changes.is_empty(), "{changes:#?}");
        assert_eq!(traced_unloads(&trace), 0, "{trace:#?}");
        let store = directory_store(root).unwrap();
        assert!(
            store
                .list(&ObjectPath("mirror/".into()))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.list(&ObjectPath("lake/".into())).await.unwrap(),
            lake_files
        );
        let log = events(root);
        assert!(kind(&log, "delta").is_empty(), "{log:#?}");
        assert!(kind(&log, "full_copy").is_empty(), "{log:#?}");
    }

    #[tokio::test]
    async fn a_plain_base_whose_table_turns_iceberg_takes_no_delta() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let lake = lake_table(root).await;
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..iceberg_knobs(root, &lake.metadata)
        };
        let iceberg = knobs.iceberg.clone().unwrap();
        iceberg.on.store(false, Ordering::SeqCst);
        let bump = knobs.clone();
        let trace = run_in_place(root, knobs, async {
            wait_for(root, |log| confirmed_after_commit(log, 1)).await;
            iceberg.on.store(true, Ordering::SeqCst);
            rewrite(&bump, &ROWS);
            wait_for(root, |log| kind(log, "commit").len() >= 2).await;
        })
        .await;
        let changes: Vec<&String> = trace
            .iter()
            .filter(|s| s.contains("CHANGES(") && !s.contains(" AS MOVED"))
            .collect();
        assert!(changes.is_empty(), "{changes:#?}");
        let log = events(root);
        assert!(kind(&log, "delta").is_empty(), "{log:#?}");
        let (state, _) = FileCatalog::new(directory_store(root).unwrap())
            .load(&table())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.copy.unwrap().metadata, lake.metadata, "{log:#?}");
    }

    #[tokio::test]
    async fn appends_past_half_the_table_compact_with_one_full_copy() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let extra: [Row; 6] = [
            (10, "Albany"),
            (11, "Buffalo"),
            (12, "Camden"),
            (13, "Dayton"),
            (14, "Eugene"),
            (15, "Fresno"),
        ];
        let mut now = ROWS.to_vec();
        let requests = tracked_daemon(root, &knobs, async {
            committed_locally(root, 1).await;
            for (i, row) in extra.iter().enumerate() {
                now.push(*row);
                rewrite(&knobs, &now);
                committed_locally(root, i + 2).await;
                assert_eq!(served_rows(root, false), expected(&now), "round {i}");
            }
        })
        .await;
        assert_eq!(copies_from(&requests), (2, 5));
        let all = events(root);
        let full = kind(&all, "full_copy");
        assert_eq!(full.len(), 1, "{all:#?}");
        assert!(
            full[0]["because"].as_str().unwrap().contains("grew past"),
            "{all:#?}"
        );
    }

    struct Stopped {
        events: Vec<Json>,
        cancels: Vec<String>,
        policy_cancels: Vec<String>,
        arrived: Vec<String>,
        late: Vec<String>,
        took: Duration,
    }

    impl Stopped {
        fn cancelled(&self, statement: fn(&str) -> bool) -> Vec<&Json> {
            let held: Vec<String> = self
                .arrived
                .iter()
                .filter(|sql| statement(sql))
                .map(|sql| sql.chars().take(200).collect())
                .collect();
            kind(&self.events, "cancelled")
                .into_iter()
                .filter(|e| held.iter().any(|h| e["statement"] == h.as_str()))
                .collect()
        }

        fn assert_prompt(&self) {
            assert!(self.took < Duration::from_secs(3), "{:?}", self.took);
            assert!(self.late.is_empty(), "sent after stopping: {:?}", self.late);
            assert_eq!(kind(&self.events, "stopping").len(), 1);
            let stopped = kind(&self.events, "stopped");
            assert_eq!(stopped.len(), 1);
            assert!(stopped[0]["error"].is_null(), "{stopped:?}");
        }

        fn assert_every_cancel_confirmed(&self) {
            for event in kind(&self.events, "cancelled") {
                assert_eq!(event["outcome"], "confirmed", "{event}");
            }
        }

        fn assert_cancelled(&self, statement: fn(&str) -> bool) {
            let cancelled = self.cancelled(statement);
            assert!(!cancelled.is_empty(), "{:#?}", self.events);
            for event in cancelled {
                assert_eq!(event["outcome"], "confirmed", "{event}");
                let handle = event["handle"].as_str().unwrap();
                assert!(self.cancels.iter().any(|c| c == handle), "{handle}");
            }
        }
    }

    fn holding(
        knobs: &mut Knobs,
        matches: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Arc<Notify> {
        let held = Arc::new(Notify::new());
        knobs.hold = Some(Hold {
            matches: Arc::new(matches),
            held: held.clone(),
        });
        held
    }

    async fn stop_when_held<S: MirrorStore>(
        root: &Path,
        store: S,
        knobs: Knobs,
        policy: Option<superheavy_snowflake::fake::FakeAccount>,
        held: Arc<Notify>,
        steps: impl Future<Output = ()>,
        within: Duration,
    ) -> Stopped {
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let main = fake_account(root.join("store"), unexpected.clone(), knobs).await;
        let statements = Statements::default();
        let client = main.client.clone().tracked_by(&statements);
        let serving = Serving {
            policies: policy.as_ref().map(|policy| {
                superheavy_snowflake::PolicyPoller::new(
                    policy.client.clone().tracked_by(&statements),
                    SourceId("acct".into()),
                    Duration::from_millis(300),
                )
            }),
            ..Serving::default()
        };
        let signalled = Mutex::new(None);
        let signal = async {
            steps.await;
            held.notified().await;
            *signalled.lock().unwrap() = Some(std::time::Instant::now());
        };
        let daemon = run(
            root,
            approved_table(),
            store,
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            serving,
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(2),
            },
            Stop {
                signal,
                statements,
                within,
            },
        );
        let ran = tokio::time::timeout(Duration::from_secs(60), daemon)
            .await
            .expect("the daemon stops in time");
        let took = signalled
            .lock()
            .unwrap()
            .expect("stopped on the signal")
            .elapsed();
        ran.unwrap();
        settled(root).await;
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        let events = events(root);
        let stopping =
            humantime::parse_rfc3339(kind(&events, "stopping")[0]["logged_at"].as_str().unwrap())
                .unwrap();
        let accounts = || std::iter::once(&main).chain(&policy);
        let late = accounts()
            .flat_map(|account| account.arrivals.lock().unwrap().clone())
            .filter(|(at, _)| *at > stopping + Duration::from_millis(100))
            .map(|(_, statement)| statement)
            .collect();
        let cancels = accounts()
            .flat_map(|account| account.cancels.lock().unwrap().clone())
            .collect();
        let arrived = accounts()
            .flat_map(|account| account.arrivals.lock().unwrap().clone())
            .map(|(_, statement)| statement)
            .collect();
        let policy_cancels = policy
            .iter()
            .flat_map(|account| account.cancels.lock().unwrap().clone())
            .collect();
        Stopped {
            events,
            cancels,
            policy_cancels,
            arrived,
            late,
            took,
        }
    }

    async fn resume(root: &Path, knobs: Knobs, copies: usize) {
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        tokio::time::timeout(
            Duration::from_secs(60),
            drive(root, client, committed_locally(root, copies)),
        )
        .await
        .expect("the resumed daemon copies in time")
        .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
    }

    async fn held_since(catalog: &FileCatalog<DirectoryStore>) -> i64 {
        let (record, _) = catalog
            .latest_poll(&SourceId("acct".into()))
            .await
            .unwrap()
            .unwrap();
        record
            .in_flight_since
            .map_or(record.requested_at, |m| m.min(record.requested_at))
            .0
    }

    #[derive(Clone)]
    struct StopAt {
        store: DirectoryStore,
        armed: Arc<AtomicBool>,
        seen: Arc<AtomicU64>,
        at: u64,
        land_first: bool,
        under: &'static str,
        reads: bool,
        hold_first_refresh: bool,
        startup_race: Option<Arc<StartupRace>>,
        resume_read: Option<Arc<Notify>>,
        held: Arc<Notify>,
    }

    impl StopAt {
        fn new(root: &Path, at: u64, land_first: bool, armed: bool) -> Self {
            StopAt {
                store: directory_store(root).unwrap(),
                armed: Arc::new(AtomicBool::new(armed)),
                seen: Arc::default(),
                at,
                land_first,
                under: "",
                reads: false,
                hold_first_refresh: false,
                startup_race: None,
                resume_read: None,
                held: Arc::new(Notify::new()),
            }
        }

        fn stops_here(&self, path: &ObjectPath) -> bool {
            self.armed.load(Ordering::SeqCst)
                && path.0.contains(self.under)
                && self.seen.fetch_add(1, Ordering::SeqCst) + 1 == self.at
        }
    }

    impl ObjectStore for StopAt {
        async fn get(&self, path: &ObjectPath) -> Result<superheavy_core::Object, StoreError> {
            if let Some(race) = &self.startup_race {
                if path.0.starts_with("_superheavy/polls/")
                    && race.poll_reads.fetch_add(1, Ordering::SeqCst) == 2
                {
                    let _ =
                        tokio::time::timeout(Duration::from_secs(3), race.poll_can_read.notified())
                            .await;
                }
                if path.0.starts_with("_superheavy/tables/") {
                    if std::thread::current().id() != race.daemon
                        && !race.publisher_waiting.swap(true, Ordering::SeqCst)
                    {
                        let reply = race.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            reply.catalog_reply.notify_one();
                        });
                        race.poll_can_read.notify_one();
                        race.catalog_reply.notified().await;
                    } else if race.publisher_waiting.load(Ordering::SeqCst) {
                        race.poll_reading_table.store(true, Ordering::SeqCst);
                    }
                }
            }
            if self.reads && self.stops_here(path) {
                self.held.notify_one();
                match &self.resume_read {
                    Some(resume) => resume.notified().await,
                    None => return std::future::pending().await,
                }
            }
            self.store.get(path).await
        }

        async fn put(
            &self,
            path: &ObjectPath,
            bytes: Vec<u8>,
            mode: PutMode,
        ) -> Result<superheavy_core::ETag, StoreError> {
            if !self.reads && self.stops_here(path) {
                if self.land_first {
                    let _ = self.store.put(path, bytes, mode).await;
                }
                self.held.notify_one();
                return std::future::pending().await;
            }
            self.store.put(path, bytes, mode).await
        }

        async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
            if self.hold_first_refresh && prefix.0 == "_superheavy/tables/" {
                self.held.notify_one();
                return std::future::pending().await;
            }
            self.store.list(prefix).await
        }

        async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
            if !self.reads && self.stops_here(path) {
                if self.land_first {
                    let _ = self.store.delete(path).await;
                }
                self.held.notify_one();
                return std::future::pending().await;
            }
            self.store.delete(path).await
        }
    }

    impl MirrorStore for StopAt {
        fn url(&self) -> String {
            self.store.url()
        }
    }

    fn stop_points() -> Vec<u64> {
        if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
            (1..=30).collect()
        } else {
            vec![1, 3, 8, 21, 30]
        }
    }

    async fn front_door_rows(root: &Path) -> Option<Vec<(i64, Option<String>)>> {
        use arrow_array::Array;
        use futures_util::TryStreamExt;
        use superheavy_core::Engine;
        let store = directory_store(root).unwrap();
        let (state, _) = FileCatalog::new(store.clone())
            .load(&table())
            .await
            .unwrap()?;
        let copy = state.copy?;
        let engine = superheavy_engine::DuckDbEngine::open(
            FileCatalog::new(store.clone()),
            store,
            &superheavy_engine::Resources {
                local_dir: root.join(format!("engine-{}", uuid::Uuid::new_v4())),
                cache_bytes: 1 << 20,
                memory_limit_bytes: 1 << 28,
                threads: 1,
            },
        )
        .unwrap();
        let sql = format!(
            "SELECT CAST(ID AS BIGINT) AS ID, NAME FROM {} ORDER BY ID",
            superheavy_engine::relation(&copy.mirror.table)
        );
        let batches: Vec<RecordBatch> = engine
            .session("UTC")
            .execute(&sql, std::slice::from_ref(&copy.mirror))
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        Some(
            batches
                .iter()
                .flat_map(|b| {
                    let ids = b
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .unwrap();
                    let names = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                    (0..b.num_rows())
                        .map(|i| {
                            (
                                ids.value(i),
                                (!names.is_null(i)).then(|| names.value(i).to_owned()),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect(),
        )
    }

    async fn committed_snapshot(root: &Path) -> Option<SnapshotId> {
        let (state, _) = FileCatalog::new(directory_store(root).unwrap())
            .load(&table())
            .await
            .unwrap()?;
        Some(state.copy?.mirror.snapshot)
    }

    type LocalRows = (i64, Vec<(i64, Option<String>)>);

    fn local_rows(root: &Path) -> Option<LocalRows> {
        let copies = local_copies(&root.join("local").join(table().key()));
        let [copy] = copies.as_slice() else {
            return None;
        };
        let config = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .unwrap();
        let db = duckdb::Connection::open_with_flags(&copy.path, config).ok()?;
        let snapshot = db
            .query_row("SELECT snapshot_id FROM superheavy.snapshot", [], |row| {
                row.get(0)
            })
            .ok()?;
        let mut rows = db
            .prepare("SELECT CAST(ID AS BIGINT), NAME FROM main.T ORDER BY ID")
            .ok()?;
        let rows = rows
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .ok()?
            .collect::<Result<_, _>>()
            .ok()?;
        Some((snapshot, rows))
    }

    fn unfinished_local_files(root: &Path) -> Vec<PathBuf> {
        walkdir(&root.join("local"))
            .into_iter()
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.contains(".building") || name.ends_with(".tmp"))
            })
            .collect()
    }

    fn walkdir(dir: &Path) -> Vec<PathBuf> {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return Vec::new();
        };
        entries
            .flat_map(|entry| {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walkdir(&path)
                } else {
                    vec![path]
                }
            })
            .collect()
    }

    async fn the_next_run_converges(root: &Path, knobs: Knobs, rows: &[Row]) {
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let want = expected(rows);
        let converged = async {
            loop {
                if front_door_rows(root).await.as_ref() == Some(&want)
                    && let Some(snapshot) = committed_snapshot(root).await
                    && local_rows(root) == Some((snapshot.0, want.clone()))
                    && unfinished_local_files(root).is_empty()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), drive(root, client, converged))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the next run serves the source's rows and installs one local copy of the \
                     committed snapshot in time: local {:?}, unfinished {:?}, events {:#?}",
                    local_rows(root),
                    unfinished_local_files(root),
                    events(root)
                        .into_iter()
                        .filter(|e| e["during"] == "local_copy"
                            || e["event"]
                                .as_str()
                                .is_some_and(|k| k.starts_with("local_copy")))
                        .collect::<Vec<_>>(),
                )
            })
            .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
    }

    async fn stop_anywhere_in_the_store(delta: bool) {
        for land_first in [false, true] {
            for at in stop_points() {
                eprintln!("delta={delta} land_first={land_first} at={at}");
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path();
                let store = StopAt::new(root, at, land_first, !delta);
                let knobs = if delta {
                    Knobs {
                        feed: Some(Feed::tracked(&ROWS)),
                        ..Knobs::new()
                    }
                } else {
                    Knobs::new()
                };
                let steps = {
                    let (knobs, armed) = (knobs.clone(), store.armed.clone());
                    async move {
                        if delta {
                            committed_locally(root, 1).await;
                            rewrite(&knobs, &APPENDED);
                            armed.store(true, Ordering::SeqCst);
                        }
                    }
                };
                let held = store.held.clone();
                let stopped = stop_when_held(
                    root,
                    store,
                    knobs.clone(),
                    None,
                    held,
                    steps,
                    Duration::from_secs(5),
                )
                .await;
                stopped.assert_prompt();
                stopped.assert_every_cancel_confirmed();
                let served = front_door_rows(root).await;
                let valid = if delta {
                    vec![Some(expected(&ROWS)), Some(expected(&APPENDED))]
                } else {
                    vec![None, Some(expected(&ROWS))]
                };
                assert!(valid.contains(&served), "{served:?}");
                the_next_run_converges(root, knobs, if delta { &APPENDED } else { &ROWS }).await;
            }
        }
    }

    async fn stop_at_any_statement(delta: bool) {
        for at in stop_points() {
            eprintln!("delta={delta} at={at}");
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let armed = Arc::new(AtomicBool::new(!delta));
            let seen = Arc::new(AtomicU64::new(0));
            let mut knobs = if delta {
                Knobs {
                    feed: Some(Feed::tracked(&ROWS)),
                    ..Knobs::new()
                }
            } else {
                Knobs::new()
            };
            let held = holding(&mut knobs, {
                let (armed, seen) = (armed.clone(), seen.clone());
                move |sql: &str| {
                    !sql.starts_with("cancel ")
                        && armed.load(Ordering::SeqCst)
                        && seen.fetch_add(1, Ordering::SeqCst) + 1 == at
                }
            });
            let steps = {
                let (knobs, armed) = (knobs.clone(), armed.clone());
                async move {
                    if delta {
                        committed_locally(root, 1).await;
                        rewrite(&knobs, &APPENDED);
                        armed.store(true, Ordering::SeqCst);
                    }
                }
            };
            let stopped = stop_when_held(
                root,
                directory_store(root).unwrap(),
                knobs.clone(),
                None,
                held,
                steps,
                Duration::from_secs(5),
            )
            .await;
            stopped.assert_prompt();
            assert!(
                !kind(&stopped.events, "cancelled").is_empty(),
                "{:#?}",
                stopped.events
            );
            stopped.assert_every_cancel_confirmed();
            let served = front_door_rows(root).await;
            let valid = if delta {
                vec![Some(expected(&ROWS)), Some(expected(&APPENDED))]
            } else {
                vec![None, Some(expected(&ROWS))]
            };
            assert!(valid.contains(&served), "{served:?}");
            knobs.hold = None;
            the_next_run_converges(root, knobs, if delta { &APPENDED } else { &ROWS }).await;
        }
    }

    #[tokio::test]
    async fn a_takeover_after_a_stop_between_the_publish_and_its_poll_record_holds_from_the_record()
    {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = StopAt {
            under: "_superheavy/polls/",
            ..StopAt::new(root, 1, false, false)
        };
        let steps = {
            let armed = store.armed.clone();
            async move {
                wait_for(root, |log| {
                    confirmed_after_commit(log, 1) && !kind(log, "local_copy").is_empty()
                })
                .await;
                armed.store(true, Ordering::SeqCst);
            }
        };
        let held = store.held.clone();
        stop_when_held(
            root,
            store,
            Knobs::new(),
            None,
            held,
            steps,
            Duration::from_secs(5),
        )
        .await
        .assert_prompt();
        let catalog = FileCatalog::new(directory_store(root).unwrap());
        let mark = held_since(&catalog).await;
        let client = account(root.join("store"), Arc::new(Mutex::new(Vec::new()))).await;
        let held = async {
            wait_for(root, |log| {
                kind(log, "poll").iter().any(|p| p["held_since"].is_i64())
            })
            .await;
        };
        tokio::time::timeout(Duration::from_secs(20), drive(root, client, held))
            .await
            .unwrap()
            .unwrap();
        let events = events(root);
        let polls = kind(&events, "poll");
        let first_held = polls.iter().find(|p| p["held_since"].is_i64()).unwrap();
        assert_eq!(first_held["held_since"], mark, "{polls:#?}");
    }

    #[derive(Clone, Copy, Debug)]
    enum Damage {
        Missing,
        Stale,
        Lost,
        Unfinished,
    }

    fn copy_dir(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let path = entry.unwrap().path();
            let target = to.join(path.file_name().unwrap());
            if path.is_dir() {
                copy_dir(&path, &target);
            } else {
                std::fs::copy(&path, &target).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_restart_rebuilds_a_missing_stale_lost_or_unfinished_local_copy_of_the_committed_snapshot()
     {
        for damage in [
            Damage::Missing,
            Damage::Stale,
            Damage::Lost,
            Damage::Unfinished,
        ] {
            eprintln!("{damage:?}");
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let saved = root.join("saved");
            let knobs = Knobs {
                feed: Some(Feed::tracked(&ROWS)),
                ..Knobs::new()
            };
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account_with(root.join("store"), unexpected.clone(), knobs.clone()).await;
            let steps = async {
                committed_locally(root, 1).await;
                copy_dir(&root.join("local"), &saved);
                rewrite(&knobs, &APPENDED);
                committed_locally(root, 2).await;
            };
            tokio::time::timeout(Duration::from_secs(30), drive(root, client, steps))
                .await
                .unwrap()
                .unwrap();
            assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
            let local = root.join("local");
            let [copy] = local_copies(&local.join(table().key())).try_into().unwrap();
            match damage {
                Damage::Missing => std::fs::remove_dir_all(&local).unwrap(),
                Damage::Stale => {
                    std::fs::remove_dir_all(&local).unwrap();
                    std::fs::rename(&saved, &local).unwrap();
                }
                Damage::Lost => std::fs::remove_file(&copy.path).unwrap(),
                Damage::Unfinished => {
                    let dir = copy.path.parent().unwrap();
                    let building = dir.join(format!("9.duckdb.{}.building", uuid::Uuid::new_v4()));
                    std::fs::write(&building, b"partial").unwrap();
                    std::fs::write(building.with_extension("building.wal"), b"partial").unwrap();
                    std::fs::write(
                        dir.join(format!("current.{}.tmp", uuid::Uuid::new_v4())),
                        b"9",
                    )
                    .unwrap();
                }
            }
            the_next_run_converges(root, knobs, &APPENDED).await;
        }
    }

    #[tokio::test]
    async fn polls_go_on_while_a_local_copy_waits_for_its_lock() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account(root.join("store"), unexpected.clone()).await;
        let steps = async {
            wait_for(root, |log| {
                confirmed_after_commit(log, 1) && !kind(log, "local_copy").is_empty()
            })
            .await;
            let lock = lock_local_copies(&root.join("local").join(table().key())).unwrap();
            let polls = kind(&events(root), "poll").len();
            let root = root.to_path_buf();
            let polled_while_locked = tokio::task::spawn_blocking(move || {
                let given_up = std::time::Instant::now() + Duration::from_secs(20);
                let polled = || kind(&events(&root), "poll").len() >= polls + 3;
                while !polled() && std::time::Instant::now() < given_up {
                    std::thread::sleep(Duration::from_millis(20));
                }
                let polled = polled();
                drop(lock);
                polled
            })
            .await
            .unwrap();
            assert!(
                polled_while_locked,
                "no poll ran while the local copies were locked"
            );
        };
        tokio::time::timeout(Duration::from_secs(60), drive(root, client, steps))
            .await
            .unwrap()
            .unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
    }

    async fn startup_repairs_damage_before_the_first_copy_round(damage: &str) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        tracked_daemon(root, &knobs, committed_locally(root, 1)).await;
        let snapshot = committed_snapshot(root).await.unwrap();
        let want = (snapshot.0, expected(&ROWS));
        assert_eq!(local_rows(root), Some(want.clone()));
        let [copy] = local_copies(&root.join("local").join(table().key()))
            .try_into()
            .unwrap();
        match damage {
            "database" => std::fs::write(&copy.path, b"not a duckdb").unwrap(),
            "pointer" => {
                std::fs::write(copy.path.with_file_name("current"), b"not a pointer").unwrap()
            }
            _ => panic!("unknown damage"),
        }
        let store = StopAt {
            hold_first_refresh: true,
            ..StopAt::new(root, 1, false, false)
        };
        let held = store.held.clone();
        let stopped = stop_when_held(
            root,
            store,
            knobs,
            None,
            held,
            async {},
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(committed_snapshot(root).await, Some(snapshot));
        assert_eq!(
            local_rows(root),
            Some(want),
            "startup did not repair the {damage}: {:?}",
            kind(&stopped.events, "local_copy")
        );
    }

    #[tokio::test]
    async fn startup_repairs_an_unopenable_database_before_the_first_copy_round() {
        startup_repairs_damage_before_the_first_copy_round("database").await;
    }

    #[tokio::test]
    async fn startup_repairs_an_unreadable_pointer_before_the_first_copy_round() {
        startup_repairs_damage_before_the_first_copy_round("pointer").await;
    }

    #[tokio::test]
    async fn startup_does_not_publish_a_copy_withdrawn_from_the_shared_catalog_during_data_read() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        tracked_daemon(root, &knobs, committed_locally(root, 1)).await;
        let snapshot = committed_snapshot(root).await.unwrap();
        assert_eq!(local_rows(root), Some((snapshot.0, expected(&ROWS))));
        std::fs::remove_dir_all(root.join("local")).unwrap();
        let resume = Arc::new(Notify::new());
        let store = StopAt {
            under: "/data/",
            reads: true,
            hold_first_refresh: true,
            resume_read: Some(resume.clone()),
            ..StopAt::new(root, 1, false, true)
        };
        let held = store.held.clone();
        let steps = async {
            held.notified().await;
            let catalog = FileCatalog::new(directory_store(root).unwrap());
            loop {
                let (mut state, token) = catalog.load(&table()).await.unwrap().unwrap();
                assert_eq!(state.copy.as_ref().unwrap().mirror.snapshot, snapshot);
                state.withdraw();
                match catalog.commit(&state, Some(&token)).await {
                    Ok(_) => break,
                    Err(CatalogError::Conflict(_)) => continue,
                    Err(e) => panic!("{e}"),
                }
            }
            resume.notify_one();
        };
        stop_when_held(
            root,
            store,
            knobs,
            None,
            held.clone(),
            steps,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(committed_snapshot(root).await, None);
        assert_eq!(local_rows(root), None);
    }

    struct StartupRace {
        daemon: std::thread::ThreadId,
        poll_reads: AtomicU64,
        publisher_waiting: AtomicBool,
        poll_reading_table: AtomicBool,
        poll_can_read: Notify,
        catalog_reply: Notify,
        deadline_hit: AtomicBool,
    }

    #[tokio::test]
    async fn startup_rebuild_does_not_block_a_guard_withdrawal_waiting_on_catalog_io() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        first(root).await;
        std::fs::remove_dir_all(root.join("local")).unwrap();
        let knobs = Knobs::new();
        knobs.rows.store(4, Ordering::SeqCst);
        let unexpected = Arc::new(Mutex::new(Vec::new()));
        let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
        let race = Arc::new(StartupRace {
            daemon: std::thread::current().id(),
            poll_reads: AtomicU64::default(),
            publisher_waiting: AtomicBool::default(),
            poll_reading_table: AtomicBool::default(),
            poll_can_read: Notify::new(),
            catalog_reply: Notify::new(),
            deadline_hit: AtomicBool::default(),
        });
        let (done, watchdog) = std::sync::mpsc::channel();
        let watchdog = {
            let race = race.clone();
            std::thread::spawn(move || {
                if watchdog.recv_timeout(Duration::from_secs(7)).is_err() {
                    race.deadline_hit.store(true, Ordering::SeqCst);
                    race.catalog_reply.notify_one();
                    race.poll_can_read.notify_one();
                }
            })
        };
        let store = StopAt {
            startup_race: Some(race.clone()),
            ..StopAt::new(root, 1, false, false)
        };
        let guarded = wait_for(root, |log| {
            kind(log, "guard")
                .iter()
                .any(|g| g["check"] == "poll" && g["fired"] == true && g["actual_rows"] == 4)
        });
        let ran = tokio::time::timeout(
            Duration::from_secs(15),
            run(
                root,
                approved_table(),
                store,
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop::on(guarded),
            ),
        )
        .await;
        let _ = done.send(());
        watchdog.join().unwrap();
        ran.unwrap().unwrap();
        assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        assert!(
            !race.deadline_hit.load(Ordering::SeqCst),
            "runtime stopped driving catalog I/O until the independent watchdog released it (publish waiting: {}, poll reading table: {})",
            race.publisher_waiting.load(Ordering::SeqCst),
            race.poll_reading_table.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn a_stop_between_a_commit_and_its_local_copy_serves_the_commit_and_the_next_run_builds_the_copy()
     {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let store = StopAt {
            under: "/data/",
            reads: true,
            ..StopAt::new(root, 1, false, false)
        };
        let knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let steps = {
            let (knobs, armed) = (knobs.clone(), store.armed.clone());
            async move {
                committed_locally(root, 1).await;
                rewrite(&knobs, &APPENDED);
                armed.store(true, Ordering::SeqCst);
            }
        };
        let held = store.held.clone();
        let stopped = stop_when_held(
            root,
            store,
            knobs.clone(),
            None,
            held,
            steps,
            Duration::from_secs(5),
        )
        .await;
        stopped.assert_prompt();
        assert_eq!(
            kind(&stopped.events, "commit").len(),
            2,
            "{:#?}",
            stopped.events
        );
        assert_eq!(kind(&stopped.events, "local_copy").len(), 1);
        assert_eq!(front_door_rows(root).await, Some(expected(&APPENDED)));
        the_next_run_converges(root, knobs, &APPENDED).await;
    }

    #[tokio::test]
    async fn a_stop_at_any_store_write_of_a_full_copy_serves_nothing_or_the_whole_copy_and_the_next_run_converges()
     {
        stop_anywhere_in_the_store(false).await;
    }

    #[tokio::test]
    async fn a_stop_at_any_store_write_of_a_delta_serves_one_whole_copy_and_the_next_run_converges()
    {
        stop_anywhere_in_the_store(true).await;
    }

    #[tokio::test]
    async fn a_stop_at_any_statement_of_a_full_copy_cancels_it_and_the_next_run_converges() {
        stop_at_any_statement(false).await;
    }

    #[tokio::test]
    async fn a_stop_at_any_statement_of_a_delta_cancels_it_and_the_next_run_converges() {
        stop_at_any_statement(true).await;
    }

    async fn committed_copy(root: &Path) -> Option<superheavy_core::SnapshotId> {
        FileCatalog::new(directory_store(root).unwrap())
            .load(&table())
            .await
            .unwrap()
            .and_then(|(state, _)| state.copy)
            .map(|copy| copy.mirror.snapshot)
    }

    fn full_copy(sql: &str) -> bool {
        sql.split(";\n")
            .any(|sql| sql.starts_with("COPY INTO") && !sql.contains(" CHANGES("))
    }

    fn delta(sql: &str) -> bool {
        sql.split(";\n")
            .any(|sql| sql.starts_with("COPY INTO") && sql.contains(" CHANGES("))
    }

    fn census(sql: &str) -> bool {
        sql.split(";\n")
            .any(|sql| sql.starts_with("SHOW TABLES HISTORY IN ACCOUNT"))
    }

    #[tokio::test]
    async fn a_stop_mid_full_copy_cancels_the_unload_and_the_next_run_copies_from_scratch() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs::new();
        let held = holding(&mut knobs, full_copy);
        let store = directory_store(root).unwrap();
        let stopped = stop_when_held(
            root,
            store,
            knobs,
            None,
            held,
            async {},
            Duration::from_secs(5),
        )
        .await;
        stopped.assert_prompt();
        stopped.assert_cancelled(full_copy);
        assert!(kind(&stopped.events, "commit").is_empty());
        assert_eq!(committed_copy(root).await, None);
        resume(root, Knobs::new(), 1).await;
        assert_eq!(served_rows(root, false), expected(&ROWS));
    }

    #[tokio::test]
    async fn a_stop_mid_delta_cancels_it_keeps_serving_the_committed_copy_and_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs {
            feed: Some(Feed::tracked(&ROWS)),
            ..Knobs::new()
        };
        let held = holding(&mut knobs, delta);
        let store = directory_store(root).unwrap();
        let steps = async {
            committed_locally(root, 1).await;
            rewrite(&knobs, &APPENDED);
        };
        let stopped = stop_when_held(
            root,
            store,
            knobs.clone(),
            None,
            held,
            steps,
            Duration::from_secs(5),
        )
        .await;
        stopped.assert_prompt();
        stopped.assert_cancelled(delta);
        assert_eq!(kind(&stopped.events, "commit").len(), 1);
        let committed = kind(&stopped.events, "commit")[0]["snapshot"].as_i64();
        assert_eq!(committed_copy(root).await.map(|s| s.0), committed);
        assert_eq!(served_rows(root, false), expected(&ROWS));
        knobs.hold = None;
        resume(root, knobs, 2).await;
        assert_eq!(served_rows(root, false), expected(&APPENDED));
    }

    #[tokio::test]
    async fn a_stop_mid_census_cancels_the_listing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs::new();
        let held = holding(&mut knobs, census);
        let store = directory_store(root).unwrap();
        let stopped = stop_when_held(
            root,
            store,
            knobs,
            None,
            held,
            async {},
            Duration::from_secs(5),
        )
        .await;
        stopped.assert_prompt();
        stopped.assert_cancelled(census);
        resume(root, Knobs::new(), 1).await;
        assert_eq!(served_rows(root, false), expected(&ROWS));
    }

    #[tokio::test]
    async fn a_stop_mid_policy_read_cancels_the_read() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let held = Arc::new(Notify::new());
        let policy =
            superheavy_snowflake::fake::fake_account_before(|_, _| Err("000904".into()), {
                let held = held.clone();
                move |sql| -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
                    if sql.starts_with("cancel ") {
                        return Box::pin(std::future::ready(()));
                    }
                    held.notify_one();
                    Box::pin(std::future::pending())
                }
            })
            .await;
        let store = directory_store(root).unwrap();
        let stopped = stop_when_held(
            root,
            store,
            Knobs::new(),
            Some(policy),
            held,
            async {},
            Duration::from_secs(5),
        )
        .await;
        stopped.assert_prompt();
        stopped.assert_cancelled(|_| true);
        assert!(!stopped.policy_cancels.is_empty(), "{:#?}", stopped.events);
    }

    #[derive(Clone)]
    struct HeldPublish {
        store: DirectoryStore,
        pending: Arc<AtomicBool>,
        held: Arc<Notify>,
    }

    impl ObjectStore for HeldPublish {
        async fn get(&self, path: &ObjectPath) -> Result<superheavy_core::Object, StoreError> {
            self.store.get(path).await
        }

        async fn put(
            &self,
            path: &ObjectPath,
            bytes: Vec<u8>,
            mode: PutMode,
        ) -> Result<superheavy_core::ETag, StoreError> {
            if path.0.starts_with("_superheavy/pending-copies/") {
                self.pending.store(true, Ordering::SeqCst);
            } else if path.0.starts_with("_superheavy/tables/")
                && self.pending.load(Ordering::SeqCst)
            {
                self.held.notify_one();
                std::future::pending::<()>().await;
            }
            self.store.put(path, bytes, mode).await
        }

        async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
            self.store.list(prefix).await
        }

        async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
            self.store.delete(path).await
        }
    }

    impl MirrorStore for HeldPublish {
        fn url(&self) -> String {
            self.store.url()
        }
    }

    #[tokio::test]
    async fn a_stop_mid_publish_commits_nothing_and_the_next_run_publishes_the_copy() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let held = Arc::new(Notify::new());
        let store = HeldPublish {
            store: directory_store(root).unwrap(),
            pending: Arc::default(),
            held: held.clone(),
        };
        let stopped = stop_when_held(
            root,
            store,
            Knobs::new(),
            None,
            held,
            async {},
            Duration::from_secs(5),
        )
        .await;
        stopped.assert_prompt();
        assert!(kind(&stopped.events, "commit").is_empty());
        assert_eq!(committed_copy(root).await, None);
        resume(root, Knobs::new(), 1).await;
        assert_eq!(served_rows(root, false), expected(&ROWS));
    }

    #[tokio::test]
    async fn a_cancellation_snowflake_never_answers_ends_at_the_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut knobs = Knobs::new();
        let held = holding(&mut knobs, |sql| {
            full_copy(sql) || sql.starts_with("cancel ")
        });
        let store = directory_store(root).unwrap();
        let stopped = stop_when_held(
            root,
            store,
            knobs,
            None,
            held,
            async {},
            Duration::from_secs(2),
        )
        .await;
        assert!(stopped.late.is_empty(), "{:?}", stopped.late);
        assert!(
            stopped.took >= Duration::from_secs(1) && stopped.took < Duration::from_secs(2),
            "{:?}",
            stopped.took
        );
        let cancelled = stopped.cancelled(full_copy);
        assert_eq!(cancelled.len(), 1, "{:#?}", stopped.events);
        assert_eq!(cancelled[0]["outcome"], "timed_out");
        assert_eq!(committed_copy(root).await, None);
    }

    #[test]
    #[ignore = "runs only as the child process of another test"]
    fn child_stopping_daemon() {
        let Ok(root) = std::env::var("SUPERHEAVY_TEST_STOPPING_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let within = std::env::var("SUPERHEAVY_TEST_STOP_WITHIN")
            .unwrap()
            .parse()
            .unwrap();
        let hanging_cancels = std::env::var_os("SUPERHEAVY_TEST_CANCEL_HANGS").is_some();
        let runtime = crate::runtime();
        let ran = runtime.block_on(async {
            let mut knobs = Knobs {
                arrivals: Some(root.join("arrivals.jsonl")),
                ..Knobs::new()
            };
            holding(&mut knobs, move |sql: &str| {
                full_copy(sql) || (hanging_cancels && sql.starts_with("cancel "))
            });
            let fake = fake_account(root.join("store"), Arc::default(), knobs).await;
            let statements = Statements::default();
            let client = fake.client.tracked_by(&statements);
            run(
                &root,
                approved_table(),
                directory_store(&root).unwrap(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(2),
                },
                Stop {
                    signal: shutdown_or_exit().unwrap(),
                    statements,
                    within: Duration::from_secs(within),
                },
            )
            .await
        });
        runtime.shutdown_timeout(EXIT_MARGIN / 2);
        ran.unwrap();
    }

    fn spawn_stopping_daemon(
        root: &Path,
        within: u64,
        hanging_cancels: bool,
    ) -> std::process::Child {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args(["run::tests::child_stopping_daemon", "--exact", "--ignored"])
            .env("SUPERHEAVY_TEST_STOPPING_ROOT", root)
            .env("SUPERHEAVY_TEST_STOP_WITHIN", within.to_string())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        if hanging_cancels {
            command.env("SUPERHEAVY_TEST_CANCEL_HANGS", "1");
        }
        command.spawn().unwrap()
    }

    fn arrived(root: &Path) -> Vec<(i64, String)> {
        std::fs::read_to_string(root.join("arrivals.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let start = std::time::Instant::now();
        while !done() {
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "no {what} in 60 s"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn exit_within(
        child: &mut std::process::Child,
        limit: Duration,
    ) -> (std::process::ExitStatus, Duration) {
        let start = std::time::Instant::now();
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return (status, start.elapsed());
            }
            if start.elapsed() > limit {
                signal(child, "-KILL");
                child.wait().unwrap();
                panic!("the daemon still ran {limit:?} after the signal");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn a_daemon_sent_sigterm_mid_copy_cancels_the_copy_starts_nothing_more_and_exits_promptly() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut child = spawn_stopping_daemon(root, 20, false);
        wait_until("held copy", || {
            arrived(root).iter().any(|(_, sql)| full_copy(sql))
        });
        signal(&child, "-TERM");
        let (status, took) = exit_within(&mut child, Duration::from_secs(20));
        assert!(status.success(), "{status}");
        assert!(took < Duration::from_secs(5), "{took:?}");
        let events = events(root);
        let stopping = &kind(&events, "stopping")[0];
        let at = humantime::parse_rfc3339(stopping["logged_at"].as_str().unwrap()).unwrap();
        let at = i64::try_from(
            at.duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        let late: Vec<_> = arrived(root)
            .into_iter()
            .filter(|(arrived, sql)| *arrived > at + 100_000_000 && !sql.starts_with("cancel "))
            .collect();
        assert!(late.is_empty(), "sent after stopping: {late:?}");
        let cancelled: Vec<_> = kind(&events, "cancelled")
            .into_iter()
            .filter(|e| full_copy(e["statement"].as_str().unwrap()))
            .collect();
        assert_eq!(cancelled.len(), 1, "{events:#?}");
        assert_eq!(cancelled[0]["outcome"], "confirmed");
        assert_eq!(kind(&events, "stopped").len(), 1);
    }

    #[test]
    fn a_second_sigterm_ends_a_stopping_daemon_at_once() {
        for second in ["-TERM", "-INT"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let mut child = spawn_stopping_daemon(root, 600, true);
            wait_until("held copy", || {
                arrived(root).iter().any(|(_, sql)| full_copy(sql))
            });
            signal(&child, "-TERM");
            wait_until("cancel request", || {
                arrived(root)
                    .iter()
                    .any(|(_, sql)| sql.starts_with("cancel "))
            });
            signal(&child, second);
            let (status, took) = exit_within(&mut child, Duration::from_secs(10));
            assert!(!status.success(), "{status}");
            assert!(took < Duration::from_secs(2), "{second} {took:?}");
            assert!(kind(&events(root), "stopped").is_empty());
        }
    }

    fn selecting_daemon(
        root: &Path,
        client: superheavy_snowflake::Client,
        stop: impl Future<Output = ()>,
    ) -> impl Future<Output = Result<(), Box<dyn Error>>> {
        let statements = Statements::default();
        let client = client.tracked_by(&statements);
        run_selecting(
            root,
            SourceId("acct".into()),
            BTreeMap::new(),
            directory_store(root).unwrap(),
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            Serving::default(),
            Timing {
                poll_every: Duration::from_millis(200),
                poll_timeout: Duration::from_secs(2),
            },
            Stop {
                signal: stop,
                statements,
                within: Duration::from_secs(20),
            },
            Some(Selector {
                every: Duration::from_secs(60),
                dwell: Duration::ZERO,
                delete_delay: Duration::from_secs(60),
                replan: async |_| Err::<Proposal, String>("no access logs in this test".into()),
            }),
        )
    }

    #[test]
    fn a_stop_while_a_copy_reads_its_unload_ends_promptly_and_leaves_nothing_a_later_run_trusts() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let reading = Arc::new(Notify::new());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(Mutex::new(Some(released)));
        let unload_to = {
            let (objects, reading) = (root.join("store").join("objects"), reading.clone());
            move |key: &str, file: &[u8]| {
                let path = objects.join(key);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                let made = std::process::Command::new("mkfifo")
                    .arg(&path)
                    .status()
                    .unwrap();
                assert!(made.success());
                let (reading, file) = (reading.clone(), file.to_vec());
                let released = released.lock().unwrap().take().unwrap();
                std::thread::spawn(move || {
                    let mut writer = OpenOptions::new().write(true).open(&path).unwrap();
                    reading.notify_one();
                    let _ = released.recv_timeout(Duration::from_secs(60));
                    let _ = writer.write_all(&file);
                });
            }
        };
        let knobs = Knobs {
            unload_to: Some(Arc::new(unload_to)),
            ..Knobs::new()
        };
        let (cache, signalled) = crate::block_on(async {
            let mut cache = CacheState::default();
            let (t, layout) = approved_table().into_iter().next().unwrap();
            cache.add(&t, &layout, SystemTime::now());
            write_copied_state(&root, &cache).await;
            let store = DirectoryStore::open(&root.join("store")).unwrap();
            let cache = CacheState::load(&store, &SourceId("acct".into()))
                .await
                .unwrap();
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
            let signalled = Arc::new(Mutex::new(None));
            let stop = {
                let signalled = signalled.clone();
                async move {
                    reading.notified().await;
                    *signalled.lock().unwrap() = Some(std::time::Instant::now());
                }
            };
            selecting_daemon(&root, client, stop).await.unwrap();
            assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
            (cache, signalled)
        });
        let took = signalled
            .lock()
            .unwrap()
            .expect("stopped on the signal")
            .elapsed();
        drop(release);
        assert!(took < Duration::from_secs(2), "{took:?}");
        let stopped = events(&root);
        assert_eq!(kind(&stopped, "stopped").len(), 1, "{stopped:#?}");
        assert!(kind(&stopped, "commit").is_empty(), "{stopped:#?}");
        assert!(local_copies(&root.join("local").join(table().key())).is_empty());
        let after = crate::block_on(async {
            assert_eq!(committed_copy(&root).await, None);
            let store = DirectoryStore::open(&root.join("store")).unwrap();
            CacheState::load(&store, &SourceId("acct".into()))
                .await
                .unwrap()
        });
        assert_eq!(after.1, cache.1);
        assert_eq!(
            after.0.tables.keys().collect::<Vec<_>>(),
            cache.0.tables.keys().collect::<Vec<_>>()
        );
        crate::block_on(async {
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account_with(root.join("store"), unexpected.clone(), Knobs::new()).await;
            tokio::time::timeout(
                Duration::from_secs(60),
                selecting_daemon(&root, client, committed_locally(&root, 1)),
            )
            .await
            .expect("the next run copies in time")
            .unwrap();
            assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
        });
        assert_eq!(served_rows(&root, false), expected(&ROWS));
    }

    mod adversarial_local_rebuild {
        use super::*;

        fn commits(root: &Path) -> Vec<i64> {
            kind(&events(root), "commit")
                .iter()
                .filter_map(|c| c["snapshot"].as_i64())
                .collect()
        }

        type Held = ((i64, i64), Vec<(i64, Option<String>)>);

        fn db_rows(path: &Path) -> Option<Held> {
            let config = duckdb::Config::default()
                .access_mode(duckdb::AccessMode::ReadOnly)
                .unwrap();
            let db = duckdb::Connection::open_with_flags(path, config).ok()?;
            let held = db
                .query_row(
                    "SELECT snapshot_id, sequence_number FROM superheavy.snapshot",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .ok()?;
            let mut rows = db
                .prepare("SELECT CAST(ID AS BIGINT), NAME FROM main.T ORDER BY ID")
                .ok()?;
            let rows = rows
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .ok()?
                .collect::<Result<_, _>>()
                .ok()?;
            Some((held, rows))
        }

        struct Watch {
            stop: Arc<AtomicBool>,
            thread: std::thread::JoinHandle<(Vec<String>, u64, u64)>,
        }

        fn watch_pointer(root: &Path, expect: BTreeMap<i64, Vec<(i64, Option<String>)>>) -> Watch {
            let stop = Arc::new(AtomicBool::new(false));
            let dir = root.join("local").join(table().key());
            let thread = std::thread::spawn({
                let stop = stop.clone();
                move || {
                    let mut violations = Vec::new();
                    let (mut opened, mut dangling) = (0, 0);
                    while !stop.load(Ordering::SeqCst) {
                        for copy in installed(&dir) {
                            match db_rows(&copy.path) {
                                None => dangling += 1,
                                Some((held, rows)) => {
                                    opened += 1;
                                    if held != (copy.snapshot.0, copy.sequence_number) {
                                        violations.push(format!(
                                            "pointer {:?} names a DB recording {held:?}",
                                            (copy.snapshot.0, copy.sequence_number)
                                        ));
                                    } else if expect.get(&held.0) != Some(&rows) {
                                        violations.push(format!(
                                            "pointer names {held:?} with rows {rows:?}, expected {:?}",
                                            expect.get(&held.0)
                                        ));
                                    }
                                }
                            }
                        }
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    (violations, opened, dangling)
                }
            });
            Watch { stop, thread }
        }

        impl Watch {
            fn finish(self) -> (Vec<String>, u64, u64) {
                self.stop.store(true, Ordering::SeqCst);
                self.thread.join().unwrap()
            }
        }

        async fn two_commits(root: &Path) -> (Knobs, PathBuf) {
            let saved = root.join("saved");
            let knobs = Knobs {
                feed: Some(Feed::tracked(&ROWS)),
                ..Knobs::new()
            };
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account_with(root.join("store"), unexpected.clone(), knobs.clone()).await;
            let steps = async {
                committed_locally(root, 1).await;
                copy_dir(&root.join("local"), &saved);
                rewrite(&knobs, &APPENDED);
                committed_locally(root, 2).await;
            };
            tokio::time::timeout(Duration::from_secs(30), drive(root, client, steps))
                .await
                .unwrap()
                .unwrap();
            assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
            (knobs, saved)
        }

        fn expectations(root: &Path) -> BTreeMap<i64, Vec<(i64, Option<String>)>> {
            let c = commits(root);
            assert_eq!(c.len(), 2, "{c:?}");
            BTreeMap::from([(c[0], expected(&ROWS)), (c[1], expected(&APPENDED))])
        }

        #[derive(Clone, Copy, Debug)]
        enum Damage {
            Stale,
            RenamedNotPointed,
            PointerGone,
            CorruptPointer,
            EmptyPointer,
            PointerAhead,
            Truncated,
        }

        fn damage(root: &Path, saved: &Path, damage: Damage) {
            let local = root.join("local");
            let dir = local.join(table().key());
            let [copy] = local_copies(&dir).try_into().unwrap();
            let lineage = copy.path.parent().unwrap().to_path_buf();
            match damage {
                Damage::Stale => {
                    std::fs::remove_dir_all(&local).unwrap();
                    std::fs::rename(saved, &local).unwrap();
                }
                Damage::RenamedNotPointed => {
                    let newest = std::fs::read(&copy.path).unwrap();
                    std::fs::remove_dir_all(&local).unwrap();
                    std::fs::rename(saved, &local).unwrap();
                    std::fs::write(&copy.path, newest).unwrap();
                }
                Damage::PointerGone => {
                    std::fs::remove_file(lineage.join("current")).unwrap();
                }
                Damage::CorruptPointer => {
                    std::fs::write(lineage.join("current"), b"garbage").unwrap();
                }
                Damage::EmptyPointer => {
                    std::fs::write(lineage.join("current"), b"").unwrap();
                }
                Damage::PointerAhead => {
                    std::fs::write(
                        lineage.join("current"),
                        format!("{} {}\n", copy.sequence_number + 5, copy.snapshot.0),
                    )
                    .unwrap();
                }
                Damage::Truncated => {
                    let file = std::fs::OpenOptions::new()
                        .write(true)
                        .open(&copy.path)
                        .unwrap();
                    let len = file.metadata().unwrap().len();
                    file.set_len(len / 2).unwrap();
                }
            }
        }

        #[tokio::test]
        async fn extra_damage_states_converge_and_a_reader_never_sees_a_wrong_copy() {
            for d in [
                Damage::Stale,
                Damage::RenamedNotPointed,
                Damage::PointerGone,
                Damage::CorruptPointer,
                Damage::EmptyPointer,
                Damage::PointerAhead,
                Damage::Truncated,
            ] {
                eprintln!("DAMAGE {d:?}");
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path();
                let (knobs, saved) = two_commits(root).await;
                let expect = expectations(root);
                damage(root, &saved, d);
                let watch = watch_pointer(root, expect);
                let converged =
                    std::panic::AssertUnwindSafe(the_next_run_converges(root, knobs, &APPENDED));
                let result = futures_util::FutureExt::catch_unwind(converged).await;
                let (violations, opened, dangling) = watch.finish();
                eprintln!(
                    "DAMAGE {d:?}: converged={} opened={opened} dangling={dangling} violations={violations:?}",
                    result.is_ok()
                );
                let leftovers: Vec<_> = walkdir(&root.join("local"))
                    .into_iter()
                    .filter(|p| p.extension().is_some_and(|e| e == "duckdb"))
                    .collect();
                eprintln!("DAMAGE {d:?}: duckdb files after {leftovers:?}");
                assert!(violations.is_empty(), "{d:?}: {violations:?}");
                if let Err(e) = result {
                    std::panic::resume_unwind(e);
                }
            }
        }

        #[tokio::test]
        async fn a_stop_at_every_store_read_of_the_rebuild_converges() {
            let points: Vec<u64> = if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
                (1..=8).collect()
            } else {
                vec![1, 3, 5]
            };
            for at in points {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path();
                let (knobs, saved) = two_commits(root).await;
                let expect = expectations(root);
                damage(root, &saved, Damage::Stale);
                let store = StopAt {
                    under: "mirror/",
                    reads: true,
                    ..StopAt::new(root, at, false, true)
                };
                let held = store.held.clone();
                let watch = watch_pointer(root, expect.clone());
                let stopped = tokio::time::timeout(
                    Duration::from_secs(20),
                    stop_when_held(
                        root,
                        store,
                        knobs.clone(),
                        None,
                        held,
                        async {},
                        Duration::from_secs(5),
                    ),
                )
                .await;
                let (violations, opened, dangling) = watch.finish();
                let local: Vec<_> = kind(&events(root), "local_copy")
                    .into_iter()
                    .cloned()
                    .collect();
                eprintln!(
                    "STOP at read {at}: held={} opened={opened} dangling={dangling} violations={violations:?} local_copy events={}",
                    stopped.is_ok(),
                    local.len()
                );
                assert!(violations.is_empty(), "{at}: {violations:?}");
                if stopped.is_err() {
                    eprintln!("STOP at read {at}: never reached; ending sweep");
                    break;
                }
                let watch = watch_pointer(root, expect);
                the_next_run_converges(root, knobs, &APPENDED).await;
                let (violations, _, _) = watch.finish();
                assert!(violations.is_empty(), "{at}: {violations:?}");
            }
        }
        #[tokio::test]
        async fn a_guard_withdrawal_racing_the_startup_rebuild_never_leaves_the_withdrawn_copy_visible()
         {
            let rounds = if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
                6
            } else {
                2
            };
            let mut raced = 0;
            for round in 0..rounds {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path();
                let knobs = Knobs {
                    others: &["U", "V", "W"],
                    ..Knobs::new()
                };
                let mut approved = approved_table();
                for name in knobs.others {
                    let mut other = table();
                    other.path[2] = Ident(name.to_string());
                    approved.insert(other, approved[&table()].clone());
                }
                let target = json!(["D", "S", "T"]);
                let drive_with = |client, stop| {
                    run(
                        root,
                        approved.clone(),
                        directory_store(root).unwrap(),
                        |store| {
                            SnowflakeSource::new(
                                client,
                                SourceId("acct".into()),
                                store,
                                external_stage(),
                            )
                            .check_siblings_every(
                                Duration::from_millis(500),
                                Duration::from_secs(1),
                            )
                            .unwrap()
                        },
                        Serving::default(),
                        Timing {
                            poll_every: Duration::from_millis(40),
                            poll_timeout: Duration::from_secs(2),
                        },
                        Stop::on(stop),
                    )
                };
                let unexpected = Arc::new(Mutex::new(Vec::new()));
                let client =
                    account_with(root.join("store"), unexpected.clone(), knobs.clone()).await;
                let first = drive_with(
                    client,
                    Box::pin(async {
                        wait_for(root, |log| {
                            kind(log, "local_copy")
                                .iter()
                                .filter(|c| c["error"].is_null())
                                .count()
                                >= 4
                        })
                        .await;
                    }) as std::pin::Pin<Box<dyn Future<Output = ()> + '_>>,
                );
                tokio::time::timeout(Duration::from_secs(30), first)
                    .await
                    .unwrap()
                    .unwrap();
                settled(root).await;
                let copies = root.join("local").join(table().key());
                let withdrawn = committed_snapshot(root).await.unwrap();
                std::fs::remove_dir_all(&copies).unwrap();
                let before = events(root).len();
                knobs.rows.store(4, Ordering::SeqCst);
                let client =
                    account_with(root.join("store"), unexpected.clone(), knobs.clone()).await;
                let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
                let fired = move |log: &[Json]| {
                    kind(&log[before..], "guard").iter().any(|line| {
                        line["table"] == target && line["check"] == "poll" && line["fired"] == true
                    })
                };
                let stop = async {
                    wait_for(root, |log| fired(log)).await;
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                };
                let daemon = drive_with(client, Box::pin(stop));
                let reader = async {
                    let (mut checked, mut seen_local) = (0, 0);
                    loop {
                        let visible: Vec<_> = installed(&copies)
                            .into_iter()
                            .filter(|copy| copy.snapshot == withdrawn)
                            .collect();
                        if !visible.is_empty() {
                            seen_local += 1;
                        }
                        let gone = catalog
                            .load(&table())
                            .await
                            .unwrap()
                            .unwrap()
                            .0
                            .copy
                            .is_none_or(|c| c.mirror.snapshot != withdrawn);
                        if gone {
                            checked += 1;
                            let visible: Vec<_> = installed(&copies)
                                .into_iter()
                                .filter(|copy| copy.snapshot == withdrawn)
                                .collect();
                            assert!(
                                visible.is_empty(),
                                "round {round}: the catalog withdrew {withdrawn:?}, but a reader can open {visible:?}"
                            );
                        }
                        if kind(&events(root)[before..], "stopped").len() == 1 {
                            return (checked, seen_local);
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                };
                let (result, (checked, seen_local)) =
                    tokio::time::timeout(Duration::from_secs(30), async {
                        tokio::join!(daemon, reader)
                    })
                    .await
                    .unwrap();
                result.unwrap();
                settled(root).await;
                let after: Vec<_> = installed(&copies)
                    .into_iter()
                    .filter(|copy| copy.snapshot == withdrawn)
                    .collect();
                let log = events(root);
                let rebuilt = kind(&log[before..], "local_copy")
                    .iter()
                    .filter(|c| c["table"] == json!(["D", "S", "T"]))
                    .map(|c| c.to_string())
                    .collect::<Vec<_>>();
                if seen_local > 0 {
                    raced += 1;
                }
                eprintln!(
                    "RACE round {round}: checked={checked} rebuilt_seen_before_withdrawal={seen_local} after={after:?} local_copy events for T={rebuilt:?}"
                );
                assert!(after.is_empty(), "round {round}: {after:?}");
                assert!(unexpected.lock().unwrap().is_empty(), "{unexpected:?}");
            }
            eprintln!("RACE rebuilt before the withdrawal in {raced}/{rounds} rounds");
        }
    }

    mod evictions {
        use std::sync::atomic::AtomicU8;

        use superheavy_core::policy::PolicyStates;

        use super::*;

        fn selector_source(
            client: superheavy_snowflake::Client,
        ) -> impl FnOnce(DirectoryStore) -> SnowflakeSource<DirectoryStore> {
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                    .with_policy_states()
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            }
        }

        #[tokio::test]
        async fn a_table_withdrawn_before_a_crash_is_not_copied_again_while_its_eviction_resumes() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            first(root).await;
            let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
            let (mut state, token) = catalog.load(&table()).await.unwrap().unwrap();
            state.withdraw();
            catalog.commit(&state, Some(&token)).await.unwrap();
            let mut cache = CacheState::default();
            let (t, layout) = approved_table().into_iter().next().unwrap();
            cache.add(&t, &layout, SystemTime::now());
            cache.tables.values_mut().for_each(|c| c.evicting = true);
            write_copied_state(root, &cache).await;
            let before = events(root).len();

            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account(root.join("store"), unexpected.clone()).await;
            let stop = wait_for(root, |log| !kind(log, "copy_evicted").is_empty());
            let daemon = run_selecting(
                root,
                SourceId("acct".into()),
                BTreeMap::new(),
                directory_store(root).unwrap(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(60),
                },
                Stop::on(stop),
                Some(Selector {
                    every: Duration::from_secs(60),
                    dwell: Duration::ZERO,
                    delete_delay: Duration::from_secs(60),
                    replan: async |_| Err::<Proposal, String>("no access logs in this test".into()),
                }),
            );
            tokio::time::timeout(Duration::from_secs(30), daemon)
                .await
                .unwrap()
                .unwrap();
            let all = events(root);
            let restarted = &all[before..];
            let evicted = restarted
                .iter()
                .position(|e| e["event"] == "copy_evicted")
                .unwrap();
            let copied_again: Vec<&Json> = restarted[..evicted]
                .iter()
                .filter(|e| e["event"] == "commit" || e["event"] == "local_copy")
                .collect();
            assert!(
                copied_again.is_empty(),
                "a table whose copy was already withdrawn was copied again before its eviction resumed: {copied_again:#?}"
            );
        }

        #[tokio::test]
        async fn a_class_copy_derived_again_after_its_base_is_added_back_keeps_its_files() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let store = directory_store(root).unwrap();
            PolicyStates::new(&store)
                .write(&policies_now(Some(by_region("h1"))))
                .await
                .unwrap();
            let mut knobs = Knobs::new();
            knobs.roles = Some(Roles {
                current: Arc::new(Mutex::new("R".into())),
                in_session: regions,
                rows: region_rows,
            });
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account_with(root.join("store"), unexpected.clone(), knobs).await;
            let serving = Serving {
                policies: None,
                serve_as: ["BI_WEST", "BI_EAST"].map(|r| Ident(r.into())).to_vec(),
                warehouse: None,
            };
            let west = class_table(&table(), &by_region("h1"), &class("WEST"));
            let west_name = json!(table_name(&west));
            let phase = Arc::new(AtomicU8::new(0));
            let stop = {
                let (phase, west, west_name) = (phase.clone(), west.clone(), west_name.clone());
                async move {
                    wait_for(root, |log| confirmed(log, &west)).await;
                    phase.store(1, Ordering::SeqCst);
                    let names = names_of(&west);
                    wait_for(root, |log| {
                        let Some(evicted) = log.iter().position(|e| {
                            e["event"] == "copy_evicted"
                                && e["withdrawn"].as_array().unwrap().contains(&west_name)
                        }) else {
                            return false;
                        };
                        let Some(recommitted) = log[evicted..]
                            .iter()
                            .position(|e| e["event"] == "commit" && e["table"] == names)
                        else {
                            return false;
                        };
                        log[evicted + recommitted..]
                            .iter()
                            .filter(|e| e["event"] == "replan")
                            .count()
                            >= 3
                    })
                    .await;
                }
            };
            let replan = {
                let phase = phase.clone();
                async move |_| {
                    let hot = match phase.load(Ordering::SeqCst) {
                        1 => {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            phase.store(2, Ordering::SeqCst);
                            false
                        }
                        _ => true,
                    };
                    Ok(proposal(hot))
                }
            };
            let daemon = run_selecting(
                root,
                SourceId("acct".into()),
                BTreeMap::new(),
                store.clone(),
                selector_source(client),
                serving,
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(60),
                },
                Stop::on(stop),
                Some(Selector {
                    every: Duration::from_secs(3),
                    dwell: Duration::ZERO,
                    delete_delay: Duration::from_secs(3),
                    replan,
                }),
            );
            tokio::time::timeout(Duration::from_secs(90), daemon)
                .await
                .unwrap()
                .unwrap();
            let all = events(root);
            let find = |from: usize, f: &dyn Fn(&Json) -> bool| {
                all[from..].iter().position(f).map(|i| i + from)
            };
            let evicted = find(0, &|e| {
                e["event"] == "copy_evicted"
                    && e["withdrawn"].as_array().unwrap().contains(&west_name)
            })
            .expect("the class copy was withdrawn with its base");
            let added_back = find(evicted, &|e| e["event"] == "copy_add").expect("added back");
            let names = names_of(&west);
            let recommitted = find(added_back, &|e| {
                e["event"] == "commit" && e["table"] == names
            });
            assert!(
                recommitted.is_some(),
                "the class was not committed again after its base was added back"
            );
            let catalog = FileCatalog::new(store.clone());
            let copy = catalog.load(&west).await.unwrap().unwrap().0.copy;
            let objects = store
                .list(&ObjectPath(format!("mirror/{}/", west.key())))
                .await
                .unwrap();
            let copy = copy.expect("the class copy is committed again");
            assert!(
                objects.contains(&copy.metadata),
                "the catalog serves {west:?} from {:?}, but its files were deleted: {} objects left under its prefix",
                copy.metadata,
                objects.len()
            );
        }
    }

    mod state_races {
        use super::*;

        async fn foreign_write(root: &Path) {
            let store = DirectoryStore::open(&root.join("store")).unwrap();
            let (mut state, mut etag) = CacheState::load(&store, &SourceId("acct".into()))
                .await
                .unwrap();
            let other = TableRef {
                source: SourceId("acct".into()),
                path: ["D", "S", "OTHER"].map(|p| Ident(p.into())).to_vec(),
            };
            state.add(&other, &Layout::default(), SystemTime::now());
            state.save(&store, &mut etag).await.unwrap();
        }

        #[tokio::test]
        async fn a_daemon_that_lost_the_state_race_must_not_evict_or_delete_what_it_cannot_record()
        {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account(root.join("store"), unexpected.clone()).await;
            let catalog = FileCatalog::new(DirectoryStore::open(&root.join("store")).unwrap());
            let hot = Arc::new(AtomicBool::new(true));
            let stop = async {
                wait_for(root, |log| {
                    confirmed_after_commit(log, 1) && !kind(log, "local_copy").is_empty()
                })
                .await;
                foreign_write(root).await;
                hot.store(false, Ordering::SeqCst);
                let _ = tokio::time::timeout(
                    Duration::from_secs(15),
                    wait_for(root, |log| !kind(log, "copy_deleted").is_empty()),
                )
                .await;
            };
            let daemon = run_selecting(
                root,
                SourceId("acct".into()),
                BTreeMap::new(),
                directory_store(root).unwrap(),
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(60),
                },
                Stop::on(stop),
                Some(Selector {
                    every: Duration::from_millis(300),
                    dwell: Duration::ZERO,
                    delete_delay: Duration::from_millis(300),
                    replan: async |_| Ok(proposal(hot.load(Ordering::SeqCst))),
                }),
            );
            let outcome = tokio::time::timeout(Duration::from_secs(60), daemon)
                .await
                .unwrap();
            let all = events(root);
            let state = copied_state(root).await;
            let served = catalog
                .load(&table())
                .await
                .unwrap()
                .unwrap()
                .0
                .copy
                .is_some();
            let objects = mirror_objects(root).await;
            let state_errors = all.iter().filter(|e| e["during"] == "copied_state").count();
            eprintln!(
                "outcome={:?} state_errors={state_errors} evicted={} deleted={} served={served} mirror_objects={objects} state={state:?}",
                outcome.as_ref().err().map(ToString::to_string),
                kind(&all, "copy_evicted").len(),
                kind(&all, "copy_deleted").len(),
            );
            let listed = state
                .tables
                .get(&table_name(&table()))
                .is_some_and(|c| !c.evicting);
            assert!(
                !(listed && (!served || objects == 0)),
                "the store's copied.json still lists {} as copied while the daemon withdrew it (served={served}) and deleted its objects (left {objects})",
                table_name(&table())
            );
        }

        #[tokio::test]
        async fn two_daemons_on_one_store() {
            let dir = tempfile::tempdir().unwrap();
            let shared = dir.path().join("shared");
            let (a, b) = (dir.path().join("a"), dir.path().join("b"));
            std::fs::create_dir_all(&a).unwrap();
            std::fs::create_dir_all(&b).unwrap();
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let hot = Arc::new(AtomicBool::new(true));
            let daemon =
                |root: PathBuf,
                 client: superheavy_snowflake::Client,
                 stop: std::pin::Pin<Box<dyn Future<Output = ()> + Send>>| {
                    let hot = hot.clone();
                    let shared = shared.clone();
                    async move {
                        run_selecting(
                            &root,
                            SourceId("acct".into()),
                            BTreeMap::new(),
                            DirectoryStore::open(&shared).unwrap(),
                            |store| {
                                SnowflakeSource::new(
                                    client,
                                    SourceId("acct".into()),
                                    store,
                                    external_stage(),
                                )
                                .check_siblings_every(
                                    Duration::from_millis(500),
                                    Duration::from_secs(1),
                                )
                                .unwrap()
                            },
                            Serving::default(),
                            Timing {
                                poll_every: Duration::from_millis(200),
                                poll_timeout: Duration::from_secs(60),
                            },
                            Stop::on(stop),
                            Some(Selector {
                                every: Duration::from_millis(300),
                                dwell: Duration::ZERO,
                                delete_delay: Duration::from_millis(300),
                                replan: async move |_| Ok(proposal(hot.load(Ordering::SeqCst))),
                            }),
                        )
                        .await
                        .map_err(|e| e.to_string())
                    }
                };
            let ca = account(shared.clone(), unexpected.clone()).await;
            let cb = account(shared.clone(), unexpected.clone()).await;
            let flip = {
                let hot = hot.clone();
                async move {
                    tokio::time::sleep(Duration::from_secs(8)).await;
                    hot.store(false, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(8)).await;
                }
            };
            let (stop_a, stop_b) = {
                let (tx, rx) = watch::channel(false);
                let mk = |mut rx: watch::Receiver<bool>| -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
                    Box::pin(async move { let _ = rx.wait_for(|s| *s).await; })
                };
                let (sa, sb) = (mk(rx.clone()), mk(rx));
                tokio::spawn(async move {
                    flip.await;
                    tx.send_replace(true);
                });
                (sa, sb)
            };
            let (ra, rb) = tokio::join!(
                tokio::time::timeout(Duration::from_secs(60), daemon(a.clone(), ca, stop_a)),
                tokio::time::timeout(Duration::from_secs(60), daemon(b.clone(), cb, stop_b)),
            );
            let summary = |root: &Path| {
                let all = events(root);
                format!(
                    "adds={} commits={} evicted={} deleted={} state_errors={} errors={:?}",
                    kind(&all, "copy_add").len(),
                    kind(&all, "commit").len(),
                    kind(&all, "copy_evicted").len(),
                    kind(&all, "copy_deleted").len(),
                    all.iter().filter(|e| e["during"] == "copied_state").count(),
                    all.iter()
                        .filter(|e| e["event"] == "error" || e["event"] == "stopped")
                        .map(|e| e.to_string())
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .take(6)
                        .collect::<Vec<_>>(),
                )
            };
            let store = DirectoryStore::open(&shared).unwrap();
            let state = CacheState::load(&store, &SourceId("acct".into()))
                .await
                .unwrap()
                .0;
            eprintln!("A: {:?} {}", ra, summary(&a));
            eprintln!("B: {:?} {}", rb, summary(&b));
            eprintln!("state: {state:?}");
        }
    }

    mod lost_state_response {
        use super::*;

        #[derive(Clone)]
        struct LostAck {
            store: DirectoryStore,
            armed: Arc<AtomicBool>,
        }

        impl ObjectStore for LostAck {
            async fn get(&self, path: &ObjectPath) -> Result<superheavy_core::Object, StoreError> {
                self.store.get(path).await
            }

            async fn put(
                &self,
                path: &ObjectPath,
                bytes: Vec<u8>,
                mode: PutMode,
            ) -> Result<superheavy_core::ETag, StoreError> {
                let written = self.store.put(path, bytes, mode).await;
                if path.0 == "state/copied.json"
                    && written.is_ok()
                    && self.armed.swap(false, Ordering::SeqCst)
                {
                    return Err(StoreError::Other(
                        "connection reset before the response".into(),
                    ));
                }
                written
            }

            async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
                self.store.list(prefix).await
            }

            async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
                self.store.delete(path).await
            }
        }

        impl MirrorStore for LostAck {
            fn url(&self) -> String {
                self.store.url()
            }
        }

        #[tokio::test]
        async fn one_lost_response_on_copied_json_must_not_stop_every_later_add() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account(root.join("store"), unexpected.clone()).await;
            let store = LostAck {
                store: directory_store(root).unwrap(),
                armed: Arc::new(AtomicBool::new(true)),
            };
            let stop = async {
                let _ = tokio::time::timeout(
                    Duration::from_secs(10),
                    wait_for(root, |log| !kind(log, "commit").is_empty()),
                )
                .await;
            };
            let daemon = run_selecting(
                root,
                SourceId("acct".into()),
                BTreeMap::new(),
                store,
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(60),
                },
                Stop::on(stop),
                Some(Selector {
                    every: Duration::from_millis(300),
                    dwell: Duration::ZERO,
                    delete_delay: Duration::from_millis(300),
                    replan: async |_| Ok(proposal(true)),
                }),
            );
            let outcome = tokio::time::timeout(Duration::from_secs(60), daemon)
                .await
                .unwrap();
            let all = events(root);
            let state = copied_state(root).await;
            eprintln!(
                "outcome={:?} replans={} adds={} commits={} state_errors={} first_error={:?} state={state:?}",
                outcome.as_ref().err().map(ToString::to_string),
                kind(&all, "replan").len(),
                kind(&all, "copy_add").len(),
                kind(&all, "commit").len(),
                all.iter().filter(|e| e["during"] == "copied_state").count(),
                all.iter()
                    .find(|e| e["during"] == "copied_state")
                    .map(|e| e["error"].to_string()),
            );
            assert!(
                !kind(&all, "commit").is_empty() || outcome.is_err(),
                "one lost response left the daemon running for 10 s without copying a table its copied.json lists"
            );
        }
    }

    mod claimed_deletes {
        use super::*;

        #[derive(Clone)]
        struct OtherDaemonReAdds {
            store: DirectoryStore,
            fired: Arc<AtomicBool>,
        }

        impl ObjectStore for OtherDaemonReAdds {
            async fn get(&self, path: &ObjectPath) -> Result<superheavy_core::Object, StoreError> {
                self.store.get(path).await
            }

            async fn put(
                &self,
                path: &ObjectPath,
                bytes: Vec<u8>,
                mode: PutMode,
            ) -> Result<superheavy_core::ETag, StoreError> {
                self.store.put(path, bytes, mode).await
            }

            async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
                if prefix.0 == format!("mirror/{}/", table().key())
                    && !self.fired.swap(true, Ordering::SeqCst)
                {
                    let (mut state, mut etag) =
                        CacheState::load(&self.store, &SourceId("acct".into()))
                            .await
                            .unwrap();
                    let (t, layout) = approved_table().into_iter().next().unwrap();
                    state.add(&t, &layout, SystemTime::now());
                    state.save(&self.store, &mut etag).await.unwrap();
                    self.store
                        .put(
                            &ObjectPath(format!(
                                "mirror/{}/data/staged-by-the-other-daemon.parquet",
                                table().key()
                            )),
                            b"rows".to_vec(),
                            PutMode::Create,
                        )
                        .await
                        .unwrap();
                }
                self.store.list(prefix).await
            }

            async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
                self.store.delete(path).await
            }
        }

        impl MirrorStore for OtherDaemonReAdds {
            fn url(&self) -> String {
                self.store.url()
            }
        }

        #[tokio::test]
        async fn a_due_delete_from_a_stale_state_must_not_remove_files_another_daemon_re_added() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let mut state = CacheState::default();
            state.deleting.push(crate::auto::Deleting {
                table: table_name(&table()),
                prefix: format!("mirror/{}/", table().key()),
                after: humantime::format_rfc3339_seconds(
                    SystemTime::now() - Duration::from_secs(7_200),
                )
                .to_string(),
            });
            write_copied_state(root, &state).await;
            let unexpected = Arc::new(Mutex::new(Vec::new()));
            let client = account(root.join("store"), unexpected.clone()).await;
            let store = OtherDaemonReAdds {
                store: directory_store(root).unwrap(),
                fired: Arc::new(AtomicBool::new(false)),
            };
            let fired = store.fired.clone();
            let stop = async {
                let _ = tokio::time::timeout(Duration::from_secs(5), async {
                    while !fired.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                })
                .await;
            };
            let daemon = run_selecting(
                root,
                SourceId("acct".into()),
                BTreeMap::new(),
                store,
                |store| {
                    SnowflakeSource::new(client, SourceId("acct".into()), store, external_stage())
                        .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                        .unwrap()
                },
                Serving::default(),
                Timing {
                    poll_every: Duration::from_millis(200),
                    poll_timeout: Duration::from_secs(60),
                },
                Stop::on(stop),
                Some(Selector {
                    every: Duration::from_millis(300),
                    dwell: Duration::ZERO,
                    delete_delay: Duration::from_millis(300),
                    replan: async |_| Ok(proposal(false)),
                }),
            );
            let outcome = tokio::time::timeout(Duration::from_secs(30), daemon)
                .await
                .unwrap();
            let all = events(root);
            let left = mirror_objects(root).await;
            let state = copied_state(root).await;
            eprintln!(
                "fired={} outcome={:?} deleted={:?} left={left} state={state:?}",
                fired.load(Ordering::SeqCst),
                outcome.as_ref().err().map(ToString::to_string),
                kind(&all, "copy_deleted"),
            );
            assert_eq!(
                left, 1,
                "the daemon deleted the files of a table the store's copied.json lists as copied again"
            );
        }
    }
}
