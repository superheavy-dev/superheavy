use std::collections::BTreeMap;
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde_json::{Value as Json, json};
use superheavy_controller::{
    Config, Controller, ControllerError, Event, Layout, SnapshotWriter, Written,
};
use superheavy_core::{
    Catalog, CatalogError, FileCatalog, IcebergLocation, ObjectPath, StagedCopy, TableRef,
};
use superheavy_mirror::{Destination, Resources, Snapshot, build_local_copy, write_snapshot};
use superheavy_snowflake::SnowflakeSource;
use superheavy_store::DirectoryStore;
use tokio::sync::watch;
use tokio::time::Instant;

const ELIGIBILITY_RULES: &str = "snowflake-1";

pub(crate) struct Timing {
    pub poll_every: Duration,
    pub poll_timeout: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            poll_every: Duration::from_secs(20),
            poll_timeout: Duration::from_secs(120),
        }
    }
}

/// What the daemon keeps under its data root.
struct Dirs {
    store: PathBuf,
    local: PathBuf,
    work: PathBuf,
    log: PathBuf,
}

impl Dirs {
    fn new(root: &Path) -> Self {
        Self {
            store: root.join("store"),
            local: root.join("local"),
            work: root.join("work"),
            log: root.join("events.jsonl"),
        }
    }
}

/// Resolves on SIGTERM or SIGINT. The handlers are installed before this returns, so a signal
/// sent after it returns is never lost.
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

/// Mirrors the approved tables into ROOT until STOP resolves or another poller takes over the
/// source. The catalog, the controller's records and the mirror live in a directory store under
/// ROOT/store, local copies under ROOT/local, and every event is appended to
/// ROOT/events.jsonl. A daemon started on a root another one left resumes from its state. On
/// STOP the poll and the copy round in flight finish and nothing new starts.
pub(crate) async fn run(
    root: &Path,
    approved: BTreeMap<TableRef, Layout>,
    source: impl FnOnce(DirectoryStore) -> SnowflakeSource<DirectoryStore>,
    timing: Timing,
    stop: impl Future<Output = ()>,
) -> Result<(), Box<dyn Error>> {
    let source_id = approved
        .keys()
        .next()
        .ok_or("the plan approves no tables; approve some with superheavy-sync approve")?
        .source
        .clone();
    let dirs = Dirs::new(root);
    std::fs::create_dir_all(&dirs.local)?;
    std::fs::create_dir_all(&dirs.work)?;
    let open = || DirectoryStore::open(&dirs.store);
    let source = source(open()?);
    let tables: Vec<TableRef> = approved.keys().cloned().collect();
    let log = Arc::new(Log::open(&dirs.log)?);

    let catalog = FileCatalog::new(open()?);
    let resumed_from = catalog
        .latest_poll(&source_id)
        .await?
        .map(|(record, _)| record.requested_at.0);
    log.write(json!({
        "event": "started",
        "source": source_id.0,
        "tables": tables.iter().map(names).collect::<Vec<_>>(),
        "resumed_from": resumed_from,
    }));

    let written: Arc<Mutex<BTreeMap<i64, (Snapshot, superheavy_mirror::Layout)>>> = Arc::default();
    let committed: Arc<Mutex<Vec<i64>>> = Arc::default();
    let writer = MirrorWriter {
        store: open()?,
        catalog: FileCatalog::new(open()?),
        root: dirs.store.clone(),
        work: dirs.work.clone(),
        written: written.clone(),
    };
    let mut config = Config::new(ELIGIBILITY_RULES.into());
    config.poll_timeout = timing.poll_timeout;
    let controller = Controller::start(
        source_id,
        config,
        approved,
        &source,
        catalog,
        open()?,
        writer,
    )
    .await?
    .with_events({
        let (log, written, committed) = (log.clone(), written.clone(), committed.clone());
        move |event| {
            let mut line = serde_json::to_value(event).expect("events always serialize");
            if let Event::Commit { snapshot, .. } = event {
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
    });

    let local_store = open()?;
    let (stopping, stopped) = watch::channel(false);
    let polling = async {
        let mut stopped = stopped.clone();
        let outcome = loop {
            let next = Instant::now() + timing.poll_every;
            match controller.poll().await {
                Err(ControllerError::AnotherPoller) => break Err(ControllerError::AnotherPoller),
                Err(e) => {
                    log.write(json!({ "event": "error", "during": "poll", "error": e.to_string() }))
                }
                Ok(()) => {}
            }
            if rest(&mut stopped, next).await {
                break Ok(());
            }
        };
        stopping.send_replace(true);
        outcome
    };
    let copying = async {
        let mut stopped = stopped.clone();
        loop {
            let next = Instant::now() + timing.poll_every;
            if let Err(e) = controller.copy().await {
                log.write(json!({ "event": "error", "during": "copy", "error": e.to_string() }));
            }
            let built: Vec<(Snapshot, superheavy_mirror::Layout)> = {
                let ids = std::mem::take(&mut *committed.lock().expect("lock poisoned"));
                let mut written = written.lock().expect("lock poisoned");
                let built = ids.iter().filter_map(|id| written.remove(id)).collect();
                written.clear();
                built
            };
            for (snapshot, layout) in built {
                let built = build_local_copy(
                    &local_store,
                    &snapshot,
                    &layout,
                    &dirs.local,
                    &dirs.work,
                    Resources::default(),
                )
                .await;
                log.write(match built {
                    Ok(copy) => json!({
                        "event": "local_copy",
                        "table": names(&snapshot.mirror.table),
                        "snapshot": copy.snapshot.0,
                        "sequence": copy.sequence_number,
                        "path": copy.path,
                    }),
                    Err(e) => json!({
                        "event": "local_copy",
                        "table": names(&snapshot.mirror.table),
                        "snapshot": snapshot.mirror.snapshot.0,
                        "error": e.to_string(),
                    }),
                });
            }
            if rest(&mut stopped, next).await {
                return;
            }
        }
    };
    let census = async {
        loop {
            let next = Instant::now() + source.sibling_check_interval();
            log.write(match source.check_siblings(&tables).await {
                Ok(()) => json!({ "event": "census" }),
                Err(e) => json!({ "event": "census", "error": e.to_string() }),
            });
            tokio::time::sleep_until(next).await;
        }
    };

    let work = async { tokio::join!(polling, copying).0 };
    tokio::pin!(work);
    tokio::pin!(census);
    let outcome = tokio::select! {
        outcome = &mut work => outcome,
        () = stop => {
            log.write(json!({ "event": "stopping" }));
            stopping.send_replace(true);
            tokio::select! {
                outcome = &mut work => outcome,
                _ = &mut census => unreachable!("the census never ends"),
            }
        }
        _ = &mut census => unreachable!("the census never ends"),
    };
    log.write(json!({
        "event": "stopped",
        "error": outcome.as_ref().err().map(ToString::to_string),
    }));
    Ok(outcome?)
}

/// Sleeps until UNTIL, and returns whether the daemon is stopping, at once if it is.
async fn rest(stopped: &mut watch::Receiver<bool>, until: Instant) -> bool {
    tokio::select! {
        _ = stopped.wait_for(|s| *s) => true,
        () = tokio::time::sleep_until(until) => false,
    }
}

fn names(table: &TableRef) -> Vec<String> {
    table.path.iter().map(|i| i.0.clone()).collect()
}

/// Appends one JSON object per line, stamped with the host time it was written.
struct Log(Mutex<File>);

impl Log {
    fn open(path: &Path) -> std::io::Result<Self> {
        Ok(Self(Mutex::new(
            OpenOptions::new().create(true).append(true).open(path)?,
        )))
    }

    fn write(&self, mut line: Json) {
        line["logged_at"] = json!(humantime::format_rfc3339_millis(SystemTime::now()).to_string());
        let mut file = self.0.lock().expect("lock poisoned");
        if let Err(e) = writeln!(file, "{line}").and_then(|()| file.flush()) {
            eprintln!("error: writing the event log: {e}");
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum WriteError {
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Mirror(#[from] superheavy_mirror::Error),
}

/// Writes each table's mirror under mirror/<table key>/ in the store, continuing the Iceberg
/// table of its committed copy.
struct MirrorWriter {
    store: DirectoryStore,
    catalog: FileCatalog<DirectoryStore>,
    root: PathBuf,
    work: PathBuf,
    written: Arc<Mutex<BTreeMap<i64, (Snapshot, superheavy_mirror::Layout)>>>,
}

impl SnapshotWriter for MirrorWriter {
    type Error = WriteError;

    async fn write(
        &self,
        staged: &StagedCopy,
        layout: &Layout,
        table: &TableRef,
    ) -> Result<Written, WriteError> {
        let previous = self
            .catalog
            .load(table)
            .await?
            .and_then(|(state, _)| state.copy)
            .map(|copy| copy.metadata);
        let root = ObjectPath(format!("mirror/{}", table.key()));
        let destination = Destination {
            table: table.clone(),
            location: IcebergLocation(format!("{}/objects/{}", self.root.display(), root.0)),
            root,
        };
        let layout = superheavy_mirror::Layout {
            sort_by: layout.sort.clone(),
            index_on: layout.index.clone(),
        };
        let snapshot = write_snapshot(
            &self.store,
            staged,
            &layout,
            &destination,
            &self.work,
            previous.as_ref(),
            Resources::default(),
        )
        .await?;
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow_array::{ArrayRef, Decimal128Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use superheavy_core::{Ident, SourceId};
    use superheavy_snowflake::{Rows, Stage, StageKind};

    use super::*;

    const CLOCK: &str = "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";
    const CASE: &str = "SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE' IN SESSION";
    const TARGET: &str = "COPY INTO @\"D\".\"S\".\"STAGE\"/";
    const ROWS: [(i128, &str); 3] = [(1, "Austin"), (2, "Boston"), (3, "Chicago")];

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

    fn show_columns() -> Rows {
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
        rows(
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
        )
    }

    fn staged_file() -> Vec<u8> {
        let ids: ArrayRef = std::sync::Arc::new(
            ROWS.iter()
                .map(|(id, _)| Some(*id))
                .collect::<Decimal128Array>()
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let names: ArrayRef =
            std::sync::Arc::new(ROWS.iter().map(|(_, n)| Some(*n)).collect::<StringArray>());
        let schema = Schema::new(vec![
            Field::new("ID", DataType::Decimal128(38, 0), true),
            Field::new("NAME", DataType::Utf8, true),
        ]);
        let batch = RecordBatch::try_new(std::sync::Arc::new(schema), vec![ids, names]).unwrap();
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

    /// A Snowflake account holding one table, D.S.T, whose external stage unloads into the
    /// directory store at STORE.
    async fn account(
        store: PathBuf,
        unexpected: Arc<Mutex<Vec<String>>>,
    ) -> superheavy_snowflake::Client {
        let file = staged_file();
        let token = AtomicU64::new(7);
        let (client, _) = superheavy_snowflake::fake::fake_account(move |sql| {
            Ok(if sql == CLOCK {
                rows(&["NOW"], &[&[Some(&now().to_string())]])
            } else if sql == CASE {
                rows(
                    &["key", "value"],
                    &[&[Some("QUOTED_IDENTIFIERS_IGNORE_CASE"), Some("false")]],
                )
            } else if sql.starts_with("SHOW TABLES IN SCHEMA") {
                show_tables(false)
            } else if sql.starts_with("SHOW TABLES HISTORY IN SCHEMA")
                || sql == "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000"
            {
                show_tables(true)
            } else if sql == "SHOW SCHEMAS IN ACCOUNT LIMIT 10000" {
                rows(&["database_name", "name"], &[&[Some("D"), Some("S")]])
            } else if sql.starts_with("SHOW DATABASES HISTORY") {
                rows(
                    &["created_on", "name", "dropped_on", "retention_time"],
                    &[&[Some("1796344000.000"), Some("D"), None, Some("1")]],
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
                show_columns()
            } else if let Some(calls) = sql.strip_prefix(&format!("{CLOCK}, ")) {
                let mut row = vec![now().to_string()];
                row.extend(
                    calls
                        .split(", ")
                        .map(|_| token.load(Ordering::SeqCst).to_string()),
                );
                let row: Vec<Option<&str>> = row.iter().map(|v| Some(v.as_str())).collect();
                rows(&["NOW"], &[&row])
            } else if sql.starts_with("ALTER SESSION SET") || sql.starts_with("REMOVE @") {
                rows(&["status"], &[])
            } else if let Some(target) = sql
                .strip_prefix(TARGET)
                .and_then(|rest| rest.split_once("/ FROM "))
                .map(|(target, _)| target)
            {
                let dir = store.join("objects").join(target);
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(dir.join(".unloading"), &file).unwrap();
                std::fs::rename(
                    dir.join(".unloading"),
                    dir.join("data_0_0_0.snappy.parquet"),
                )
                .unwrap();
                let size = file.len().to_string();
                rows(
                    &["FILE_NAME", "FILE_SIZE", "ROW_COUNT"],
                    &[&[Some("data_0_0_0.snappy.parquet"), Some(&size), Some("3")]],
                )
            } else {
                unexpected.lock().unwrap().push(sql.to_string());
                return Err("000904".into());
            })
        })
        .await;
        client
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

    /// Whether a poll published after the latest commit confirms the table.
    fn confirmed_after_commit(events: &[Json], commits: usize) -> bool {
        let Some(commit) = events
            .iter()
            .enumerate()
            .filter(|(_, e)| e["event"] == "commit")
            .nth(commits - 1)
            .map(|(i, _)| i)
        else {
            return false;
        };
        events[commit..]
            .iter()
            .any(|e| e["event"] == "poll" && e["tables"][0]["confirms"] == true)
    }

    /// Runs the daemon on ROOT until DONE holds for its log, then sends this process SIGTERM.
    async fn run_until(
        root: &Path,
        unexpected: &Arc<Mutex<Vec<String>>>,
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
        let approved = BTreeMap::from([(
            table(),
            Layout {
                sort: vec![Ident("ID".into())],
                index: vec![Ident("ID".into())],
            },
        )]);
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
            |store| {
                SnowflakeSource::new(client, SourceId("acct".into()), store, stage)
                    .check_siblings_every(Duration::from_millis(500), Duration::from_secs(1))
                    .unwrap()
            },
            timing,
            stop,
        );
        let (ran, ()) = tokio::time::timeout(Duration::from_secs(120), async {
            tokio::join!(daemon, signal)
        })
        .await
        .expect("the daemon stops in time");
        ran.unwrap();
    }

    #[tokio::test]
    async fn the_daemon_commits_and_confirms_stops_on_sigterm_and_resumes_after_a_restart() {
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
            confirmed_after_commit(events, 2) && kind(events, "local_copy").len() == 2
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
        assert_eq!(commits.len(), 2, "{all:#?}");
        assert_eq!(
            commits
                .iter()
                .map(|c| c["sequence"].as_i64())
                .collect::<Vec<_>>(),
            [Some(1), Some(2)]
        );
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
        let recopy = all.iter().position(|e| e == commits[1]).unwrap();
        assert!(restart < takeover && takeover < recopy);

        let copies = kind(&all, "copy");
        assert_eq!(copies.len(), 2, "{all:#?}");
        for copy in &copies {
            assert_eq!(copy["result"], "committed");
            assert_eq!(copy["staged_rows"], 3);
            assert!(copy["staged_bytes"].as_u64().unwrap() > 0);
            assert!(copy["read_at"].is_i64());
        }

        let guards = kind(&all, "guard");
        for check in ["staged", "commit", "poll"] {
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
        assert_eq!(local[1]["sequence"], 2);
        assert_eq!(local[1]["snapshot"], commits[1]["snapshot"]);
        let path = local[1]["path"].as_str().unwrap();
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
            commits[1]["snapshot"].as_i64()
        );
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

    /// Mirrors one small table from the live account, changes it, and checks that each copy's
    /// local copy holds exactly what Snowflake holds at the copy's read instant.
    ///
    /// Runs only when SNOWFLAKE_ACCOUNT is set, with SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH,
    /// SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA (a scratch schema
    /// the test fills) and SNOWFLAKE_QUERY_TAG.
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
            table,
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
            |store| SnowflakeSource::new(client(), source, store, stage),
            Timing {
                poll_every: Duration::from_secs(5),
                ..Timing::default()
            },
            async {
                let _ = stopped.await;
            },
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
        assert!(
            kind(&all, "poll")
                .iter()
                .any(|p| p["tables"][0]["confirms"] == true),
            "{all:#?}"
        );
        eprintln!("events: {}", root.join("events.jsonl").display());
        sql(format!("DROP TABLE {qualified}.RUN_T")).await;
    }
}
