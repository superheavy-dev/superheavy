#[path = "../../mirror/tests/common/mod.rs"]
mod common;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use common::*;
use futures_util::TryStreamExt;
use superheavy_core::{
    Catalog, ETag, Engine, FileCatalog, IcebergLocation, Ident, MirrorTable, Object, ObjectPath,
    ObjectStore, PutMode, Sighting, SnapshotId, SourceId, SourceInstant, StoreError, TableRef,
    TableState,
};
use superheavy_engine::{DuckDbEngine, Error, Resources, relation};
use superheavy_mirror::{Layout, write_snapshot};
use superheavy_store::DirectoryStore;
use superheavy_testdata::Table;

#[derive(Clone)]
struct Counting {
    inner: DirectoryStore,
    gets: Arc<Mutex<Vec<ObjectPath>>>,
}

impl Counting {
    fn data_gets(&self) -> usize {
        let gets = self.gets.lock().unwrap();
        gets.iter().filter(|p| p.0.contains("/data/")).count()
    }
}

impl ObjectStore for Counting {
    fn get(&self, path: &ObjectPath) -> impl Future<Output = Result<Object, StoreError>> + Send {
        self.gets.lock().unwrap().push(path.clone());
        self.inner.get(path)
    }

    fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> impl Future<Output = Result<ETag, StoreError>> + Send {
        self.inner.put(path, bytes, mode)
    }

    fn list(
        &self,
        prefix: &ObjectPath,
    ) -> impl Future<Output = Result<Vec<ObjectPath>, StoreError>> + Send {
        self.inner.list(prefix)
    }

    fn delete(&self, path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send {
        self.inner.delete(path)
    }
}

struct Mirror {
    _dir: tempfile::TempDir,
    root: PathBuf,
    store: Counting,
    catalog: FileCatalog<Counting>,
}

struct Committed {
    pin: MirrorTable,
    files: Vec<ObjectPath>,
    bytes: u64,
}

type Worker = DuckDbEngine<FileCatalog<Counting>, Counting>;

impl Mirror {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = Counting {
            inner: DirectoryStore::open(&root).unwrap(),
            gets: Arc::default(),
        };
        Self {
            _dir: dir,
            catalog: FileCatalog::new(store.clone()),
            store,
            root,
        }
    }

    async fn commit(&self, table: &Table) -> Committed {
        let staged = stage(&self.store, table, 3).await;
        let destination = destination(&self.root, &table.name);
        let loaded = self.catalog.load(&destination.table).await.unwrap();
        let previous = loaded
            .as_ref()
            .and_then(|(state, _)| state.copy.as_ref().map(|c| c.metadata.clone()));
        let work = self.root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let snapshot = write_snapshot(
            &self.store,
            &staged,
            &Layout {
                sort_by: vec![],
                index_on: vec![],
            },
            &destination,
            &work,
            previous.as_ref(),
            superheavy_mirror::Resources::default(),
        )
        .await
        .unwrap();
        let (mut state, token) = match loaded {
            Some((state, token)) => (state, Some(token)),
            None => (
                TableState::new(destination.table.clone(), SourceInstant(0)),
                None,
            ),
        };
        state.begin_copy(SourceInstant(0));
        state
            .open_copy(Sighting {
                at: staged.before_at,
                version: Some(staged.before.clone()),
                confirms: true,
            })
            .unwrap();
        state
            .commit(&staged, snapshot.mirror.clone(), snapshot.metadata.clone())
            .unwrap();
        self.catalog.commit(&state, token.as_ref()).await.unwrap();
        Committed {
            pin: snapshot.mirror,
            bytes: snapshot.files.iter().map(|f| f.bytes).sum(),
            files: snapshot.files.into_iter().map(|f| f.path).collect(),
        }
    }

    fn worker(&self, cache_bytes: u64) -> Worker {
        self.worker_in("worker", cache_bytes)
    }

    fn worker_in(&self, dir: &str, cache_bytes: u64) -> Worker {
        DuckDbEngine::open(
            FileCatalog::new(self.store.clone()),
            self.store.clone(),
            &Resources {
                local_dir: self.root.join(dir),
                cache_bytes,
                memory_limit_bytes: 1 << 30,
                threads: 2,
            },
        )
        .unwrap()
    }

    fn cached_bytes(&self) -> u64 {
        files_in(&self.root.join("worker/files"))
            .iter()
            .map(|p| std::fs::metadata(p).unwrap().len())
            .sum()
    }
}

fn files_in(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect()
}

async fn run(
    worker: &Worker,
    time_zone: &str,
    sql: &str,
    pins: &[MirrorTable],
) -> Result<Vec<RecordBatch>, Error> {
    worker
        .session(time_zone)
        .execute(sql, pins)
        .await?
        .try_collect()
        .await
}

async fn rows(worker: &Worker, table: &Table, pin: &MirrorTable) -> Vec<Vec<Option<String>>> {
    let batches = run(
        worker,
        "UTC",
        &format!("SELECT * FROM {}", relation(&pin.table)),
        std::slice::from_ref(pin),
    )
    .await
    .unwrap();
    by_id(canonical_rows(table, &batches))
}

fn strings(batches: &[RecordBatch]) -> Vec<Option<String>> {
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

#[tokio::test(flavor = "multi_thread")]
async fn every_generated_table_reads_back_as_generated() {
    let mirror = Mirror::new();
    let worker = mirror.worker(1 << 30);
    for table in superheavy_testdata::generate(superheavy_testdata::SEED) {
        let table = eligible(&table);
        let committed = mirror.commit(&table).await;
        assert_eq!(
            rows(&worker, &table, &committed.pin).await,
            by_id(expected_rows(&table)),
            "{}",
            table.name
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_reads_its_own_snapshot_after_a_newer_commit() {
    let mirror = Mirror::new();
    let full = eligible(&table("TYPE_MATRIX"));
    let half = Table {
        rows: full.rows[..full.rows.len() / 2].to_vec(),
        ..full.clone()
    };
    let old = mirror.commit(&half).await;
    let worker = mirror.worker(1 << 30);
    assert_eq!(
        rows(&worker, &half, &old.pin).await,
        by_id(expected_rows(&half))
    );
    let new = mirror.commit(&full).await;
    assert_ne!(old.pin.snapshot, new.pin.snapshot);
    let fresh = mirror.worker_in("fresh", 1 << 30);
    for worker in [&worker, &fresh] {
        assert_eq!(
            rows(worker, &half, &old.pin).await,
            by_id(expected_rows(&half))
        );
        assert_eq!(
            rows(worker, &full, &new.pin).await,
            by_id(expected_rows(&full))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_worker_on_a_held_directory_is_refused_until_the_first_is_dropped() {
    let mirror = Mirror::new();
    let first = mirror.worker(1 << 30);
    let refused = DuckDbEngine::open(
        FileCatalog::new(mirror.store.clone()),
        mirror.store.clone(),
        &Resources {
            local_dir: mirror.root.join("worker"),
            cache_bytes: 1 << 30,
            memory_limit_bytes: 1 << 30,
            threads: 2,
        },
    );
    assert!(matches!(refused, Err(Error::InUse(_))));
    drop(first);
    mirror.worker(1 << 30);
}

#[tokio::test(flavor = "multi_thread")]
async fn pins_the_catalog_cannot_prove_are_refused() {
    let mirror = Mirror::new();
    let committed = mirror.commit(&eligible(&table("PRECISION_PAIRS"))).await;
    let worker = mirror.worker(1 << 30);
    let sql = format!("SELECT count(*) FROM {}", relation(&committed.pin.table));
    let unknown = MirrorTable {
        snapshot: SnapshotId(committed.pin.snapshot.0 ^ 1),
        ..committed.pin.clone()
    };
    assert!(matches!(
        run(&worker, "UTC", &sql, &[unknown]).await,
        Err(Error::SnapshotNotFound { .. })
    ));
    let moved = MirrorTable {
        iceberg: IcebergLocation(format!("{}-elsewhere", committed.pin.iceberg.0)),
        ..committed.pin.clone()
    };
    assert!(matches!(
        run(&worker, "UTC", &sql, &[moved]).await,
        Err(Error::Relocated { .. })
    ));
    let never = MirrorTable {
        table: TableRef {
            source: SourceId("test".into()),
            path: vec![Ident("NEVER_COPIED".into())],
        },
        ..committed.pin.clone()
    };
    assert!(matches!(
        run(&worker, "UTC", &sql, &[never]).await,
        Err(Error::NotMirrored(_))
    ));
    let twice = [committed.pin.clone(), committed.pin.clone()];
    assert!(matches!(
        run(&worker, "UTC", &sql, &twice).await,
        Err(Error::PinnedTwice(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warm_query_reads_no_data_file_from_the_store() {
    let mirror = Mirror::new();
    let table = eligible(&table("TYPE_MATRIX"));
    let committed = mirror.commit(&table).await;
    let worker = mirror.worker(1 << 30);
    let before = mirror.store.data_gets();
    rows(&worker, &table, &committed.pin).await;
    assert_eq!(mirror.store.data_gets() - before, committed.files.len());
    for path in &committed.files {
        mirror.store.delete(path).await.unwrap();
    }
    let before = mirror.store.data_gets();
    assert_eq!(
        rows(&worker, &table, &committed.pin).await,
        by_id(expected_rows(&table))
    );
    assert_eq!(mirror.store.data_gets(), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_cache_stays_within_its_budget_and_evicts_the_least_recently_used() {
    let mirror = Mirror::new();
    let a = eligible(&table("TYPE_MATRIX"));
    let b = Table {
        name: "TYPE_MATRIX_B".into(),
        ..a.clone()
    };
    let ca = mirror.commit(&a).await;
    let cb = mirror.commit(&b).await;
    let budget = ca.bytes.max(cb.bytes);
    let worker = mirror.worker(budget);
    for (table, committed) in [(&a, &ca), (&b, &cb), (&a, &ca)] {
        let before = mirror.store.data_gets();
        assert_eq!(
            rows(&worker, table, &committed.pin).await,
            by_id(expected_rows(table))
        );
        assert_eq!(mirror.store.data_gets() - before, committed.files.len());
        assert!(mirror.cached_bytes() <= budget);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_worker_keeps_complete_files_and_drops_the_rest() {
    let mirror = Mirror::new();
    let table = eligible(&table("TYPE_MATRIX"));
    let committed = mirror.commit(&table).await;
    {
        let worker = mirror.worker(1 << 30);
        rows(&worker, &table, &committed.pin).await;
    }
    let dir = mirror.root.join("worker/files");
    let cached = files_in(&dir);
    assert_eq!(cached.len(), committed.files.len());
    std::fs::write(&cached[0], b"PAR1").unwrap();
    std::fs::write(dir.join("left-over.partial"), b"x").unwrap();
    let worker = mirror.worker(1 << 30);
    let before = mirror.store.data_gets();
    assert_eq!(
        rows(&worker, &table, &committed.pin).await,
        by_id(expected_rows(&table))
    );
    assert_eq!(mirror.store.data_gets() - before, 1);
    assert_eq!(files_in(&dir).len(), committed.files.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn nulls_sort_as_snowflake_sorts_them_by_default() {
    let mirror = Mirror::new();
    let worker = mirror.worker(1 << 30);
    let values = "SELECT x::VARCHAR AS x FROM (VALUES (2), (NULL), (1)) t(x)";
    let ascending = run(&worker, "UTC", &format!("{values} ORDER BY x"), &[])
        .await
        .unwrap();
    let descending = run(&worker, "UTC", &format!("{values} ORDER BY x DESC"), &[])
        .await
        .unwrap();
    let some = |s: &str| Some(s.to_owned());
    assert_eq!(strings(&ascending), vec![some("1"), some("2"), None]);
    assert_eq!(strings(&descending), vec![None, some("2"), some("1")]);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_session_sees_its_own_time_zone() {
    let mirror = Mirror::new();
    let worker = mirror.worker(1 << 30);
    let sql = "SELECT strftime(TIMESTAMPTZ '2024-01-15 00:00:00+00', '%Y-%m-%d %H:%M')";
    for _ in 0..20 {
        let (la, utc, kolkata) = tokio::join!(
            run(&worker, "America/Los_Angeles", sql, &[]),
            run(&worker, "UTC", sql, &[]),
            run(&worker, "Asia/Kolkata", sql, &[]),
        );
        assert_eq!(strings(&la.unwrap()), vec![Some("2024-01-14 16:00".into())]);
        assert_eq!(
            strings(&utc.unwrap()),
            vec![Some("2024-01-15 00:00".into())]
        );
        assert_eq!(
            strings(&kolkata.unwrap()),
            vec![Some("2024-01-15 05:30".into())]
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_one_select_statement_runs() {
    let mirror = Mirror::new();
    let worker = mirror.worker(1 << 30);
    let written = mirror.root.join("written.csv");
    for sql in [
        "SELECT 1; SELECT 2".to_owned(),
        format!("COPY (SELECT 1) TO '{}'; SELECT 1", written.display()),
        format!("COPY (SELECT 1) TO '{}'", written.display()),
        "SET threads = 1".to_owned(),
        "CREATE TABLE t AS SELECT 1".to_owned(),
    ] {
        assert!(
            matches!(
                run(&worker, "UTC", &sql, &[]).await,
                Err(Error::NotOneSelect(_))
            ),
            "{sql}"
        );
    }
    assert!(!written.exists());
    assert!(run(&worker, "UTC", "SELECT 1", &[]).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn warm_pins_still_require_valid_catalog_state() {
    let mirror = Mirror::new();
    let committed = mirror.commit(&eligible(&table("PRECISION_PAIRS"))).await;
    let worker = mirror.worker(1 << 30);
    let table = &committed.pin.table;
    let pins = std::slice::from_ref(&committed.pin);
    let sql = format!("SELECT count(*) FROM {}", relation(table));
    run(&worker, "UTC", &sql, pins).await.unwrap();

    let (mut state, token) = mirror.catalog.load(table).await.unwrap().unwrap();
    let mut relocated = state.clone();
    relocated.revision += 1;
    relocated.copy.as_mut().unwrap().mirror.iceberg.0 += "-relocated";
    let token = mirror
        .catalog
        .commit(&relocated, Some(&token))
        .await
        .unwrap();
    let cold_at = |name: &str| {
        DuckDbEngine::open(
            FileCatalog::new(mirror.store.clone()),
            mirror.store.clone(),
            &Resources {
                local_dir: mirror.root.join(name),
                cache_bytes: 1 << 30,
                memory_limit_bytes: 1 << 30,
                threads: 2,
            },
        )
        .unwrap()
    };
    assert!(matches!(
        run(&cold_at("relocated"), "UTC", &sql, pins).await,
        Err(Error::Relocated { .. })
    ));
    let warm_relocated = run(&worker, "UTC", &sql, pins).await;

    state.copy = None;
    state.revision = relocated.revision + 1;
    mirror.catalog.commit(&state, Some(&token)).await.unwrap();
    assert!(matches!(
        run(&cold_at("uncommitted"), "UTC", &sql, pins).await,
        Err(Error::NotMirrored(_))
    ));
    let warm_uncommitted = run(&worker, "UTC", &sql, pins).await;

    let prefix = ObjectPath("_superheavy/tables/".into());
    let paths = mirror.store.list(&prefix).await.unwrap();
    assert_eq!(paths.len(), 1);
    mirror
        .store
        .put(&paths[0], b"{".to_vec(), PutMode::Overwrite)
        .await
        .unwrap();
    assert!(matches!(
        run(&cold_at("corrupt"), "UTC", &sql, pins).await,
        Err(Error::Catalog(
            superheavy_core::CatalogError::Corrupt { .. }
        ))
    ));
    let warm_corrupt = run(&worker, "UTC", &sql, pins).await;

    let summary = format!(
        "relocated={}, uncommitted={}, corrupt={}",
        warm_relocated.is_ok(),
        warm_uncommitted.is_ok(),
        warm_corrupt.is_ok()
    );
    assert!(
        matches!(warm_relocated, Err(Error::Relocated { .. }))
            && matches!(warm_uncommitted, Err(Error::NotMirrored(_)))
            && matches!(
                warm_corrupt,
                Err(Error::Catalog(
                    superheavy_core::CatalogError::Corrupt { .. }
                ))
            ),
        "warm pin returned rows instead of failing closed ({summary}; true means rows)"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_reads_only_its_pinned_tables() {
    let mirror = Mirror::new();
    let a = mirror.commit(&eligible(&table("PRECISION_PAIRS"))).await;
    let b = mirror.commit(&eligible(&table("SEMI_STRUCTURED"))).await;
    let worker = mirror.worker(1 << 30);
    let (ra, rb) = (relation(&a.pin.table), relation(&b.pin.table));
    let pins = std::slice::from_ref(&a.pin);
    run(
        &worker,
        "UTC",
        &format!("SELECT count(*) FROM {rb}"),
        std::slice::from_ref(&b.pin),
    )
    .await
    .unwrap();
    let cached = files_in(&mirror.root.join("worker/files"));
    for sql in [
        format!("SELECT count(*) FROM {rb}"),
        format!("SELECT count(*) FROM {ra} WHERE EXISTS (SELECT 1 FROM {rb})"),
        format!(
            "SELECT count(*) FROM read_parquet('{}')",
            cached[0].display()
        ),
        "SELECT * FROM read_text('/etc/hosts')".to_owned(),
        "SELECT (SELECT count(*) FROM duckdb_settings())".to_owned(),
        format!("SELECT count(*) FROM temp.main.{ra}"),
        format!("WITH x AS (SELECT * FROM read_csv('/etc/hosts')) SELECT * FROM {ra}, x"),
    ] {
        assert!(
            matches!(
                run(&worker, "UTC", &sql, pins).await,
                Err(Error::Unpinned(_))
            ),
            "{sql}"
        );
    }
    for sql in [
        format!("SELECT count(*) FROM {ra}"),
        format!("WITH x AS (SELECT * FROM {ra}) SELECT count(*) FROM x"),
        format!("SELECT count(*) FROM {} t", ra.to_ascii_uppercase()),
    ] {
        run(&worker, "UTC", &sql, pins).await.unwrap();
    }
}

#[tokio::test]
async fn a_warm_pin_requires_the_snapshot_in_the_current_catalog_metadata() {
    let mirror = Mirror::new();
    let full = eligible(&table("TYPE_MATRIX"));
    let half = Table {
        rows: full.rows[..full.rows.len() / 2].to_vec(),
        ..full.clone()
    };
    let old = mirror.commit(&half).await;
    let (mut old_state, _) = mirror.catalog.load(&old.pin.table).await.unwrap().unwrap();
    let new = mirror.commit(&full).await;
    let (new_state, token) = mirror.catalog.load(&new.pin.table).await.unwrap().unwrap();
    assert_eq!(old.pin.iceberg, new.pin.iceberg);
    assert_ne!(old.pin.snapshot, new.pin.snapshot);

    let warm = mirror.worker(1 << 30);
    assert_eq!(
        rows(&warm, &full, &new.pin).await,
        by_id(expected_rows(&full))
    );
    old_state.revision = new_state.revision + 1;
    mirror
        .catalog
        .commit(&old_state, Some(&token))
        .await
        .unwrap();

    let cold = DuckDbEngine::open(
        FileCatalog::new(mirror.store.clone()),
        mirror.store.clone(),
        &Resources {
            local_dir: mirror.root.join("cold"),
            cache_bytes: 1 << 30,
            memory_limit_bytes: 1 << 30,
            threads: 2,
        },
    )
    .unwrap();
    assert_eq!(
        rows(&cold, &half, &old.pin).await,
        by_id(expected_rows(&half))
    );
    let sql = format!("SELECT count(*) FROM {}", relation(&new.pin.table));
    let pins = std::slice::from_ref(&new.pin);
    assert!(matches!(
        run(&cold, "UTC", &sql, pins).await,
        Err(Error::SnapshotNotFound { .. })
    ));
    let result = run(&warm, "UTC", &sql, pins).await;
    assert!(
        matches!(result, Err(Error::SnapshotNotFound { .. })),
        "{result:?}"
    );
}

fn take_gets(mirror: &Mirror) -> Vec<ObjectPath> {
    std::mem::take(&mut *mirror.store.gets.lock().unwrap())
}

fn is_state(path: &ObjectPath) -> bool {
    path.0.starts_with("_superheavy/tables/")
}

const READERS: usize = 50;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn warm_readers_read_only_the_catalog_state_and_still_fail_closed() {
    let mirror = Mirror::new();
    let table = eligible(&table("TYPE_MATRIX"));
    let committed = mirror.commit(&table).await;
    let worker = mirror.worker(1 << 30);
    let expected = by_id(expected_rows(&table));
    assert_eq!(rows(&worker, &table, &committed.pin).await, expected);
    take_gets(&mirror);

    let warm =
        futures_util::future::join_all((0..READERS).map(|_| rows(&worker, &table, &committed.pin)))
            .await;
    assert!(warm.iter().all(|r| *r == expected));
    let gets = take_gets(&mirror);
    let other: Vec<_> = gets.iter().filter(|p| !is_state(p)).collect();
    assert!(other.is_empty(), "warm readers read {other:?}");
    assert_eq!(gets.len(), READERS);

    let (mut state, token) = mirror
        .catalog
        .load(&committed.pin.table)
        .await
        .unwrap()
        .unwrap();
    state.revision += 1;
    state.copy.as_mut().unwrap().mirror.iceberg.0 += "-relocated";
    mirror.catalog.commit(&state, Some(&token)).await.unwrap();
    let sql = format!("SELECT count(*) FROM {}", relation(&committed.pin.table));
    let pins = std::slice::from_ref(&committed.pin);
    let after =
        futures_util::future::join_all((0..READERS).map(|_| run(&worker, "UTC", &sql, pins))).await;
    let served = after.iter().filter(|r| r.is_ok()).count();
    assert_eq!(served, 0, "{served} warm readers served a relocated pin");
    assert!(
        after
            .iter()
            .all(|r| matches!(r, Err(Error::Relocated { .. })))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_cold_readers_read_each_object_once() {
    let mirror = Mirror::new();
    let table = eligible(&table("TYPE_MATRIX"));
    let committed = mirror.commit(&table).await;
    let worker = mirror.worker(1 << 30);
    take_gets(&mirror);

    let expected = by_id(expected_rows(&table));
    let cold =
        futures_util::future::join_all((0..READERS).map(|_| rows(&worker, &table, &committed.pin)))
            .await;
    assert!(cold.iter().all(|r| *r == expected));
    let gets = take_gets(&mirror);
    let mut counts = std::collections::BTreeMap::<&str, usize>::new();
    for path in gets.iter().filter(|p| !is_state(p)) {
        *counts.entry(path.0.as_str()).or_default() += 1;
    }
    let repeated: Vec<_> = counts.iter().filter(|(_, n)| **n > 1).collect();
    assert!(repeated.is_empty(), "read more than once: {repeated:?}");
    for file in &committed.files {
        assert_eq!(counts.get(file.0.as_str()), Some(&1), "{file:?}");
    }
    assert!(counts.keys().any(|p| p.ends_with(".metadata.json")));
    assert_eq!(gets.iter().filter(|p| is_state(p)).count(), READERS);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_newer_commit_costs_a_warm_pin_only_the_new_table_metadata() {
    let mirror = Mirror::new();
    let full = eligible(&table("TYPE_MATRIX"));
    let half = Table {
        rows: full.rows[..full.rows.len() / 2].to_vec(),
        ..full.clone()
    };
    let old = mirror.commit(&half).await;
    let worker = mirror.worker(1 << 30);
    assert_eq!(
        rows(&worker, &half, &old.pin).await,
        by_id(expected_rows(&half))
    );
    mirror.commit(&full).await;
    let (state, _) = mirror.catalog.load(&old.pin.table).await.unwrap().unwrap();
    let metadata = state.copy.unwrap().metadata;
    take_gets(&mirror);

    assert_eq!(
        rows(&worker, &half, &old.pin).await,
        by_id(expected_rows(&half))
    );
    let gets = take_gets(&mirror);
    let other: Vec<_> = gets.iter().filter(|p| !is_state(p)).collect();
    assert_eq!(other, vec![&metadata]);
}

#[derive(Clone)]
struct Slow(Counting, std::time::Duration);

impl ObjectStore for Slow {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        tokio::time::sleep(self.1).await;
        self.0.get(path).await
    }

    fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> impl Future<Output = Result<ETag, StoreError>> + Send {
        self.0.put(path, bytes, mode)
    }

    fn list(
        &self,
        prefix: &ObjectPath,
    ) -> impl Future<Output = Result<Vec<ObjectPath>, StoreError>> + Send {
        self.0.list(prefix)
    }

    fn delete(&self, path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send {
        self.0.delete(path)
    }
}

/// Set `SUPERHEAVY_ENGINE_BENCH_READERS` to run. Every store read waits
/// `SUPERHEAVY_ENGINE_BENCH_GET_MS` (default 20) to stand in for an object-store round trip.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_readers_bench() {
    let Some(readers) = std::env::var("SUPERHEAVY_ENGINE_BENCH_READERS")
        .ok()
        .and_then(|r| r.parse::<usize>().ok())
    else {
        return;
    };
    let get_ms = std::env::var("SUPERHEAVY_ENGINE_BENCH_GET_MS")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(20);
    let rounds = 20;
    let mirror = Mirror::new();
    let full = eligible(&table("TYPE_MATRIX"));
    let half = Table {
        rows: full.rows[..full.rows.len() / 2].to_vec(),
        ..full.clone()
    };
    let old = mirror.commit(&half).await;
    let slow = Slow(
        mirror.store.clone(),
        std::time::Duration::from_millis(get_ms),
    );
    let worker = DuckDbEngine::open(
        FileCatalog::new(slow.clone()),
        slow,
        &Resources {
            local_dir: mirror.root.join("bench"),
            cache_bytes: 1 << 30,
            memory_limit_bytes: 1 << 30,
            threads: std::thread::available_parallelism().map_or(1, usize::from),
        },
    )
    .unwrap();
    let sql = format!("SELECT count(*)::VARCHAR FROM {}", relation(&old.pin.table));
    let burst = |pin: MirrorTable, label: &'static str| {
        let (worker, sql, mirror) = (&worker, &sql, &mirror);
        async move {
            take_gets(mirror);
            let start = std::time::Instant::now();
            let pins = [pin];
            let results = futures_util::future::join_all((0..readers).map(|_| async {
                let start = std::time::Instant::now();
                let batches = worker.session("UTC").execute(sql, &pins).await?;
                let batches: Vec<RecordBatch> = batches.try_collect().await?;
                Ok::<_, Error>((start.elapsed(), strings(&batches)))
            }))
            .await;
            let wall = start.elapsed();
            let gets = take_gets(mirror);
            let state = gets.iter().filter(|p| is_state(p)).count();
            let mut latencies: Vec<_> = results.iter().map(|r| r.as_ref().unwrap().0).collect();
            latencies.sort();
            println!(
                "{label}: {readers} readers, wall {:.1} ms, p50 {:.1} ms, p99 {:.1} ms, \
                 store GETs {} ({state} catalog state, {} metadata or data)",
                wall.as_secs_f64() * 1e3,
                latencies[latencies.len() / 2].as_secs_f64() * 1e3,
                latencies[(latencies.len() * 99).div_ceil(100) - 1].as_secs_f64() * 1e3,
                gets.len(),
                gets.len() - state,
            );
            (wall, results)
        }
    };
    burst(old.pin.clone(), "cold burst").await;
    let new = mirror.commit(&full).await;
    burst(old.pin.clone(), "old pin after a commit").await;
    burst(new.pin.clone(), "new pin after a commit").await;
    let mut walls = std::time::Duration::ZERO;
    for _ in 0..rounds {
        let (wall, results) = burst(new.pin.clone(), "warm").await;
        let want = Some(full.rows.len().to_string());
        assert!(
            results
                .iter()
                .all(|r| r.as_ref().unwrap().1 == vec![want.clone()])
        );
        walls += wall;
    }
    println!(
        "warm: {:.0} queries/s over {rounds} bursts",
        (readers * rounds) as f64 / walls.as_secs_f64()
    );
}

#[derive(Clone)]
struct Hung;

impl ObjectStore for Hung {
    async fn get(&self, _: &ObjectPath) -> Result<Object, StoreError> {
        std::future::pending().await
    }

    async fn put(&self, _: &ObjectPath, _: Vec<u8>, _: PutMode) -> Result<ETag, StoreError> {
        std::future::pending().await
    }

    async fn list(&self, _: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        std::future::pending().await
    }

    async fn delete(&self, _: &ObjectPath) -> Result<(), StoreError> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn hung_catalog_load_times_out() {
    let dir = tempfile::tempdir().unwrap();
    let worker = DuckDbEngine::open(
        FileCatalog::new(Hung),
        Hung,
        &Resources {
            local_dir: dir.path().into(),
            cache_bytes: 1 << 20,
            memory_limit_bytes: 1 << 30,
            threads: 1,
        },
    )
    .unwrap();
    let table = TableRef {
        source: SourceId("test".into()),
        path: vec![Ident("HUNG".into())],
    };
    let pin = MirrorTable {
        table: table.clone(),
        iceberg: IcebergLocation("hung".into()),
        snapshot: SnapshotId(1),
    };
    let start = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3600),
        worker
            .session("UTC")
            .execute(&format!("SELECT 1 FROM {}", relation(&table)), &[pin]),
    )
    .await
    .expect("a hung catalog must not stall a query past an hour");
    match result {
        Err(Error::CatalogTimedOut {
            table: timed_out,
            after,
        }) => {
            assert_eq!(timed_out, table);
            assert_eq!(after, std::time::Duration::from_secs(30));
        }
        Err(other) => panic!("expected a catalog timeout, got {other}"),
        Ok(_) => panic!("a catalog that never answers must not serve a query"),
    }
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(30));
}
