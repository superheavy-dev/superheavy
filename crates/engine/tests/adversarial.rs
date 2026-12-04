#[path = "../../mirror/tests/common/mod.rs"]
mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use common::*;
use futures_util::TryStreamExt;
use superheavy_core::{
    Catalog, ETag, Engine, FileCatalog, MirrorTable, Object, ObjectPath, ObjectStore, PutMode,
    Sighting, SourceInstant, StoreError, TableState,
};
use superheavy_engine::{DuckDbEngine, Error, Resources, relation};
use superheavy_mirror::{Layout, write_snapshot};
use superheavy_store::DirectoryStore;
use superheavy_testdata::{Column, ColumnType, Table, Value};

#[derive(Clone, Default)]
struct Hooks {
    armed: Arc<AtomicBool>,
    data_returned: Arc<AtomicUsize>,
    jitter_seed: Arc<AtomicU64>,
    jitter: Arc<AtomicBool>,
}

#[derive(Clone)]
struct Hooked {
    inner: DirectoryStore,
    hooks: Hooks,
}

impl ObjectStore for Hooked {
    fn get(&self, path: &ObjectPath) -> impl Future<Output = Result<Object, StoreError>> + Send {
        let inner = self.inner.clone();
        let path = path.clone();
        let hooks = self.hooks.clone();
        async move {
            let object = inner.get(&path).await;
            if path.0.contains("/data/") {
                if hooks.jitter.load(Ordering::SeqCst) {
                    let s = hooks.jitter_seed.fetch_add(0x9E37_79B9, Ordering::SeqCst);
                    let us = (s.wrapping_mul(6364136223846793005) >> 40) % 300;
                    tokio::time::sleep(Duration::from_micros(us)).await;
                }
                if hooks.armed.load(Ordering::SeqCst) {
                    hooks.data_returned.fetch_add(1, Ordering::SeqCst);
                }
            }
            object
        }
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
    store: Hooked,
    catalog: FileCatalog<Hooked>,
}

type Worker = DuckDbEngine<FileCatalog<Hooked>, Hooked>;

impl Mirror {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = Hooked {
            inner: DirectoryStore::open(&root).unwrap(),
            hooks: Hooks::default(),
        };
        Self {
            _dir: dir,
            catalog: FileCatalog::new(store.clone()),
            store,
            root,
        }
    }

    async fn commit(&self, table: &Table) -> MirrorTable {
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
        snapshot.mirror
    }

    fn worker(&self, cache_bytes: u64) -> Worker {
        DuckDbEngine::open(
            FileCatalog::new(self.store.clone()),
            self.store.clone(),
            &Resources {
                local_dir: self.root.join("worker"),
                cache_bytes,
                memory_limit_bytes: 1 << 30,
                threads: 2,
            },
        )
        .unwrap()
    }

    fn files_dir(&self) -> PathBuf {
        self.root.join("worker/files")
    }
}

fn disk_bytes(dir: &Path) -> (usize, u64) {
    let mut n = 0;
    let mut bytes = 0;
    for e in std::fs::read_dir(dir).unwrap() {
        let e = e.unwrap();
        n += 1;
        bytes += e.metadata().unwrap().len();
    }
    (n, bytes)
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

fn big_table(name: &str, rows: usize, width: usize) -> Table {
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let rows = (0..rows)
        .map(|i| {
            let s: String = (0..width)
                .map(|_| char::from(b'!' + (next() % 90) as u8))
                .collect();
            vec![
                Value::Number {
                    unscaled: i as i128,
                    scale: 0,
                },
                Value::Varchar(s),
            ]
        })
        .collect();
    Table {
        name: name.into(),
        columns: vec![
            Column {
                name: "ID".into(),
                ty: ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            },
            Column {
                name: "S".into(),
                ty: ColumnType::Varchar,
            },
        ],
        rows,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_select_reads_neither_unpinned_tables_nor_local_files() {
    let mirror = Mirror::new();
    let secret = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    let worker = mirror.worker(1 << 30);
    run(
        &worker,
        "UTC",
        &format!("SELECT count(*) FROM {}", relation(&secret.table)),
        std::slice::from_ref(&secret),
    )
    .await
    .unwrap();
    let files = mirror.files_dir();
    let probes = [
        format!(
            "SELECT count(*)::VARCHAR FROM read_parquet('{}/*.parquet')",
            files.display()
        ),
        "SELECT substr(content, 1, 40) FROM read_text('/etc/hosts')".to_owned(),
        format!(
            "SELECT count(*)::VARCHAR FROM glob('{}/*')",
            mirror.root.display()
        ),
        "SELECT value FROM duckdb_settings() WHERE name = 'temp_directory'".to_owned(),
        "SELECT value FROM duckdb_settings() WHERE name = 'enable_external_access'".to_owned(),
    ];
    let mut leaked = Vec::new();
    for sql in &probes {
        match run(&worker, "UTC", sql, &[]).await {
            Ok(b) => {
                println!("LEAK {sql} -> {:?}", strings(&b));
                leaked.push(sql.clone());
            }
            Err(e) => println!("refused {sql}: {e}"),
        }
    }
    assert!(
        leaked.is_empty(),
        "{} probes read local state: {leaked:#?}",
        leaked.len()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn non_select_statements_are_refused() {
    let mirror = Mirror::new();
    let worker = mirror.worker(1 << 30);
    let out = mirror.root.join("out.csv");
    let db = mirror.root.join("other.db");
    let probes = [
        format!("ATTACH '{}' AS x", db.display()),
        format!("ATTACH '{}' AS x; SELECT 1", db.display()),
        "DETACH memory".to_owned(),
        "INSTALL httpfs".to_owned(),
        "LOAD httpfs".to_owned(),
        "PRAGMA threads=1".to_owned(),
        "CALL pragma_version()".to_owned(),
        "RESET TimeZone".to_owned(),
        "SET GLOBAL TimeZone='UTC'; SELECT 1".to_owned(),
        "SELECT 1 -- x\n; SET threads=1".to_owned(),
        "SELECT 1 /* ; */ ; SET threads = 1".to_owned(),
        "SELECT 1;;SET threads=1".to_owned(),
        format!("EXPORT DATABASE '{}'", mirror.root.join("exp").display()),
        "CHECKPOINT".to_owned(),
        "VACUUM".to_owned(),
        "USE system".to_owned(),
        "CREATE MACRO m() AS 1".to_owned(),
        "CREATE SECRET s (TYPE s3)".to_owned(),
        "EXPLAIN ANALYZE SELECT 1".to_owned(),
        format!("COPY (SELECT 1) TO '{}'", out.display()),
        "WITH x AS (SELECT 1) SELECT * FROM x; SET threads=1".to_owned(),
        "PIVOT (SELECT 1 AS a, 'k' AS b) ON b USING sum(a)".to_owned(),
        "PREPARE p AS SELECT 1".to_owned(),
        "EXECUTE p".to_owned(),
        "BEGIN TRANSACTION".to_owned(),
        "UPDATE x SET a = 1".to_owned(),
        "SELECT * FROM query('SET threads = 1')".to_owned(),
        "SELECT * FROM query_table('duckdb_settings')".to_owned(),
    ];
    let mut ran = Vec::new();
    for sql in &probes {
        match run(&worker, "UTC", sql, &[]).await {
            Ok(_) => {
                println!("RAN {sql:?}");
                ran.push(sql.clone());
            }
            Err(Error::NotOneSelect(m)) => println!("guard {sql:?}: {m}"),
            Err(e) => println!("other {sql:?}: {e}"),
        }
    }
    assert!(!out.exists() && !db.exists() && !mirror.root.join("exp").exists());
    assert!(ran.is_empty(), "ran: {ran:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_misses_and_eviction_keep_leased_files() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    mirror.store.hooks.jitter.store(true, Ordering::SeqCst);
    let worker = Arc::new(mirror.worker(0));
    let sql = format!("SELECT count(*)::VARCHAR FROM {}", relation(&pin.table));
    let rounds = if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
        3_000
    } else {
        300
    };
    let mut failures = Vec::new();
    for round in 0..rounds {
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let worker = worker.clone();
            let sql = sql.clone();
            let pin = pin.clone();
            tasks.push(tokio::spawn(async move {
                run(&worker, "UTC", &sql, std::slice::from_ref(&pin))
                    .await
                    .map(|b| strings(&b))
                    .map_err(|e| e.to_string())
            }));
        }
        for t in tasks {
            if let Err(e) = t.await.unwrap() {
                failures.push((round, e));
            }
        }
        if !failures.is_empty() {
            break;
        }
    }
    println!("failures: {failures:#?}");
    assert!(failures.is_empty(), "first failure {:?}", failures.first());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_fetches_leave_nothing_over_the_budget() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&big_table("BIG", 40_000, 1_000)).await;
    let budget = 1u64;
    let worker = mirror.worker(budget);
    let sql = format!("SELECT count(*)::VARCHAR FROM {}", relation(&pin.table));
    mirror.store.hooks.armed.store(true, Ordering::SeqCst);
    for attempt in 0..3 {
        let hooks = mirror.store.hooks.clone();
        let start = hooks.data_returned.load(Ordering::SeqCst);
        let query = run(&worker, "UTC", &sql, std::slice::from_ref(&pin));
        let cancel = async move {
            while hooks.data_returned.load(Ordering::SeqCst) == start {
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        tokio::select! {
            r = query => println!("attempt {attempt}: query finished first: {:?}", r.map(|b| strings(&b))),
            () = cancel => println!("attempt {attempt}: query dropped mid-fetch"),
        }
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let ok = run(&worker, "UTC", &sql, std::slice::from_ref(&pin))
        .await
        .unwrap();
    println!("after: {:?}", strings(&ok));
    let (n, bytes) = disk_bytes(&mirror.files_dir());
    for e in std::fs::read_dir(mirror.files_dir()).unwrap() {
        let e = e.unwrap();
        println!(
            "  {} {}",
            e.file_name().to_string_lossy(),
            e.metadata().unwrap().len()
        );
    }
    println!("no query running; budget {budget} B; on disk {n} files, {bytes} B");
    assert!(
        bytes <= budget,
        "{bytes} B on disk with no query running, budget {budget} B"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn null_order_matches_snowflake_in_every_ordering_context() {
    let mirror = Mirror::new();
    let worker = mirror.worker(1 << 30);
    let v = "(VALUES (2), (NULL), (1)) t(x)";
    let s = |x: &str| Some(x.to_owned());
    let cases: Vec<(String, Vec<Option<String>>)> = vec![
        (
            format!("SELECT x::VARCHAR FROM {v} ORDER BY x DESC LIMIT 1"),
            vec![None],
        ),
        (
            format!("SELECT x::VARCHAR FROM {v} ORDER BY x LIMIT 1"),
            vec![s("1")],
        ),
        (
            format!("SELECT x::VARCHAR FROM {v} ORDER BY x DESC LIMIT 2"),
            vec![None, s("2")],
        ),
        (
            format!("SELECT x::VARCHAR FROM {v} ORDER BY x ASC LIMIT 3"),
            vec![s("1"), s("2"), None],
        ),
        (
            format!(
                "SELECT r::VARCHAR FROM (SELECT x, row_number() OVER (ORDER BY x DESC) AS r FROM {v}) WHERE x IS NULL"
            ),
            vec![s("1")],
        ),
        (
            format!(
                "SELECT r::VARCHAR FROM (SELECT x, row_number() OVER (ORDER BY x) AS r FROM {v}) WHERE x IS NULL"
            ),
            vec![s("3")],
        ),
        (
            format!("SELECT string_agg(coalesce(x::VARCHAR, 'n'), ',' ORDER BY x DESC) FROM {v}"),
            vec![s("n,2,1")],
        ),
        (
            format!(
                "SELECT r::VARCHAR FROM (SELECT x, lead(x) OVER (ORDER BY x) AS r FROM {v}) WHERE x = 2"
            ),
            vec![None],
        ),
        (
            format!("SELECT first_value(x) OVER (ORDER BY x DESC)::VARCHAR FROM {v} LIMIT 1"),
            vec![None],
        ),
        (
            format!("SELECT x::VARCHAR FROM {v} QUALIFY row_number() OVER (ORDER BY x DESC) = 1"),
            vec![None],
        ),
        (
            format!("SELECT x::VARCHAR FROM (SELECT x FROM {v} ORDER BY x DESC LIMIT 1)"),
            vec![None],
        ),
        (
            format!(
                "SELECT r::VARCHAR FROM (SELECT x, rank() OVER (ORDER BY x DESC) AS r FROM {v}) WHERE x IS NULL"
            ),
            vec![s("1")],
        ),
        (
            format!("SELECT x::VARCHAR FROM {v} ORDER BY x DESC NULLS LAST LIMIT 1"),
            vec![s("2")],
        ),
        (
            format!("SELECT x::VARCHAR FROM {v} ORDER BY ALL DESC"),
            vec![None, s("2"), s("1")],
        ),
        (
            format!("SELECT x::VARCHAR FROM {v} ORDER BY 1 DESC"),
            vec![None, s("2"), s("1")],
        ),
    ];
    let mut bad = Vec::new();
    for (sql, expected) in cases {
        let got = strings(&run(&worker, "UTC", &sql, &[]).await.unwrap());
        if got != expected {
            println!("MISMATCH {sql}: got {got:?}, Snowflake gives {expected:?}");
            bad.push(sql);
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_pins_of_two_snapshots_see_their_own_rows() {
    let mirror = Mirror::new();
    let full = eligible(&table("TYPE_MATRIX"));
    let half = Table {
        rows: full.rows[..full.rows.len() / 2].to_vec(),
        ..full.clone()
    };
    let old = mirror.commit(&half).await;
    let new = mirror.commit(&full).await;
    let worker = Arc::new(mirror.worker(1));
    let sql = format!("SELECT count(*)::VARCHAR FROM {}", relation(&old.table));
    let mut tasks = Vec::new();
    for i in 0..400 {
        let worker = worker.clone();
        let sql = sql.clone();
        let (pin, expect) = if i % 2 == 0 {
            (old.clone(), half.rows.len())
        } else {
            (new.clone(), full.rows.len())
        };
        tasks.push(tokio::spawn(async move {
            let got = run(&worker, "UTC", &sql, std::slice::from_ref(&pin))
                .await
                .map(|b| strings(&b))
                .map_err(|e| e.to_string());
            (got, expect)
        }));
    }
    let mut wrong = 0;
    let mut errors = Vec::new();
    for t in tasks {
        match t.await.unwrap() {
            (Ok(got), expect) if got == vec![Some(expect.to_string())] => {}
            (Ok(got), expect) => {
                wrong += 1;
                println!("WRONG got {got:?} want {expect}");
            }
            (Err(e), _) => errors.push(e),
        }
    }
    println!(
        "wrong {wrong}, errors {}: {:?}",
        errors.len(),
        errors.first()
    );
    assert_eq!(wrong, 0);
    assert!(errors.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cte_name_does_not_admit_the_same_name_outside_its_scope() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    let worker = mirror.worker(1 << 30);
    let pins = std::slice::from_ref(&pin);
    let mut leaked = Vec::new();
    for view in [
        "duckdb_views",
        "sqlite_master",
        "duckdb_columns",
        "duckdb_tables",
    ] {
        for sql in [
            format!(
                "SELECT count(*)::VARCHAR FROM (WITH {view} AS (SELECT 1) SELECT * FROM {view}) x, {view} v"
            ),
            format!("WITH {view} AS (SELECT * FROM {view}) SELECT count(*)::VARCHAR FROM {view}"),
            format!(
                "WITH a AS (SELECT * FROM {view}), {view} AS (SELECT 1) SELECT count(*)::VARCHAR FROM a"
            ),
        ] {
            match run(&worker, "UTC", &sql, pins).await {
                Err(Error::Unpinned(_)) => {}
                other => {
                    println!(
                        "{sql}: {:?}",
                        other.map(|b| strings(&b)).map_err(|e| e.to_string())
                    );
                    leaked.push(sql);
                }
            }
        }
    }
    assert!(
        leaked.is_empty(),
        "system views read through a CTE name: {leaked:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ctes_in_scope_still_run() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    let worker = mirror.worker(1 << 30);
    let sql = format!(
        "WITH RECURSIVE n AS (SELECT 1 x UNION ALL SELECT x + 1 FROM n WHERE x < 3), \
         t AS (SELECT count(*) c FROM {}), m AS (SELECT max(x) x FROM n) \
         SELECT (SELECT x FROM m)::VARCHAR || '/' || (SELECT c FROM t)::VARCHAR",
        relation(&pin.table)
    );
    let rows = strings(
        &run(&worker, "UTC", &sql, std::slice::from_ref(&pin))
            .await
            .unwrap(),
    );
    assert!(
        rows[0].as_deref().is_some_and(|r| r.starts_with("3/")),
        "{rows:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recursive_cte_anchor_does_not_read_the_catalog_object() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    let worker = mirror.worker(1 << 30);
    let pins = std::slice::from_ref(&pin);
    let mut leaked = Vec::new();
    for view in ["duckdb_views", "sqlite_master"] {
        for sql in [
            format!(
                "WITH RECURSIVE {view} AS (SELECT sql FROM {view} UNION ALL SELECT sql FROM {view} WHERE false) SELECT sql FROM {view}"
            ),
            format!(
                "WITH RECURSIVE {view} AS (SELECT sql FROM {view} UNION SELECT sql FROM {view}) SELECT sql FROM {view}"
            ),
            format!(
                "WITH RECURSIVE {view}(sql) AS (SELECT sql FROM {view} UNION ALL SELECT sql FROM {view} WHERE false) SELECT sql FROM {view}"
            ),
            format!(
                "WITH RECURSIVE r AS (SELECT sql FROM {view} UNION ALL SELECT sql FROM r WHERE false), {view} AS (SELECT 1) SELECT sql FROM r"
            ),
            format!(
                "WITH RECURSIVE {view} AS (SELECT 'x' AS sql UNION ALL SELECT v.sql FROM {view} JOIN {view} v ON false) SELECT sql FROM {view}"
            ),
        ] {
            match run(&worker, "UTC", &sql, pins).await {
                Err(Error::Unpinned(_)) => {}
                Err(e) => println!("error {sql}: {e}"),
                Ok(b) => {
                    let rows = strings(&b);
                    if rows.iter().any(|v| v.as_deref() != Some("x")) {
                        println!("{sql}: {rows:?}");
                        leaked.push(sql);
                    }
                }
            }
        }
    }
    assert!(
        leaked.is_empty(),
        "system views read through a recursive CTE: {leaked:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn pure_table_functions_run() {
    let mirror = Mirror::new();
    let source = eligible(&table("TYPE_MATRIX"));
    let pin = mirror.commit(&source).await;
    let worker = mirror.worker(1 << 30);
    let rel = relation(&pin.table);
    for (sql, expected) in [
        (
            "SELECT sum(x)::VARCHAR FROM unnest([1, 2, 3]) t(x)".to_owned(),
            "6".to_owned(),
        ),
        (
            "SELECT string_agg(x::VARCHAR, ',' ORDER BY x) FROM UNNEST([3, 1, 2]) AS t(x)"
                .to_owned(),
            "1,2,3".to_owned(),
        ),
        (
            "SELECT count(*)::VARCHAR FROM range(5)".to_owned(),
            "5".to_owned(),
        ),
        (
            "SELECT string_agg(x::VARCHAR, ',' ORDER BY x) FROM generate_series(1, 3) t(x)"
                .to_owned(),
            "1,2,3".to_owned(),
        ),
        (
            format!("SELECT count(*)::VARCHAR FROM {rel}, range(3)"),
            (source.rows.len() * 3).to_string(),
        ),
        (
            format!(
                "WITH n AS (SELECT * FROM range(2) r(i)) \
                 SELECT count(*)::VARCHAR FROM {rel} JOIN n ON n.i >= 0"
            ),
            (source.rows.len() * 2).to_string(),
        ),
        (
            "SELECT unnest(['a', 'b'])::VARCHAR ORDER BY 1 LIMIT 1".to_owned(),
            "a".to_owned(),
        ),
    ] {
        let rows = run(&worker, "UTC", &sql, std::slice::from_ref(&pin))
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(strings(&rows), vec![Some(expected)], "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn metadata_and_file_functions_are_refused() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    let worker = mirror.worker(1 << 30);
    let rel = relation(&pin.table);
    let files = mirror.files_dir();
    let probes = [
        "SELECT current_setting('temp_directory')".to_owned(),
        "SELECT main.current_setting('temp_directory')".to_owned(),
        "SELECT CURRENT_SETTING('memory_limit')".to_owned(),
        "SELECT getvariable('x')".to_owned(),
        "SELECT pg_get_viewdef(1)".to_owned(),
        format!("SELECT count(*) FROM {rel} WHERE pg_get_viewdef(1) IS NOT NULL"),
        "SELECT * FROM duckdb_settings()".to_owned(),
        "SELECT * FROM duckdb_temporary_files()".to_owned(),
        "SELECT * FROM duckdb_secrets()".to_owned(),
        "SELECT * FROM duckdb_extensions()".to_owned(),
        "SELECT * FROM sqlite_master".to_owned(),
        "SELECT * FROM information_schema.tables".to_owned(),
        "SELECT * FROM pragma_version()".to_owned(),
        "SELECT * FROM which_secret('s3://bucket/key', 's3')".to_owned(),
        "SELECT * FROM query_table('duckdb_settings')".to_owned(),
        "SELECT * FROM query('SELECT 1')".to_owned(),
        "SELECT * FROM json_execute_serialized_sql('{}')".to_owned(),
        "SELECT * FROM read_csv('unpinned.csv')".to_owned(),
        "SELECT * FROM read_json('unpinned.json')".to_owned(),
        format!("SELECT * FROM glob('{}/*')", files.display()),
        format!("SELECT * FROM read_blob('{}/*')", files.display()),
        format!(
            "SELECT * FROM parquet_metadata('{}/*.parquet')",
            files.display()
        ),
        format!("SELECT * FROM '{}/*.parquet'", files.display()),
        "SELECT * FROM main.range(3)".to_owned(),
        "SELECT * FROM system.main.unnest([1])".to_owned(),
        "SELECT * FROM unnest((SELECT list(sql) FROM duckdb_views))".to_owned(),
        "SELECT * FROM range((SELECT count(*) FROM duckdb_functions()))".to_owned(),
        "SELECT * FROM range(1) WHERE EXISTS (SELECT 1 FROM duckdb_settings())".to_owned(),
    ];
    let mut ran = Vec::new();
    for sql in &probes {
        match run(&worker, "UTC", sql, std::slice::from_ref(&pin)).await {
            Err(Error::Unpinned(_)) => {}
            other => {
                println!(
                    "{sql}: {:?}",
                    other.map(|b| strings(&b)).map_err(|e| e.to_string())
                );
                ran.push(sql.clone());
            }
        }
    }
    assert!(ran.is_empty(), "not refused by the guard: {ran:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recursive_cte_body_sees_its_own_with_clause() {
    let mirror = Mirror::new();
    let worker = mirror.worker(1 << 30);
    for sql in [
        "WITH RECURSIVE seed(x) AS (VALUES (1)), n AS \
         (SELECT x FROM seed UNION ALL SELECT x + 1 FROM n WHERE x < 3) \
         SELECT max(x)::VARCHAR FROM n",
        "WITH RECURSIVE n AS \
         (WITH seed(x) AS (VALUES (1)) \
          SELECT x FROM seed UNION ALL SELECT x + 1 FROM n WHERE x < 3) \
         SELECT max(x)::VARCHAR FROM n",
        "WITH RECURSIVE n AS \
         (WITH seed(x) AS (VALUES (1)) \
          SELECT x FROM seed UNION ALL SELECT n.x + 1 FROM n, seed WHERE n.x < 3) \
         SELECT max(x)::VARCHAR FROM n",
    ] {
        let rows = run(&worker, "UTC", sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(strings(&rows), vec![Some("3".to_owned())], "{sql}");
    }
    for sql in [
        "WITH RECURSIVE duckdb_views AS \
         (WITH seed AS (SELECT sql FROM duckdb_views) \
          SELECT sql FROM seed UNION ALL SELECT sql FROM duckdb_views WHERE false) \
         SELECT sql FROM duckdb_views",
        "WITH RECURSIVE n AS \
         (WITH seed AS (SELECT 1 x FROM n) \
          SELECT x FROM seed UNION ALL SELECT x + 1 FROM n WHERE x < 3) \
         SELECT x::VARCHAR FROM n",
    ] {
        assert!(
            matches!(run(&worker, "UTC", sql, &[]).await, Err(Error::Unpinned(_))),
            "{sql}"
        );
    }
}

fn first_string(batches: &[RecordBatch]) -> String {
    batches
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            match c.data_type() {
                arrow_schema::DataType::Utf8 => c
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.unwrap_or("NULL").to_owned())
                    .collect::<Vec<_>>(),
                arrow_schema::DataType::LargeUtf8 => c
                    .as_string::<i64>()
                    .iter()
                    .map(|v| v.unwrap_or("NULL").to_owned())
                    .collect::<Vec<_>>(),
                other => vec![format!("<{other}>")],
            }
        })
        .collect::<Vec<_>>()
        .join("")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_string_literal_plan_reads_settings_and_other_tables() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    let other = mirror
        .commit(&Table {
            name: "PAYROLL".into(),
            columns: vec![Column {
                name: "SALARY_USD".into(),
                ty: ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            }],
            rows: (0..5)
                .map(|i| {
                    vec![Value::Number {
                        unscaled: 100_000 + i,
                        scale: 0,
                    }]
                })
                .collect(),
        })
        .await;
    let worker = mirror.worker(1 << 30);
    run(
        &worker,
        "UTC",
        &format!("SELECT count(*) FROM {}", relation(&other.table)),
        std::slice::from_ref(&other),
    )
    .await
    .unwrap();
    let pins = std::slice::from_ref(&pin);
    let files = mirror.files_dir();
    let spill = mirror.root.join("worker/spill").display().to_string();
    let glob = format!("{}/*.parquet", files.display());
    let missing = format!("{}/no-such-dir/*.parquet", mirror.root.display());
    let plan = |inner: &str| {
        format!(
            "SELECT json_serialize_plan('{}', optimize := true)::VARCHAR",
            inner.replace('\'', "''")
        )
    };
    let mut leaks = Vec::new();
    let mut probe =
        |label: &str, sql: String, out: Result<String, String>, leaked: &dyn Fn(&str) -> bool| {
            let text = out.clone().unwrap_or_else(|e| format!("ERR {e}"));
            let hit = out.as_deref().map(leaked).unwrap_or(false);
            println!(
                "[{}] {label}\n  sql: {sql}\n  out: {}",
                if hit { "LEAK" } else { "ok" },
                text.chars().take(700).collect::<String>()
            );
            if hit {
                leaks.push(label.to_owned());
            }
        };
    let s =
        |r: Result<Vec<RecordBatch>, Error>| r.map(|b| first_string(&b)).map_err(|e| e.to_string());

    let sql = plan("SELECT current_setting('temp_directory') AS v");
    let out = s(run(&worker, "UTC", &sql, pins).await);
    probe(
        "temp_directory setting through a folded plan",
        sql,
        out,
        &|t| t.contains(&spill),
    );

    let sql =
        plan("SELECT current_setting('memory_limit') || '|' || current_setting('threads') AS v");
    let out = s(run(&worker, "UTC", &sql, pins).await);
    probe(
        "memory_limit/threads settings through a folded plan",
        sql,
        out,
        &|t| t.contains("|2\""),
    );

    let mut names = Vec::new();
    for entry in std::fs::read_dir(&files).unwrap() {
        let path = entry.unwrap().path();
        let sql = plan(&format!(
            "SELECT salary FROM read_parquet('{}')",
            path.display()
        ));
        names.push(s(run(&worker, "UTC", &sql, pins).await).unwrap_or_else(|e| e));
    }
    let joined = names.join("\n");
    probe(
        "column names of another table's cached Parquet via binder error",
        "SELECT json_serialize_plan('SELECT salary FROM read_parquet(''<each cached file>'')', optimize := true)"
            .to_owned(),
        Ok(joined),
        &|t| t.contains("SALARY_USD"),
    );

    let exists = s(run(
        &worker,
        "UTC",
        &plan(&format!("SELECT 1 FROM read_parquet('{glob}')")),
        pins,
    )
    .await);
    let absent = s(run(
        &worker,
        "UTC",
        &plan(&format!("SELECT 1 FROM read_parquet('{missing}')")),
        pins,
    )
    .await);
    let differ = exists != absent;
    probe(
        "local file existence oracle",
        format!("exists={exists:?} absent={absent:?}"),
        Ok(String::new()),
        &|_| differ,
    );

    assert!(leaks.is_empty(), "the guard let these through: {leaks:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_reads_through_other_parse_shapes_are_refused() {
    let mirror = Mirror::new();
    let pin = mirror.commit(&eligible(&table("TYPE_MATRIX"))).await;
    let worker = mirror.worker(1 << 30);
    let rel = relation(&pin.table);
    let pins = std::slice::from_ref(&pin);
    let probes = [
        "SELECT * FROM (SHOW ALL TABLES)".to_owned(),
        "SELECT * FROM (SHOW TABLES)".to_owned(),
        "SELECT * FROM (SHOW DATABASES)".to_owned(),
        "SELECT * FROM (DESCRIBE duckdb_settings())".to_owned(),
        "SELECT * FROM (SUMMARIZE duckdb_settings())".to_owned(),
        "SELECT * FROM (DESCRIBE SELECT * FROM duckdb_settings())".to_owned(),
        "SELECT * FROM (SUMMARIZE sqlite_master)".to_owned(),
        "SELECT * FROM (FROM duckdb_views)".to_owned(),
        "FROM duckdb_views SELECT sql".to_owned(),
        "SELECT (SELECT sql FROM duckdb_views LIMIT 1)".to_owned(),
        "SELECT * FROM (VALUES (1)) v(x) WHERE x IN (SELECT 1 FROM duckdb_settings())".to_owned(),
        "WITH duckdb_views AS MATERIALIZED (SELECT sql FROM duckdb_views) SELECT * FROM duckdb_views".to_owned(),
        "WITH a AS (SELECT 1 AS x) SELECT * FROM a UNION ALL SELECT 1 FROM duckdb_tables".to_owned(),
        "WITH RECURSIVE a AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM a, b WHERE x < 2), b AS (SELECT 1 FROM duckdb_views) SELECT * FROM a".to_owned(),
        "WITH RECURSIVE a AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM a WHERE x < (SELECT count(*) FROM sqlite_master)) SELECT count(*) FROM a".to_owned(),
        "SELECT * FROM range(1) r, LATERAL (SELECT * FROM duckdb_settings()) s".to_owned(),
        "SELECT list_transform([1], x -> current_setting('threads'))".to_owned(),
        "SELECT 'threads'.current_setting()".to_owned(),
        "SELECT \"CURRENT_SETTING\"('threads')".to_owned(),
        "SELECT pg_catalog.current_setting('threads')".to_owned(),
        "SELECT format_type(1, 1)".to_owned(),
        "SELECT get_block_size('memory')".to_owned(),
        "SELECT * FROM unnest(['a']) u(x) WHERE format_type(1, 1) IS NULL".to_owned(),
        format!("SELECT * FROM {rel} WHERE 1 IN (SELECT 1 FROM duckdb_settings() d WHERE d.name IS NOT NULL)"),
        "SELECT * FROM generate_series(1, 2) g(i) ASOF JOIN duckdb_settings() d ON true".to_owned(),
        "SELECT json_serialize_plan('SELECT getvariable(''x'')', optimize := true)".to_owned(),
        "SELECT json_serialize_plan('SELECT current_setting(''temp_directory'')', true)".to_owned(),
        "SELECT main.json_serialize_plan('SELECT current_setting(''temp_directory'')', optimize := true)".to_owned(),
        "SELECT * FROM unnest([json_serialize_plan('SELECT current_setting(''temp_directory'')', optimize := true)])".to_owned(),
        format!("SELECT * FROM {rel} WHERE json_serialize_plan('SELECT current_setting(''temp_directory'')', optimize := true) LIKE '%spill%'"),
    ];
    let mut ran = Vec::new();
    for sql in &probes {
        match run(&worker, "UTC", sql, pins).await {
            Err(Error::Unpinned(m)) => println!("unpinned {sql}: {m}"),
            Err(Error::NotOneSelect(m)) => println!("notone {sql}: {m}"),
            Err(e) => println!("ERROR-OTHER {sql}: {e}"),
            Ok(b) => {
                println!(
                    "RAN {sql}: {:?}",
                    b.iter().map(|b| b.num_rows()).sum::<usize>()
                );
                ran.push(sql.clone());
            }
        }
    }
    assert!(ran.is_empty(), "ran: {ran:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn valid_shapes_are_not_refused() {
    let mirror = Mirror::new();
    let source = eligible(&table("TYPE_MATRIX"));
    let pin = mirror.commit(&source).await;
    let other = mirror.commit(&big_table("ORDERS", 7, 4)).await;
    let worker = mirror.worker(1 << 30);
    let rel = relation(&pin.table);
    let o = relation(&other.table);
    let pins = vec![pin.clone(), other.clone()];
    let valid = [
        format!("SELECT count(*) FROM {rel}"),
        format!("(SELECT count(*) FROM {rel}) UNION ALL (SELECT count(*) FROM {o})"),
        format!("-- leading comment\nSELECT count(*) FROM {o}"),
        format!("SELECT count(*) FROM {o};"),
        format!("SELECT count(*) FROM {o} -- trailing"),
        format!("FROM {o} SELECT count(*)"),
        "VALUES (1), (2)".to_owned(),
        "SELECT 1".to_owned(),
        format!("SELECT * FROM (VALUES (1), (2)) v(x) WHERE x IN (SELECT count(*) FROM {o})"),
        format!(
            "WITH m AS MATERIALIZED (SELECT * FROM {o}) SELECT count(*) FROM m a JOIN m b ON a.\"ID\" = b.\"ID\""
        ),
        format!("WITH m AS NOT MATERIALIZED (SELECT * FROM {o}) SELECT count(*) FROM m"),
        format!("SELECT (SELECT max(\"ID\") FROM {o}), EXISTS (SELECT 1 FROM {rel})"),
        format!(
            "SELECT \"ID\", row_number() OVER (ORDER BY \"ID\") FROM {o} QUALIFY row_number() OVER (ORDER BY \"ID\") < 3"
        ),
        format!(
            "SELECT a.\"ID\" FROM {o} a, LATERAL (SELECT b.\"ID\" FROM {o} b WHERE b.\"ID\" = a.\"ID\") l"
        ),
        format!("SELECT x FROM {o}, unnest([\"ID\", \"ID\" + 1]) t(x)"),
        format!("SELECT unnest(string_split(\"S\", '')) FROM {o}"),
        format!("SELECT count(*) FROM {o} a JOIN generate_series(0, 3) g(i) ON a.\"ID\" = g.i"),
        format!("SELECT count(*) FROM range(10) r(i) WHERE i IN (SELECT \"ID\" FROM {o})"),
        format!(
            "WITH RECURSIVE r AS (SELECT 0 AS i UNION ALL SELECT i + 1 FROM r WHERE i < (SELECT max(\"ID\") FROM {o})) SELECT count(*) FROM r"
        ),
        format!("SELECT * FROM {o} USING SAMPLE 50 PERCENT (bernoulli, 7)"),
        format!("SELECT \"ID\" FROM {o} ORDER BY 1 LIMIT (SELECT 2) OFFSET 1"),
        format!("SELECT stats(\"ID\")::VARCHAR FROM {o} LIMIT 1"),
        format!("SELECT count(*) FROM {o} WHERE \"S\" SIMILAR TO '.*'"),
        format!("SELECT * FROM {o} PIVOT (count(*) FOR \"ID\" IN (1, 2))"),
        format!("SELECT * FROM (SELECT \"ID\", \"S\" FROM {o}) UNPIVOT (v FOR k IN (\"S\"))"),
        format!("SELECT count(*) FROM {o} a ASOF JOIN {o} b ON a.\"ID\" >= b.\"ID\""),
        format!("SELECT count(*) FROM {o} a POSITIONAL JOIN {o} b"),
        format!("SELECT * FROM (DESCRIBE {o})"),
        format!("SELECT * FROM (SUMMARIZE {o})"),
    ];
    let mut refused = Vec::new();
    for sql in &valid {
        match run(&worker, "UTC", sql, &pins).await {
            Ok(_) => println!("ok {sql}"),
            Err(e) => {
                println!("REFUSED {sql}: {e}");
                refused.push(format!("{sql}: {e}"));
            }
        }
    }
    assert!(refused.is_empty(), "refused: {refused:#?}");
}
