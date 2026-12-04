#[path = "../../mirror/tests/common/mod.rs"]
mod common;

use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use common::*;
use duckdb::Connection;
use futures_util::TryStreamExt;
use superheavy_core::{
    Catalog, Engine, FileCatalog, Ident, MirrorColumn, MirrorType, ObjectPath, ObjectStore,
    PutMode, Sighting, SourceInstant, TableState,
};
use superheavy_engine::{DuckDbEngine, Resources, relation};
use superheavy_mirror::{Layout, write_snapshot};
use superheavy_store::DirectoryStore;

fn column(name: &str, mirror_type: MirrorType) -> MirrorColumn {
    MirrorColumn {
        name: Ident(name.into()),
        mirror_type,
        source: None,
    }
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "an index into a short list of timings for a printed report"
    )]
    let index = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[index]
}

/// Local-only: set SUPERHEAVY_ENGINE_BENCH_SF to run. It times queries through the worker
/// against the same SQL run by a bare DuckDB connection over the same cached files, so the
/// difference is the worker's own overhead. The store is a local directory, so the cold run
/// measures a local copy, not an S3 download.
#[tokio::test(flavor = "multi_thread")]
async fn lineitem_query_latency() {
    let Ok(sf) = std::env::var("SUPERHEAVY_ENGINE_BENCH_SF") else {
        return;
    };
    let runs: usize = std::env::var("SUPERHEAVY_ENGINE_BENCH_RUNS")
        .ok()
        .and_then(|r| r.parse().ok())
        .unwrap_or(50);
    let work = std::env::var("SUPERHEAVY_ENGINE_BENCH_DIR")
        .map_or_else(|_| std::env::temp_dir(), Into::into);
    let dir = tempfile::tempdir_in(work).unwrap();
    let root = dir.path().canonicalize().unwrap();
    let staged_dir = root.join("staged");
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(&format!(
        "SET threads = 4; INSTALL tpch; LOAD tpch; CALL dbgen(sf = {sf}); \
         COPY (SELECT CAST(l_orderkey AS DECIMAL(38,0)) AS L_ORDERKEY, \
           CAST(l_partkey AS DECIMAL(38,0)) AS L_PARTKEY, CAST(l_suppkey AS DECIMAL(38,0)) AS L_SUPPKEY, \
           CAST(l_linenumber AS DECIMAL(38,0)) AS L_LINENUMBER, CAST(l_quantity AS DECIMAL(12,2)) AS L_QUANTITY, \
           CAST(l_extendedprice AS DECIMAL(12,2)) AS L_EXTENDEDPRICE, CAST(l_discount AS DECIMAL(12,2)) AS L_DISCOUNT, \
           CAST(l_tax AS DECIMAL(12,2)) AS L_TAX, l_returnflag AS L_RETURNFLAG, l_linestatus AS L_LINESTATUS, \
           l_shipdate AS L_SHIPDATE, l_commitdate AS L_COMMITDATE, l_receiptdate AS L_RECEIPTDATE, \
           l_shipinstruct AS L_SHIPINSTRUCT, l_shipmode AS L_SHIPMODE, l_comment AS L_COMMENT FROM lineitem) \
         TO '{}' (FORMAT parquet, COMPRESSION snappy, FILE_SIZE_BYTES '16MB');",
        staged_dir.display()
    ))
    .unwrap();
    let total: i64 = db
        .query_row("SELECT count(*) FROM lineitem", [], |r| r.get(0))
        .unwrap();
    drop(db);

    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let mut files = Vec::new();
    let mut entries: Vec<_> = std::fs::read_dir(&staged_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for (i, local) in entries.iter().enumerate() {
        let path = ObjectPath(format!("staging/lineitem/{i}.parquet"));
        store
            .put(&path, std::fs::read(local).unwrap(), PutMode::Create)
            .await
            .unwrap();
        files.push(path);
    }
    std::fs::remove_dir_all(&staged_dir).unwrap();
    let decimal = |precision, scale| MirrorType::Decimal { precision, scale };
    let columns = vec![
        column("L_ORDERKEY", decimal(38, 0)),
        column("L_PARTKEY", decimal(38, 0)),
        column("L_SUPPKEY", decimal(38, 0)),
        column("L_LINENUMBER", decimal(38, 0)),
        column("L_QUANTITY", decimal(12, 2)),
        column("L_EXTENDEDPRICE", decimal(12, 2)),
        column("L_DISCOUNT", decimal(12, 2)),
        column("L_TAX", decimal(12, 2)),
        column("L_RETURNFLAG", MirrorType::String),
        column("L_LINESTATUS", MirrorType::String),
        column("L_SHIPDATE", MirrorType::Date),
        column("L_COMMITDATE", MirrorType::Date),
        column("L_RECEIPTDATE", MirrorType::Date),
        column("L_SHIPINSTRUCT", MirrorType::String),
        column("L_SHIPMODE", MirrorType::String),
        column("L_COMMENT", MirrorType::String),
    ];
    let copy = copy_of(&store, columns, u64::try_from(total).unwrap(), files).await;
    let layout = Layout {
        sort_by: vec![Ident("L_SHIPDATE".into()), Ident("L_ORDERKEY".into())],
        index_on: Vec::new(),
    };
    let dest = destination(&root.join("store"), "LINEITEM");
    let snapshot = write_snapshot(
        &store,
        &copy,
        &layout,
        &dest,
        &root,
        None,
        superheavy_mirror::Resources {
            threads: 4,
            memory_limit_bytes: 4 << 30,
        },
    )
    .await
    .unwrap();
    let catalog = FileCatalog::new(store.clone());
    let mut state = TableState::new(dest.table.clone(), SourceInstant(0));
    state.begin_copy(SourceInstant(0));
    state
        .open_copy(Sighting {
            at: copy.before_at,
            version: Some(copy.before.clone()),
            confirms: true,
        })
        .unwrap();
    state
        .commit(&copy, snapshot.mirror.clone(), snapshot.metadata.clone())
        .unwrap();
    catalog.commit(&state, None).await.unwrap();

    let worker = DuckDbEngine::open(
        FileCatalog::new(store.clone()),
        store.clone(),
        &Resources {
            local_dir: root.join("worker"),
            cache_bytes: 64 << 30,
            memory_limit_bytes: 4 << 30,
            threads: 4,
        },
    )
    .unwrap();
    let pin = [snapshot.mirror.clone()];
    let name = relation(&pin[0].table);
    let shapes = [
        (
            "point",
            "SELECT * FROM {t} WHERE L_ORDERKEY = 1000001 ORDER BY L_LINENUMBER",
        ),
        (
            "narrow range",
            "SELECT L_RETURNFLAG, sum(L_EXTENDEDPRICE) FROM {t} \
             WHERE L_SHIPDATE BETWEEN DATE '1995-03-01' AND DATE '1995-03-07' GROUP BY ALL",
        ),
        (
            "full scan",
            "SELECT L_RETURNFLAG, L_LINESTATUS, sum(L_QUANTITY), avg(L_DISCOUNT), count(*) \
             FROM {t} GROUP BY ALL ORDER BY ALL",
        ),
    ];
    let session = worker.session("UTC");
    let cold_started = Instant::now();
    let first: Vec<RecordBatch> = session
        .execute(&shapes[0].1.replace("{t}", &name), &pin)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let cold = cold_started.elapsed();
    let cached: Vec<String> = std::fs::read_dir(root.join("worker/files"))
        .unwrap()
        .map(|e| format!("'{}'", e.unwrap().path().display()))
        .collect();
    assert_eq!(cached.len(), snapshot.files.len());
    let bare = Connection::open_in_memory().unwrap();
    bare.execute_batch(&format!(
        "SET threads = 4; SET default_null_order = 'NULLS_LAST_ON_ASC_FIRST_ON_DESC'; \
         CREATE VIEW {name} AS SELECT * FROM read_parquet([{}]);",
        cached.join(", ")
    ))
    .unwrap();
    println!(
        "lineitem sf={sf}: {total} rows in {} data files; cold point query {:.1} ms ({} rows)",
        snapshot.files.len(),
        cold.as_secs_f64() * 1e3,
        rows(&first)
    );
    for (label, shape) in shapes {
        let sql = shape.replace("{t}", &name);
        let mut through_worker = Vec::with_capacity(runs);
        let mut through_bare = Vec::with_capacity(runs);
        let mut errors = 0;
        let mut expected = None;
        for _ in 0..runs {
            let started = Instant::now();
            let got = session.execute(&sql, &pin).await;
            let got: Vec<RecordBatch> = match got {
                Ok(stream) => stream.try_collect().await.unwrap(),
                Err(_) => {
                    errors += 1;
                    continue;
                }
            };
            through_worker.push(started.elapsed());
            let started = Instant::now();
            let want: Vec<RecordBatch> = bare
                .prepare(&sql)
                .unwrap()
                .query_arrow([])
                .unwrap()
                .collect();
            through_bare.push(started.elapsed());
            assert_eq!(rows(&got), rows(&want), "{label}");
            assert!(rows(&got) > 0, "{label} returned no rows");
            if let Some(expected) = &expected {
                assert_eq!(*expected, got, "{label} changed between runs");
            } else {
                expected = Some(got);
            }
        }
        through_worker.sort();
        through_bare.sort();
        println!(
            "{label}: worker p50 {:.2} ms p95 {:.2} ms (min {:.2} max {:.2}); bare DuckDB p50 {:.2} ms p95 {:.2} ms; {runs} runs each, interleaved, {errors} errors",
            percentile(&through_worker, 0.5).as_secs_f64() * 1e3,
            percentile(&through_worker, 0.95).as_secs_f64() * 1e3,
            through_worker[0].as_secs_f64() * 1e3,
            through_worker[through_worker.len() - 1].as_secs_f64() * 1e3,
            percentile(&through_bare, 0.5).as_secs_f64() * 1e3,
            percentile(&through_bare, 0.95).as_secs_f64() * 1e3,
        );
        assert_eq!(errors, 0);
    }
}
