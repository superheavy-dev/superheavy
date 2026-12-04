mod common;

use std::time::Instant;

use common::*;
use duckdb::Connection;
use superheavy_core::{Ident, MirrorColumn, MirrorType, ObjectPath, ObjectStore, PutMode};
use superheavy_mirror::{Layout, Resources, write_snapshot};
use superheavy_store::DirectoryStore;

fn column(name: &str, mirror_type: MirrorType) -> MirrorColumn {
    MirrorColumn {
        name: Ident(name.into()),
        mirror_type,
        source: None,
    }
}

/// Measures the rewrite of TPC-H lineitem at the scale factor in
/// `SUPERHEAVY_MIRROR_BENCH_SF`, staged as the source stages it: 16 MB Snappy files with
/// integer keys as `DECIMAL(38,0)`. Skipped unless the variable is set.
#[tokio::test(flavor = "multi_thread")]
async fn lineitem_rewrite_throughput() {
    let Ok(sf) = std::env::var("SUPERHEAVY_MIRROR_BENCH_SF") else {
        return;
    };
    let work = std::env::var("SUPERHEAVY_MIRROR_BENCH_DIR")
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
    let rows: i64 = db
        .query_row("SELECT count(*) FROM lineitem", [], |r| r.get(0))
        .unwrap();
    drop(db);

    let store = DirectoryStore::open(&root.join("store")).unwrap();
    let mut files = Vec::new();
    let mut staged_bytes = 0;
    let mut entries: Vec<_> = std::fs::read_dir(&staged_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for (i, local) in entries.iter().enumerate() {
        let bytes = std::fs::read(local).unwrap();
        staged_bytes += bytes.len();
        let path = ObjectPath(format!("staging/lineitem/{i}.parquet"));
        store.put(&path, bytes, PutMode::Create).await.unwrap();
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
    let copy = copy_of(&store, columns, u64::try_from(rows).unwrap(), files).await;
    let layout = Layout {
        sort_by: vec![Ident("L_SHIPDATE".into()), Ident("L_ORDERKEY".into())],
        index_on: Vec::new(),
    };
    let dest = destination(&root.join("store"), "LINEITEM");
    let resources = Resources {
        threads: 4,
        memory_limit_bytes: 4 << 30,
    };
    println!("rewrite starts");
    let started = Instant::now();
    let snapshot = write_snapshot(&store, &copy, &layout, &dest, &root, None, resources)
        .await
        .unwrap();
    let seconds = started.elapsed().as_secs_f64();
    let written: u64 = snapshot.files.iter().map(|f| f.rows).sum();
    assert_eq!(written, copy.rows);
    for pair in snapshot.files.windows(2) {
        let shipdate = |f: &superheavy_mirror::DataFile, upper: bool| {
            let stats = &f.columns[10];
            let bound = if upper { &stats.upper } else { &stats.lower };
            i32::from_le_bytes(bound.as_deref().unwrap().try_into().unwrap())
        };
        assert!(shipdate(&pair[0], true) <= shipdate(&pair[1], false));
    }
    let out_bytes: u64 = snapshot.files.iter().map(|f| f.bytes).sum();
    #[allow(
        clippy::cast_precision_loss,
        reason = "throughput figures for a printed report"
    )]
    let (rows, staged_mb, out_mb) = (
        rows as f64,
        staged_bytes as f64 / 1e6,
        out_bytes as f64 / 1e6,
    );
    println!(
        "lineitem sf={sf}: {rows} rows, {} staged files ({staged_mb:.0} MB) -> {} data files ({out_mb:.0} MB) in {seconds:.1} s: {:.0} rows/s, {:.1} staged MB/s",
        copy.files.len(),
        snapshot.files.len(),
        rows / seconds,
        staged_mb / seconds,
    );
    for file in &snapshot.files {
        store.delete(&file.path).await.unwrap();
    }
    for path in &copy.files {
        store.delete(path).await.unwrap();
    }
}
