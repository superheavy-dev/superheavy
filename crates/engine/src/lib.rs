mod cache;
mod snapshot;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use futures_util::future::try_join_all;
use futures_util::stream::{self, Iter};
use superheavy_core::{
    Catalog, CatalogError, Engine, IcebergLocation, MirrorTable, ObjectPath, ObjectStore,
    SnapshotId, StoreError, TableRef,
};

use cache::FileCache;
use snapshot::Resolved;

const RESOLVED_CAPACITY: usize = 4096;

/// What a worker may use of its machine.
#[derive(Clone, Debug)]
pub struct Resources {
    /// A local directory, on NVMe where the machine has it, for cached data files and DuckDB's
    /// spill files. The worker owns everything below it.
    pub local_dir: PathBuf,
    /// The most bytes of cached data files kept once no running query reads them.
    pub cache_bytes: u64,
    pub memory_limit_bytes: u64,
    pub threads: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0:?} has no committed copy")]
    NotMirrored(TableRef),
    #[error("{table:?} is mirrored at {committed:?}, not at the pinned {pinned:?}")]
    Relocated {
        table: TableRef,
        committed: IcebergLocation,
        pinned: IcebergLocation,
    },
    #[error("snapshot {snapshot:?} of {table:?} is not in the table's metadata")]
    SnapshotNotFound {
        table: TableRef,
        snapshot: SnapshotId,
    },
    /// DuckDB's parser found something other than exactly one SELECT statement.
    #[error("the query is not exactly one SELECT statement: {0}")]
    NotOneSelect(String),
    /// The query reads something other than its pinned tables and its own CTEs.
    #[error("the query reads {0}, which no pin names")]
    Unpinned(String),
    #[error("{0:?} is pinned more than once")]
    PinnedTwice(TableRef),
    #[error("{path:?}: {message}")]
    Metadata { path: ObjectPath, message: String },
    #[error("data file {path:?} holds {found} bytes, but its manifest says {expected}")]
    FileSize {
        path: ObjectPath,
        expected: u64,
        found: u64,
    },
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    DuckDb(#[from] duckdb::Error),
    #[error(transparent)]
    Avro(#[from] Box<apache_avro::Error>),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// The name a query uses to read `table`: an unquoted DuckDB identifier, the same for every
/// snapshot of the table and different for every other table.
pub fn relation(table: &TableRef) -> String {
    format!("mirror_{}", table.key())
}

/// A query worker: an embedded DuckDB database that reads the mirror's Parquet files through a
/// cache on local disk.
pub struct DuckDbEngine<C, S> {
    catalog: C,
    store: S,
    db: Mutex<duckdb::Connection>,
    cache: Arc<FileCache>,
    resolved: Mutex<HashMap<(MirrorTable, ObjectPath), Arc<Resolved>>>,
}

impl<C: Catalog + Sync, S: ObjectStore + Sync> DuckDbEngine<C, S> {
    /// Opens a worker that finds each table's files through `catalog` and reads them from
    /// `store`. Complete files cached below `resources.local_dir` by an earlier worker are
    /// reused; anything else there is removed.
    pub fn open(catalog: C, store: S, resources: &Resources) -> Result<Self, Error> {
        let cache = FileCache::open(resources.local_dir.join("files"), resources.cache_bytes)?;
        let spill = resources.local_dir.join("spill");
        std::fs::create_dir_all(&spill)?;
        let db = duckdb::Connection::open_in_memory()?;
        db.execute_batch(&format!(
            "SET threads = {}; SET memory_limit = '{}KiB'; SET temp_directory = {}; \
             SET default_null_order = 'NULLS_LAST_ON_ASC_FIRST_ON_DESC'; \
             SET autoinstall_known_extensions = false; SET autoload_known_extensions = false;",
            resources.threads.max(1),
            (resources.memory_limit_bytes / 1024).max(1),
            literal(&spill.to_string_lossy()),
        ))?;
        Ok(Self {
            catalog,
            store,
            db: Mutex::new(db),
            cache,
            resolved: Mutex::new(HashMap::new()),
        })
    }

    /// A session whose queries see `time_zone`, an IANA zone name such as
    /// `America/Los_Angeles`, as DuckDB's `TimeZone`.
    pub fn session(&self, time_zone: &str) -> Session<'_, C, S> {
        Session {
            engine: self,
            time_zone: time_zone.to_owned(),
        }
    }

    async fn resolve(&self, pin: &MirrorTable) -> Result<Arc<Resolved>, Error> {
        let copy = self
            .catalog
            .load(&pin.table)
            .await?
            .and_then(|(state, _)| state.copy)
            .ok_or_else(|| Error::NotMirrored(pin.table.clone()))?;
        if copy.mirror.iceberg != pin.iceberg {
            return Err(Error::Relocated {
                table: pin.table.clone(),
                committed: copy.mirror.iceberg,
                pinned: pin.iceberg.clone(),
            });
        }
        let key = (pin.clone(), copy.metadata);
        if let Some(resolved) = self.resolved.lock().expect("not poisoned").get(&key) {
            return Ok(resolved.clone());
        }
        let resolved = Arc::new(snapshot::resolve(&self.store, &key.1, pin).await?);
        let mut memo = self.resolved.lock().expect("not poisoned");
        if memo.len() >= RESOLVED_CAPACITY {
            memo.clear();
        }
        memo.insert(key, resolved.clone());
        Ok(resolved)
    }
}

pub struct Session<'a, C, S> {
    engine: &'a DuckDbEngine<C, S>,
    time_zone: String,
}

impl<C: Catalog + Sync, S: ObjectStore + Sync> Engine for Session<'_, C, S> {
    type Error = Error;
    type Batches = Iter<std::vec::IntoIter<Result<RecordBatch, Error>>>;

    /// Each table in `pins` is read as [`relation`] names it. The query runs on its own DuckDB
    /// connection, so the views and the time zone it sets are seen by no other query.
    async fn execute(&self, sql: &str, pins: &[MirrorTable]) -> Result<Self::Batches, Error> {
        let engine = self.engine;
        let mut tables = HashSet::new();
        let mut views = Vec::with_capacity(pins.len());
        let mut leases = Vec::new();
        for pin in pins {
            if !tables.insert(&pin.table) {
                return Err(Error::PinnedTwice(pin.table.clone()));
            }
            let resolved = engine.resolve(pin).await?;
            let local = try_join_all(
                resolved
                    .files
                    .iter()
                    .map(|f| engine.cache.fetch(&engine.store, &f.path, f.bytes)),
            )
            .await?;
            views.push(resolved.view(&relation(&pin.table), local.iter().map(cache::Lease::path)));
            leases.extend(local);
        }
        let connection = engine.db.lock().expect("not poisoned").try_clone()?;
        let setup = format!(
            "SET SESSION TimeZone = {}; {}",
            literal(&self.time_zone),
            views.join(" ")
        );
        let sql = sql.to_owned();
        let relations: HashSet<String> = pins.iter().map(|p| relation(&p.table)).collect();
        let batches = tokio::task::spawn_blocking(move || -> Result<Vec<RecordBatch>, Error> {
            one_select(&connection, &sql, &relations)?;
            connection.execute_batch(&setup)?;
            let mut statement = connection.prepare(&sql)?;
            let batches = statement.query_arrow([])?.collect();
            drop(leases);
            Ok(batches)
        })
        .await
        .map_err(std::io::Error::other)??;
        Ok(stream::iter(
            batches.into_iter().map(Ok).collect::<Vec<_>>(),
        ))
    }
}

fn one_select(
    connection: &duckdb::Connection,
    sql: &str,
    relations: &HashSet<String>,
) -> Result<(), Error> {
    let parsed: String =
        connection.query_row("SELECT json_serialize_sql(?::VARCHAR)", [sql], |row| {
            row.get(0)
        })?;
    let parsed: serde_json::Value =
        serde_json::from_str(&parsed).map_err(|e| Error::NotOneSelect(e.to_string()))?;
    match parsed["statements"].as_array() {
        Some(statements) if parsed["error"] == false && statements.len() == 1 => {
            reads_only(&statements[0], relations, &HashSet::new())
        }
        _ => Err(Error::NotOneSelect(
            parsed["error_message"]
                .as_str()
                .unwrap_or("more than one statement")
                .to_owned(),
        )),
    }
}

/// DuckDB: a SELECT can call table functions that read any file or setting the process can
/// reach, so the parsed statement may name only the pinned relations and the CTEs in scope. A
/// CTE body sees the CTEs before it, and itself only when recursive; a non-recursive CTE that
/// names itself reads the catalog object of that name.
fn reads_only(
    node: &serde_json::Value,
    relations: &HashSet<String>,
    ctes: &HashSet<String>,
) -> Result<(), Error> {
    match node {
        serde_json::Value::Object(fields) => {
            match fields.get("type").and_then(serde_json::Value::as_str) {
                Some("TABLE_FUNCTION") => {
                    return Err(Error::Unpinned(format!(
                        "table function {}",
                        node["function"]["function_name"]
                    )));
                }
                Some("BASE_TABLE") => {
                    let name = node["table_name"]
                        .as_str()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    let qualified = node["schema_name"] != "" || node["catalog_name"] != "";
                    if qualified || !(relations.contains(&name) || ctes.contains(&name)) {
                        return Err(Error::Unpinned(format!("table {}", node["qualified_name"])));
                    }
                }
                _ => {}
            }
            let Some(map) = fields.get("cte_map").and_then(|m| m["map"].as_array()) else {
                return fields
                    .values()
                    .try_for_each(|v| reads_only(v, relations, ctes));
            };
            let mut scope = ctes.clone();
            for entry in map {
                let name = entry["key"]
                    .as_str()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                let query = &entry["value"]["query_node"];
                if query["type"] == "RECURSIVE_CTE_NODE" {
                    scope.insert(name);
                    reads_only(query, relations, &scope)?;
                } else {
                    reads_only(query, relations, &scope)?;
                    scope.insert(name);
                }
            }
            fields
                .iter()
                .filter(|(key, _)| key.as_str() != "cte_map")
                .try_for_each(|(_, v)| reads_only(v, relations, &scope))
        }
        serde_json::Value::Array(items) => items
            .iter()
            .try_for_each(|v| reads_only(v, relations, ctes)),
        _ => Ok(()),
    }
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}
