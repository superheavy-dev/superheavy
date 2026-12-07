mod cache;
mod objects;
mod snapshot;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::RecordBatch;
use futures_util::future::try_join_all;
use futures_util::stream::{self, Iter};
use superheavy_core::{
    Catalog, CatalogError, Engine, IcebergLocation, MirrorTable, ObjectPath, ObjectStore,
    SnapshotId, StoreError, TableRef,
};

use cache::FileCache;
use objects::ObjectCache;
use snapshot::Resolved;

const RESOLVED_CAPACITY: usize = 4096;
const CATALOG_TIMEOUT: Duration = Duration::from_secs(30);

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
    #[error("{table:?} is copied at {committed:?}, not at the pinned {pinned:?}")]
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
    #[error("reading {path:?} from object storage did not finish within {after:?}")]
    GetTimedOut { path: ObjectPath, after: Duration },
    #[error("loading {table:?} from the catalog did not finish within {after:?}")]
    CatalogTimedOut { table: TableRef, after: Duration },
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
    /// Another worker, in this process or another, holds the local directory.
    #[error("{0} is used by another Superheavy process; give each process its own work_dir")]
    InUse(PathBuf),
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
    objects: ObjectCache,
    resolved: Mutex<HashMap<(MirrorTable, ObjectPath), Arc<Resolved>>>,
    _lock: std::fs::File,
}

impl<C: Catalog + Sync, S: ObjectStore + Sync> DuckDbEngine<C, S> {
    /// Opens a worker that finds each table's files through `catalog` and reads them from
    /// `store`. Complete files cached below `resources.local_dir` by an earlier worker are
    /// reused; anything else there is removed. The worker holds an exclusive lock on the
    /// directory until it is dropped, so a second worker on the same directory is refused with
    /// [`Error::InUse`] instead of removing the first one's files.
    pub fn open(catalog: C, store: S, resources: &Resources) -> Result<Self, Error> {
        std::fs::create_dir_all(&resources.local_dir)?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(resources.local_dir.join("lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(Error::InUse(resources.local_dir.clone()));
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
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
            objects: ObjectCache::default(),
            resolved: Mutex::new(HashMap::new()),
            _lock: lock,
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
        let copy = tokio::time::timeout(CATALOG_TIMEOUT, self.catalog.load(&pin.table))
            .await
            .map_err(|_| Error::CatalogTimedOut {
                table: pin.table.clone(),
                after: CATALOG_TIMEOUT,
            })??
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
        let resolved = Arc::new(snapshot::resolve(&self.store, &self.objects, &key.1, pin).await?);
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

    async fn execute(&self, sql: &str, pins: &[MirrorTable]) -> Result<Self::Batches, Error> {
        let engine = self.engine;
        let mut tables = HashSet::new();
        if let Some(pin) = pins.iter().find(|pin| !tables.insert(&pin.table)) {
            return Err(Error::PinnedTwice(pin.table.clone()));
        }
        let read = try_join_all(pins.iter().map(|pin| async move {
            let resolved = engine.resolve(pin).await?;
            let local = try_join_all(
                resolved
                    .files
                    .iter()
                    .map(|f| engine.cache.fetch(&engine.store, &f.path, f.bytes)),
            )
            .await?;
            let view = resolved.view(&relation(&pin.table), local.iter().map(cache::Lease::path));
            Ok::<_, Error>((view, local))
        }))
        .await?;
        let (views, leases): (Vec<String>, Vec<Vec<cache::Lease>>) = read.into_iter().unzip();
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
            binds_only_pinned_scans(&connection, &sql)?;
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

const PURE_TABLE_FUNCTIONS: [&str; 3] = ["unnest", "range", "generate_series"];

// DuckDB: these scalar functions read or write the process's settings, variables or log, or
// parse and bind SQL text that neither the parsed statement nor its plan shows.
const PROCESS_FUNCTIONS: [&str; 6] = [
    "current_setting",
    "getvariable",
    "json_serialize_plan",
    "json_serialize_sql",
    "json_deserialize_sql",
    "write_log",
];

// DuckDB: a SELECT can call table functions that read any file or setting the process can
// reach, so the parsed statement may name only the pinned relations, the CTEs in scope and
// [`PURE_TABLE_FUNCTIONS`]. A CTE body sees the CTEs before it; a recursive CTE sees itself
// only after its anchor. A non-recursive CTE or an anchor that names itself reads the catalog
// object of that name.
fn reads_only(
    node: &serde_json::Value,
    relations: &HashSet<String>,
    ctes: &HashSet<String>,
) -> Result<(), Error> {
    match node {
        serde_json::Value::Object(fields) => {
            match fields.get("type").and_then(serde_json::Value::as_str) {
                Some("TABLE_FUNCTION") => {
                    let function = &node["function"];
                    let name = function["function_name"]
                        .as_str()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    let qualified = function["schema"] != "" || function["catalog"] != "";
                    if qualified || !PURE_TABLE_FUNCTIONS.contains(&name.as_str()) {
                        return Err(Error::Unpinned(format!(
                            "table function {}",
                            function["function_name"]
                        )));
                    }
                }
                Some("FUNCTION") => {
                    let name = node["function_name"]
                        .as_str()
                        .unwrap_or_default()
                        .to_ascii_lowercase();
                    if PROCESS_FUNCTIONS.contains(&name.as_str()) {
                        return Err(Error::Unpinned(format!("function {name}")));
                    }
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
            let scope = with_ctes(fields, relations, ctes)?;
            let scope = scope.as_ref().unwrap_or(ctes);
            fields
                .iter()
                .filter(|(key, _)| key.as_str() != "cte_map")
                .try_for_each(|(_, v)| reads_only(v, relations, scope))
        }
        serde_json::Value::Array(items) => items
            .iter()
            .try_for_each(|v| reads_only(v, relations, ctes)),
        _ => Ok(()),
    }
}

// DuckDB: moves the WITH clause of a recursive CTE's body onto the recursive node and binds it
// before both terms.
fn with_ctes(
    node: &serde_json::Map<String, serde_json::Value>,
    relations: &HashSet<String>,
    ctes: &HashSet<String>,
) -> Result<Option<HashSet<String>>, Error> {
    let Some(map) = node.get("cte_map").and_then(|m| m["map"].as_array()) else {
        return Ok(None);
    };
    let mut scope = ctes.clone();
    for entry in map {
        let name = entry["key"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let query = &entry["value"]["query_node"];
        match query.as_object() {
            Some(recursive) if query["type"] == "RECURSIVE_CTE_NODE" => {
                let local = with_ctes(recursive, relations, &scope)?;
                let mut local = local.unwrap_or_else(|| scope.clone());
                reads_only(&recursive["left"], relations, &local)?;
                local.insert(name.clone());
                recursive
                    .iter()
                    .filter(|(key, _)| !matches!(key.as_str(), "left" | "cte_map"))
                    .try_for_each(|(_, v)| reads_only(v, relations, &local))?;
            }
            _ => reads_only(query, relations, &scope)?,
        }
        scope.insert(name);
    }
    Ok(Some(scope))
}

// DuckDB: a name the parsed statement shows as a CTE can still bind to a catalog view or a
// replacement scan of a file, and a catalog macro expands into catalog scans, so the plan
// DuckDB binds is checked as well. Its scans may be the `read_parquet` of the pinned views and
// [`PURE_TABLE_FUNCTIONS`]; a file named in the FROM clause binds to `parquet_scan` or another
// reader and is refused. A table function whose arguments read a column shows no function name
// in the plan, so only [`reads_only`] refuses it.
fn binds_only_pinned_scans(connection: &duckdb::Connection, sql: &str) -> Result<(), Error> {
    let plan: String =
        connection.query_row(&format!("EXPLAIN (FORMAT JSON) {sql}"), [], |row| {
            row.get(1)
        })?;
    let plan: serde_json::Value =
        serde_json::from_str(&plan).map_err(|e| Error::Unpinned(format!("a plan: {e}")))?;
    scans_only(&plan)
}

fn scans_only(node: &serde_json::Value) -> Result<(), Error> {
    match node {
        serde_json::Value::Object(fields) => {
            let info = &node["extra_info"];
            if let Some(table) = info.get("Table") {
                return Err(Error::Unpinned(format!("table {table}")));
            }
            if let Some(function) = info.get("Function") {
                let name = function.as_str().unwrap_or_default().to_ascii_lowercase();
                if name != "read_parquet" && !PURE_TABLE_FUNCTIONS.contains(&name.as_str()) {
                    return Err(Error::Unpinned(format!("table function {name}")));
                }
            }
            fields.get("children").map_or(Ok(()), scans_only)
        }
        serde_json::Value::Array(items) => items.iter().try_for_each(scans_only),
        _ => Ok(()),
    }
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bound_plan_admits_only_pinned_parquet_and_pure_functions() {
        let dir = tempfile::tempdir().unwrap();
        let file = literal(&dir.path().join("t.parquet").to_string_lossy());
        let db = duckdb::Connection::open_in_memory().unwrap();
        db.execute_batch(&format!(
            "COPY (SELECT 1 AS x) TO {file}; CREATE TEMP VIEW mirror_t AS SELECT * FROM read_parquet([{file}]);"
        ))
        .unwrap();
        for sql in [
            "SELECT * FROM mirror_t".to_owned(),
            "SELECT * FROM mirror_t, range(2), unnest([1]), generate_series(1, 2)".to_owned(),
            "WITH RECURSIVE r AS (SELECT 1 x UNION ALL SELECT x + 1 FROM r WHERE x < 3) SELECT * FROM r".to_owned(),
        ] {
            binds_only_pinned_scans(&db, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for sql in [
            format!("SELECT * FROM {file}"),
            "SELECT * FROM duckdb_views".to_owned(),
            "SELECT * FROM sqlite_master".to_owned(),
            "SELECT pg_get_viewdef(1)".to_owned(),
        ] {
            assert!(
                matches!(binds_only_pinned_scans(&db, &sql), Err(Error::Unpinned(_))),
                "{sql}"
            );
        }
    }
}
