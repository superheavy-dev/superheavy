//! Superheavy's router. For each Snowflake statement it decides whether the mirror may answer
//! it and, when it may, answers it in Snowflake's result format; every other statement goes to
//! Snowflake with the reason it could not be served.
//!
//! A statement is served only when all of these hold, in this order, and no cache of answers is
//! consulted before they do:
//!
//! 1. The session's parameters are ones the mirror answers under, and the parameters the
//!    statement depends on are known.
//! 2. The translator binds every name to a mirrored table, records a complete column set, and
//!    every construct it uses is on the allowlist.
//! 3. Each table's policy state is current and leaves the table servable; the statement never
//!    reads a column a masking or projection policy reaches. A table under a row access policy
//!    is read only from the copy of the session's class K, which Snowflake reports for the
//!    session's own token. The policy and copy states come from reads of the store that began
//!    less than [`Config::state_ttl`] before, and a statement whose routing overlapped a GRANT,
//!    REVOKE or role change that passed through this router goes to Snowflake.
//! 4. Every table has a copy equal to Snowflake at one common instant, later than any write to
//!    it this router saw, and no older than any table's freshness tolerance.
//! 5. Snowflake accepts the statement as describe-only on the session's own token, in the
//!    names the session resolved, with the result types the translator expects.
//!
//! The engine's answer is then served only when it ran without error, an outermost LIMIT did
//! not stop it, and it encodes exactly in Snowflake's types.

mod app;
mod cache;
mod instant;
mod mirror;
mod params;
mod reply;
mod statement;
mod states;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arrow_array::RecordBatch;
use base64::Engine as _;
use serde_json::Value as Json;
use superheavy_core::policy::{Classification, PolicyState, PolicyStates, ReadPolicies};
use superheavy_core::{
    Catalog as _, CommittedCopy, FileCatalog, Ident, MirrorTable, ObjectStore, Reading, SnapshotId,
    SourceId, SourceInstant, TableRef,
};
use superheavy_snowflake::{
    ClassKey, CurrentRole, RowType, arrow_rowset, class_table, json_rowset,
};
use superheavy_translate::{
    Allowlist, ColumnSet, LIMIT_THROUGH_TIES, OutputColumn, Servable, SqlType, text_not_iso,
    translate,
};

use crate::cache::{Bounded, Key};
use crate::instant::{Pinned, common_instant};
use crate::mirror::{Names, View};
use crate::reply::{Described, Encoded, Names as ReplyNames};
use crate::states::Recent;

pub use crate::app::{Answer, AppSession, Relation};
pub use crate::statement::{Written, written};

/// The shortest freshness tolerance a table may have. A tolerance at or below one poll
/// interval would send every query live while each poll is in flight.
pub const MIN_TOLERANCE: Duration = Duration::from_secs(60);

/// The freshness tolerance of a table the configuration does not name.
pub const DEFAULT_TOLERANCE: Duration = Duration::from_secs(300);

const AUTHORIZATION_TTL: Duration = Duration::from_secs(5);

/// How long a table's policy state and copy state read from the store are reused by default. A
/// policy change the poller records, such as a changed row access policy body, is then
/// withdrawn within the same bound as a privilege revoked outside the front door.
pub const STATE_TTL: Duration = AUTHORIZATION_TTL;

const METADATA_TTL: Duration = Duration::from_secs(60);

const SESSION_PARAMETERS_TTL: Duration = Duration::from_secs(60);

const RESULT_CACHE_BYTES: usize = 256 << 20;
const RESULT_CACHE_ENTRIES: usize = 4096;
const METADATA_CACHE_BYTES: usize = 32 << 20;
const METADATA_CACHE_ENTRIES: usize = 4096;
const SMALL_CACHE_ENTRIES: usize = 16_384;

#[derive(Clone, Debug)]
pub struct Config {
    /// The source whose mirrored tables this router serves.
    pub source: SourceId,
    /// The tolerance of every table `tolerances` does not name.
    pub tolerance: Duration,
    /// Tolerances by table, keyed by the table's `DATABASE.SCHEMA.TABLE` path as Snowflake
    /// resolves it.
    pub tolerances: BTreeMap<String, Duration>,
    /// How long a table's policy state and copy state read from the store serve statements;
    /// zero reads both again for every statement.
    pub state_ttl: Duration,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    pub fn new(source: SourceId) -> Self {
        Self {
            source,
            tolerance: DEFAULT_TOLERANCE,
            tolerances: BTreeMap::new(),
            state_ttl: STATE_TTL,
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let short = std::iter::once(("the default", &self.tolerance))
            .chain(self.tolerances.iter().map(|(t, d)| (t.as_str(), d)))
            .find(|(_, d)| **d < MIN_TOLERANCE);
        match short {
            Some((table, d)) => Err(ConfigError(format!(
                "the freshness tolerance of {table} is {}s; it must be at least {}s",
                d.as_secs_f64(),
                MIN_TOLERANCE.as_secs()
            ))),
            None => Ok(()),
        }
    }

    fn longest_tolerance(&self) -> i64 {
        let longest = self
            .tolerances
            .values()
            .fold(self.tolerance, |a, b| a.max(*b));
        i64::try_from(longest.as_nanos()).unwrap_or(i64::MAX)
    }

    fn tolerance(&self, table: &TableRef) -> Duration {
        self.tolerances
            .get(&display(table))
            .copied()
            .unwrap_or(self.tolerance)
    }
}

/// The result format a driver reads, which Snowflake chooses per session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize)]
pub enum Format {
    Json,
    Arrow,
}

impl Format {
    /// The format named by a query response's `queryResultFormat`.
    pub fn from_wire(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "json" => Some(Self::Json),
            "arrow" => Some(Self::Arrow),
            _ => None,
        }
    }

    fn wire(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Arrow => "arrow",
        }
    }
}

/// The session a statement runs in, as Snowflake last reported it.
#[derive(Clone, Copy, Debug)]
pub struct Context<'a> {
    pub session: &'a str,
    pub user: Option<&'a str>,
    pub role: Option<&'a str>,
    /// The session's secondary roles in a form that differs for every setting.
    pub secondary_roles: &'a str,
    pub warehouse: Option<&'a str>,
    pub database: Option<&'a str>,
    pub schema: Option<&'a str>,
    pub parameters: &'a BTreeMap<String, Json>,
    /// The result format Snowflake last answered this session in, if known.
    pub format: Option<Format>,
}

/// Snowflake, reached on the session's own token.
pub trait Upstream: Sync {
    /// Sends `sql` as a describe-only request and returns Snowflake's answer, or `None` when
    /// none arrived. Describe-only runs nothing and leaves the session's query history alone.
    fn describe(&self, sql: &str) -> impl Future<Output = Option<Json>> + Send;

    /// Runs `sql` in the session and returns Snowflake's answer, or `None` when none arrived.
    fn run(&self, sql: &str) -> impl Future<Output = Option<Json>> + Send;
}

/// A query engine over the mirror's copies.
pub trait Worker: Sync {
    /// The name a statement reads `table`'s pinned copy under.
    fn relation(&self, table: &TableRef) -> String;

    /// Runs `sql` in `time_zone`, reading each table in `pins` at its pinned snapshot, and
    /// returns the whole result or why it failed.
    fn run(
        &self,
        time_zone: &str,
        sql: &str,
        pins: &[MirrorTable],
    ) -> impl Future<Output = Result<Vec<RecordBatch>, String>> + Send;
}

/// Bounds on the source's clock now.
pub trait SourceClock: Sync {
    /// An upper bound; `None` when no bound is known yet, and nothing is served then.
    fn now(&self) -> Option<SourceInstant>;

    /// A lower bound; `None` when none is known, and nothing that reads the source's clock is
    /// served then.
    fn earliest(&self) -> Option<SourceInstant> {
        None
    }
}

/// What the router did with a statement.
#[derive(Debug)]
pub struct Decision {
    pub route: Route,
    /// The router ran a statement of its own in the session, such as the role probe, so the
    /// session's query history holds a query its user did not run.
    pub ran: bool,
}

#[derive(Debug)]
pub enum Route {
    Mirror(Served),
    /// The statement goes to Snowflake, for this reason.
    Live(String),
}

/// A statement answered from the mirror.
#[derive(Debug)]
pub struct Served {
    /// The whole query response, in Snowflake's shape.
    pub body: Vec<u8>,
    pub query_id: String,
    pub cached: bool,
    /// How far the answer is behind Snowflake now; `None` for a statement that reads no table.
    pub staleness: Option<Duration>,
    /// Every copy the answer read.
    pub snapshots: Vec<(TableRef, SnapshotId)>,
    /// The class key of every row access table read, as JSON.
    pub class_keys: Vec<String>,
}

/// The identity a metadata-cache entry is kept under.
#[derive(Clone, Copy, Debug)]
pub struct MetadataKey(Key);

pub struct Router<S, W, C> {
    catalog: FileCatalog<S>,
    worker: W,
    clock: C,
    config: Config,
    allowlist: Allowlist,
    translator: String,
    view: RwLock<Arc<View>>,
    fingerprints: Mutex<HashMap<TableRef, String>>,
    results: Bounded<Encoded>,
    authorized: Bounded<Described>,
    classes: Bounded<ClassKey>,
    parameters: Bounded<BTreeMap<String, String>>,
    metadata: Bounded<Vec<u8>>,
    policy_states: Recent<TableRef, Arc<PolicyState>>,
    readings: Recent<TableRef, Arc<Reading>>,
    writes: Mutex<Writes>,
    epoch: AtomicU64,
}

#[derive(Default)]
struct Writes {
    names: HashMap<String, SourceInstant>,
    any: Option<SourceInstant>,
    unplaced: Unplaced,
}

#[derive(Default)]
struct Unplaced {
    any: bool,
    names: BTreeSet<String>,
}

impl Writes {
    fn record(&mut self, at: SourceInstant, any: bool, names: &BTreeSet<String>, oldest: i64) {
        if any {
            self.any = self.any.max(Some(at));
        }
        self.names.retain(|_, w| w.0 >= oldest);
        for name in names {
            let previous = self.names.entry(name.clone()).or_insert(at);
            *previous = (*previous).max(at);
        }
    }

    fn place(&mut self, now: Option<SourceInstant>, tolerance: i64) {
        if !self.unplaced.any && self.unplaced.names.is_empty() {
            return;
        }
        let Some(at) = now else {
            return;
        };
        let unplaced = std::mem::take(&mut self.unplaced);
        self.record(
            at,
            unplaced.any,
            &unplaced.names,
            at.0.saturating_sub(tolerance),
        );
    }
}

#[derive(Clone, Copy)]
struct RoleTests<'a> {
    roles: &'a BTreeSet<String>,
    tests_current_role: bool,
    database_roles: &'a BTreeSet<String>,
    database: Option<&'a Ident>,
}

struct Table {
    table: TableRef,
    policies: ReadPolicies,
    served: TableRef,
    reading: Arc<Reading>,
    copy: superheavy_core::CommittedCopy,
    class_key: Option<ClassKey>,
    policies_from: SourceInstant,
    policies_until: SourceInstant,
}

impl<S: ObjectStore + Sync, W: Worker, C: SourceClock> Router<S, W, C> {
    pub fn new(
        store: S,
        worker: W,
        clock: C,
        config: Config,
        allowlist: Allowlist,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let translator = cache::Key::of(
            &allowlist
                .entries()
                .map(|(c, cases)| (c.0.as_str(), cases))
                .collect::<Vec<_>>(),
        );
        Ok(Self {
            policy_states: Recent::new(config.state_ttl, SMALL_CACHE_ENTRIES),
            readings: Recent::new(config.state_ttl, SMALL_CACHE_ENTRIES),
            catalog: FileCatalog::new(store),
            worker,
            clock,
            config,
            allowlist,
            translator: format!("{}:{translator:?}", env!("CARGO_PKG_VERSION")),
            view: RwLock::new(Arc::new(View::default())),
            fingerprints: Mutex::new(HashMap::new()),
            results: Bounded::new(RESULT_CACHE_ENTRIES, RESULT_CACHE_BYTES, None),
            authorized: Bounded::new(SMALL_CACHE_ENTRIES, usize::MAX, Some(AUTHORIZATION_TTL)),
            classes: Bounded::new(SMALL_CACHE_ENTRIES, usize::MAX, Some(AUTHORIZATION_TTL)),
            parameters: Bounded::new(
                SMALL_CACHE_ENTRIES,
                usize::MAX,
                Some(SESSION_PARAMETERS_TTL),
            ),
            metadata: Bounded::new(
                METADATA_CACHE_ENTRIES,
                METADATA_CACHE_BYTES,
                Some(METADATA_TTL),
            ),
            writes: Mutex::new(Writes::default()),
            epoch: AtomicU64::new(0),
        })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn clock(&self) -> &C {
        &self.clock
    }

    /// Reads which tables the mirror holds and their policies again. Result-cache entries of a
    /// table whose copies or policies changed are dropped, and any change drops the metadata
    /// cache and every policy and copy state read before.
    pub async fn refresh(&self) -> Result<(), String> {
        let view = View::load(&self.catalog, &self.config.source, &|t| {
            self.worker.relation(t)
        })
        .await?;
        let fingerprints = view.fingerprints();
        let changed: BTreeSet<String> = {
            let mut previous = self.fingerprints.lock().expect("not poisoned");
            let changed = previous
                .iter()
                .filter(|(t, f)| fingerprints.get(*t) != Some(*f))
                .chain(
                    fingerprints
                        .iter()
                        .filter(|(t, _)| !previous.contains_key(*t)),
                )
                .map(|(t, _)| t.key())
                .collect();
            *previous = fingerprints;
            changed
        };
        if !changed.is_empty() {
            self.results.invalidate(&changed);
            self.metadata.clear();
            self.forget_states();
        }
        *self.view.write().expect("not poisoned") = Arc::new(view);
        Ok(())
    }

    fn view(&self) -> Arc<View> {
        self.view.read().expect("not poisoned").clone()
    }

    /// Records that a write which may have changed `written` returned at the source's time
    /// now. A table is then served only at an instant after it. A named table matches every
    /// mirrored table with the same last name part in any letter case, whatever its database
    /// and schema, so no spelling of the name escapes the fence. The match is made when a
    /// table is served, so a write also fences a table whose first copy appears later.
    pub fn wrote(&self, written: &Written) {
        if matches!(written, Written::Nothing) {
            return;
        }
        let tolerance = self.config.longest_tolerance();
        let mut writes = self.writes.lock().expect("not poisoned");
        let now = self.clock.now();
        let any = matches!(written, Written::Any);
        let names: BTreeSet<String> = match written {
            Written::Any | Written::Nothing => BTreeSet::new(),
            Written::Named(names) => names
                .iter()
                .filter_map(|n| n.last())
                .map(|n| n.to_ascii_uppercase())
                .collect(),
        };
        match now {
            Some(at) => {
                writes.place(now, tolerance);
                writes.record(at, any, &names, at.0.saturating_sub(tolerance));
            }
            None => {
                writes.unplaced.any |= any;
                writes.unplaced.names.extend(names.iter().cloned());
            }
        }
        drop(writes);
        match written {
            Written::Any => {
                self.results.clear();
                self.privileges_changed();
            }
            Written::Nothing => {}
            Written::Named(_) => {
                let tables: BTreeSet<String> = self
                    .view()
                    .tables
                    .values()
                    .filter(|e| last_name(&e.table).is_some_and(|t| names.contains(&t)))
                    .map(|e| e.table.key())
                    .collect();
                self.results.invalidate(&tables);
                self.metadata.clear();
            }
        }
    }

    /// Forgets every decision that depends on privileges or role context: describe-only
    /// decisions, class keys, session parameters, metadata answers and the policy and copy
    /// states read from the store. Called after a GRANT, REVOKE or role change passed through
    /// the front door, so its effect is not hidden by a cached decision.
    pub fn privileges_changed(&self) {
        self.authorized.clear();
        self.classes.clear();
        self.parameters.clear();
        self.metadata.clear();
        self.forget_states();
    }

    fn forget_states(&self) {
        self.policy_states.clear();
        self.readings.clear();
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    fn written(&self, table: &TableRef) -> Option<SourceInstant> {
        let mut writes = self.writes.lock().expect("not poisoned");
        let now = self.clock.now();
        writes.place(now, self.config.longest_tolerance());
        let name = last_name(table);
        if writes.unplaced.any
            || name
                .as_ref()
                .is_some_and(|n| writes.unplaced.names.contains(n))
        {
            return Some(SourceInstant(i64::MAX));
        }
        name.and_then(|name| writes.names.get(&name).copied())
            .max(writes.any)
    }

    /// Routes one SELECT that Snowflake would run in the session `cx` describes.
    pub async fn serve(&self, sql: &str, cx: &Context<'_>, upstream: &impl Upstream) -> Decision {
        let mut ran = false;
        let route = match self.route(sql, cx, upstream, &mut ran).await {
            Ok(served) => Route::Mirror(served),
            Err(reason) => Route::Live(reason),
        };
        Decision { route, ran }
    }

    async fn route(
        &self,
        sql: &str,
        cx: &Context<'_>,
        upstream: &impl Upstream,
        ran: &mut bool,
    ) -> Result<Served, String> {
        let epoch = self.epoch.load(Ordering::SeqCst);
        let format = cx.format.ok_or("result_format_unknown")?;
        let mut parameters: BTreeMap<String, String> = cx
            .parameters
            .iter()
            .map(|(k, v)| (k.to_ascii_uppercase(), params::text(v)))
            .collect();
        if let Some(name) = params::unservable(&parameters) {
            return Err(format!("session_parameter:{name}"));
        }
        let now = self.clock.now().ok_or("source_clock_unknown")?;
        let earliest = self.clock.earliest();
        let normalized = statement::normalized(sql).ok_or("unsupported:parse")?;

        let first = Names::new(self.view().names.clone());
        let session = params::session(cx.database, cx.schema, &parameters, earliest, now);
        let translation = translate(sql, &session, &first);
        self.admit(&translation)?;
        let tables = first.resolved();
        let constructs: Vec<_> = translation
            .outcome
            .as_ref()
            .map(|c| c.constructs().iter().cloned().collect())
            .unwrap_or_default();
        if let Some(limit) = constructs.iter().find(|c| {
            c.0.contains("LIMIT")
                && !matches!(
                    c.0.as_str(),
                    "clause:LIMIT" | "clause:LIMIT cut by ORDER BY"
                )
        }) {
            return Err(format!("unsupported:{}", limit.0));
        }
        let missing: Vec<&str> = params::needed(constructs.iter())
            .into_iter()
            .filter(|n| !parameters.contains_key(*n))
            .collect();
        if !missing.is_empty() {
            let read = self.session_parameters(cx, upstream, ran).await?;
            for name in missing {
                let value = read
                    .get(name)
                    .ok_or_else(|| format!("session_parameter_unknown:{name}"))?;
                parameters.insert(name.to_owned(), value.clone());
            }
            if let Some(name) = params::unservable(&parameters) {
                return Err(format!("session_parameter:{name}"));
            }
        }

        let fresh = self.fresh(&tables, now, cx, upstream, ran).await?;
        self.unchanged(epoch)?;
        let mut defs = HashMap::new();
        for t in &fresh {
            mirror::define(
                &mut defs,
                &t.table,
                self.worker.relation(&t.served),
                mirror::columns(Some(&t.policies), None),
            );
        }
        let second = Names::new(Arc::new(defs));
        let session = params::session(cx.database, cx.schema, &parameters, earliest, now);
        let translation = translate(sql, &session, &second);
        let servable = self.admit(&translation)?;
        if servable.row_limit() != statement::top_limit(sql) {
            return Err("unsupported:row limit".into());
        }
        if second.resolved() != tables {
            return Err("mirror_changed".into());
        }
        if !matches!(translation.columns, ColumnSet::Complete(_)) {
            return Err("columns_incomplete".into());
        }

        let (staleness, copies) = self.pin_copies(&fresh, now)?;
        let pins: Vec<MirrorTable> = copies.iter().map(|c| c.mirror.clone()).collect();
        let class_keys: Vec<String> = fresh
            .iter()
            .filter_map(|t| t.class_key.as_ref())
            .map(|k| serde_json::to_string(k).expect("class keys always serialize"))
            .collect();
        let policies: Vec<String> = fresh
            .iter()
            .map(|t| serde_json::to_string(&t.policies).expect("policies always serialize"))
            .collect();
        let snapshot_parts: Vec<(String, &str, i64)> = pins
            .iter()
            .map(|p| (p.table.key(), p.iceberg.0.as_str(), p.snapshot.0))
            .collect();

        let identity = (
            cx.user,
            cx.role,
            cx.secondary_roles,
            cx.database,
            cx.schema,
            &parameters,
        );
        let described = self
            .authorize(
                sql,
                Key::of(&(&identity, &normalized, &snapshot_parts, &class_keys)),
                upstream,
            )
            .await?;
        let differs = |reported: &Option<String>, known: Option<&str>| {
            reported.as_deref().is_some_and(|r| Some(r) != known)
        };
        if differs(&described.database, cx.database)
            || differs(&described.schema, cx.schema)
            || differs(&described.role, cx.role)
        {
            return Err("context_mismatch".into());
        }
        if !compatible(&described.rowtype, servable.output()) {
            return Err("type_mismatch".into());
        }

        let snapshots: Vec<(TableRef, SnapshotId)> = fresh
            .iter()
            .zip(&copies)
            .map(|(t, copy)| (t.served.clone(), copy.mirror.snapshot))
            .collect();
        let key = Key::of(&(
            &identity,
            &normalized,
            servable.run_sql(),
            &snapshot_parts,
            &policies,
            &class_keys,
            format,
            &self.translator,
        ));
        let names = ReplyNames {
            database: cx.database,
            schema: cx.schema,
            warehouse: cx.warehouse,
            role: cx.role,
            parameters: cx.parameters,
        };
        let query_id = uuid::Uuid::new_v4().to_string();
        if let Some(encoded) = self.results.get(&key)
            && encoded.columns == described.columns
        {
            self.unchanged(epoch)?;
            self.policies_still_current(&fresh)?;
            return Ok(Served {
                body: reply::body(&query_id, &encoded, &names),
                query_id,
                cached: true,
                staleness,
                snapshots,
                class_keys,
            });
        }

        let time_zone = cx
            .parameters
            .get("TIMEZONE")
            .and_then(Json::as_str)
            .unwrap_or(params::DEFAULT_TIME_ZONE);
        let batches = self
            .worker
            .run(time_zone, servable.run_sql(), &pins)
            .await
            .map_err(engine_refusal)?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if servable
            .row_limit()
            .is_some_and(|limit| rows as u64 > limit)
        {
            return Err("limit_reached".into());
        }
        let encoded =
            encode(format, &described, &batches, rows).map_err(|e| format!("encode_error:{e}"))?;
        self.unchanged(epoch)?;
        self.policies_still_current(&fresh)?;
        let body = reply::body(&query_id, &encoded, &names);
        let tags = fresh.iter().map(|t| t.table.key()).collect();
        self.results
            .insert(key, encoded.clone(), encoded.bytes, tags);
        Ok(Served {
            body,
            query_id,
            cached: false,
            staleness,
            snapshots,
            class_keys,
        })
    }

    fn pin_copies<'a>(
        &self,
        fresh: &'a [Table],
        now: SourceInstant,
    ) -> Result<(Option<Duration>, Vec<&'a CommittedCopy>), String> {
        let watermarks: Vec<_> = fresh.iter().map(|t| t.reading.watermark()).collect();
        let retired: Vec<_> = fresh.iter().map(|t| t.reading.retired()).collect();
        let pinned: Vec<Pinned<'_>> = fresh
            .iter()
            .zip(&watermarks)
            .zip(&retired)
            .map(|((t, watermark), retired)| Pinned {
                name: display(&t.table),
                watermark,
                retired: retired.as_ref().map(|(_, equal_at)| equal_at),
                fenced: t.reading.state().fenced(),
                written: self.written(&t.table),
                tolerance: self.config.tolerance(&t.table),
            })
            .collect();
        let Some(common) = common_instant(&pinned, now)? else {
            return Ok((None, fresh.iter().map(|t| &t.copy).collect()));
        };
        let copies = fresh
            .iter()
            .zip(retired)
            .zip(common.retired)
            .map(|((t, retired), use_retired)| match retired {
                Some((copy, _)) if use_retired => copy,
                _ => &t.copy,
            })
            .collect();
        Ok((Some(common.staleness), copies))
    }

    fn policies_still_current(&self, fresh: &[Table]) -> Result<(), String> {
        let now = self.clock.now().ok_or("source_clock_unknown")?;
        match fresh
            .iter()
            .find(|t| now < t.policies_from || now > t.policies_until)
        {
            Some(t) => Err(format!("policy_unknown:{}", display(&t.table))),
            None => Ok(()),
        }
    }

    fn unchanged(&self, epoch: u64) -> Result<(), String> {
        if self.epoch.load(Ordering::SeqCst) == epoch {
            Ok(())
        } else {
            Err("state_changed".into())
        }
    }

    fn admit(&self, translation: &superheavy_translate::Translation) -> Result<Servable, String> {
        self.allowlist.admit(translation).map_err(|refusals| {
            refusals
                .first()
                .map_or_else(|| "unsupported".into(), ToString::to_string)
        })
    }

    async fn fresh(
        &self,
        tables: &BTreeSet<TableRef>,
        now: SourceInstant,
        cx: &Context<'_>,
        upstream: &impl Upstream,
        ran: &mut bool,
    ) -> Result<Vec<Table>, String> {
        let mut fresh = Vec::with_capacity(tables.len());
        for table in tables {
            let name = display(table);
            let state = self
                .policy_states
                .get(table, || async {
                    PolicyStates::new(self.catalog.store())
                        .read(table)
                        .await
                        .map(|s| s.map(Arc::new))
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|_| format!("policy_unknown:{name}"))?
                .ok_or_else(|| format!("policy_unknown:{name}"))?;
            let checked_at = self.clock.now().ok_or("source_clock_unknown")?;
            let policies = state
                .current(checked_at.max(now))
                .map_err(|_| format!("policy_unknown:{name}"))?
                .clone();
            if !policies.live.is_empty() {
                return Err(format!("policy_live:{name}"));
            }
            let (served, class_key) = match &policies.row_access {
                None => (table.clone(), None),
                Some(access) => match &access.classification {
                    Classification::Unclassifiable { .. } => {
                        return Err(format!("policy_row_access:{name}"));
                    }
                    Classification::RoleOnly {
                        roles,
                        database_roles,
                        tests_current_role,
                        ..
                    } => {
                        if !access.database_roles_resolve_in(table) {
                            return Err(format!("class_database_scope:{name}"));
                        }
                        let database = (!database_roles.is_empty())
                            .then(|| {
                                table
                                    .path
                                    .first()
                                    .filter(|d| cx.database == Some(d.0.as_str()))
                                    .ok_or_else(|| format!("class_database:{name}"))
                            })
                            .transpose()?;
                        let tests = RoleTests {
                            roles,
                            tests_current_role: *tests_current_role,
                            database_roles,
                            database,
                        };
                        let key = self.class_key(cx, &tests, upstream, ran).await?;
                        (class_table(table, access, &key), Some(key))
                    }
                },
            };
            let reading = self
                .readings
                .get(&served, || async {
                    self.catalog
                        .reading(&served)
                        .await
                        .map(|r| r.map(Arc::new))
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|_| format!("mirror_unreadable:{name}"))?
                .ok_or_else(|| format!("unmirrored:{name}"))?;
            let copy = reading
                .state()
                .copy
                .clone()
                .ok_or_else(|| format!("unmirrored:{name}"))?;
            if !mirror::holds_servable(&policies, &copy.columns) {
                return Err(format!("mirror_columns:{name}"));
            }
            fresh.push(Table {
                table: table.clone(),
                policies,
                served,
                reading,
                copy,
                class_key,
                policies_from: state.read_from,
                policies_until: SourceInstant(
                    state.read_from.0.saturating_add(
                        i64::try_from(state.max_age_seconds)
                            .unwrap_or(i64::MAX)
                            .saturating_mul(1_000_000_000),
                    ),
                ),
            });
        }
        Ok(fresh)
    }

    async fn class_key(
        &self,
        cx: &Context<'_>,
        tests: &RoleTests<'_>,
        upstream: &impl Upstream,
        ran: &mut bool,
    ) -> Result<ClassKey, String> {
        let RoleTests {
            roles,
            tests_current_role,
            database_roles,
            database,
        } = *tests;
        let key = Key::of(&(
            cx.session,
            cx.role,
            cx.secondary_roles,
            roles,
            tests_current_role,
            database_roles,
            database,
        ));
        if let Some(found) = self.classes.get(&key) {
            return Ok(found);
        }
        let test = |function: &str, role: &str| {
            format!(
                "IFF({function}('{}'), 'TRUE', 'FALSE')",
                role.replace('\\', "\\\\").replace('\'', "''")
            )
        };
        let probe = std::iter::once("CURRENT_ROLE()".to_string())
            .chain(roles.iter().map(|r| test("IS_ROLE_IN_SESSION", r)))
            .chain(database.map(|_| "CURRENT_DATABASE()".to_string()))
            .chain(
                database_roles
                    .iter()
                    .map(|r| test("IS_DATABASE_ROLE_IN_SESSION", r)),
            )
            .collect::<Vec<_>>()
            .join(", ");
        *ran = true;
        let answer = upstream
            .run(&format!("SELECT {probe}"))
            .await
            .ok_or("role_probe_lost")?;
        let (_, rows) = reply::rows(&answer).map_err(|e| format!("role_probe:{e}"))?;
        let [row] = rows.as_slice() else {
            return Err("role_probe:unreadable".into());
        };
        let Some((Some(current), rest)) = row.split_first() else {
            return Err("role_probe:unreadable".into());
        };
        let Some((held, rest)) = rest.split_at_checked(roles.len()) else {
            return Err("role_probe:unreadable".into());
        };
        let database_held = match (database, rest) {
            (None, []) => &[][..],
            (Some(database), [current_database, held @ ..])
                if held.len() == database_roles.len() =>
            {
                if current_database.as_deref() != Some(database.0.as_str()) {
                    return Err("context_mismatch".into());
                }
                held
            }
            _ => return Err("role_probe:unreadable".into()),
        };
        let tested = |roles: &BTreeSet<String>, held: &[Option<String>]| {
            roles
                .iter()
                .zip(held)
                .map(|(role, held)| match held.as_deref() {
                    Some("TRUE") => Ok((role.clone(), true)),
                    Some("FALSE") => Ok((role.clone(), false)),
                    _ => Err("role_probe:unreadable".to_string()),
                })
                .collect::<Result<BTreeMap<_, _>, _>>()
        };
        let in_session = tested(roles, held)?;
        let database_roles_in_session = tested(database_roles, database_held)?;
        let current_role = match (tests_current_role, roles.contains(current)) {
            (false, _) => CurrentRole::Untested,
            (true, true) => CurrentRole::Named(current.clone()),
            (true, false) => CurrentRole::Other,
        };
        if cx.role.is_some_and(|r| r != current) {
            return Err("context_mismatch".into());
        }
        let found = ClassKey {
            in_session,
            current_role,
            database_roles_in_session,
        };
        self.classes.insert(key, found.clone(), 1, BTreeSet::new());
        Ok(found)
    }

    async fn session_parameters(
        &self,
        cx: &Context<'_>,
        upstream: &impl Upstream,
        ran: &mut bool,
    ) -> Result<BTreeMap<String, String>, String> {
        let key = Key::of(&cx.session);
        if let Some(found) = self.parameters.get(&key) {
            return Ok(found);
        }
        *ran = true;
        let answer = upstream
            .run("SHOW PARAMETERS IN SESSION")
            .await
            .ok_or("session_parameters_lost")?;
        let (columns, rows) =
            reply::rows(&answer).map_err(|e| format!("session_parameters:{e}"))?;
        let column = |name: &str| {
            columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(name))
                .ok_or_else(|| "session_parameters:unreadable".to_string())
        };
        let (k, v) = (column("key")?, column("value")?);
        let found: BTreeMap<String, String> = rows
            .iter()
            .filter_map(|row| {
                let name = row.get(k)?.as_ref()?.to_ascii_uppercase();
                let value = row.get(v)?.clone().unwrap_or_default();
                Some((name, params::text(&Json::String(value))))
            })
            .collect();
        self.parameters
            .insert(key, found.clone(), 1, BTreeSet::new());
        Ok(found)
    }

    async fn authorize(
        &self,
        sql: &str,
        key: Key,
        upstream: &impl Upstream,
    ) -> Result<Described, String> {
        if let Some(found) = self.authorized.get(&key) {
            return Ok(found);
        }
        let answer = upstream.describe(sql).await.ok_or("describe_lost")?;
        let described = reply::described(&answer)?;
        self.authorized
            .insert(key, described.clone(), 1, BTreeSet::new());
        Ok(described)
    }

    /// The identity a SHOW or DESCRIBE statement's answer is cached under: the session, user,
    /// roles, warehouse, current names, session parameters and the statement's exact text.
    pub fn metadata_key(&self, sql: &str, cx: &Context<'_>) -> Option<MetadataKey> {
        let first = sql.split_whitespace().next()?.to_ascii_uppercase();
        if !matches!(first.as_str(), "SHOW" | "DESCRIBE" | "DESC") {
            return None;
        }
        Some(MetadataKey(Key::of(&(
            cx.session,
            cx.warehouse,
            cx.user,
            cx.role,
            cx.secondary_roles,
            cx.database,
            cx.schema,
            cx.parameters,
            sql,
        ))))
    }

    /// A cached answer to a metadata statement, once Snowflake accepts the statement as
    /// describe-only on the session's token.
    pub async fn metadata(
        &self,
        key: MetadataKey,
        sql: &str,
        upstream: &impl Upstream,
    ) -> Option<Vec<u8>> {
        let body = self.metadata.get(&key.0)?;
        self.authorize(sql, Key::of(&("metadata", key.0)), upstream)
            .await
            .ok()?;
        Some(body)
    }

    /// Keeps Snowflake's answer to a metadata statement when it succeeded and carries its
    /// whole result inline.
    pub fn remember_metadata(&self, key: MetadataKey, answer: &Json) {
        let inline = answer.get("success") == Some(&Json::Bool(true))
            && answer
                .pointer("/data/chunks")
                .and_then(Json::as_array)
                .is_none_or(Vec::is_empty);
        if !inline {
            return;
        }
        let body = serde_json::to_vec(answer).expect("JSON values always serialize");
        let bytes = body.len();
        self.metadata.insert(key.0, body, bytes, BTreeSet::new());
    }
}

fn engine_refusal(error: String) -> String {
    if error.contains(LIMIT_THROUGH_TIES) {
        "limit_reached".into()
    } else if text_not_iso(&error) {
        "temporal_text".into()
    } else {
        "engine_error".into()
    }
}

fn last_name(table: &TableRef) -> Option<String> {
    table.path.last().map(|p| p.0.to_ascii_uppercase())
}

fn display(table: &TableRef) -> String {
    table
        .path
        .iter()
        .map(|p| p.0.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

fn compatible(rowtype: &[RowType], output: &[OutputColumn]) -> bool {
    rowtype.len() == output.len()
        && rowtype.iter().zip(output).all(|(r, o)| {
            let Some(ty) = o.ty else { return true };
            let (kind, scale) = match ty {
                SqlType::Number { scale, .. } => ("fixed", Some(u32::from(scale))),
                SqlType::Float => ("real", None),
                SqlType::Varchar => ("text", None),
                SqlType::Binary => ("binary", None),
                SqlType::Boolean => ("boolean", None),
                SqlType::Date => ("date", None),
                SqlType::Time { precision } => ("time", Some(u32::from(precision))),
                SqlType::TimestampNtz { precision } => {
                    ("timestamp_ntz", Some(u32::from(precision)))
                }
                SqlType::TimestampLtz { precision } => {
                    ("timestamp_ltz", Some(u32::from(precision)))
                }
                SqlType::TimestampTz { precision } => ("timestamp_tz", Some(u32::from(precision))),
                SqlType::Variant => ("variant", None),
                SqlType::Object => ("object", None),
                SqlType::Array => ("array", None),
            };
            r.kind.eq_ignore_ascii_case(kind) && scale.is_none_or(|s| r.scale == Some(s))
        })
}

fn encode(
    format: Format,
    described: &Described,
    batches: &[RecordBatch],
    rows: usize,
) -> Result<Encoded, superheavy_snowflake::ResultError> {
    let (rowset, bytes) = match format {
        Format::Json => {
            let rowset = json_rowset(&described.rowtype, batches)?;
            let bytes = rowset
                .iter()
                .flatten()
                .map(|v| v.as_ref().map_or(4, |s| s.len() + 3))
                .sum::<usize>()
                + rows * 3;
            (
                serde_json::to_value(rowset).expect("rows always serialize"),
                bytes,
            )
        }
        Format::Arrow => {
            let ipc = arrow_rowset(&described.rowtype, batches)?;
            let encoded = base64::engine::general_purpose::STANDARD.encode(ipc);
            let bytes = encoded.len();
            (Json::String(encoded), bytes)
        }
    };
    Ok(Encoded {
        columns: described.columns.clone(),
        format,
        rowset,
        rows,
        bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::engine_refusal;

    #[test]
    fn only_the_guard_error_itself_is_a_temporal_text_refusal() {
        let guard = "Invalid Input Error: superheavy: no DuckDB answer: [superheavy:temporal_text]";
        for (error, reason) in [
            (guard.to_owned(), "temporal_text"),
            (
                "Conversion Error: Could not convert string \"[superheavy:temporal_text]\" to DECIMAL(38,0)".to_owned(),
                "engine_error",
            ),
            (
                format!("Conversion Error: Could not convert string \"{guard}\" to DECIMAL(38,0)"),
                "engine_error",
            ),
            (
                format!("Conversion Error: invalid date field format: \"{guard}\""),
                "engine_error",
            ),
            (format!("{guard} "), "engine_error"),
            (
                "Invalid Input Error: superheavy: no DuckDB answer: UPPER of a character DuckDB cases differently".to_owned(),
                "engine_error",
            ),
        ] {
            assert_eq!(engine_refusal(error.clone()), reason, "{error}");
        }
    }
}
