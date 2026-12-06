use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{ArrayRef, Decimal128Array, RecordBatch, StringArray};
use serde_json::{Value as Json, json};
use superheavy_core::policy::{PolicyState, PolicyStates, ReadPolicies, TablePolicies};
use superheavy_core::{
    Catalog, ColumnSpec, ETag, FileCatalog, IcebergLocation, Ident, MirrorColumn, MirrorTable,
    MirrorType, Object, ObjectPath, ObjectStore, PollRecord, PutMode, Sighting, SnapshotId,
    SourceId, SourceInstant, SourceType, SourceVersion, StagedCopy, StoreError, TableRef,
    TableState,
};
use superheavy_router::{
    Config, Context, Format, MIN_TOLERANCE, Route, Router, STATE_TTL, SourceClock, Upstream, Worker,
};
use superheavy_store::MemoryStore;
use superheavy_translate::Allowlist;
use tokio::sync::{Notify, Semaphore};

const SECOND: i64 = 1_000_000_000;
const NOW: i64 = 1_796_407_200 * SECOND;
const BY_REGION: &str =
    "select region, sum(amount) as total from orders group by region order by region";
const JOINED: &str = "select o.region, sum(o.amount) as total from orders o join returns r on o.id = r.id group by o.region order by o.region";
const POLICIES: &str = "_superheavy/policies/";
const TABLES: &str = "_superheavy/tables/";

async fn bounded<F: std::future::Future>(paused: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), paused)
        .await
        .expect("a paused store read was never released")
}

struct Gate {
    prefix: String,
    fail: bool,
    entered: Arc<Notify>,
    release: Arc<Semaphore>,
}

struct Inner {
    mem: MemoryStore,
    gate: Mutex<Option<Gate>>,
    failing: Mutex<Option<String>>,
    entered: Arc<Notify>,
    release: Arc<Semaphore>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            mem: MemoryStore::default(),
            gate: Mutex::new(None),
            failing: Mutex::new(None),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Semaphore::new(0)),
        }
    }
}

#[derive(Clone, Default)]
struct Store(Arc<Inner>);

impl Store {
    fn gate(&self, prefix: &str, fail: bool) {
        *self.0.gate.lock().unwrap() = Some(Gate {
            prefix: prefix.into(),
            fail,
            entered: self.0.entered.clone(),
            release: self.0.release.clone(),
        });
    }

    async fn entered(&self) {
        bounded(self.0.entered.notified()).await;
    }

    fn release(&self) {
        self.0.release.add_permits(1 << 20);
    }

    fn fail(&self, prefix: Option<&str>) {
        *self.0.failing.lock().unwrap() = prefix.map(str::to_owned);
    }
}

impl ObjectStore for Store {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        if self
            .0
            .failing
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|p| path.0.starts_with(p))
        {
            return Err(StoreError::Other("unreachable".into()));
        }
        let got = self.0.mem.get(path).await;
        let gate = {
            let mut gate = self.0.gate.lock().unwrap();
            if gate.as_ref().is_some_and(|g| path.0.starts_with(&g.prefix)) {
                gate.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.entered.notify_one();
            let _permit = bounded(gate.release.acquire()).await.unwrap();
            if gate.fail {
                return Err(StoreError::Other("timed out".into()));
            }
        }
        got
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        self.0.mem.put(path, bytes, mode).await
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.0.mem.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.0.mem.delete(path).await
    }
}

struct Engine;

impl Worker for Engine {
    fn relation(&self, table: &TableRef) -> String {
        format!("mirror_{}", table.key())
    }

    async fn run(
        &self,
        _time_zone: &str,
        _sql: &str,
        _pins: &[MirrorTable],
    ) -> Result<Vec<RecordBatch>, String> {
        let regions: ArrayRef = Arc::new(StringArray::from(vec!["EAST", "WEST"]));
        let totals: ArrayRef = Arc::new(
            Decimal128Array::from(vec![2025, 1550])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        );
        Ok(vec![
            RecordBatch::try_from_iter([("REGION", regions), ("TOTAL", totals)]).unwrap(),
        ])
    }
}

#[derive(Clone, Default)]
struct Clock(Arc<AtomicI64>);

impl Clock {
    fn set(&self, offset_seconds: i64) {
        self.0.store(offset_seconds * SECOND, Ordering::SeqCst);
    }
}

impl SourceClock for Clock {
    fn now(&self) -> Option<SourceInstant> {
        Some(SourceInstant(NOW + self.0.load(Ordering::SeqCst)))
    }
}

struct Snowflake;

impl Upstream for Snowflake {
    async fn describe(&self, _sql: &str) -> Option<Json> {
        let column = |name: &str, kind: &str, precision: Option<u32>, scale: Option<u32>| {
            json!({"name": name, "type": kind, "precision": precision, "scale": scale,
                "length": if kind == "text" { Some(16_777_216) } else { None },
                "byteLength": if kind == "text" { Some(16_777_216) } else { None },
                "nullable": true})
        };
        Some(json!({"success": true, "code": null, "data": {"rowtype": [
            column("REGION", "text", None, None),
            column("TOTAL", "fixed", Some(38), Some(2)),
        ]}}))
    }

    async fn run(&self, _sql: &str) -> Option<Json> {
        None
    }
}

fn at(offset_seconds: i64) -> SourceInstant {
    SourceInstant(NOW + offset_seconds * SECOND)
}

fn table(name: &str) -> TableRef {
    TableRef {
        source: SourceId("snowflake".into()),
        path: ["SALES", "PUBLIC", name].map(|p| Ident(p.into())).to_vec(),
    }
}

fn orders() -> TableRef {
    table("ORDERS")
}

fn returns() -> TableRef {
    table("RETURNS")
}

fn columns() -> Vec<(Ident, String)> {
    [
        ("ID", "NUMBER(38,0)"),
        ("REGION", "VARCHAR"),
        ("AMOUNT", "NUMBER(10,2)"),
    ]
    .map(|(n, t)| (Ident(n.into()), t.into()))
    .to_vec()
}

async fn policies(store: &Store, table: TableRef, policies: TablePolicies) {
    PolicyStates::new(store)
        .write(&PolicyState {
            table,
            read_from: at(-10),
            read_until: at(-9),
            max_age_seconds: 150,
            policies,
        })
        .await
        .unwrap();
}

fn servable() -> TablePolicies {
    TablePolicies::Read(Box::new(ReadPolicies {
        created_on: 0,
        columns: columns(),
        excluded: BTreeSet::new(),
        live: BTreeSet::new(),
        row_access: None,
    }))
}

fn unknown() -> TablePolicies {
    TablePolicies::Unknown {
        reason: "privilege test failed".into(),
    }
}

fn version() -> SourceVersion {
    SourceVersion::new(b"v1".to_vec())
}

async fn install(store: &Store, table: &TableRef, snapshot: i64) {
    let catalog = FileCatalog::new(store.clone());
    let mirror_columns = columns()
        .into_iter()
        .map(|(name, ty)| MirrorColumn {
            name: name.clone(),
            mirror_type: if ty == "VARCHAR" {
                MirrorType::String
            } else {
                MirrorType::Decimal {
                    precision: 38,
                    scale: 0,
                }
            },
            source: Some(ColumnSpec {
                name,
                source_type: SourceType(ty),
                nullable: true,
            }),
        })
        .collect();
    let staged = StagedCopy {
        equal_at_read: true,
        read_at: at(-20),
        before: version(),
        before_at: at(-20),
        after: version(),
        after_at: at(-19),
        columns: mirror_columns,
        rows: 4,
        bytes: 1,
        files: vec![],
        withheld: Default::default(),
        lost_since: None,
    };
    let mut state = TableState::new(table.clone(), SourceInstant(0));
    state.begin_copy(at(-21));
    state
        .open_copy(Sighting {
            at: at(-20),
            version: Some(version()),
            confirms: true,
        })
        .unwrap();
    state
        .commit(
            &staged,
            MirrorTable {
                table: table.clone(),
                iceberg: IcebergLocation(format!("memory://{}", table.key())),
                snapshot: SnapshotId(snapshot),
            },
            ObjectPath(format!("{}/metadata.json", table.key())),
        )
        .unwrap();
    catalog.commit(&state, None).await.unwrap();
    policies(store, table.clone(), servable()).await;
}

async fn publish(store: &Store, tables: &[TableRef], offset_seconds: i64) {
    let catalog = FileCatalog::new(store.clone());
    let latest = catalog.latest_poll(&tables[0].source).await.unwrap();
    let record = PollRecord::new(
        tables[0].source.clone(),
        at(offset_seconds),
        None,
        tables
            .iter()
            .map(|t| {
                (
                    t.clone(),
                    Sighting {
                        at: at(offset_seconds),
                        version: Some(version()),
                        confirms: true,
                    },
                )
            })
            .collect(),
        latest.as_ref().map(|(r, _)| r),
    );
    catalog
        .publish_poll(&record, latest.as_ref().map(|(_, t)| t))
        .await
        .unwrap();
}

async fn fence(store: &Store, table: &TableRef, offset_seconds: i64) {
    let catalog = FileCatalog::new(store.clone());
    let (mut state, token) = catalog.load(table).await.unwrap().unwrap();
    state.fence(at(offset_seconds));
    catalog.commit(&state, Some(&token)).await.unwrap();
}

type Mirror = Router<Store, Engine, Clock>;

async fn mirror(ttl: Duration, tolerance: Duration) -> (Store, Clock, Mirror) {
    let store = Store::default();
    install(&store, &orders(), 1).await;
    install(&store, &returns(), 2).await;
    publish(&store, &[orders(), returns()], -10).await;
    let clock = Clock::default();
    let mut config = Config::new(orders().source.clone());
    config.state_ttl = ttl;
    config.tolerance = tolerance;
    let router = Router::new(
        store.clone(),
        Engine,
        clock.clone(),
        config,
        Allowlist::shipped(),
    )
    .unwrap();
    router.refresh().await.unwrap();
    (store, clock, router)
}

async fn query(router: &Mirror, sql: &str) -> Route {
    let parameters = BTreeMap::from([
        ("TIMEZONE".to_string(), json!("America/New_York")),
        ("AUTOCOMMIT".to_string(), json!(true)),
        ("DEFAULT_NULL_ORDERING".to_string(), json!("LAST")),
    ]);
    let cx = Context {
        session: "s1",
        user: Some("ALICE"),
        role: Some("ANALYST"),
        secondary_roles: "",
        warehouse: Some("WH"),
        database: Some("SALES"),
        schema: Some("PUBLIC"),
        parameters: &parameters,
        format: Some(Format::Json),
    };
    router.serve(sql, &cx, &Snowflake).await.route
}

fn served(route: &Route) -> Option<Duration> {
    match route {
        Route::Mirror(served) => {
            let body: Json = serde_json::from_slice(&served.body).unwrap();
            assert_eq!(
                body["data"]["rowset"],
                json!([["EAST", "20.25"], ["WEST", "15.50"]])
            );
            served.staleness
        }
        Route::Live(reason) => panic!("went live because {reason}"),
    }
}

fn live_because(route: &Route, reason: &str) {
    match route {
        Route::Live(found) => assert_eq!(found, reason),
        Route::Mirror(_) => panic!("served from the mirror, expected live because {reason}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_policy_read_begun_before_a_privilege_change_is_not_reused_after_it() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    served(&query(&router, BY_REGION).await);
    router.privileges_changed();
    store.gate(POLICIES, false);
    let (first, ()) = tokio::join!(query(&router, BY_REGION), async {
        store.entered().await;
        policies(&store, orders(), unknown()).await;
        router.privileges_changed();
        store.release();
    });
    live_because(&first, "state_changed");
    live_because(
        &query(&router, BY_REGION).await,
        "policy_unknown:SALES.PUBLIC.ORDERS",
    );
}

#[tokio::test(start_paused = true)]
async fn a_copy_read_begun_before_a_privilege_change_is_not_reused_after_it() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    served(&query(&router, BY_REGION).await);
    router.privileges_changed();
    store.gate(TABLES, false);
    let (first, ()) = tokio::join!(query(&router, BY_REGION), async {
        store.entered().await;
        fence(&store, &orders(), 1).await;
        router.privileges_changed();
        store.release();
    });
    live_because(&first, "state_changed");
    live_because(
        &query(&router, BY_REGION).await,
        "write_fence:SALES.PUBLIC.ORDERS",
    );
}

#[tokio::test(start_paused = true)]
async fn a_read_slower_than_the_ttl_is_kept_only_until_the_ttl_after_it_began() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    store.gate(POLICIES, false);
    let (first, ()) = tokio::join!(query(&router, BY_REGION), async {
        store.entered().await;
        tokio::time::advance(STATE_TTL - Duration::from_millis(100)).await;
        store.release();
    });
    served(&first);
    policies(&store, orders(), unknown()).await;
    tokio::time::advance(Duration::from_millis(100)).await;
    live_because(
        &query(&router, BY_REGION).await,
        "policy_unknown:SALES.PUBLIC.ORDERS",
    );
}

#[tokio::test(start_paused = true)]
async fn a_cached_policy_state_still_ages_out_on_the_source_clock() {
    let (_store, clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    served(&query(&router, BY_REGION).await);
    clock.set(139);
    served(&query(&router, BY_REGION).await);
    clock.set(141);
    live_because(
        &query(&router, BY_REGION).await,
        "policy_unknown:SALES.PUBLIC.ORDERS",
    );
}

#[tokio::test(start_paused = true)]
async fn a_cached_copy_state_still_goes_stale_on_the_source_clock() {
    let (_store, clock, router) = mirror(STATE_TTL, MIN_TOLERANCE).await;
    served(&query(&router, BY_REGION).await);
    clock.set(49);
    assert_eq!(
        served(&query(&router, BY_REGION).await),
        Some(Duration::from_secs(59))
    );
    clock.set(51);
    live_because(
        &query(&router, BY_REGION).await,
        "stale:SALES.PUBLIC.ORDERS",
    );
}

#[tokio::test(start_paused = true)]
async fn a_transient_table_state_error_is_retried_by_the_next_statement() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    served(&query(&router, BY_REGION).await);
    router.privileges_changed();
    store.fail(Some(TABLES));
    live_because(
        &query(&router, BY_REGION).await,
        "mirror_unreadable:SALES.PUBLIC.ORDERS",
    );
    store.fail(None);
    served(&query(&router, BY_REGION).await);
}

#[tokio::test(start_paused = true)]
async fn a_missing_policy_state_is_not_kept() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    served(&query(&router, BY_REGION).await);
    router.privileges_changed();
    store
        .0
        .mem
        .delete(&ObjectPath(format!("{POLICIES}{}.json", orders().key())))
        .await
        .unwrap();
    live_because(
        &query(&router, BY_REGION).await,
        "policy_unknown:SALES.PUBLIC.ORDERS",
    );
    policies(&store, orders(), servable()).await;
    served(&query(&router, BY_REGION).await);
}

#[tokio::test(start_paused = true)]
async fn callers_sharing_a_failed_read_go_live_and_the_next_statement_reads_again() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    store.gate(POLICIES, true);
    let (a, b, c, ()) = tokio::join!(
        query(&router, BY_REGION),
        query(&router, BY_REGION),
        query(&router, BY_REGION),
        async {
            store.entered().await;
            tokio::task::yield_now().await;
            store.release();
        }
    );
    for route in [a, b, c] {
        live_because(&route, "policy_unknown:SALES.PUBLIC.ORDERS");
    }
    served(&query(&router, BY_REGION).await);
}

#[tokio::test(start_paused = true)]
async fn a_statement_abandoned_mid_read_does_not_wedge_the_next_one() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    store.gate(POLICIES, false);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), query(&router, BY_REGION))
            .await
            .is_err()
    );
    let next = tokio::time::timeout(Duration::from_secs(1), query(&router, BY_REGION))
        .await
        .expect("the next statement reads again instead of waiting on the abandoned read");
    served(&next);
    store.release();
}

#[tokio::test(start_paused = true)]
async fn tables_read_at_different_times_are_served_at_an_instant_both_confirm() {
    let (store, clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    assert_eq!(
        served(&query(&router, BY_REGION).await),
        Some(Duration::from_secs(10))
    );
    tokio::time::advance(Duration::from_secs(4)).await;
    publish(&store, &[orders(), returns()], 3).await;
    clock.set(4);
    assert_eq!(
        served(&query(&router, JOINED).await),
        Some(Duration::from_secs(24)),
        "ORDERS is reused as read at -10 (claims -20, -10), RETURNS is read now (claims -20, 3)"
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(
        served(&query(&router, JOINED).await),
        Some(Duration::from_secs(1))
    );
}

#[tokio::test(start_paused = true)]
async fn without_reuse_both_tables_are_served_at_the_latest_instant() {
    let (store, clock, router) = mirror(Duration::ZERO, Duration::from_secs(300)).await;
    served(&query(&router, BY_REGION).await);
    publish(&store, &[orders(), returns()], 3).await;
    clock.set(4);
    assert_eq!(
        served(&query(&router, JOINED).await),
        Some(Duration::from_secs(1))
    );
}

#[tokio::test(start_paused = true)]
async fn a_read_that_ends_after_the_ttl_is_read_again_for_its_statement() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    store.gate(POLICIES, false);
    let (first, ()) = tokio::join!(query(&router, BY_REGION), async {
        store.entered().await;
        policies(&store, orders(), unknown()).await;
        tokio::time::advance(STATE_TTL + Duration::from_millis(100)).await;
        store.release();
    });
    live_because(&first, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn a_statement_joining_a_read_begun_before_a_privilege_change_reads_again() {
    let (store, _clock, router) = mirror(STATE_TTL, Duration::from_secs(300)).await;
    store.gate(POLICIES, false);
    let (early, (late, ())) = tokio::join!(query(&router, BY_REGION), async {
        store.entered().await;
        tokio::join!(query(&router, BY_REGION), async {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            policies(&store, orders(), unknown()).await;
            router.privileges_changed();
            store.release();
        })
    });
    live_because(&early, "state_changed");
    live_because(&late, "state_changed");
    live_because(
        &query(&router, BY_REGION).await,
        "policy_unknown:SALES.PUBLIC.ORDERS",
    );
}
