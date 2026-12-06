use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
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
    Config, Context, Format, Route, Router, STATE_TTL, SourceClock, Upstream, Worker, written,
};
use superheavy_store::MemoryStore;
use superheavy_translate::Allowlist;

const SECOND: i64 = 1_000_000_000;
const NOW: i64 = 1_796_407_200 * SECOND;
const BY_REGION: &str =
    "select region, sum(amount) as total from orders group by region order by region";

async fn bounded<F: std::future::Future>(paused: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), paused)
        .await
        .expect("a paused read was never released")
}

#[derive(Default)]
struct Counting {
    inner: MemoryStore,
    gets: AtomicUsize,
    failing: AtomicBool,
    hold_policy: AtomicBool,
    hold_copy: AtomicBool,
    hold_engine: AtomicBool,
    release_engine: tokio::sync::Notify,
    release_copy: tokio::sync::Notify,
    release_policy: tokio::sync::Notify,
}

#[derive(Clone, Default)]
struct Store(Arc<Counting>);

impl ObjectStore for Store {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.0.gets.fetch_add(1, Ordering::SeqCst);
        if self.0.failing.load(Ordering::SeqCst) {
            return Err(StoreError::Other("unreachable".into()));
        }
        let found = self.0.inner.get(path).await;
        if path.0.starts_with("_superheavy/policies/")
            && self.0.hold_policy.swap(false, Ordering::SeqCst)
        {
            bounded(self.0.release_policy.notified()).await;
        }
        if path.0.starts_with("_superheavy/tables/")
            && self.0.hold_copy.swap(false, Ordering::SeqCst)
        {
            bounded(self.0.release_copy.notified()).await;
        }
        found
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        self.0.inner.put(path, bytes, mode).await
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.0.inner.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.0.inner.delete(path).await
    }
}

struct Engine(Store);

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
        if self.0.0.hold_engine.swap(false, Ordering::SeqCst) {
            bounded(self.0.0.release_engine.notified()).await;
        }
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

#[derive(Default)]
struct Clock(
    AtomicI64,
    AtomicBool,
    std::sync::Mutex<Option<Arc<std::sync::Barrier>>>,
);

impl SourceClock for Clock {
    fn now(&self) -> Option<SourceInstant> {
        if self.1.load(Ordering::SeqCst) {
            return None;
        }
        let at = SourceInstant(NOW + self.0.load(Ordering::SeqCst));
        let gate = self.2.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
            gate.wait();
        }
        Some(at)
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

fn orders() -> TableRef {
    TableRef {
        source: SourceId("snowflake".into()),
        path: ["SALES", "PUBLIC", "ORDERS"]
            .map(|p| Ident(p.into()))
            .to_vec(),
    }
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

async fn policies(store: &Store, policies: TablePolicies) {
    PolicyStates::new(store)
        .write(&PolicyState {
            table: orders(),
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

async fn mirror(ttl: Duration) -> (Store, Router<Store, Engine, Clock>) {
    let store = Store::default();
    let catalog = FileCatalog::new(store.clone());
    let table = orders();
    let version = SourceVersion::new(b"o1".to_vec());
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
        before: version.clone(),
        before_at: at(-20),
        after: version.clone(),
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
            version: Some(version.clone()),
            confirms: true,
        })
        .unwrap();
    state
        .commit(
            &staged,
            MirrorTable {
                table: table.clone(),
                iceberg: IcebergLocation("memory://orders".into()),
                snapshot: SnapshotId(1),
            },
            ObjectPath("orders/metadata.json".into()),
        )
        .unwrap();
    catalog.commit(&state, None).await.unwrap();
    let record = PollRecord::new(
        table.source.clone(),
        at(-10),
        None,
        BTreeMap::from([(
            table.clone(),
            Sighting {
                at: at(-10),
                version: Some(version),
                confirms: true,
            },
        )]),
        None,
    );
    catalog.publish_poll(&record, None).await.unwrap();
    policies(&store, servable()).await;

    let mut config = Config::new(table.source.clone());
    config.state_ttl = ttl;
    let router = Router::new(
        store.clone(),
        Engine(store.clone()),
        Clock::default(),
        config,
        Allowlist::shipped(),
    )
    .unwrap();
    router.refresh().await.unwrap();
    (store, router)
}

async fn query(router: &Router<Store, Engine, Clock>) -> Route {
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
    router.serve(BY_REGION, &cx, &Snowflake).await.route
}

fn served(route: &Route) {
    match route {
        Route::Mirror(served) => {
            let body: Json = serde_json::from_slice(&served.body).unwrap();
            assert_eq!(
                body["data"]["rowset"],
                json!([["EAST", "20.25"], ["WEST", "15.50"]])
            );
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

fn gets(store: &Store) -> usize {
    store.0.gets.load(Ordering::SeqCst)
}

#[tokio::test(start_paused = true)]
async fn repeated_statements_read_no_state_from_the_store_within_the_ttl() {
    let (store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    let before = gets(&store);
    for _ in 0..20 {
        served(&query(&router).await);
    }
    assert_eq!(gets(&store), before);
}

#[tokio::test(start_paused = true)]
async fn a_zero_ttl_reads_every_table_state_for_every_statement() {
    let (store, router) = mirror(Duration::ZERO).await;
    served(&query(&router).await);
    let before = gets(&store);
    served(&query(&router).await);
    assert_eq!(
        gets(&store) - before,
        3,
        "policy state, poll record, table state"
    );
    policies(
        &store,
        TablePolicies::Unknown {
            reason: "privilege test failed".into(),
        },
    )
    .await;
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

async fn policies_read(store: &Store, seconds_ago: i64, max_age_seconds: u64) {
    PolicyStates::new(store)
        .write(&PolicyState {
            table: orders(),
            read_from: at(-seconds_ago),
            read_until: at(1 - seconds_ago),
            max_age_seconds,
            policies: servable(),
        })
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_policy_state_serves_only_within_the_age_its_poller_stamped() {
    let (store, router) = mirror(Duration::ZERO).await;
    for (seconds_ago, max_age_seconds, serves) in [
        (150, 150, true),
        (151, 150, false),
        (600, 630, true),
        (630, 630, true),
        (631, 630, false),
        (3600, 630, false),
    ] {
        policies_read(&store, seconds_ago, max_age_seconds).await;
        let route = query(&router).await;
        if serves {
            served(&route);
        } else {
            live_because(&route, "policy_unknown:SALES.PUBLIC.ORDERS");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn policy_state_from_ahead_of_the_source_clock_is_not_served() {
    let (store, router) = mirror(Duration::ZERO).await;
    policies_read(&store, -60, 630).await;
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn policy_state_that_expires_during_load_is_not_served() {
    let (store, router) = mirror(Duration::ZERO).await;
    policies_read(&store, 630, 630).await;
    store.0.hold_policy.store(true, Ordering::SeqCst);
    let mut statement = std::pin::pin!(query(&router));
    pending(statement.as_mut()).await;
    assert!(!store.0.hold_policy.load(Ordering::SeqCst));
    router.clock().0.store(SECOND, Ordering::SeqCst);
    store.0.release_policy.notify_one();
    live_because(&statement.await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn policy_expires_before_a_cached_answer_is_returned() {
    let (store, router) = mirror(Duration::ZERO).await;
    policies_read(&store, 630, 630).await;
    served(&query(&router).await);
    store.0.hold_copy.store(true, Ordering::SeqCst);
    let mut statement = std::pin::pin!(query(&router));
    pending(statement.as_mut()).await;
    assert!(!store.0.hold_copy.load(Ordering::SeqCst));
    router.clock().0.store(SECOND, Ordering::SeqCst);
    store.0.release_copy.notify_one();
    live_because(&statement.await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn policy_expires_before_a_new_answer_is_returned() {
    let (store, router) = mirror(Duration::ZERO).await;
    policies_read(&store, 630, 630).await;
    store.0.hold_engine.store(true, Ordering::SeqCst);
    let mut statement = std::pin::pin!(query(&router));
    pending(statement.as_mut()).await;
    assert!(!store.0.hold_engine.load(Ordering::SeqCst));
    router.clock().0.store(SECOND, Ordering::SeqCst);
    store.0.release_engine.notify_one();
    live_because(&statement.await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn policy_clock_resample_rejects_a_policy_that_became_future_dated() {
    let (store, router) = mirror(Duration::ZERO).await;
    policies_read(&store, 10, 630).await;
    store.0.hold_engine.store(true, Ordering::SeqCst);
    let mut statement = std::pin::pin!(query(&router));
    pending(statement.as_mut()).await;
    assert!(!store.0.hold_engine.load(Ordering::SeqCst));
    router.clock().0.store(-60 * SECOND, Ordering::SeqCst);
    store.0.release_engine.notify_one();
    live_because(&statement.await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn policy_state_without_stamp_expires_after_legacy_limit() {
    let (store, router) = mirror(Duration::ZERO).await;
    policies_read(&store, 150, 630).await;
    let key = ObjectPath(format!("_superheavy/policies/{}.json", orders().key()));
    let mut state: Json = serde_json::from_slice(&store.get(&key).await.unwrap().bytes).unwrap();
    state.as_object_mut().unwrap().remove("max_age_seconds");
    store
        .put(
            &key,
            serde_json::to_vec(&state).unwrap(),
            PutMode::Overwrite,
        )
        .await
        .unwrap();
    served(&query(&router).await);
    router.clock().0.store(1, Ordering::SeqCst);
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

async fn policies_stamped(store: &Store, seconds_ago: i64, max_age: Option<Json>) {
    let mut state = serde_json::to_value(PolicyState {
        table: orders(),
        read_from: at(-seconds_ago),
        read_until: at(1 - seconds_ago),
        max_age_seconds: 150,
        policies: servable(),
    })
    .unwrap();
    let object = state.as_object_mut().unwrap();
    match max_age {
        None => {
            object.remove("max_age_seconds");
        }
        Some(v) => {
            object.insert("max_age_seconds".into(), v);
        }
    }
    store
        .put(
            &ObjectPath(format!("_superheavy/policies/{}.json", orders().key())),
            serde_json::to_vec(&state).unwrap(),
            PutMode::Overwrite,
        )
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_forged_extreme_or_future_policy_stamp_is_never_served() {
    let (store, router) = mirror(Duration::ZERO).await;
    let big: Json = serde_json::from_str("18446744073709551616").unwrap();
    let cases: Vec<(i64, Option<Json>, bool)> = vec![
        (10, None, true),
        (150, None, true),
        (151, None, false),
        (10, Some(json!(-1)), false),
        (10, Some(Json::Null), false),
        (10, Some(json!("630")), false),
        (10, Some(json!(630.0)), false),
        (10, Some(json!(1e30)), false),
        (10, Some(big), false),
        (0, Some(json!(0)), true),
        (1, Some(json!(0)), false),
        (7230, Some(json!(7230)), true),
        (7231, Some(json!(7230)), false),
        (10, Some(json!(7231)), false),
        (10, Some(json!(u64::MAX)), false),
        (-1, Some(json!(630)), false),
        (-3600, Some(json!(0)), false),
    ];
    for (ago, value, serves) in cases {
        policies_stamped(&store, ago, value.clone()).await;
        let route = query(&router).await;
        match (serves, &route) {
            (true, Route::Mirror(_)) => served(&route),
            (false, Route::Live(reason)) => {
                assert_eq!(
                    reason, "policy_unknown:SALES.PUBLIC.ORDERS",
                    "{ago} {value:?}"
                )
            }
            _ => panic!("{ago}s ago, max age {value:?}: expected serves={serves}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_policy_change_is_withdrawn_once_the_ttl_passes() {
    let (store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    let mut live = servable();
    if let TablePolicies::Read(p) = &mut live {
        p.live.insert("aggregation_policy".into());
    }
    policies(&store, live).await;
    tokio::time::advance(STATE_TTL).await;
    live_because(&query(&router).await, "policy_live:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn a_privilege_change_through_the_router_withdraws_at_once() {
    let (store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    policies(
        &store,
        TablePolicies::Unknown {
            reason: "privilege test failed".into(),
        },
    )
    .await;
    router.privileges_changed();
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn a_write_through_the_router_fences_at_once() {
    let (_store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    router.wrote(&written("insert into orders values (5, 'SOUTH', 1.00)"));
    assert!(matches!(query(&router).await, Route::Live(_)));
}

async fn poll_again(store: &Store, router: &Router<Store, Engine, Clock>, offset: i64) {
    let catalog = FileCatalog::new(store.clone());
    let table = orders();
    let record = PollRecord::new(
        table.source.clone(),
        at(offset),
        None,
        BTreeMap::from([(
            table.clone(),
            Sighting {
                at: at(offset),
                version: Some(SourceVersion::new(b"o1".to_vec())),
                confirms: true,
            },
        )]),
        None,
    );
    let latest = catalog
        .latest_poll(&table.source)
        .await
        .unwrap()
        .map(|(_, token)| token);
    catalog
        .publish_poll(&record, latest.as_ref())
        .await
        .unwrap();
    PolicyStates::new(store)
        .write(&PolicyState {
            table: orders(),
            read_from: at(offset - 1),
            read_until: at(offset),
            max_age_seconds: 150,
            policies: servable(),
        })
        .await
        .unwrap();
    tokio::time::advance(STATE_TTL + Duration::from_secs(1)).await;
    router.refresh().await.unwrap();
}

async fn routes_after_a_write(clock_known_at_write: bool) -> Vec<String> {
    let (store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    router
        .clock()
        .1
        .store(!clock_known_at_write, Ordering::SeqCst);
    router.wrote(&written("insert into orders values (5, 'SOUTH', 1.00)"));
    if !clock_known_at_write {
        assert!(matches!(query(&router).await, Route::Live(_)));
    }
    router.clock().1.store(false, Ordering::SeqCst);
    let mut routes = Vec::new();
    for offset in [10, 60, 3600, 86_400, 172_800] {
        router.clock().0.store(offset * SECOND, Ordering::SeqCst);
        poll_again(&store, &router, offset - 5).await;
        routes.push(match query(&router).await {
            Route::Live(reason) => format!("+{offset}s live:{reason}"),
            Route::Mirror(_) => format!("+{offset}s mirror"),
        });
    }
    routes
}

#[tokio::test(start_paused = true)]
async fn a_write_at_a_known_clock_lifts_after_a_later_poll() {
    let routes = routes_after_a_write(true).await;
    assert!(routes.iter().all(|r| r.ends_with("mirror")), "{routes:?}");
}

#[tokio::test(start_paused = true)]
async fn a_write_while_the_clock_is_unknown_lifts_after_a_poll_past_the_next_known_clock() {
    let routes = routes_after_a_write(false).await;
    assert_eq!(routes[0], "+10s live:write_fence:SALES.PUBLIC.ORDERS");
    assert!(
        routes[1..].iter().all(|r| r.ends_with("mirror")),
        "{routes:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_delayed_clock_reading_never_places_a_later_write_before_it_returned() {
    let (store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    let gate = Arc::new(std::sync::Barrier::new(2));
    *router.clock().2.lock().unwrap() = Some(gate.clone());
    std::thread::scope(|scope| {
        scope.spawn(|| router.wrote(&written("insert into other_table values (1)")));
        gate.wait();
        router.clock().0.store(20 * SECOND, Ordering::SeqCst);
        router.clock().1.store(true, Ordering::SeqCst);
        let (done, complete) = std::sync::mpsc::channel();
        let router = &router;
        scope.spawn(move || {
            router.wrote(&written("insert into orders values (5, 'SOUTH', 1.00)"));
            let _ = done.send(());
        });
        let _ = complete.recv_timeout(Duration::from_secs(1));
        gate.wait();
    });
    router.clock().0.store(22 * SECOND, Ordering::SeqCst);
    router.clock().1.store(false, Ordering::SeqCst);
    poll_again(&store, &router, 5).await;
    live_because(&query(&router).await, "write_fence:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn an_unreadable_state_fails_closed_and_is_not_kept() {
    let (store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    store.0.failing.store(true, Ordering::SeqCst);
    router.privileges_changed();
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
    store.0.failing.store(false, Ordering::SeqCst);
    served(&query(&router).await);
}

async fn pending<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}

async fn unknown(store: &Store) {
    policies(
        store,
        TablePolicies::Unknown {
            reason: "privilege test failed".into(),
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn statements_waiting_on_a_read_from_before_a_privilege_change_go_live() {
    let (store, router) = mirror(STATE_TTL).await;
    let before = gets(&store);
    store.0.hold_policy.store(true, Ordering::SeqCst);
    let mut leader = std::pin::pin!(query(&router));
    let mut follower = std::pin::pin!(query(&router));
    pending(leader.as_mut()).await;
    pending(follower.as_mut()).await;
    assert_eq!(gets(&store), before + 1);
    unknown(&store).await;
    router.privileges_changed();
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
    store.0.release_policy.notify_one();
    let (leader, follower) = tokio::join!(leader, follower);
    live_because(&leader, "state_changed");
    live_because(&follower, "state_changed");
}

#[tokio::test(start_paused = true)]
async fn a_read_that_ends_after_the_ttl_is_not_served() {
    let (store, router) = mirror(STATE_TTL).await;
    store.0.hold_policy.store(true, Ordering::SeqCst);
    let mut leader = std::pin::pin!(query(&router));
    pending(leader.as_mut()).await;
    unknown(&store).await;
    tokio::time::advance(STATE_TTL - Duration::from_millis(1)).await;
    let mut follower = std::pin::pin!(query(&router));
    pending(follower.as_mut()).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
    store.0.release_policy.notify_one();
    let (leader, follower) = tokio::join!(leader, follower);
    live_because(&leader, "policy_unknown:SALES.PUBLIC.ORDERS");
    live_because(&follower, "policy_unknown:SALES.PUBLIC.ORDERS");
}

#[tokio::test(start_paused = true)]
async fn a_write_fence_in_the_store_is_honoured_once_the_ttl_passes() {
    for ttl in [Duration::ZERO, STATE_TTL] {
        let (store, router) = mirror(ttl).await;
        served(&query(&router).await);
        let catalog = FileCatalog::new(store);
        let (mut state, token) = catalog.load(&orders()).await.unwrap().unwrap();
        state.fence(at(0));
        catalog.commit(&state, Some(&token)).await.unwrap();
        if ttl.is_zero() {
            live_because(&query(&router).await, "write_fence:SALES.PUBLIC.ORDERS");
        }
        tokio::time::advance(STATE_TTL).await;
        live_because(&query(&router).await, "write_fence:SALES.PUBLIC.ORDERS");
    }
}

#[tokio::test(start_paused = true)]
async fn a_reused_policy_state_is_still_aged_by_the_source_clock() {
    let (store, router) = mirror(STATE_TTL).await;
    served(&query(&router).await);
    let before = gets(&store);
    router.clock().0.store(140 * SECOND + 1, Ordering::SeqCst);
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
    assert_eq!(gets(&store), before);
}

#[tokio::test(start_paused = true)]
async fn a_missing_policy_state_is_not_reused() {
    let (store, router) = mirror(STATE_TTL).await;
    let key = ObjectPath(format!("_superheavy/policies/{}.json", orders().key()));
    store.delete(&key).await.unwrap();
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
    policies(&store, servable()).await;
    served(&query(&router).await);
}

#[tokio::test(start_paused = true)]
async fn a_privilege_change_while_the_copy_state_is_read_sends_the_statement_live() {
    let (store, router) = mirror(STATE_TTL).await;
    store.0.hold_copy.store(true, Ordering::SeqCst);
    let mut statement = std::pin::pin!(query(&router));
    pending(statement.as_mut()).await;
    assert!(!store.0.hold_copy.load(Ordering::SeqCst));
    unknown(&store).await;
    router.privileges_changed();
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
    store.0.release_copy.notify_one();
    live_because(&statement.await, "state_changed");
}

#[tokio::test(start_paused = true)]
async fn a_statement_whose_reads_span_two_privilege_changes_goes_live() {
    let (store, router) = mirror(STATE_TTL).await;
    store.0.hold_policy.store(true, Ordering::SeqCst);
    let mut statement = std::pin::pin!(query(&router));
    pending(statement.as_mut()).await;
    router.privileges_changed();
    served(&query(&router).await);
    unknown(&store).await;
    router.privileges_changed();
    live_because(&query(&router).await, "policy_unknown:SALES.PUBLIC.ORDERS");
    store.0.release_policy.notify_one();
    live_because(&statement.await, "state_changed");
}

#[tokio::test(start_paused = true)]
async fn a_privilege_change_while_the_engine_runs_sends_the_statement_live() {
    let (store, router) = mirror(STATE_TTL).await;
    store.0.hold_engine.store(true, Ordering::SeqCst);
    let mut statement = std::pin::pin!(query(&router));
    pending(statement.as_mut()).await;
    assert!(!store.0.hold_engine.load(Ordering::SeqCst));
    router.privileges_changed();
    store.0.release_engine.notify_one();
    live_because(&statement.await, "state_changed");
}
