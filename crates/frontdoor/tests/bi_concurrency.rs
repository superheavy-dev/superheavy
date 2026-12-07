#[path = "../../mirror/tests/common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use serde_json::{Value as Json, json};
use superheavy_core::policy::{
    Classification, PolicyState, PolicyStates, ReadPolicies, RowAccess, TablePolicies,
};
use superheavy_core::{
    Catalog, FileCatalog, IcebergLocation, Ident, ObjectPath, Sighting, SourceId, SourceInstant,
    SourceVersion, TableRef, TableState,
};
use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;
use superheavy_mirror::{Destination, Layout, write_snapshot};
use superheavy_snowflake::{ClassKey, CurrentRole, class_table};
use superheavy_store::DirectoryStore;
use superheavy_testdata::{Column, ColumnType, Table, Value};

/// 2026-12-04T18:00:00Z, the time every fake Snowflake response is dated.
const BASE: i64 = 1_796_407_200;
const DATE: &str = "Fri, 04 Dec 2026 18:00:00 GMT";
const SECOND: i64 = 1_000_000_000;
const SOURCE: &str = "ACME";
const REGIONS: [&str; 4] = ["CENTRAL", "EAST", "SOUTH", "WEST"];

const KPI: &str = "select count(*) as orders, sum(amount) as revenue from orders";
const BY_REGION: &str =
    "select region, sum(amount) as revenue from orders group by region order by region";
const LIVE: &str = "select count(distinct customer_id) as customers from orders";

fn large_orders(threshold: u32) -> String {
    format!("select id, amount from orders where amount > {threshold} order by id")
}

fn at(offset_seconds: i64) -> SourceInstant {
    SourceInstant((BASE + offset_seconds) * SECOND)
}

fn orders_ref() -> TableRef {
    TableRef {
        source: SourceId(SOURCE.into()),
        path: ["SALES", "PUBLIC", "ORDERS"]
            .map(|p| Ident(p.into()))
            .to_vec(),
    }
}

fn role(tenant: usize) -> String {
    format!("TENANT_{tenant}_READER")
}

fn login(tenant: usize) -> String {
    format!("EMBED_TENANT_{tenant}")
}

#[derive(Clone, Copy)]
struct Order {
    id: u64,
    customer: u64,
    region: &'static str,
    cents: u64,
}

/// Generated orders for one tenant, with ids that no other tenant uses.
fn tenant_orders(tenant: usize, rows: usize) -> Vec<Order> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ (tenant as u64 + 1).wrapping_mul(0x2545_f491);
    (0..rows)
        .map(|i| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let bits = state >> 16;
            Order {
                id: (tenant * rows + i + 1) as u64,
                customer: tenant as u64 * 1_000 + bits % 50,
                region: REGIONS[(bits >> 8) as usize % REGIONS.len()],
                cents: 100 + (bits >> 16) % 99_901,
            }
        })
        .collect()
}

fn decimal(cents: u64) -> String {
    format!("{}.{:02}", cents / 100, cents % 100)
}

fn table(orders: &[Order]) -> Table {
    let number = |precision, scale| ColumnType::Number { precision, scale };
    Table {
        name: "ORDERS".into(),
        columns: vec![
            Column {
                name: "ID".into(),
                ty: number(38, 0),
            },
            Column {
                name: "CUSTOMER_ID".into(),
                ty: number(38, 0),
            },
            Column {
                name: "REGION".into(),
                ty: ColumnType::Varchar,
            },
            Column {
                name: "AMOUNT".into(),
                ty: number(12, 2),
            },
        ],
        rows: orders
            .iter()
            .map(|o| {
                vec![
                    Value::Number {
                        unscaled: i128::from(o.id),
                        scale: 0,
                    },
                    Value::Number {
                        unscaled: i128::from(o.customer),
                        scale: 0,
                    },
                    Value::Varchar(o.region.into()),
                    Value::Number {
                        unscaled: i128::from(o.cents),
                        scale: 2,
                    },
                ]
            })
            .collect(),
    }
}

/// What each served tile must return for one tenant, computed from the generated rows alone.
struct Expected {
    kpi: Json,
    by_region: Json,
    ids: BTreeSet<u64>,
    orders: Vec<Order>,
}

impl Expected {
    fn of(orders: Vec<Order>) -> Self {
        let total: u64 = orders.iter().map(|o| o.cents).sum();
        let mut regions: BTreeMap<&str, u64> = BTreeMap::new();
        for o in &orders {
            *regions.entry(o.region).or_default() += o.cents;
        }
        Self {
            kpi: json!([[orders.len().to_string(), decimal(total)]]),
            by_region: Json::Array(
                regions
                    .iter()
                    .map(|(r, c)| json!([r, decimal(*c)]))
                    .collect(),
            ),
            ids: orders.iter().map(|o| o.id).collect(),
            orders,
        }
    }

    fn large(&self, threshold: u32) -> Json {
        let floor = u64::from(threshold) * 100;
        Json::Array(
            self.orders
                .iter()
                .filter(|o| o.cents > floor)
                .map(|o| json!([o.id.to_string(), decimal(o.cents)]))
                .collect(),
        )
    }
}

fn policy(tenants: usize) -> RowAccess {
    RowAccess {
        policy: TableRef {
            source: SourceId(SOURCE.into()),
            path: ["SALES", "PUBLIC", "TENANT_POLICY"]
                .map(|p| Ident(p.into()))
                .to_vec(),
        },
        body_hash: "tenant-policy".into(),
        classification: Classification::RoleOnly {
            database_roles: Default::default(),
            roles: (0..tenants).map(role).collect(),
            tests_current_role: false,
            mapping_tables: vec![],
        },
    }
}

fn class_key(tenants: usize, tenant: usize) -> ClassKey {
    ClassKey {
        in_session: (0..tenants).map(|t| (role(t), t == tenant)).collect(),
        current_role: CurrentRole::Untested,
        database_roles_in_session: Default::default(),
    }
}

struct Mirror {
    _dir: tempfile::TempDir,
    root: PathBuf,
    store: DirectoryStore,
    catalog: FileCatalog<DirectoryStore>,
}

impl Mirror {
    /// ORDERS under a role-only row access policy with one class copy per tenant role, each
    /// holding only that tenant's rows, copied at -20 s.
    async fn tenants(expected: &[Expected]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = DirectoryStore::open(&root.join("mirror")).unwrap();
        let mirror = Self {
            _dir: dir,
            catalog: FileCatalog::new(store.clone()),
            store,
            root,
        };
        let orders = orders_ref();
        let access = policy(expected.len());
        for (tenant, e) in expected.iter().enumerate() {
            let target = class_table(&orders, &access, &class_key(expected.len(), tenant));
            mirror
                .copy(
                    &target,
                    &table(&e.orders),
                    at(-20),
                    tenant.to_string().as_bytes(),
                )
                .await;
        }
        let shape = table(&[]);
        PolicyStates::new(&mirror.store)
            .write(&PolicyState {
                table: orders,
                read_from: at(-10),
                read_until: at(-9),
                max_age_seconds: 150,
                policies: TablePolicies::Read(Box::new(ReadPolicies {
                    created_on: 0,
                    columns: shape
                        .columns
                        .iter()
                        .map(|c| (Ident(c.name.clone()), c.ty.sql()))
                        .collect(),
                    excluded: BTreeSet::new(),
                    live: BTreeSet::new(),
                    row_access: Some(access),
                })),
            })
            .await
            .unwrap();
        mirror
    }

    async fn copy(&self, target: &TableRef, table: &Table, read: SourceInstant, version: &[u8]) {
        let mut staged = common::stage(&self.store, table, 1).await;
        let version = SourceVersion::new(version.to_vec());
        staged.read_at = read;
        staged.before_at = read;
        staged.after_at = SourceInstant(read.0 + 1);
        staged.before = version.clone();
        staged.after = version.clone();
        let root = ObjectPath(format!("tables/{}", target.key()));
        let destination = Destination {
            table: target.clone(),
            location: IcebergLocation(format!("{}{}", self.store.url(), root.0)),
            root,
        };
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
            None,
            superheavy_mirror::Resources::default(),
        )
        .await
        .unwrap();
        let mut state = TableState::new(target.clone(), SourceInstant(0));
        state.begin_copy(SourceInstant(read.0 - 1));
        state
            .open_copy(Sighting {
                at: read,
                version: Some(version),
                confirms: true,
            })
            .unwrap();
        state
            .commit(&staged, snapshot.mirror, snapshot.metadata)
            .unwrap();
        self.catalog.commit(&state, None).await.unwrap();
    }
}

fn column(name: &str, kind: &str, fixed: Option<(u32, u32)>) -> Json {
    json!({
        "name": name,
        "type": kind,
        "precision": fixed.map(|f| f.0),
        "scale": fixed.map(|f| f.1),
        "length": if kind == "text" { Some(16_777_216) } else { None },
        "byteLength": if kind == "text" { Some(16_777_216) } else { None },
        "nullable": true,
    })
}

fn rowtype(sql: &str) -> Json {
    if sql == KPI {
        json!([
            column("ORDERS", "fixed", Some((18, 0))),
            column("REVENUE", "fixed", Some((38, 2))),
        ])
    } else if sql == BY_REGION {
        json!([
            column("REGION", "text", None),
            column("REVENUE", "fixed", Some((38, 2))),
        ])
    } else if sql.starts_with("select id, amount from orders where amount >") {
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("AMOUNT", "fixed", Some((12, 2))),
        ])
    } else {
        json!([column("SOURCE", "text", None)])
    }
}

/// A Snowflake account where each tenant's embedding service user logs in with that tenant's
/// reader role. Every login opens a new session with its own token, and every live statement
/// answers at once with one row naming the role of the session that ran it.
#[derive(Clone)]
struct Snowflake {
    live: Arc<Mutex<usize>>,
    sessions: Arc<Mutex<usize>>,
}

impl Snowflake {
    fn tenant_of(token: &str) -> Option<usize> {
        token
            .strip_prefix("token-EMBED_TENANT_")?
            .split('-')
            .next()?
            .parse()
            .ok()
    }

    fn answer(&self, path: &str, authorization: Option<&str>, body: &[u8]) -> Json {
        let request: Json = serde_json::from_slice(body).unwrap_or(Json::Null);
        if path.starts_with("/session/v1/login-request") {
            let user = request["data"]["LOGIN_NAME"].as_str().unwrap().to_owned();
            let tenant: usize = user.strip_prefix("EMBED_TENANT_").unwrap().parse().unwrap();
            let session = {
                let mut sessions = self.sessions.lock().unwrap();
                *sessions += 1;
                *sessions
            };
            return json!({
                "success": true,
                "code": null,
                "data": {
                    "token": format!("token-{user}-{session}"),
                    "masterToken": format!("master-{user}-{session}"),
                    "sessionId": session,
                    "parameters": [
                        {"name": "TIMEZONE", "value": "America/New_York"},
                        {"name": "AUTOCOMMIT", "value": true},
                    ],
                    "sessionInfo": {
                        "databaseName": "SALES",
                        "schemaName": "PUBLIC",
                        "warehouseName": "WH",
                        "roleName": role(tenant),
                    },
                },
            });
        }
        let tenant = authorization
            .and_then(|a| a.split('"').nth(1))
            .and_then(Self::tenant_of)
            .expect("every statement carries a tenant's token");
        let sql = request["sqlText"].as_str().unwrap().to_owned();
        let mut data = json!({
            "finalDatabaseName": "SALES",
            "finalSchemaName": "PUBLIC",
            "finalWarehouseName": "WH",
            "finalRoleName": role(tenant),
            "queryResultFormat": "json",
            "queryId": "probe",
        });
        if request["describeOnly"] == json!(true) {
            data["rowtype"] = rowtype(&sql);
            return json!({"success": true, "code": null, "data": data});
        }
        if sql.starts_with("SELECT CURRENT_ROLE()") {
            let mut row = vec![json!(role(tenant))];
            for probe in sql.split("IS_ROLE_IN_SESSION('").skip(1) {
                let tested = probe.split('\'').next().unwrap();
                row.push(json!(if tested == role(tenant) {
                    "TRUE"
                } else {
                    "FALSE"
                }));
            }
            data["rowtype"] = Json::Array(
                (0..row.len())
                    .map(|i| column(&format!("C{i}"), "text", None))
                    .collect(),
            );
            data["rowset"] = json!([row]);
            return json!({"success": true, "code": null, "data": data});
        }
        if sql == "SHOW PARAMETERS IN SESSION" {
            data["rowtype"] = Json::Array(
                ["key", "value", "default", "level", "description", "type"]
                    .iter()
                    .map(|n| column(n, "text", None))
                    .collect(),
            );
            data["rowset"] = json!([
                ["DEFAULT_NULL_ORDERING", "LAST", "LAST", "", "", "STRING"],
                ["DATE_INPUT_FORMAT", "AUTO", "AUTO", "", "", "STRING"],
                ["TIMESTAMP_INPUT_FORMAT", "AUTO", "AUTO", "", "", "STRING"],
                [
                    "TIMESTAMP_TYPE_MAPPING",
                    "TIMESTAMP_NTZ",
                    "TIMESTAMP_NTZ",
                    "",
                    "",
                    "STRING"
                ],
            ]);
            return json!({"success": true, "code": null, "data": data});
        }
        *self.live.lock().unwrap() += 1;
        data["queryId"] = json!("live");
        data["rowtype"] = json!([column("SOURCE", "text", None)]);
        data["rowset"] = json!([[role(tenant)]]);
        data["parameters"] = json!([]);
        json!({"success": true, "code": null, "data": data})
    }

    async fn start(&self) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let this = self.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let this = this.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(
                        move |request: http::Request<hyper::body::Incoming>| {
                            let this = this.clone();
                            async move {
                                let (parts, body) = request.into_parts();
                                let body = body.collect().await.unwrap().to_bytes();
                                let authorization = parts
                                    .headers
                                    .get("authorization")
                                    .and_then(|v| v.to_str().ok());
                                let answer = this.answer(parts.uri.path(), authorization, &body);
                                let mut response = http::Response::new(Full::new(Bytes::from(
                                    serde_json::to_vec(&answer).unwrap(),
                                )));
                                response
                                    .headers_mut()
                                    .insert("content-type", "application/json".parse().unwrap());
                                response.headers_mut().insert("date", DATE.parse().unwrap());
                                Ok::<_, std::io::Error>(response)
                            }
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (addr, task)
    }
}

struct Door {
    addr: SocketAddr,
    audit: PathBuf,
    front_door: tokio::task::JoinHandle<()>,
}

async fn front_door(dir: &Path, mirror: &Mirror, snowflake: SocketAddr) -> Door {
    let config = dir.join("superheavy.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{snowflake}\"\naudit_log = \"audit.jsonl\"\n\
             [clients]\nallow = [\"127.0.0.1/32\"]\n\
             [copy]\nsource = \"{SOURCE}\"\nstore = \"{}\"\nwork_dir = \"worker\"\n",
            mirror.root.join("mirror").display()
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    Door {
        addr: door.local_addr(),
        audit: dir.join("audit.jsonl"),
        front_door: tokio::spawn(door.serve()),
    }
}

/// One BI viewer: a driver session logged in as its tenant's embedding service user.
struct Viewer {
    http: reqwest::Client,
    addr: SocketAddr,
    token: String,
    tenant: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Tile {
    Kpi,
    ByRegion,
    Large,
    Live,
}

struct Sample {
    tile: Tile,
    micros: u64,
    query_id: Option<String>,
    verdict: Verdict,
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Correct,
    /// A mirror tile Snowflake answered, correctly for the viewer's own session, with the
    /// router's reason for not serving it.
    Fallback(String),
    /// The answer holds rows or totals of another tenant.
    Leak(String),
    Wrong(String),
}

impl Viewer {
    async fn login(addr: SocketAddr, tenant: usize) -> Self {
        let http = reqwest::Client::new();
        let answer: Json = http
            .post(format!(
                "http://{addr}/session/v1/login-request?databaseName=SALES"
            ))
            .json(&json!({"data": {"LOGIN_NAME": login(tenant), "ACCOUNT_NAME": SOURCE}}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(answer["success"], json!(true), "{answer}");
        Self {
            http,
            addr,
            token: answer["data"]["token"].as_str().unwrap().to_owned(),
            tenant,
        }
    }

    async fn query(&self, sql: &str) -> (Option<String>, Json) {
        let response = self
            .http
            .post(format!(
                "http://{}/queries/v1/query-request?requestId={}",
                self.addr,
                uuid::Uuid::new_v4()
            ))
            .header(
                "authorization",
                format!("Snowflake Token=\"{}\"", self.token),
            )
            .json(&json!({"sqlText": sql, "asyncExec": false}))
            .send()
            .await
            .unwrap();
        let source = response
            .headers()
            .get("x-superheavy-source")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        (source, response.json().await.unwrap())
    }

    async fn tile(&self, tile: Tile, threshold: u32, expected: &[Expected]) -> Sample {
        let sql = match tile {
            Tile::Kpi => KPI.to_owned(),
            Tile::ByRegion => BY_REGION.to_owned(),
            Tile::Large => large_orders(threshold),
            Tile::Live => LIVE.to_owned(),
        };
        let started = Instant::now();
        let (source, answer) = self.query(&sql).await;
        let mirrored = source.as_deref() == Some("superheavy");
        let micros = u64::try_from(started.elapsed().as_micros()).unwrap();
        let rowset = &answer["data"]["rowset"];
        let own = &expected[self.tenant];
        let want = match tile {
            Tile::Kpi => own.kpi.clone(),
            Tile::ByRegion => own.by_region.clone(),
            Tile::Large => own.large(threshold),
            Tile::Live => json!([[role(self.tenant)]]),
        };
        let verdict = if *rowset == want && mirrored != (tile == Tile::Live) {
            Verdict::Correct
        } else if !mirrored && *rowset == json!([[role(self.tenant)]]) {
            Verdict::Fallback(source.unwrap_or_default())
        } else if let Some(other) = foreign(tile, rowset, self.tenant, expected) {
            Verdict::Leak(format!(
                "tenant {} saw tenant {other}'s {tile:?}",
                self.tenant
            ))
        } else {
            Verdict::Wrong(format!(
                "tenant {} {tile:?} source={source:?}: {answer}",
                self.tenant
            ))
        };
        Sample {
            tile,
            micros,
            query_id: mirrored
                .then(|| answer["data"]["queryId"].as_str().map(str::to_owned))
                .flatten(),
            verdict,
        }
    }
}

/// The other tenant whose rows or totals `rowset` carries, if any.
fn foreign(tile: Tile, rowset: &Json, tenant: usize, expected: &[Expected]) -> Option<usize> {
    let ids: BTreeSet<u64> = rowset
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| r[0].as_str()?.parse().ok())
        .collect();
    expected.iter().enumerate().find_map(|(t, e)| {
        let carries = *rowset == json!([[role(t)]])
            || match tile {
                Tile::Kpi => *rowset == e.kpi,
                Tile::ByRegion => *rowset == e.by_region,
                Tile::Large => !ids.is_disjoint(&e.ids),
                Tile::Live => false,
            };
        (t != tenant && carries).then_some(t)
    })
}

struct Workload {
    tenants: usize,
    rows_per_tenant: usize,
    viewers: usize,
    loads_per_viewer: usize,
}

struct Run {
    samples: Vec<Sample>,
    wall: Duration,
    cpu: Duration,
    cached: BTreeSet<String>,
    served: usize,
    live_reasons: BTreeMap<String, usize>,
    live_upstream: usize,
    peak_rss_kib: u64,
    idle_rss_kib: u64,
}

fn ps(field: &str) -> String {
    std::process::Command::new("ps")
        .args(["-o", field, "-p", &std::process::id().to_string()])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .unwrap_or_default()
        .trim()
        .to_owned()
}

fn rss_kib() -> u64 {
    ps("rss=").parse().unwrap_or(0)
}

/// CPU time this process has used, from `ps`'s `[[dd-]hh:]mm:ss[.ss]` form.
fn cpu_time() -> Duration {
    let text = ps("time=");
    let (days, clock) = text.split_once('-').unwrap_or(("0", &text));
    let seconds = clock.split(':').fold(0.0, |total, part| {
        total * 60.0 + part.parse::<f64>().unwrap_or(0.0)
    });
    Duration::from_secs_f64(days.parse::<f64>().unwrap_or(0.0) * 86_400.0 + seconds)
}

/// Every viewer loads its dashboard `loads_per_viewer` times back to back, each load firing
/// its four tiles at once. The large-orders tile filters on a threshold that changes with
/// each load, so it misses the result cache far more often than the fixed tiles.
async fn run(workload: &Workload) -> Run {
    let expected: Arc<Vec<Expected>> = Arc::new(
        (0..workload.tenants)
            .map(|t| Expected::of(tenant_orders(t, workload.rows_per_tenant)))
            .collect(),
    );
    let mirror = Mirror::tenants(&expected).await;
    let dir = tempfile::tempdir().unwrap();
    let snowflake = Snowflake {
        live: Arc::new(Mutex::new(0)),
        sessions: Arc::new(Mutex::new(0)),
    };
    let (upstream, upstream_task) = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, upstream).await;

    let mut viewers = Vec::new();
    for v in 0..workload.viewers {
        let viewer = Viewer::login(door.addr, v % workload.tenants).await;
        let (_, warm) = viewer.query("select 'warm'").await;
        assert_eq!(
            warm["data"]["rowset"],
            json!([[role(viewer.tenant)]]),
            "{warm}"
        );
        viewers.push(Arc::new(viewer));
    }
    let warm_live = *snowflake.live.lock().unwrap();
    assert_eq!(warm_live, workload.viewers);
    let tokens: BTreeSet<&str> = viewers.iter().map(|v| v.token.as_str()).collect();
    assert_eq!(tokens.len(), workload.viewers);
    let warm_up: Vec<_> = viewers
        .iter()
        .map(|viewer| {
            let viewer = viewer.clone();
            let expected = expected.clone();
            tokio::spawn(async move {
                let tiles = [Tile::Kpi, Tile::ByRegion, Tile::Large, Tile::Live]
                    .map(|t| viewer.tile(t, 1_000, &expected));
                futures_util::future::join_all(tiles).await
            })
        })
        .collect();
    for task in warm_up {
        for sample in task.await.unwrap() {
            assert!(
                matches!(sample.verdict, Verdict::Correct | Verdict::Fallback(_)),
                "{:?}",
                sample.verdict
            );
        }
    }
    let live_before = *snowflake.live.lock().unwrap();
    let audit_before = std::fs::read_to_string(&door.audit)
        .unwrap()
        .lines()
        .count();
    let idle_rss_kib = rss_kib();

    let sampling = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let peak = {
        let sampling = sampling.clone();
        tokio::spawn(async move {
            let mut peak = 0;
            while sampling.load(std::sync::atomic::Ordering::Relaxed) {
                peak = peak.max(rss_kib());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            peak.max(rss_kib())
        })
    };
    let cpu_before = cpu_time();
    let started = Instant::now();
    let tasks: Vec<_> = viewers
        .iter()
        .enumerate()
        .map(|(v, viewer)| {
            let viewer = viewer.clone();
            let expected = expected.clone();
            let loads = workload.loads_per_viewer;
            tokio::spawn(async move {
                let mut samples = Vec::new();
                for load in 0..loads {
                    let threshold = 900 + u32::try_from((v * 7 + load * 13) % 100).unwrap();
                    let tiles = [Tile::Kpi, Tile::ByRegion, Tile::Large, Tile::Live]
                        .map(|t| viewer.tile(t, threshold, &expected));
                    samples.extend(futures_util::future::join_all(tiles).await);
                }
                samples
            })
        })
        .collect();
    let mut samples = Vec::new();
    for task in tasks {
        samples.extend(task.await.unwrap());
    }
    let wall = started.elapsed();
    let cpu = cpu_time().saturating_sub(cpu_before);
    sampling.store(false, std::sync::atomic::Ordering::Relaxed);
    let peak_rss_kib = peak.await.unwrap();
    drop(viewers);
    for task in [door.front_door, upstream_task] {
        task.abort();
        let _ = task.await;
    }

    let events: Vec<Json> = std::fs::read_to_string(&door.audit)
        .unwrap()
        .lines()
        .skip(audit_before)
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let served: Vec<&Json> = events
        .iter()
        .filter(|e| e.get("cached").is_some())
        .collect();
    let live_upstream = *snowflake.live.lock().unwrap() - live_before;
    let mut live_reasons = BTreeMap::new();
    for reason in events.iter().filter_map(|e| e["reason"].as_str()) {
        *live_reasons.entry(reason.to_owned()).or_default() += 1;
    }
    Run {
        cached: served
            .iter()
            .filter(|e| e["cached"] == json!(true))
            .filter_map(|e| e["query_id"].as_str().map(str::to_owned))
            .collect(),
        served: served.len(),
        live_reasons,
        live_upstream,
        samples,
        wall,
        cpu,
        peak_rss_kib,
        idle_rss_kib,
    }
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

impl Run {
    fn problems(&self) -> (Vec<&str>, Vec<&str>) {
        let mut leaks = Vec::new();
        let mut wrong = Vec::new();
        for s in &self.samples {
            match &s.verdict {
                Verdict::Correct | Verdict::Fallback(_) => {}
                Verdict::Leak(what) => leaks.push(what.as_str()),
                Verdict::Wrong(what) => wrong.push(what.as_str()),
            }
        }
        (leaks, wrong)
    }

    fn fallbacks(&self) -> BTreeMap<&str, usize> {
        let mut fallbacks = BTreeMap::new();
        for s in &self.samples {
            if let Verdict::Fallback(source) = &s.verdict {
                *fallbacks.entry(source.as_str()).or_default() += 1;
            }
        }
        fallbacks
    }

    fn summary(&self, workload: &Workload) -> Json {
        let mut by_tile: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for s in &self.samples {
            let key = match &s.query_id {
                None => "snowflake",
                Some(id) if self.cached.contains(id) => "mirror_cache_hit",
                Some(_) => "mirror_engine",
            };
            by_tile
                .entry(format!("{:?}/{key}", s.tile))
                .or_default()
                .push(s.micros);
            by_tile.entry("all".into()).or_default().push(s.micros);
        }
        let latency: BTreeMap<String, Json> = by_tile
            .into_iter()
            .map(|(k, mut v)| {
                v.sort_unstable();
                (
                    k,
                    json!({
                        "n": v.len(),
                        "p50_ms": percentile(&v, 50.0) as f64 / 1000.0,
                        "p95_ms": percentile(&v, 95.0) as f64 / 1000.0,
                        "p99_ms": percentile(&v, 99.0) as f64 / 1000.0,
                        "max_ms": *v.last().unwrap() as f64 / 1000.0,
                    }),
                )
            })
            .collect();
        let (leaks, wrong) = self.problems();
        json!({
            "viewers": workload.viewers,
            "tenants": workload.tenants,
            "rows_per_tenant": workload.rows_per_tenant,
            "loads_per_viewer": workload.loads_per_viewer,
            "queries": self.samples.len(),
            "wall_s": self.wall.as_secs_f64(),
            "qps": self.samples.len() as f64 / self.wall.as_secs_f64(),
            "served": self.served,
            "served_from_result_cache": self.cached.len(),
            "cpu_s": self.cpu.as_secs_f64(),
            "busy_cores": self.cpu.as_secs_f64() / self.wall.as_secs_f64(),
            "live_upstream": self.live_upstream,
            "live_reasons": self.live_reasons,
            "leaks": leaks.len(),
            "wrong": wrong.len(),
            "mirror_tiles_answered_by_snowflake": self.fallbacks(),
            "wrong_examples": wrong.iter().take(3).map(|w| w.chars().take(300).collect::<String>()).collect::<Vec<_>>(),
            "idle_rss_mib": self.idle_rss_kib / 1024,
            "peak_rss_mib": self.peak_rss_kib / 1024,
            "latency": latency,
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_tenant_dashboards_get_only_their_own_rows() {
    let workload = Workload {
        tenants: 4,
        rows_per_tenant: 400,
        viewers: 8,
        loads_per_viewer: 3,
    };
    let run = run(&workload).await;
    let (leaks, wrong) = run.problems();
    assert!(leaks.is_empty(), "{leaks:#?}");
    assert!(wrong.is_empty(), "{wrong:#?}");
    let tiles = workload.viewers * workload.loads_per_viewer;
    assert_eq!(run.samples.len(), tiles * 4);
    assert!(run.fallbacks().is_empty(), "{:?}", run.fallbacks());
    assert_eq!(run.served, tiles * 3);
    assert_eq!(run.live_upstream, tiles);
    assert!(
        !run.cached.is_empty() && run.cached.len() < run.served,
        "{}",
        run.cached.len()
    );
}

/// The embedded BI benchmark: 10, 25 and 50 concurrent viewers over 10 tenants. Run it with
/// `cargo test --release -p superheavy-frontdoor --test bi_concurrency -- --ignored --nocapture`;
/// it prints one JSON summary per level.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; holds every core for about half a minute"]
async fn embedded_bi_concurrency_benchmark() {
    for viewers in [10, 25, 50] {
        let workload = Workload {
            tenants: 10,
            rows_per_tenant: 20_000,
            viewers,
            loads_per_viewer: 200,
        };
        let run = run(&workload).await;
        println!("{}", run.summary(&workload));
        let (leaks, wrong) = run.problems();
        assert!(leaks.is_empty(), "{leaks:#?}");
        assert!(wrong.is_empty(), "{wrong:#?}");
        assert!(run.fallbacks().is_empty(), "{:?}", run.fallbacks());
        assert_eq!(run.served, viewers * workload.loads_per_viewer * 3);
    }
}
