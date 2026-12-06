#[path = "../../mirror/tests/common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use serde_json::{Value as Json, json};
use superheavy_core::policy::{
    Classification, PolicyState, PolicyStates, ReadPolicies, RowAccess, TablePolicies,
};
use superheavy_core::{
    Catalog, FileCatalog, IcebergLocation, Ident, MirrorTable, ObjectPath, PollRecord, Sighting,
    SourceId, SourceInstant, SourceVersion, TableRef, TableState,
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

fn at(offset_seconds: i64) -> SourceInstant {
    SourceInstant((BASE + offset_seconds) * SECOND)
}

fn table_ref(name: &str) -> TableRef {
    TableRef {
        source: SourceId(SOURCE.into()),
        path: ["SALES", "PUBLIC", name].map(|p| Ident(p.into())).to_vec(),
    }
}

fn number(unscaled: i128, scale: u8) -> Value {
    Value::Number { unscaled, scale }
}

fn text(s: &str) -> Value {
    Value::Varchar(s.into())
}

fn orders(rows: &[(i128, &str, i128)]) -> Table {
    Table {
        name: "ORDERS".into(),
        columns: vec![
            Column {
                name: "ID".into(),
                ty: ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            },
            Column {
                name: "REGION".into(),
                ty: ColumnType::Varchar,
            },
            Column {
                name: "AMOUNT".into(),
                ty: ColumnType::Number {
                    precision: 10,
                    scale: 2,
                },
            },
        ],
        rows: rows
            .iter()
            .map(|(id, region, amount)| vec![number(*id, 0), text(region), number(*amount, 2)])
            .collect(),
    }
}

fn standard_orders() -> Table {
    orders(&[
        (1, "WEST", 1050),
        (2, "EAST", 2025),
        (3, "WEST", 500),
        (4, "NORTH", 775),
    ])
}

fn regions() -> Table {
    Table {
        name: "REGIONS".into(),
        columns: vec![
            Column {
                name: "REGION".into(),
                ty: ColumnType::Varchar,
            },
            Column {
                name: "MANAGER".into(),
                ty: ColumnType::Varchar,
            },
        ],
        rows: vec![
            vec![text("WEST"), text("Avery")],
            vec![text("EAST"), text("Jordan")],
            vec![text("NORTH"), text("Riley")],
        ],
    }
}

fn big() -> Table {
    Table {
        name: "BIG".into(),
        columns: vec![Column {
            name: "N".into(),
            ty: ColumnType::Number {
                precision: 38,
                scale: 0,
            },
        }],
        rows: vec![
            vec![number(2, 0)],
            vec![number(100_000_000_000_000_000_000, 0)],
        ],
    }
}

fn policy_columns(table: &Table) -> Vec<(Ident, String)> {
    table
        .columns
        .iter()
        .map(|c| (Ident(c.name.clone()), c.ty.sql()))
        .collect()
}

struct Mirror {
    _dir: tempfile::TempDir,
    root: PathBuf,
    store: DirectoryStore,
    catalog: FileCatalog<DirectoryStore>,
}

impl Mirror {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = DirectoryStore::open(&root.join("mirror")).unwrap();
        Self {
            _dir: dir,
            catalog: FileCatalog::new(store.clone()),
            store,
            root,
        }
    }

    /// Commits `table` as the copy of `target` that read the source at `read`, at `version`.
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
        let loaded = self.catalog.load(target).await.unwrap();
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
            None => (TableState::new(target.clone(), SourceInstant(0)), None),
        };
        state.begin_copy(SourceInstant(read.0 - 1));
        state
            .open_copy(Sighting {
                at: read,
                version: Some(version),
                confirms: true,
            })
            .unwrap();
        state
            .commit(&staged, snapshot.mirror.clone(), snapshot.metadata.clone())
            .unwrap();
        self.catalog.commit(&state, token.as_ref()).await.unwrap();
        let _: MirrorTable = snapshot.mirror;
    }

    /// Publishes a poll that read each table at its instant and version.
    async fn poll(&self, reads: &[(&TableRef, SourceInstant, &[u8])]) {
        let source = SourceId(SOURCE.into());
        let previous = self.catalog.latest_poll(&source).await.unwrap();
        let tables: BTreeMap<TableRef, Sighting> = reads
            .iter()
            .map(|(t, at, v)| {
                (
                    (*t).clone(),
                    Sighting {
                        at: *at,
                        version: Some(SourceVersion::new(v.to_vec())),
                        confirms: true,
                    },
                )
            })
            .collect();
        let requested = reads.iter().map(|(_, at, _)| *at).min().unwrap();
        let record = PollRecord::new(
            source,
            requested,
            None,
            tables,
            previous.as_ref().map(|(r, _)| r),
        );
        self.catalog
            .publish_poll(&record, previous.as_ref().map(|(_, t)| t))
            .await
            .unwrap();
    }

    async fn policies(
        &self,
        target: &TableRef,
        table: &Table,
        excluded: &[&str],
        row_access: Option<RowAccess>,
    ) {
        self.policy_state(
            target,
            TablePolicies::Read(Box::new(ReadPolicies {
                created_on: 0,
                columns: policy_columns(table),
                excluded: excluded.iter().map(|c| Ident((*c).into())).collect(),
                live: BTreeSet::new(),
                row_access,
            })),
        )
        .await;
    }

    async fn policy_state(&self, target: &TableRef, policies: TablePolicies) {
        PolicyStates::new(&self.store)
            .write(&PolicyState {
                table: target.clone(),
                read_from: at(-10),
                read_until: at(-9),
                max_age_seconds: 150,
                policies,
            })
            .await
            .unwrap();
    }

    /// ORDERS and REGIONS, each copied at -20 s and confirmed by one poll at -10 s.
    async fn standard() -> Self {
        let mirror = Self::new();
        let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
        mirror.copy(&o, &standard_orders(), at(-20), b"o1").await;
        mirror.copy(&r, &regions(), at(-20), b"r1").await;
        mirror.policies(&o, &standard_orders(), &[], None).await;
        mirror.policies(&r, &regions(), &[], None).await;
        mirror
            .poll(&[(&o, at(-10), b"o1"), (&r, at(-10), b"r1")])
            .await;
        mirror
    }
}

#[derive(Clone, Debug)]
struct Received {
    sql: String,
    describe_only: bool,
}

struct FakeState {
    format: &'static str,
    login_parameters: Json,
    rowtypes: HashMap<String, Json>,
    refused: HashSet<String>,
    held: BTreeSet<String>,
    /// (database, database role) pairs the session's roles hold.
    held_database_roles: BTreeSet<(String, String)>,
    current_role: String,
    current_database: Option<String>,
    session_parameters: Vec<(String, String)>,
    received: Vec<Received>,
}

#[derive(Clone)]
struct Snowflake(Arc<Mutex<FakeState>>);

impl Snowflake {
    fn new(format: &'static str) -> Self {
        Self(Arc::new(Mutex::new(FakeState {
            format,
            login_parameters: json!([
                {"name": "TIMEZONE", "value": "America/New_York"},
                {"name": "AUTOCOMMIT", "value": true},
                {"name": "DATE_OUTPUT_FORMAT", "value": "YYYY-MM-DD"},
            ]),
            rowtypes: HashMap::new(),
            refused: HashSet::new(),
            held: BTreeSet::new(),
            held_database_roles: BTreeSet::new(),
            current_role: "ANALYST".into(),
            current_database: Some("SALES".into()),
            session_parameters: vec![
                ("DEFAULT_NULL_ORDERING".into(), "LAST".into()),
                ("DATE_INPUT_FORMAT".into(), "AUTO".into()),
                ("TIMESTAMP_INPUT_FORMAT".into(), "AUTO".into()),
                ("TIMESTAMP_TYPE_MAPPING".into(), "TIMESTAMP_NTZ".into()),
            ],
            received: Vec::new(),
        })))
    }

    fn describes(&self, sql: &str, rowtype: Json) {
        self.0.lock().unwrap().rowtypes.insert(sql.into(), rowtype);
    }

    fn received(&self) -> Vec<Received> {
        self.0.lock().unwrap().received.clone()
    }

    fn ran(&self, sql: &str) -> usize {
        self.received()
            .iter()
            .filter(|r| !r.describe_only && r.sql == sql)
            .count()
    }

    fn answer(&self, path: &str, body: &[u8]) -> Json {
        let mut state = self.0.lock().unwrap();
        if path.starts_with("/session/v1/login-request") {
            return json!({
                "success": true,
                "code": null,
                "data": {
                    "token": "token-1",
                    "masterToken": "master-1",
                    "sessionId": 41,
                    "parameters": state.login_parameters,
                    "sessionInfo": {
                        "databaseName": state.current_database,
                        "schemaName": "PUBLIC",
                        "warehouseName": "WH",
                        "roleName": state.current_role,
                    },
                },
            });
        }
        let request: Json = serde_json::from_slice(body).unwrap();
        let sql = request["sqlText"].as_str().unwrap().to_owned();
        let describe_only = request["describeOnly"] == json!(true);
        state.received.push(Received {
            sql: sql.clone(),
            describe_only,
        });
        let names = json!({
            "finalDatabaseName": state.current_database,
            "finalSchemaName": "PUBLIC",
            "finalWarehouseName": "WH",
            "finalRoleName": state.current_role,
        });
        let rows = |rowtype: Json, rowset: Json| {
            let mut data = names.clone();
            data["rowtype"] = rowtype;
            data["rowset"] = rowset;
            data["queryResultFormat"] = json!("json");
            data["queryId"] = json!("probe");
            json!({"success": true, "code": null, "data": data})
        };
        if describe_only {
            if state.refused.contains(&sql) {
                return json!({"success": false, "code": "002003", "data": null,
                    "message": "SQL compilation error: Object does not exist or not authorized."});
            }
            let rowtype = state
                .rowtypes
                .get(&sql)
                .cloned()
                .unwrap_or_else(|| json!([column("SOURCE", "text", None)]));
            let mut data = names.clone();
            data["rowtype"] = rowtype;
            return json!({"success": true, "code": null, "data": data});
        }
        if let Some(probe) = sql.strip_prefix("SELECT CURRENT_ROLE()") {
            let (roles, database_roles) = probe
                .split_once(", CURRENT_DATABASE()")
                .map_or((probe, None), |(r, d)| (r, Some(d)));
            let held = |yes: bool| json!(if yes { "TRUE" } else { "FALSE" });
            let mut row = vec![json!(state.current_role)];
            for test in roles.split("IS_ROLE_IN_SESSION('").skip(1) {
                let role = test.split('\'').next().unwrap();
                row.push(held(state.held.contains(role)));
            }
            if let Some(database_roles) = database_roles {
                row.push(json!(state.current_database));
                for test in database_roles
                    .split("IS_DATABASE_ROLE_IN_SESSION('")
                    .skip(1)
                {
                    let role = test.split('\'').next().unwrap();
                    let current = state.current_database.clone();
                    row.push(held(current.is_some_and(|d| {
                        state.held_database_roles.contains(&(d, role.to_string()))
                    })));
                }
            }
            let rowtype: Vec<Json> = (0..row.len())
                .map(|i| column(&format!("C{i}"), "text", None))
                .collect();
            return rows(json!(rowtype), json!([row]));
        }
        if sql == "SHOW PARAMETERS IN SESSION" {
            let rowset: Vec<Json> = state
                .session_parameters
                .iter()
                .map(|(k, v)| json!([k, v, v, "", "", "STRING"]))
                .collect();
            let rowtype: Vec<Json> = ["key", "value", "default", "level", "description", "type"]
                .iter()
                .map(|n| column(n, "text", None))
                .collect();
            return rows(json!(rowtype), json!(rowset));
        }
        let mut data = names;
        data["queryId"] = json!(format!("live-{}", state.received.len()));
        data["rowtype"] = json!([column("SOURCE", "text", None)]);
        data["rowset"] = json!([["snowflake"]]);
        data["queryResultFormat"] = json!(state.format);
        data["parameters"] = json!([]);
        json!({"success": true, "code": null, "data": data})
    }

    async fn start(&self) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let this = self.clone();
        tokio::spawn(async move {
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
                                let answer = this.answer(parts.uri.path(), &body);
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
        addr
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

struct Door {
    addr: SocketAddr,
    audit: PathBuf,
    fallbacks: Arc<superheavy_telemetry::Fallbacks>,
    metrics: SocketAddr,
    _front_door: tokio::task::JoinHandle<()>,
}

async fn front_door(dir: &Path, mirror: &Mirror, snowflake: SocketAddr, extra: &str) -> Door {
    let config = dir.join("front-door.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{snowflake}\"\naudit_log = \"audit.jsonl\"\n\
             metrics = \"127.0.0.1:0\"\n\
             [clients]\nallow = [\"127.0.0.1/32\"]\n\
             [mirror]\nsource = \"{SOURCE}\"\nstore = \"{}\"\nwork_dir = \"worker\"\n{extra}",
            mirror.root.join("mirror").display()
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let addr = door.local_addr();
    Door {
        addr,
        audit: dir.join("audit.jsonl"),
        fallbacks: door.fallbacks(),
        metrics: door.metrics_addr().unwrap(),
        _front_door: tokio::spawn(door.serve()),
    }
}

struct Client {
    http: reqwest::Client,
    addr: SocketAddr,
}

struct Answer {
    source: Option<String>,
    json: Json,
}

impl Client {
    async fn login(door: &Door) -> Self {
        let client = Self {
            http: reqwest::Client::new(),
            addr: door.addr,
        };
        let answer: Json = client
            .http
            .post(format!(
                "http://{}/session/v1/login-request?databaseName=SALES",
                client.addr
            ))
            .json(&json!({"data": {"LOGIN_NAME": "ALICE", "ACCOUNT_NAME": "ACME"}}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(answer["success"], json!(true));
        client
    }

    async fn query(&self, sql: &str) -> Answer {
        self.request(json!({"sqlText": sql, "asyncExec": false}))
            .await
    }

    async fn request(&self, body: Json) -> Answer {
        let response = self
            .http
            .post(format!(
                "http://{}/queries/v1/query-request?requestId={}",
                self.addr,
                uuid::Uuid::new_v4()
            ))
            .header("authorization", "Snowflake Token=\"token-1\"")
            .json(&body)
            .send()
            .await
            .unwrap();
        let source = response
            .headers()
            .get("x-superheavy-source")
            .map(|v| v.to_str().unwrap().to_owned());
        Answer {
            source,
            json: response.json().await.unwrap(),
        }
    }

    /// Runs one live statement so the session's result format is known.
    async fn warm(&self) {
        let answer = self.query("select 'warm'").await;
        assert_eq!(answer.json["data"]["rowset"], json!([["snowflake"]]));
    }
}

fn mirrored(answer: &Answer) -> bool {
    answer.source.as_deref() == Some("mirror")
}

fn live_because(answer: &Answer, reason: &str) {
    assert_eq!(
        answer.source.as_deref(),
        Some(format!("live; reason={reason}").as_str()),
        "{}",
        answer.json
    );
    assert_eq!(answer.json["data"]["rowset"], json!([["snowflake"]]));
}

fn audit(door: &Door) -> Vec<Json> {
    std::fs::read_to_string(&door.audit)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

const BY_REGION: &str =
    "select region, sum(amount) as total from orders group by region order by region";

fn by_region_rowtype() -> Json {
    json!([
        column("REGION", "text", None),
        column("TOTAL", "fixed", Some((38, 2))),
    ])
}

async fn setup(format: &'static str) -> (tempfile::TempDir, Mirror, Snowflake, Door) {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::standard().await;
    let snowflake = Snowflake::new(format);
    snowflake.describes(BY_REGION, by_region_rowtype());
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    (dir, mirror, snowflake, door)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_session_gets_snowflakes_json_rowset_from_the_mirror() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    let first = client.query(BY_REGION).await;
    live_because(&first, "result_format_unknown");
    let answer = client.query(BY_REGION).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    let data = &answer.json["data"];
    assert_eq!(answer.json["success"], json!(true));
    assert_eq!(data["queryResultFormat"], json!("json"));
    assert_eq!(
        data["rowset"],
        json!([["EAST", "20.25"], ["NORTH", "7.75"], ["WEST", "15.50"]])
    );
    assert_eq!(data["rowtype"], by_region_rowtype());
    assert_eq!(data["total"], json!(3));
    assert_eq!(data["finalDatabaseName"], json!("SALES"));
    assert_eq!(snowflake.ran(BY_REGION), 1);
    assert!(
        snowflake
            .received()
            .iter()
            .any(|r| r.describe_only && r.sql == BY_REGION)
    );
}

fn integers(column: &dyn arrow_array::Array) -> Vec<i64> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int8Type, Int16Type, Int32Type, Int64Type};
    if let Some(a) = column.as_primitive_opt::<Int8Type>() {
        return a.values().iter().map(|v| i64::from(*v)).collect();
    }
    if let Some(a) = column.as_primitive_opt::<Int16Type>() {
        return a.values().iter().map(|v| i64::from(*v)).collect();
    }
    if let Some(a) = column.as_primitive_opt::<Int32Type>() {
        return a.values().iter().map(|v| i64::from(*v)).collect();
    }
    column.as_primitive::<Int64Type>().values().to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_arrow_session_gets_snowflakes_arrow_encoding_from_the_mirror() {
    use arrow_array::cast::AsArray;

    let (_dir, _mirror, _snowflake, door) = setup("arrow").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(BY_REGION).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    let data = &answer.json["data"];
    assert_eq!(data["queryResultFormat"], json!("arrow"));
    assert!(data.get("rowset").is_none());
    let ipc = base64::engine::general_purpose::STANDARD
        .decode(data["rowsetBase64"].as_str().unwrap())
        .unwrap();
    let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(ipc), None).unwrap();
    let schema = reader.schema();
    assert_eq!(schema.field(0).metadata()["logicalType"], "TEXT");
    assert_eq!(schema.field(1).metadata()["logicalType"], "FIXED");
    assert_eq!(schema.field(1).metadata()["scale"], "2");
    let (mut regions, mut totals) = (Vec::new(), Vec::new());
    for batch in reader {
        let batch = batch.unwrap();
        regions.extend(
            batch
                .column(0)
                .as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_owned()),
        );
        totals.extend(integers(batch.column(1)));
    }
    assert_eq!(regions, ["EAST", "NORTH", "WEST"]);
    assert_eq!(totals, [2025, 775, 1550]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_is_a_cache_hit_until_a_new_copy_is_pinned() {
    let (_dir, mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    let again = client.query(BY_REGION).await;
    assert!(mirrored(&again));
    let served: Vec<bool> = audit(&door)
        .iter()
        .filter(|e| e.get("cached").is_some())
        .map(|e| e["cached"].as_bool().unwrap())
        .collect();
    assert_eq!(served, [false, true]);

    let o = table_ref("ORDERS");
    let changed = orders(&[(1, "WEST", 1050), (2, "EAST", 9999)]);
    mirror.copy(&o, &changed, at(-8), b"o2").await;
    mirror
        .poll(&[(&o, at(-5), b"o2"), (&table_ref("REGIONS"), at(-5), b"r1")])
        .await;
    let after = client.query(BY_REGION).await;
    assert!(mirrored(&after), "{:?} {}", after.source, after.json);
    assert_eq!(
        after.json["data"]["rowset"],
        json!([["EAST", "99.99"], ["WEST", "10.50"]])
    );
    assert_eq!(snowflake.ran(BY_REGION), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_older_than_the_tolerance_goes_live() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    mirror.copy(&o, &standard_orders(), at(-400), b"o1").await;
    mirror.policies(&o, &standard_orders(), &[], None).await;
    mirror.poll(&[(&o, at(-200), b"o1")]).await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(BY_REGION, by_region_rowtype());
    let addr = snowflake.start().await;

    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));

    let strict = tempfile::tempdir().unwrap();
    let door = front_door(
        strict.path(),
        &mirror,
        addr,
        "[mirror.tolerances]\n\"SALES.PUBLIC.ORDERS\" = 120\n",
    )
    .await;
    let client = Client::login(&door).await;
    client.warm().await;
    live_because(&client.query(BY_REGION).await, "stale:SALES.PUBLIC.ORDERS");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tolerance_under_a_minute_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::standard().await;
    let config = dir.path().join("front-door.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://127.0.0.1:9\"\naudit_log = \"a.jsonl\"\n\
             [clients]\nallow = [\"127.0.0.1/32\"]\n\
             [mirror]\nsource = \"{SOURCE}\"\nstore = \"{}\"\nwork_dir = \"w\"\ntolerance_seconds = 59\n",
            mirror.root.join("mirror").display()
        ),
    )
    .unwrap();
    let refused = FrontDoor::bind(Config::load(&config).unwrap()).await;
    assert!(refused.is_err());
}

const JOINED: &str = "select o.id, r.manager from orders o join regions r on o.region = r.region \
                      where o.amount > 6 order by o.id";

#[tokio::test(flavor = "multi_thread")]
async fn tables_are_joined_only_at_an_instant_both_are_known_to_equal() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
    mirror.copy(&o, &standard_orders(), at(-30), b"o1").await;
    mirror.copy(&r, &regions(), at(-25), b"r1").await;
    mirror.policies(&o, &standard_orders(), &[], None).await;
    mirror.policies(&r, &regions(), &[], None).await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(
        JOINED,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("MANAGER", "text", None)
        ]),
    );
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    live_because(&client.query(JOINED).await, "no_common_instant");

    mirror.poll(&[(&o, at(-12), b"o1")]).await;
    mirror.poll(&[(&r, at(-11), b"r1")]).await;
    live_because(&client.query(JOINED).await, "no_common_instant");

    mirror
        .poll(&[(&o, at(-5), b"o1"), (&r, at(-5), b"r1")])
        .await;
    let answer = client.query(JOINED).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(
        answer.json["data"]["rowset"],
        json!([["1", "Avery"], ["2", "Jordan"], ["4", "Riley"]])
    );
    let served = audit(&door)
        .into_iter()
        .find(|e| e.get("staleness_ms").is_some())
        .unwrap();
    let staleness = served["staleness_ms"].as_u64().unwrap();
    assert!((5_000..60_000).contains(&staleness), "{staleness}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recopy_keeps_serving_the_replaced_snapshot_until_the_new_one_shares_an_instant() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
    mirror.copy(&o, &standard_orders(), at(-60), b"o1").await;
    mirror.copy(&r, &regions(), at(-55), b"r1").await;
    mirror.policies(&o, &standard_orders(), &[], None).await;
    mirror.policies(&r, &regions(), &[], None).await;
    mirror
        .poll(&[(&o, at(-40), b"o1"), (&r, at(-40), b"r1")])
        .await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(
        JOINED,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("MANAGER", "text", None)
        ]),
    );
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let before = json!([["1", "Avery"], ["2", "Jordan"], ["4", "Riley"]]);
    let answer = client.query(JOINED).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], before);

    let changed = orders(&[
        (1, "WEST", 100),
        (2, "EAST", 2025),
        (3, "WEST", 500),
        (4, "NORTH", 775),
    ]);
    mirror.copy(&o, &changed, at(-20), b"o2").await;
    let answer = client.query(JOINED).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], before);

    mirror
        .poll(&[(&o, at(-5), b"o2"), (&r, at(-5), b"r1")])
        .await;
    let answer = client.query(JOINED).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(
        answer.json["data"]["rowset"],
        json!([["2", "Jordan"], ["4", "Riley"]])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_through_the_front_door_holds_its_tables_until_a_later_poll() {
    let (_dir, mirror, _snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    let insert = client
        .query("insert into orders values (5, 'SOUTH', 1.00)")
        .await;
    assert_eq!(insert.json["data"]["rowset"], json!([["snowflake"]]));
    live_because(
        &client.query(BY_REGION).await,
        "write_fence:SALES.PUBLIC.ORDERS",
    );
    let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
    mirror
        .poll(&[(&o, at(30), b"o1"), (&r, at(30), b"r1")])
        .await;
    assert!(mirrored(&client.query(BY_REGION).await));
}

#[tokio::test(flavor = "multi_thread")]
async fn ddl_and_unsupported_statements_go_to_snowflake_unchanged() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let ddl = client.query("create table t2 (a int)").await;
    assert_eq!(ddl.json["data"]["rowset"], json!([["snowflake"]]));
    assert_eq!(snowflake.ran("create table t2 (a int)"), 1);
    let random = client.query("select random() from orders").await;
    assert!(
        random
            .source
            .unwrap()
            .starts_with("live; reason=unsupported")
    );
    let unmirrored = client.query("select * from customers").await;
    assert!(unmirrored.source.unwrap().starts_with("live; reason="));
    assert!(
        snowflake.received().iter().all(|r| !r.describe_only),
        "nothing refused by the translator is described"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_engine_error_falls_back_to_snowflake() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let b = table_ref("BIG");
    mirror.copy(&b, &big(), at(-20), b"b1").await;
    mirror.policies(&b, &big(), &[], None).await;
    let snowflake = Snowflake::new("json");
    let sql = "select n * n as p from big";
    snowflake.describes(sql, json!([column("P", "fixed", Some((38, 0)))]));
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(sql).await;
    live_because(&answer, "engine_error");
    assert_eq!(answer.json["success"], json!(true));
    assert_eq!(snowflake.ran(sql), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn text_cast_to_date_is_served_only_in_iso_form() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    let table = orders(&[
        (1, "2025-01-01", 100),
        (2, "infinity", 200),
        (3, "epoch", 300),
    ]);
    mirror.copy(&o, &table, at(-20), b"o1").await;
    mirror.policies(&o, &table, &[], None).await;
    let snowflake = Snowflake::new("json");
    let iso = "select region::date as d from orders where id = 1";
    let loose = [
        "select region::date as d from orders where id = 2",
        "select (region || '')::date as d from orders where id = 3",
        "with c(v) as (select region from orders where id = 2) select v::date as d from c",
    ];
    for sql in std::iter::once(iso).chain(loose) {
        snowflake.describes(sql, json!([column("D", "date", None)]));
    }
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(iso).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], json!([["20089"]]));
    for sql in loose {
        live_because(&client.query(sql).await, "temporal_text");
        assert_eq!(snowflake.ran(sql), 1, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limit_that_may_have_cut_rows_goes_live() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let cut = "select region from orders limit 2";
    let whole = "select region from orders limit 10";
    let exact = "select region from orders limit 4";
    for sql in [cut, whole, exact] {
        snowflake.describes(sql, json!([column("REGION", "text", None)]));
    }
    let client = Client::login(&door).await;
    client.warm().await;
    live_because(&client.query(cut).await, "limit_reached");
    for sql in [whole, exact] {
        let answer = client.query(sql).await;
        assert!(
            mirrored(&answer),
            "{sql}: {:?} {}",
            answer.source,
            answer.json
        );
        let mut rows: Vec<String> = answer.json["data"]["rowset"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r[0].as_str().unwrap().to_owned())
            .collect();
        rows.sort();
        assert_eq!(rows, ["EAST", "NORTH", "WEST", "WEST"], "{sql}");
        assert_eq!(snowflake.ran(sql), 0, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ordered_limit_is_served_when_it_cuts_between_distinct_sort_keys() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let id = json!([column("ID", "fixed", Some((38, 0)))]);
    let region = json!([column("REGION", "text", None)]);
    let served = [
        (
            "select id from orders order by region limit 2",
            id.clone(),
            json!([["2"], ["4"]]),
        ),
        (
            "select region from orders order by region desc limit 2",
            region.clone(),
            json!([["WEST"], ["WEST"]]),
        ),
        (
            "select id from orders order by amount desc fetch first 3 rows only",
            id.clone(),
            json!([["2"], ["1"], ["4"]]),
        ),
    ];
    let tied = "select id from orders order by region desc limit 1";
    for (sql, rowtype, _) in &served {
        snowflake.describes(sql, rowtype.clone());
    }
    snowflake.describes(tied, id.clone());
    let client = Client::login(&door).await;
    client.warm().await;
    for (sql, _, rows) in &served {
        let answer = client.query(sql).await;
        assert!(
            mirrored(&answer),
            "{sql}: {:?} {}",
            answer.source,
            answer.json
        );
        assert_eq!(answer.json["data"]["rowset"], *rows, "{sql}");
        assert_eq!(snowflake.ran(sql), 0, "{sql}");
    }
    live_because(&client.query(tied).await, "limit_reached");
    assert_eq!(snowflake.ran(tied), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn limit_and_fetch_are_served_only_when_they_cut_no_rows() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let region = json!([column("REGION", "text", None)]);
    let total = json!([column("TOTAL", "fixed", Some((18, 0)))]);
    let three = "region <> 'NORTH'";
    let two = "region = 'WEST'";
    let served = vec![
        (
            "select count(*) as total from orders fetch next 1 rows only".to_owned(),
            total.clone(),
            json!([["4"]]),
        ),
        (
            "select count(*) as total from orders limit 1".to_owned(),
            total.clone(),
            json!([["4"]]),
        ),
        (
            format!("select region from orders where {two} order by region fetch next 2 rows only"),
            region.clone(),
            json!([["WEST"], ["WEST"]]),
        ),
        (
            format!("select region from orders where {two} order by region limit 2"),
            region.clone(),
            json!([["WEST"], ["WEST"]]),
        ),
        (
            "select region from orders order by region fetch 10".to_owned(),
            region.clone(),
            json!([["EAST"], ["NORTH"], ["WEST"], ["WEST"]]),
        ),
        (
            "select region from orders where region = 'SOUTH' fetch next 0 rows only".to_owned(),
            region.clone(),
            json!([]),
        ),
        (
            "select region from orders fetch next 0 rows only".to_owned(),
            region.clone(),
            json!([]),
        ),
        (
            "select region from orders limit 0".to_owned(),
            region.clone(),
            json!([]),
        ),
    ];
    let cut = [
        format!("select region from orders where {three} order by region fetch next 2 rows only"),
        format!("select region from orders where {three} order by region limit 2"),
    ];
    for (sql, rowtype, _) in &served {
        snowflake.describes(sql, rowtype.clone());
    }
    for sql in &cut {
        snowflake.describes(sql, region.clone());
    }
    let offset = "select region from orders order by region offset 0 rows fetch next 10 rows only";
    snowflake.describes(offset, region.clone());
    let client = Client::login(&door).await;
    client.warm().await;
    for (sql, _, rows) in &served {
        let answer = client.query(sql).await;
        assert!(
            mirrored(&answer),
            "{sql}: {:?} {}",
            answer.source,
            answer.json
        );
        assert_eq!(answer.json["data"]["rowset"], *rows, "{sql}");
        assert_eq!(snowflake.ran(sql), 0, "{sql}");
    }
    for sql in &cut {
        live_because(&client.query(sql).await, "limit_reached");
        assert_eq!(snowflake.ran(sql), 1, "{sql}");
    }
    live_because(&client.query(offset).await, "unsupported:OFFSET");
}

const ZERO_ROW_PROBES: [&str; 3] = [
    "select region, sum(amount) as total from orders group by region order by region limit 0",
    "select top 0 region, sum(amount) as total from orders group by region order by region",
    "select region, sum(amount) as total from orders group by region order by region fetch first 0 rows only",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_row_limit_on_a_non_empty_table_is_answered_from_the_mirror() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    for sql in ZERO_ROW_PROBES {
        snowflake.describes(sql, by_region_rowtype());
    }
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    for sql in ZERO_ROW_PROBES {
        let answer = client.query(sql).await;
        assert!(
            mirrored(&answer),
            "{sql}: {:?} {}",
            answer.source,
            answer.json
        );
        let data = &answer.json["data"];
        assert_eq!(answer.json["success"], json!(true), "{sql}");
        assert_eq!(data["queryResultFormat"], json!("json"), "{sql}");
        assert_eq!(data["rowset"], json!([]), "{sql}");
        assert_eq!(data["rowtype"], by_region_rowtype(), "{sql}");
        assert_eq!(data["total"], json!(0), "{sql}");
        assert_eq!(snowflake.ran(sql), 0, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_row_limit_in_an_arrow_session_carries_snowflakes_column_types() {
    let (_dir, _mirror, snowflake, door) = setup("arrow").await;
    for sql in ZERO_ROW_PROBES {
        snowflake.describes(sql, by_region_rowtype());
    }
    let client = Client::login(&door).await;
    client.warm().await;
    for sql in ZERO_ROW_PROBES {
        let answer = client.query(sql).await;
        assert!(
            mirrored(&answer),
            "{sql}: {:?} {}",
            answer.source,
            answer.json
        );
        let data = &answer.json["data"];
        assert_eq!(data["queryResultFormat"], json!("arrow"), "{sql}");
        assert_eq!(data["rowtype"], by_region_rowtype(), "{sql}");
        assert_eq!(data["total"], json!(0), "{sql}");
        assert_eq!(data["rowsetBase64"], json!(""), "{sql}");
        assert_eq!(snowflake.ran(sql), 0, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mirrored_answer_carries_every_rowtype_field_snowflake_described() {
    let golden: Json = serde_json::from_str(include_str!(
        "../../snowflake/tests/recorded/results/empty.json"
    ))
    .unwrap();
    let empty = "select id as n, 'x' as s from orders limit 0";
    let one = "select id as n, 'x' as s from orders where id = 1";
    for (format, rowset) in [("json", "rowset"), ("arrow", "rowsetBase64")] {
        let (_dir, _mirror, snowflake, door) = setup(format).await;
        let expected = &golden[format];
        snowflake.describes(empty, expected["rowtype"].clone());
        snowflake.describes(one, expected["rowtype"].clone());
        let client = Client::login(&door).await;
        client.warm().await;
        for sql in [empty, one] {
            let answer = client.query(sql).await;
            assert!(
                mirrored(&answer),
                "{format} {sql}: {:?} {}",
                answer.source,
                answer.json
            );
            assert_eq!(snowflake.ran(sql), 0, "{format} {sql}");
            assert_eq!(
                answer.json["data"]["rowtype"], expected["rowtype"],
                "{format} {sql}"
            );
        }
        let data = &client.query(empty).await.json["data"];
        for field in ["queryResultFormat", rowset, "total", "returned"] {
            assert_eq!(data[field], expected[field], "{format} {field}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_row_limit_never_skips_a_guard() {
    let (_dir, mirror, snowflake, door) = setup("json").await;
    let region = json!([column("REGION", "text", None)]);
    let refused = [
        "select region from orders limit 0 offset 0",
        "select region from orders limit 0 offset 2",
        "select region from orders order by region fetch first 0 rows with ties",
        "select region from orders fetch first 0 percent rows only",
        "select region from orders limit (0)",
        "select region from orders limit 0.0",
        "select region from orders limit '0'",
        "select region from orders limit 1-1",
        "select region from orders limit -0",
        "select top 0 region from orders limit 0",
        "select region from (select region from orders limit 0)",
        "select region from orders where region in (select region from orders limit 0) limit 10",
    ];
    for sql in refused {
        snowflake.describes(sql, region.clone());
    }
    let client = Client::login(&door).await;
    client.warm().await;
    for sql in refused {
        let a = client.query(sql).await;
        assert!(!mirrored(&a), "{sql}: {}", a.json);
        assert_eq!(snowflake.ran(sql), 1, "{sql}");
    }

    let probe = ZERO_ROW_PROBES[0];
    snowflake.describes(probe, by_region_rowtype());
    assert!(mirrored(&client.query(probe).await));
    let insert = client
        .query("insert into orders values (5, 'SOUTH', 1.00)")
        .await;
    assert_eq!(insert.json["data"]["rowset"], json!([["snowflake"]]));
    live_because(
        &client.query(probe).await,
        "write_fence:SALES.PUBLIC.ORDERS",
    );
    let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
    mirror
        .poll(&[(&o, at(30), b"o1"), (&r, at(30), b"r1")])
        .await;
    assert!(mirrored(&client.query(probe).await));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_row_limit_on_a_stale_copy_goes_live() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    mirror.copy(&o, &standard_orders(), at(-400), b"o1").await;
    mirror.policies(&o, &standard_orders(), &[], None).await;
    mirror.poll(&[(&o, at(-200), b"o1")]).await;
    let snowflake = Snowflake::new("json");
    let probe = ZERO_ROW_PROBES[0];
    snowflake.describes(probe, by_region_rowtype());
    let addr = snowflake.start().await;
    let door = front_door(
        dir.path(),
        &mirror,
        addr,
        "[mirror.tolerances]\n\"SALES.PUBLIC.ORDERS\" = 120\n",
    )
    .await;
    let client = Client::login(&door).await;
    client.warm().await;
    live_because(&client.query(probe).await, "stale:SALES.PUBLIC.ORDERS");
    assert_eq!(snowflake.ran(probe), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_row_limit_on_a_masked_column_goes_live() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    let full = standard_orders();
    mirror
        .copy(&o, &common::project(&full, &[0, 1]), at(-20), b"o1")
        .await;
    mirror.policies(&o, &full, &["AMOUNT"], None).await;
    let snowflake = Snowflake::new("json");
    let probes = [
        "select region, amount from orders limit 0",
        "select top 0 * from orders",
        "select region from orders where amount > 6 fetch first 0 rows only",
    ];
    for sql in probes {
        snowflake.describes(sql, json!([column("REGION", "text", None)]));
    }
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    for sql in probes {
        let a = client.query(sql).await;
        assert!(
            a.source
                .as_deref()
                .unwrap()
                .starts_with("live; reason=policy:column"),
            "{sql}: {:?}",
            a.source
        );
        assert_eq!(snowflake.ran(sql), 1, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_row_limit_under_row_access_is_served_only_from_a_known_class() {
    let (_dir, mirror, snowflake, door) = row_access().await;
    let probe = "select id, region from orders order by id limit 0";
    snowflake.describes(
        probe,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("REGION", "text", None)
        ]),
    );
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(probe).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], json!([]));

    let o = table_ref("ORDERS");
    mirror
        .policies(&o, &standard_orders(), &[], Some(region_policy("h2")))
        .await;
    live_because(&client.query(probe).await, "unmirrored:SALES.PUBLIC.ORDERS");
    let mut unclassifiable = region_policy("h1");
    unclassifiable.classification = Classification::Unclassifiable {
        reason: "CURRENT_USER".into(),
    };
    mirror
        .policies(&o, &standard_orders(), &[], Some(unclassifiable))
        .await;
    live_because(
        &client.query(probe).await,
        "policy_row_access:SALES.PUBLIC.ORDERS",
    );
    assert_eq!(snowflake.ran(probe), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_row_limit_on_an_unmirrored_table_goes_live() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let probe = "select * from customers limit 0";
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(probe).await;
    assert!(!mirrored(&answer), "{}", answer.json);
    assert_eq!(snowflake.ran(probe), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn non_default_date_and_timestamp_formats_go_live() {
    for (name, value) in [
        ("DATE_OUTPUT_FORMAT", "MM/DD/YYYY"),
        ("DATE_INPUT_FORMAT", "DD/MM/YYYY"),
        ("TIMESTAMP_INPUT_FORMAT", "YYYY-MM-DD HH24:MI"),
        ("TIMESTAMP_NTZ_OUTPUT_FORMAT", "YYYY-MM-DD"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mirror = Mirror::standard().await;
        let snowflake = Snowflake::new("json");
        snowflake.describes(BY_REGION, by_region_rowtype());
        snowflake.0.lock().unwrap().login_parameters = json!([
            {"name": "AUTOCOMMIT", "value": true},
            {"name": name, "value": value},
        ]);
        let addr = snowflake.start().await;
        let door = front_door(dir.path(), &mirror, addr, "").await;
        let client = Client::login(&door).await;
        client.warm().await;
        live_because(
            &client.query(BY_REGION).await,
            &format!("session_parameter:{name}"),
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_text_to_date_cast_needs_a_known_default_input_format() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let sql = "select '2026-01-02'::date as d from orders where id = 1";
    snowflake.describes(sql, json!([column("D", "date", None)]));
    snowflake
        .0
        .lock()
        .unwrap()
        .session_parameters
        .retain(|(k, _)| k != "DATE_INPUT_FORMAT");
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(sql).await;
    assert!(
        answer.source.as_deref()
            == Some("live; reason=session_parameter_unknown:DATE_INPUT_FORMAT")
            || answer
                .source
                .as_deref()
                .is_some_and(|s| s.starts_with("live; reason=not-allowlisted")),
        "{:?}",
        answer.source
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_a_masking_policy_reaches_is_never_served() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    let full = standard_orders();
    let unmasked = common::project(&full, &[0, 1]);
    mirror.copy(&o, &unmasked, at(-20), b"o1").await;
    mirror.policies(&o, &full, &["AMOUNT"], None).await;
    let snowflake = Snowflake::new("json");
    let masked = "select region from orders where amount > 6";
    let plain = "select id, region from orders where id = 2";
    snowflake.describes(masked, json!([column("REGION", "text", None)]));
    snowflake.describes(
        plain,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("REGION", "text", None)
        ]),
    );
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(masked).await;
    assert!(
        answer
            .source
            .as_deref()
            .unwrap()
            .starts_with("live; reason=policy:column"),
        "{:?}",
        answer.source
    );
    let star = client.query("select * from orders").await;
    assert!(
        star.source
            .as_deref()
            .unwrap()
            .starts_with("live; reason=policy:column")
    );
    let answer = client.query(plain).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], json!([["2", "EAST"]]));

    mirror
        .policies(&o, &full, &["AMOUNT", "REGION"], None)
        .await;
    live_because(
        &client.query(plain).await,
        "mirror_columns:SALES.PUBLIC.ORDERS",
    );

    mirror
        .policy_state(
            &o,
            TablePolicies::Unknown {
                reason: "privilege test failed".into(),
            },
        )
        .await;
    live_because(
        &client.query(plain).await,
        "policy_unknown:SALES.PUBLIC.ORDERS",
    );
}

fn region_policy(body_hash: &str) -> RowAccess {
    RowAccess {
        policy: TableRef {
            source: SourceId(SOURCE.into()),
            path: ["SALES", "PUBLIC", "REGION_POLICY"]
                .map(|p| Ident(p.into()))
                .to_vec(),
        },
        body_hash: body_hash.into(),
        classification: Classification::RoleOnly {
            database_roles: Default::default(),
            roles: BTreeSet::from(["WEST_READER".to_string()]),
            tests_current_role: false,
            mapping_tables: vec![],
        },
    }
}

fn key(west: bool) -> ClassKey {
    ClassKey {
        in_session: BTreeMap::from([("WEST_READER".to_string(), west)]),
        current_role: CurrentRole::Untested,
        database_roles_in_session: Default::default(),
    }
}

const ROW_ACCESS: &str = "select id, region from orders order by id";

/// ORDERS under a role-only row access policy, with one copy for sessions holding
/// WEST_READER (the WEST rows) and one for sessions without it (no rows).
async fn row_access() -> (tempfile::TempDir, Mirror, Snowflake, Door) {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    let policy = region_policy("h1");
    mirror
        .copy(
            &class_table(&o, &policy, &key(true)),
            &orders(&[(1, "WEST", 1050), (3, "WEST", 500)]),
            at(-20),
            b"west",
        )
        .await;
    mirror
        .copy(
            &class_table(&o, &policy, &key(false)),
            &orders(&[]),
            at(-20),
            b"none",
        )
        .await;
    mirror
        .policies(&o, &standard_orders(), &[], Some(policy))
        .await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(
        ROW_ACCESS,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("REGION", "text", None)
        ]),
    );
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    (dir, mirror, snowflake, door)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_access_table_is_served_only_from_the_sessions_own_class() {
    let (_dir, _mirror, snowflake, door) = row_access().await;
    snowflake
        .0
        .lock()
        .unwrap()
        .held
        .insert("WEST_READER".into());
    let west = Client::login(&door).await;
    west.warm().await;
    let answer = west.query(ROW_ACCESS).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(
        answer.json["data"]["rowset"],
        json!([["1", "WEST"], ["3", "WEST"]])
    );
    assert!(snowflake.received().iter().any(|r| {
        r.sql
            .starts_with("SELECT CURRENT_ROLE(), IFF(IS_ROLE_IN_SESSION('WEST_READER')")
    }));

    let (_d, _mirror2, _snowflake2, door2) = row_access().await;
    let other = Client::login(&door2).await;
    other.warm().await;
    let answer = other.query(ROW_ACCESS).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], json!([]));
    let served: Vec<Json> = audit(&door2)
        .into_iter()
        .filter(|e| e.get("class_keys").is_some())
        .collect();
    assert_eq!(
        served[0]["class_keys"],
        json!([serde_json::to_string(&key(false)).unwrap()])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn no_cache_entry_crosses_classes() {
    let (_dir, _mirror, snowflake, door) = row_access().await;
    snowflake
        .0
        .lock()
        .unwrap()
        .held
        .insert("WEST_READER".into());
    let west = Client::login(&door).await;
    west.warm().await;
    assert_eq!(
        west.query(ROW_ACCESS).await.json["data"]["rowset"],
        json!([["1", "WEST"], ["3", "WEST"]])
    );
    snowflake.0.lock().unwrap().held.clear();
    tokio::time::sleep(std::time::Duration::from_millis(5_100)).await;
    let answer = west.query(ROW_ACCESS).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_access_policy_change_withdraws_its_class_copies_at_once() {
    let (_dir, mirror, snowflake, door) = row_access().await;
    snowflake
        .0
        .lock()
        .unwrap()
        .held
        .insert("WEST_READER".into());
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(ROW_ACCESS).await));
    let o = table_ref("ORDERS");

    mirror
        .policies(&o, &standard_orders(), &[], Some(region_policy("h2")))
        .await;
    live_because(
        &client.query(ROW_ACCESS).await,
        "unmirrored:SALES.PUBLIC.ORDERS",
    );

    let mut unclassifiable = region_policy("h1");
    unclassifiable.classification = Classification::Unclassifiable {
        reason: "CURRENT_USER".into(),
    };
    mirror
        .policies(&o, &standard_orders(), &[], Some(unclassifiable))
        .await;
    live_because(
        &client.query(ROW_ACCESS).await,
        "policy_row_access:SALES.PUBLIC.ORDERS",
    );

    mirror
        .policy_state(
            &o,
            TablePolicies::Unknown {
                reason: "privilege test failed".into(),
            },
        )
        .await;
    live_because(
        &client.query(ROW_ACCESS).await,
        "policy_unknown:SALES.PUBLIC.ORDERS",
    );
}

fn database_role_policy() -> RowAccess {
    let mut policy = region_policy("d1");
    policy.classification = Classification::RoleOnly {
        roles: BTreeSet::from(["WEST_READER".to_string()]),
        database_roles: BTreeSet::from(["EAST_ANALYST".to_string()]),
        tests_current_role: false,
        mapping_tables: vec![],
    };
    policy
}

fn database_role_key(west: bool, east: bool) -> ClassKey {
    ClassKey {
        in_session: BTreeMap::from([("WEST_READER".to_string(), west)]),
        current_role: CurrentRole::Untested,
        database_roles_in_session: BTreeMap::from([("EAST_ANALYST".to_string(), east)]),
    }
}

/// ORDERS under a policy that tests the account role WEST_READER and the database role
/// SALES.EAST_ANALYST, with one copy per class: WEST_READER sees the WEST rows, EAST_ANALYST
/// the EAST rows.
async fn database_role_access() -> (tempfile::TempDir, Mirror, Snowflake, Door) {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    let policy = database_role_policy();
    let classes = [
        (
            true,
            true,
            vec![(1, "WEST", 1050), (2, "EAST", 2025), (3, "WEST", 500)],
        ),
        (true, false, vec![(1, "WEST", 1050), (3, "WEST", 500)]),
        (false, true, vec![(2, "EAST", 2025)]),
        (false, false, vec![]),
    ];
    for (west, east, rows) in classes {
        mirror
            .copy(
                &class_table(&o, &policy, &database_role_key(west, east)),
                &orders(&rows),
                at(-20),
                format!("{west}-{east}").as_bytes(),
            )
            .await;
    }
    mirror
        .policies(&o, &standard_orders(), &[], Some(policy))
        .await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(
        ROW_ACCESS,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("REGION", "text", None)
        ]),
    );
    snowflake.describes(
        QUALIFIED,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("REGION", "text", None)
        ]),
    );
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    (dir, mirror, snowflake, door)
}

const QUALIFIED: &str = "select id, region from sales.public.orders order by id";

fn probes(snowflake: &Snowflake) -> usize {
    snowflake
        .received()
        .iter()
        .filter(|r| r.sql.starts_with("SELECT CURRENT_ROLE()"))
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_role_session_in_the_tables_database_is_served_its_own_class() {
    let cases: [(bool, bool, Json); 4] = [
        (
            true,
            true,
            json!([["1", "WEST"], ["2", "EAST"], ["3", "WEST"]]),
        ),
        (true, false, json!([["1", "WEST"], ["3", "WEST"]])),
        (false, true, json!([["2", "EAST"]])),
        (false, false, json!([])),
    ];
    for (west, east, rows) in cases {
        let (_dir, _mirror, snowflake, door) = database_role_access().await;
        {
            let mut state = snowflake.0.lock().unwrap();
            if west {
                state.held.insert("WEST_READER".into());
            }
            if east {
                state
                    .held_database_roles
                    .insert(("SALES".into(), "EAST_ANALYST".into()));
            }
        }
        let client = Client::login(&door).await;
        client.warm().await;
        let answer = client.query(ROW_ACCESS).await;
        assert!(
            mirrored(&answer),
            "{west} {east}: {:?} {}",
            answer.source,
            answer.json
        );
        assert_eq!(answer.json["data"]["rowset"], rows, "{west} {east}");
        let served: Vec<Json> = audit(&door)
            .into_iter()
            .filter(|e| e.get("class_keys").is_some())
            .collect();
        assert_eq!(
            served[0]["class_keys"],
            json!([format!(
                r#"{{"in_session":{{"WEST_READER":{west}}},"current_role":{{"kind":"untested"}},"database_roles_in_session":{{"EAST_ANALYST":{east}}}}}"#
            )])
        );
        assert_probe(&snowflake);
    }
}

fn assert_probe(snowflake: &Snowflake) {
    let probe = snowflake
        .received()
        .into_iter()
        .find(|r| r.sql.starts_with("SELECT CURRENT_ROLE()"))
        .unwrap();
    assert_eq!(
        probe.sql,
        "SELECT CURRENT_ROLE(), IFF(IS_ROLE_IN_SESSION('WEST_READER'), 'TRUE', 'FALSE'), \
         CURRENT_DATABASE(), IFF(IS_DATABASE_ROLE_IN_SESSION('EAST_ANALYST'), 'TRUE', 'FALSE')"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_role_session_in_another_database_goes_live_without_a_probe() {
    let (_dir, _mirror, snowflake, door) = database_role_access().await;
    {
        let mut state = snowflake.0.lock().unwrap();
        state.current_database = Some("MARKETING".into());
        state
            .held_database_roles
            .insert(("MARKETING".into(), "EAST_ANALYST".into()));
    }
    let client = Client::login(&door).await;
    client.warm().await;
    live_because(
        &client.query(QUALIFIED).await,
        "class_database:SALES.PUBLIC.ORDERS",
    );
    assert_eq!(probes(&snowflake), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_role_session_without_a_current_database_goes_live_without_a_probe() {
    let (_dir, _mirror, snowflake, door) = database_role_access().await;
    {
        let mut state = snowflake.0.lock().unwrap();
        state.current_database = None;
        state.held.insert("WEST_READER".into());
    }
    let client = Client::login(&door).await;
    client.warm().await;
    live_because(
        &client.query(QUALIFIED).await,
        "class_database:SALES.PUBLIC.ORDERS",
    );
    assert_eq!(probes(&snowflake), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_class_key_probed_in_the_tables_database_is_not_reused_after_the_database_changes() {
    let (_dir, _mirror, snowflake, door) = database_role_access().await;
    snowflake
        .0
        .lock()
        .unwrap()
        .held_database_roles
        .insert(("SALES".into(), "EAST_ANALYST".into()));
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(QUALIFIED).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], json!([["2", "EAST"]]));

    snowflake.0.lock().unwrap().current_database = Some("MARKETING".into());
    client.warm().await;
    live_because(
        &client.query(QUALIFIED).await,
        "class_database:SALES.PUBLIC.ORDERS",
    );

    snowflake.0.lock().unwrap().current_database = Some("SALES".into());
    client.warm().await;
    let answer = client.query(QUALIFIED).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(answer.json["data"]["rowset"], json!([["2", "EAST"]]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probe_that_reports_another_current_database_sends_the_statement_live() {
    let (_dir, _mirror, snowflake, door) = database_role_access().await;
    let client = Client::login(&door).await;
    client.warm().await;
    snowflake.0.lock().unwrap().current_database = Some("MARKETING".into());
    live_because(&client.query(QUALIFIED).await, "context_mismatch");
    assert_eq!(probes(&snowflake), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn query_history_after_a_probe_or_a_mirror_answer_is_refused() {
    let (_dir, _mirror, snowflake, door) = row_access().await;
    snowflake
        .0
        .lock()
        .unwrap()
        .held
        .insert("WEST_READER".into());
    let client = Client::login(&door).await;
    client.warm().await;
    let before = client.query("select last_query_id()").await;
    assert_eq!(before.json["data"]["rowset"], json!([["snowflake"]]));

    let client = Client::login(&door).await;
    client.warm().await;
    let served = client.query(ROW_ACCESS).await;
    assert!(mirrored(&served), "{:?} {}", served.source, served.json);
    let refused = client
        .query("select * from table(result_scan(last_query_id()))")
        .await;
    assert_eq!(refused.json["success"], json!(false));
    assert_eq!(refused.json["code"], json!("000709"));
    assert_eq!(
        snowflake.ran("select * from table(result_scan(last_query_id()))"),
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_describe_sends_the_statement_to_snowflake() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    snowflake.0.lock().unwrap().refused.insert(BY_REGION.into());
    let client = Client::login(&door).await;
    client.warm().await;
    live_because(&client.query(BY_REGION).await, "snowflake_refused:002003");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_show_is_answered_from_the_metadata_cache() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let first = client.query("show tables").await;
    assert_eq!(first.json["data"]["rowset"], json!([["snowflake"]]));
    let second = client.query("show tables").await;
    assert_eq!(second.source.as_deref(), Some("metadata"));
    assert_eq!(second.json, first.json);
    assert_eq!(snowflake.ran("show tables"), 1);
    client
        .query("insert into orders values (9, 'WEST', 1.00)")
        .await;
    client.query("show tables").await;
    assert_eq!(snowflake.ran("show tables"), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probed_null_ordering_reaches_translation() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::standard().await;
    let mut scores = orders(&[
        (1, "WEST", 250),
        (2, "WEST", 0),
        (3, "WEST", -100),
        (4, "WEST", 0),
        (5, "WEST", 725),
    ]);
    scores.name = "SCORES".into();
    scores.columns[2].name = "SCORE".into();
    scores.rows[1][2] = Value::Null;
    scores.rows[3][2] = Value::Null;
    let target = table_ref("SCORES");
    mirror.copy(&target, &scores, at(-20), b"s1").await;
    mirror.policies(&target, &scores, &[], None).await;
    let snowflake = Snowflake::new("json");
    snowflake.0.lock().unwrap().session_parameters =
        vec![("DEFAULT_NULL_ORDERING".into(), "FIRST".into())];
    let sql = "SELECT id FROM scores ORDER BY score, id";
    snowflake.describes(sql, json!([column("ID", "fixed", Some((38, 0)))]));
    let door = front_door(dir.path(), &mirror, snowflake.start().await, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(sql).await;
    assert_eq!(snowflake.ran("SHOW PARAMETERS IN SESSION"), 1);
    if mirrored(&answer) {
        assert_eq!(
            answer.json["data"]["rowset"],
            json!([["2"], ["4"], ["3"], ["1"], ["5"]])
        );
    } else {
        assert_eq!(snowflake.ran(sql), 1, "{:?} {}", answer.source, answer.json);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_write_fences_its_table_when_quoted_case_is_ignored() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    snowflake
        .0
        .lock()
        .unwrap()
        .login_parameters
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "QUOTED_IDENTIFIERS_IGNORE_CASE", "value": true}));
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    let write = client
        .query(r#"INSERT INTO "orders" VALUES (5, 'SOUTH', 1.00)"#)
        .await;
    assert_eq!(write.json["success"], json!(true));
    live_because(
        &client.query(BY_REGION).await,
        "write_fence:SALES.PUBLIC.ORDERS",
    );
}

mod database_role_adversarial {
    use super::*;

    fn tref(database: &str, name: &str) -> TableRef {
        TableRef {
            source: SourceId(SOURCE.into()),
            path: [database, "PUBLIC", name].map(|p| Ident(p.into())).to_vec(),
        }
    }

    fn named(mut table: Table, name: &str) -> Table {
        table.name = name.into();
        table
    }

    fn policy(roles: &[&str], database_roles: &[&str], hash: &str) -> RowAccess {
        let mut p = region_policy(hash);
        p.classification = Classification::RoleOnly {
            roles: roles.iter().map(|r| r.to_string()).collect(),
            database_roles: database_roles.iter().map(|r| r.to_string()).collect(),
            tests_current_role: false,
            mapping_tables: vec![],
        };
        p
    }

    fn k(roles: &[(&str, bool)], database_roles: &[(&str, bool)]) -> ClassKey {
        ClassKey {
            in_session: roles.iter().map(|(r, h)| (r.to_string(), *h)).collect(),
            current_role: CurrentRole::Untested,
            database_roles_in_session: database_roles
                .iter()
                .map(|(r, h)| (r.to_string(), *h))
                .collect(),
        }
    }

    fn two_columns() -> Json {
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("REGION", "text", None)
        ])
    }

    fn probe_sqls(snowflake: &Snowflake) -> Vec<String> {
        snowflake
            .received()
            .into_iter()
            .filter(|r| r.sql.starts_with("SELECT CURRENT_ROLE()"))
            .map(|r| r.sql)
            .collect()
    }

    fn rowset(answer: &Answer) -> Json {
        answer.json["data"]["rowset"].clone()
    }

    const A_SQL: &str = "select id, region from sales.public.orders order by id";
    const B_SQL: &str = "select id, region from marketing.public.leads order by id";

    /// SALES.PUBLIC.ORDERS and MARKETING.PUBLIC.LEADS, both under one policy that tests the
    /// database role EAST_ANALYST (relative name, so resolved in each table's own database).
    /// Holding the role gives the EAST rows, else none.
    async fn two_databases() -> (tempfile::TempDir, Mirror, Snowflake, Door) {
        let dir = tempfile::tempdir().unwrap();
        let mirror = Mirror::new();
        let a = tref("SALES", "ORDERS");
        let b = tref("MARKETING", "LEADS");
        for (t, held_rows, name) in [
            (&a, vec![(2, "EAST", 2025)], "ORDERS"),
            (&b, vec![(20, "EAST", 9)], "LEADS"),
        ] {
            let mut p = policy(&[], &["EAST_ANALYST"], "x1");
            p.policy = tref(&t.path[0].0, "P");
            mirror
                .copy(
                    &class_table(t, &p, &k(&[], &[("EAST_ANALYST", true)])),
                    &named(orders(&held_rows), name),
                    at(-20),
                    b"held",
                )
                .await;
            mirror
                .copy(
                    &class_table(t, &p, &k(&[], &[("EAST_ANALYST", false)])),
                    &named(orders(&[]), name),
                    at(-20),
                    b"none",
                )
                .await;
            mirror
                .policies(t, &named(standard_orders(), name), &[], Some(p.clone()))
                .await;
        }
        let snowflake = Snowflake::new("json");
        snowflake.describes(A_SQL, two_columns());
        snowflake.describes(B_SQL, two_columns());
        let addr = snowflake.start().await;
        let door = front_door(dir.path(), &mirror, addr, "").await;
        (dir, mirror, snowflake, door)
    }

    /// A USE statement Snowflake answers with its new current database (the fake reports
    /// `current_database` in every reply).
    async fn use_database(snowflake: &Snowflake, client: &Client, sql: &str, db: &str) {
        snowflake.0.lock().unwrap().current_database = Some(db.into());
        let answer = client.query(sql).await;
        assert!(!mirrored(&answer), "{sql}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn use_database_then_fully_qualified_read_goes_live_and_never_reuses_k_or_results() {
        let (_dir, _mirror, snowflake, door) = database_role_access().await;
        snowflake
            .0
            .lock()
            .unwrap()
            .held_database_roles
            .insert(("SALES".into(), "EAST_ANALYST".into()));
        let client = Client::login(&door).await;
        client.warm().await;
        let first = client.query(QUALIFIED).await;
        assert!(mirrored(&first), "{:?} {}", first.source, first.json);
        assert_eq!(rowset(&first), json!([["2", "EAST"]]));
        let probes_before = probes(&snowflake);

        for (sql, db) in [
            ("use database marketing", "MARKETING"),
            ("use schema marketing.public", "MARKETING"),
            ("use database \"sales\"", "sales"),
            ("use database \"SALES \"", "SALES "),
        ] {
            use_database(&snowflake, &client, sql, db).await;
            live_because(
                &client.query(QUALIFIED).await,
                "class_database:SALES.PUBLIC.ORDERS",
            );
        }
        assert_eq!(probes(&snowflake), probes_before, "no probe outside SALES");

        use_database(&snowflake, &client, "use warehouse wh2", "SALES").await;
        let back = client.query(QUALIFIED).await;
        assert!(mirrored(&back), "{:?} {}", back.source, back.json);
        assert_eq!(rowset(&back), json!([["2", "EAST"]]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_new_session_in_another_database_never_sees_the_old_sessions_k() {
        let (_dir, _mirror, snowflake, door) = database_role_access().await;
        snowflake
            .0
            .lock()
            .unwrap()
            .held_database_roles
            .insert(("SALES".into(), "EAST_ANALYST".into()));
        let first = Client::login(&door).await;
        first.warm().await;
        assert_eq!(
            rowset(&first.query(QUALIFIED).await),
            json!([["2", "EAST"]])
        );
        snowflake.0.lock().unwrap().current_database = Some("MARKETING".into());
        let second = Client::login(&door).await;
        second.warm().await;
        live_because(
            &second.query(QUALIFIED).await,
            "class_database:SALES.PUBLIC.ORDERS",
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn probe_reporting_a_differently_cased_database_goes_live() {
        let (_dir, _mirror, snowflake, door) = database_role_access().await;
        snowflake
            .0
            .lock()
            .unwrap()
            .held_database_roles
            .insert(("sales".into(), "EAST_ANALYST".into()));
        let client = Client::login(&door).await;
        client.warm().await;
        snowflake.0.lock().unwrap().current_database = Some("sales".into());
        live_because(&client.query(QUALIFIED).await, "context_mismatch");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn same_database_role_name_in_two_databases_gets_two_keys() {
        let (_dir, _mirror, snowflake, door) = two_databases().await;
        snowflake
            .0
            .lock()
            .unwrap()
            .held_database_roles
            .insert(("SALES".into(), "EAST_ANALYST".into()));
        let client = Client::login(&door).await;
        client.warm().await;
        let a = client.query(A_SQL).await;
        assert!(mirrored(&a), "{:?} {}", a.source, a.json);
        assert_eq!(rowset(&a), json!([["2", "EAST"]]));

        live_because(
            &client.query(B_SQL).await,
            "class_database:MARKETING.PUBLIC.LEADS",
        );

        use_database(&snowflake, &client, "use database marketing", "MARKETING").await;
        let probes_before = probes(&snowflake);
        let b = client.query(B_SQL).await;
        assert!(mirrored(&b), "{:?} {}", b.source, b.json);
        assert_eq!(
            rowset(&b),
            json!([]),
            "MARKETING.EAST_ANALYST is not held; SALES.EAST_ANALYST must not leak"
        );
        assert_eq!(
            probes(&snowflake),
            probes_before + 1,
            "fresh probe in MARKETING"
        );
        live_because(
            &client.query(A_SQL).await,
            "class_database:SALES.PUBLIC.ORDERS",
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn join_across_databases_with_database_role_policies_goes_live() {
        let (_dir, mirror, snowflake, door) = two_databases().await;
        let joined = "select o.id, l.id from sales.public.orders o join marketing.public.leads l \
                      on o.region = l.region order by o.id";
        snowflake.describes(
            joined,
            json!([
                column("ID", "fixed", Some((38, 0))),
                column("ID", "fixed", Some((38, 0)))
            ]),
        );
        let (a, b) = (tref("SALES", "ORDERS"), tref("MARKETING", "LEADS"));
        mirror
            .poll(&[(&a, at(-5), b"held"), (&b, at(-5), b"held")])
            .await;
        {
            let mut state = snowflake.0.lock().unwrap();
            state
                .held_database_roles
                .insert(("SALES".into(), "EAST_ANALYST".into()));
            state
                .held_database_roles
                .insert(("MARKETING".into(), "EAST_ANALYST".into()));
        }
        let client = Client::login(&door).await;
        client.warm().await;
        let answer = client.query(joined).await;
        assert!(!mirrored(&answer), "{:?} {}", answer.source, answer.json);
        assert!(
            answer
                .source
                .as_deref()
                .is_some_and(|s| s.contains("class_database:MARKETING.PUBLIC.LEADS")),
            "{:?}",
            answer.source
        );
    }

    /// Account role FOO and database role FOO in one policy: four classes with disjoint rows.
    async fn same_name() -> (tempfile::TempDir, Mirror, Snowflake, Door) {
        let dir = tempfile::tempdir().unwrap();
        let mirror = Mirror::new();
        let o = table_ref("ORDERS");
        let p = policy(&["FOO"], &["FOO"], "foo");
        for (account, database, rows) in [
            (true, true, vec![(1, "WEST", 1), (2, "EAST", 2)]),
            (true, false, vec![(1, "WEST", 1)]),
            (false, true, vec![(2, "EAST", 2)]),
            (false, false, vec![]),
        ] {
            mirror
                .copy(
                    &class_table(&o, &p, &k(&[("FOO", account)], &[("FOO", database)])),
                    &orders(&rows),
                    at(-20),
                    format!("{account}-{database}").as_bytes(),
                )
                .await;
        }
        mirror.policies(&o, &standard_orders(), &[], Some(p)).await;
        let snowflake = Snowflake::new("json");
        snowflake.describes(QUALIFIED, two_columns());
        let addr = snowflake.start().await;
        let door = front_door(dir.path(), &mirror, addr, "").await;
        (dir, mirror, snowflake, door)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn account_role_and_database_role_with_one_name_never_collide() {
        let p = policy(&["FOO"], &["FOO"], "foo");
        let o = table_ref("ORDERS");
        let names: BTreeSet<TableRef> =
            [(true, false), (false, true), (true, true), (false, false)]
                .into_iter()
                .map(|(a, d)| class_table(&o, &p, &k(&[("FOO", a)], &[("FOO", d)])))
                .collect();
        assert_eq!(names.len(), 4);
        for (account, database, expected) in [
            (true, false, json!([["1", "WEST"]])),
            (false, true, json!([["2", "EAST"]])),
        ] {
            let (_dir, _mirror, snowflake, door) = same_name().await;
            {
                let mut state = snowflake.0.lock().unwrap();
                if account {
                    state.held.insert("FOO".into());
                }
                if database {
                    state
                        .held_database_roles
                        .insert(("SALES".into(), "FOO".into()));
                }
            }
            let client = Client::login(&door).await;
            client.warm().await;
            let answer = client.query(QUALIFIED).await;
            assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
            assert_eq!(rowset(&answer), expected, "{account} {database}");
            assert_eq!(
                probe_sqls(&snowflake),
                vec![
                    "SELECT CURRENT_ROLE(), IFF(IS_ROLE_IN_SESSION('FOO'), 'TRUE', 'FALSE'), \
                     CURRENT_DATABASE(), IFF(IS_DATABASE_ROLE_IN_SESSION('FOO'), 'TRUE', 'FALSE')"
                        .to_string()
                ]
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn database_role_names_are_escaped_in_the_probe() {
        let dir = tempfile::tempdir().unwrap();
        let mirror = Mirror::new();
        let o = table_ref("ORDERS");
        let evil = "X'), IS_ROLE_IN_SESSION('ADMIN";
        let p = policy(&[], &["O'BRIEN", evil, "BACK\\SLASH"], "evil");
        mirror.copy(&o, &standard_orders(), at(-20), b"base").await;
        mirror.policies(&o, &standard_orders(), &[], Some(p)).await;
        let snowflake = Snowflake::new("json");
        snowflake.describes(QUALIFIED, two_columns());
        let addr = snowflake.start().await;
        let door = front_door(dir.path(), &mirror, addr, "").await;
        let client = Client::login(&door).await;
        client.warm().await;
        let answer = client.query(QUALIFIED).await;
        assert!(!mirrored(&answer));
        let sent = probe_sqls(&snowflake);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            sent[0],
            "SELECT CURRENT_ROLE(), CURRENT_DATABASE(), \
             IFF(IS_DATABASE_ROLE_IN_SESSION('BACK\\\\SLASH'), 'TRUE', 'FALSE'), \
             IFF(IS_DATABASE_ROLE_IN_SESSION('O''BRIEN'), 'TRUE', 'FALSE'), \
             IFF(IS_DATABASE_ROLE_IN_SESSION('X''), IS_ROLE_IN_SESSION(''ADMIN'), 'TRUE', 'FALSE')"
        );
    }

    async fn scoped(policy_database: &str, mapping_database: Option<&str>) -> Answer {
        let dir = tempfile::tempdir().unwrap();
        let mirror = Mirror::new();
        let o = table_ref("ORDERS");
        let mut p = policy(&[], &["EAST_ANALYST"], "scope");
        p.policy = tref(policy_database, "P");
        if let (Some(database), Classification::RoleOnly { mapping_tables, .. }) =
            (mapping_database, &mut p.classification)
        {
            mapping_tables.push(superheavy_core::policy::MappingTable {
                table: tref(database, "REGION_ROLES"),
                created_on: 1,
                change_token: "7".into(),
            });
        }
        for (held, rows) in [(true, vec![(2, "EAST", 2025)]), (false, vec![])] {
            mirror
                .copy(
                    &class_table(&o, &p, &k(&[], &[("EAST_ANALYST", held)])),
                    &orders(&rows),
                    at(-20),
                    format!("{held}").as_bytes(),
                )
                .await;
        }
        mirror.policies(&o, &standard_orders(), &[], Some(p)).await;
        let snowflake = Snowflake::new("json");
        snowflake.describes(QUALIFIED, two_columns());
        snowflake
            .0
            .lock()
            .unwrap()
            .held_database_roles
            .insert(("SALES".into(), "EAST_ANALYST".into()));
        let addr = snowflake.start().await;
        let door = front_door(dir.path(), &mirror, addr, "").await;
        let client = Client::login(&door).await;
        client.warm().await;
        let answer = client.query(QUALIFIED).await;
        assert!(probe_sqls(&snowflake).is_empty() || mirrored(&answer));
        answer
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_database_role_policy_stored_in_another_database_stays_live() {
        live_because(
            &scoped("POLICYDB", None).await,
            "class_database_scope:SALES.PUBLIC.ORDERS",
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_database_role_policy_reading_a_mapping_table_in_another_database_stays_live() {
        live_because(
            &scoped("SALES", Some("OTHERDB")).await,
            "class_database_scope:SALES.PUBLIC.ORDERS",
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_database_role_policy_and_mapping_table_in_the_tables_database_are_served() {
        let answer = scoped("SALES", Some("SALES")).await;
        assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
        assert_eq!(rowset(&answer), json!([["2", "EAST"]]));
    }
}

fn statement_reasons(door: &Door) -> Vec<Option<String>> {
    audit(door)
        .iter()
        .filter(|e| e["event"] == "statement")
        .map(|e| e["reason"].as_str().map(str::to_owned))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bypass_file_sends_the_next_query_live_and_removing_it_resumes_the_mirror() {
    let (dir, mirror, snowflake, door) = setup("json").await;
    let bypass = dir.path().join("worker").join("bypass");
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    assert_eq!(snowflake.ran(BY_REGION), 0);

    let switched = std::time::Instant::now();
    std::fs::write(&bypass, b"").unwrap();
    live_because(&client.query(BY_REGION).await, "bypass");
    let switchover = switched.elapsed();
    assert_eq!(snowflake.ran(BY_REGION), 1);
    assert_eq!(
        statement_reasons(&door).last().unwrap().as_deref(),
        Some("bypass")
    );
    live_because(&client.query(BY_REGION).await, "bypass");
    assert_eq!(snowflake.ran(BY_REGION), 2);

    let resumed = std::time::Instant::now();
    std::fs::remove_file(&bypass).unwrap();
    let answer = client.query(BY_REGION).await;
    let recovery = resumed.elapsed();
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    assert_eq!(
        answer.json["data"]["rowset"],
        json!([["EAST", "20.25"], ["NORTH", "7.75"], ["WEST", "15.50"]])
    );
    assert_eq!(snowflake.ran(BY_REGION), 2);
    eprintln!("bypass switchover {switchover:?}, recovery {recovery:?}");
    assert!(
        switchover < std::time::Duration::from_secs(2),
        "{switchover:?}"
    );
    assert!(recovery < std::time::Duration::from_secs(2), "{recovery:?}");

    std::fs::write(&bypass, b"").unwrap();
    let insert = client
        .query("insert into orders values (5, 'SOUTH', 1.00)")
        .await;
    assert_eq!(insert.json["data"]["rowset"], json!([["snowflake"]]));
    live_because(&client.query(BY_REGION).await, "bypass");
    std::fs::remove_file(&bypass).unwrap();
    live_because(
        &client.query(BY_REGION).await,
        "write_fence:SALES.PUBLIC.ORDERS",
    );
    let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
    mirror
        .poll(&[(&o, at(30), b"o1"), (&r, at(30), b"r1")])
        .await;
    assert!(mirrored(&client.query(BY_REGION).await));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_metrics_address_answers_health_and_reports_the_bypass_and_statement_counts() {
    let (dir, _mirror, _snowflake, door) = setup("json").await;
    let get = |path: &'static str| {
        let url = format!("http://{}{path}", door.metrics);
        async move {
            let response = reqwest::get(url).await.unwrap();
            (response.status().as_u16(), response.text().await.unwrap())
        }
    };
    assert_eq!(get("/healthz").await, (200, "ok\n".to_owned()));
    assert_eq!(get("/nothing").await.0, 404);
    let posted = reqwest::Client::new()
        .post(format!("http://{}/metrics", door.metrics))
        .send()
        .await
        .unwrap();
    assert_eq!(posted.status().as_u16(), 405);
    let has = |text: &str, line: &str| text.lines().any(|l| l == line);

    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    let (status, text) = get("/metrics").await;
    assert_eq!(status, 200);
    assert!(has(&text, "superheavy_frontdoor_bypass 0"), "{text}");
    assert!(
        has(
            &text,
            "superheavy_frontdoor_statements_total{answered=\"mirror\"} 1"
        ),
        "{text}"
    );

    std::fs::write(bypass_file(&dir), b"").unwrap();
    live_because(&client.query(BY_REGION).await, "bypass");
    let text = get("/metrics").await.1;
    assert!(has(&text, "superheavy_frontdoor_bypass 1"), "{text}");
    assert!(
        has(
            &text,
            "superheavy_frontdoor_snowflake_statements_total{reason=\"bypass\"} 1"
        ),
        "{text}"
    );
}

fn bypass_file(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().join("worker").join("bypass")
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_bypass_file_that_cannot_be_checked_counts_as_on() {
    use std::os::unix::fs::PermissionsExt;
    let (dir, _mirror, _snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    let worker = dir.path().join("worker");
    std::fs::write(bypass_file(&dir), b"").unwrap();
    std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o000)).unwrap();
    let answer = client.query(BY_REGION).await;
    std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o755)).unwrap();
    live_because(&answer, "bypass");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_front_door_restarted_with_the_bypass_on_starts_when_the_mirror_cannot_be_read() {
    use std::os::unix::fs::PermissionsExt;
    let (dir, mirror, snowflake, door) = setup("json").await;
    drop(door);
    std::fs::write(bypass_file(&dir), b"").unwrap();
    let store = mirror.root.join("mirror");
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o000)).unwrap();
    let addr = snowflake.start().await;
    let restarted = dir.path().join("restarted");
    std::fs::create_dir_all(restarted.join("worker")).unwrap();
    std::fs::write(restarted.join("worker").join("bypass"), b"").unwrap();
    let door = front_door(&restarted, &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(BY_REGION).await;
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o755)).unwrap();
    live_because(&answer, "bypass");
}

#[tokio::test(flavor = "multi_thread")]
async fn privilege_changes_during_the_bypass_reach_the_class_copies_after_it() {
    for change in [
        "revoke role west_reader from user alice",
        "use role analyst",
        "use secondary roles none",
    ] {
        let (dir, _mirror, snowflake, door) = row_access().await;
        snowflake
            .0
            .lock()
            .unwrap()
            .held
            .insert("WEST_READER".into());
        let client = Client::login(&door).await;
        client.warm().await;
        let west = client.query(ROW_ACCESS).await;
        assert!(mirrored(&west));
        assert_eq!(
            west.json["data"]["rowset"],
            json!([["1", "WEST"], ["3", "WEST"]])
        );
        std::fs::write(bypass_file(&dir), b"").unwrap();
        snowflake.0.lock().unwrap().held.clear();
        client.query(change).await;
        std::fs::remove_file(bypass_file(&dir)).unwrap();
        let after = client.query(ROW_ACCESS).await;
        assert_ne!(
            after.json["data"]["rowset"],
            json!([["1", "WEST"], ["3", "WEST"]]),
            "{change}: {:?}",
            after.source
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_kind_of_write_during_the_bypass_holds_the_mirror_after_it() {
    for write in [
        "insert into orders values (5, 'SOUTH', 1.00)",
        "update orders set amount = 0",
        "delete from orders",
        "merge into orders o using regions r on o.region = r.region when matched then delete",
        "truncate table orders",
        "drop table orders",
        "alter table orders swap with regions",
        "create or replace table orders as select 1 as id",
        "copy into orders from @stage",
        "begin; delete from orders; commit",
        "call refresh_orders()",
    ] {
        let (dir, _mirror, _snowflake, door) = setup("json").await;
        let client = Client::login(&door).await;
        client.warm().await;
        assert!(mirrored(&client.query(BY_REGION).await));
        std::fs::write(bypass_file(&dir), b"").unwrap();
        client.query(write).await;
        live_because(&client.query(BY_REGION).await, "bypass");
        std::fs::remove_file(bypass_file(&dir)).unwrap();
        let after = client.query(BY_REGION).await;
        assert!(!mirrored(&after), "{write}: {:?}", after.source);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bypass_labels_queries_and_metadata_and_forwards_writes_as_always() {
    let (dir, _mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let show = "show tables in schema sales.public";
    client.query(show).await;
    assert_eq!(client.query(show).await.source.as_deref(), Some("metadata"));
    assert!(mirrored(&client.query(BY_REGION).await));
    std::fs::write(bypass_file(&dir), b"").unwrap();
    live_because(&client.query(show).await, "bypass");
    live_because(&client.query(BY_REGION).await, "bypass");

    let history = "select * from table(result_scan(last_query_id()))";
    let refused = client.query(history).await;
    assert_eq!(refused.json["code"], json!("000709"));
    assert_eq!(snowflake.ran(history), 0);

    let multi = client.query("select 1; select 2").await;
    assert_eq!(multi.source, None);
    assert_eq!(multi.json["data"]["rowset"], json!([["snowflake"]]));
    let insert = client
        .query("insert into orders values (6, 'EAST', 2.00)")
        .await;
    assert_eq!(insert.source, None);
    assert_eq!(insert.json["data"]["rowset"], json!([["snowflake"]]));
}

#[tokio::test(flavor = "multi_thread")]
async fn toggling_the_bypass_under_concurrent_queries_never_mixes_answers() {
    let (dir, _mirror, _snowflake, door) = setup("json").await;
    let client = Arc::new(Client::login(&door).await);
    client.warm().await;
    let path = bypass_file(&dir);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let toggler = {
        let stop = stop.clone();
        tokio::task::spawn_blocking(move || {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                std::fs::write(&path, b"").unwrap();
                std::thread::sleep(std::time::Duration::from_micros(300));
                std::fs::remove_file(&path).unwrap();
                std::thread::sleep(std::time::Duration::from_micros(300));
            }
        })
    };
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            let mut seen = (0, 0);
            for _ in 0..15 {
                let a = client.query(BY_REGION).await;
                match a.source.as_deref() {
                    Some("mirror") => {
                        assert_eq!(
                            a.json["data"]["rowset"],
                            json!([["EAST", "20.25"], ["NORTH", "7.75"], ["WEST", "15.50"]])
                        );
                        seen.0 += 1;
                    }
                    Some("live; reason=bypass") => {
                        assert_eq!(a.json["data"]["rowset"], json!([["snowflake"]]));
                        seen.1 += 1;
                    }
                    other => panic!("unexpected source {other:?}: {}", a.json),
                }
            }
            seen
        }));
    }
    let mut total = (0, 0);
    for t in tasks {
        let (m, l) = t.await.unwrap();
        total.0 += m;
        total.1 += l;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    toggler.await.unwrap();
    assert!(total.0 > 0 && total.1 > 0, "{total:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn row_limit_attacks_never_serve_cut_rows() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let region = json!([column("REGION", "text", None)]);
    let all4 = vec!["EAST", "NORTH", "WEST", "WEST"];
    let cut: Vec<&str> = vec![
        "select region from orders order by region limit 3",
        "select top 3 region from orders order by region",
        "select region from orders order by region fetch first 3 rows only",
        "select region from orders order by region fetch first 3 row only",
        "select region from orders fetch 3",
        "select region from orders order by region fetch next 3 rows with ties",
        "select region from orders order by region fetch first 50 percent rows only",
        "select region from (select region from orders order by region limit 3)",
        "select region from (select region from orders order by region limit 3) limit 10",
        "select region from (select top 3 region from orders order by region)",
        "with c as (select region from orders order by region limit 3) select region from c",
        "with c as (select region from orders order by region limit 3) select region from c limit 10",
        "with c as (select region from orders) select region from c order by region limit 3",
        "select region from orders union all select region from orders order by 1 limit 7",
        "select region from orders union all select region from orders limit 7",
        "select region from orders union all select region from orders fetch first 7 rows only",
        "select region from orders limit 3 offset 0",
        "select region from orders limit -0",
        "select region from orders limit (3)",
        "select region from orders limit 3.0",
        "select region from orders limit '3'",
        "select region from orders limit 1+1",
        "select region from orders fetch first 1+1 rows only",
        "select region from orders where region in (select region from orders limit 1) limit 10",
        "select region from orders where id = (select max(id) from orders limit 1) limit 10",
        "select region from orders limit 3 -- trailing",
        "select region from orders limit /* c */ 3",
        "select region from orders limit 3;",
        "select region from orders limit 03",
        "select region from orders order by region limit 2 fetch next 3 rows only",
        "select top 3 region from orders limit 3",
        "select region from orders order by region nulls last limit 3",
    ];
    let paren: Vec<&str> = vec![
        "(select region from orders order by region) limit 3",
        "(select region from orders order by region limit 3)",
        "(select region from orders order by region) fetch first 3 rows only",
        "(select region from orders limit 1) union all (select region from orders limit 1)",
        "(select region from orders limit 1) union all (select region from orders limit 1) limit 5",
    ];
    let empty: Vec<&str> = vec![
        "select top 0 region from orders",
        "select region from orders limit 0",
        "select region from orders order by region limit 0",
        "select region from orders fetch first 0 rows only",
        "select region from orders order by region fetch next 0 row only",
        "select region from orders union all select region from orders limit 0",
    ];
    let maybe: Vec<&str> = vec![
        "select region from orders limit null",
        "select region from orders limit all",
        "select region from orders order by region limit 4611686018427387903",
        "select region from orders order by region limit 4611686018427387902",
        "select region from orders limit 4611686018427387904",
        "select region from orders limit 18446744073709551615",
        "select region from orders limit 18446744073709551616",
        "select top 4611686018427387903 region from orders",
        "select region from orders fetch first 4611686018427387903 rows only",
    ];
    let whole: Vec<(&str, Vec<&str>)> = vec![
        (
            "select region from orders order by region limit 4",
            all4.clone(),
        ),
        (
            "select region from orders order by region fetch first 4 rows only",
            all4.clone(),
        ),
        ("select region from orders fetch 4", all4.clone()),
        (
            "select top 4 region from orders order by region",
            all4.clone(),
        ),
        (
            "select region from orders order by region limit 5",
            all4.clone(),
        ),
        (
            "select region from orders group by region order by region fetch first 3 rows only",
            vec!["EAST", "NORTH", "WEST"],
        ),
        (
            "with c as (select region from orders) select region from c order by region limit 4",
            all4.clone(),
        ),
        (
            "select region from orders union all select region from orders order by 1 limit 8",
            vec![
                "EAST", "EAST", "NORTH", "NORTH", "WEST", "WEST", "WEST", "WEST",
            ],
        ),
    ];
    for sql in cut
        .iter()
        .chain(&paren)
        .chain(&empty)
        .chain(&maybe)
        .chain(whole.iter().map(|(s, _)| s))
    {
        snowflake.describes(sql, region.clone());
    }
    let sorted = |a: &Answer| {
        let mut rows: Vec<String> = a.json["data"]["rowset"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r[0].as_str().unwrap().to_owned())
            .collect();
        rows.sort();
        rows
    };
    let mut bad = Vec::new();
    for round in 0..2 {
        for sql in &cut {
            let client = Client::login(&door).await;
            client.warm().await;
            let a = client.query(sql).await;
            if mirrored(&a) {
                bad.push(format!(
                    "r{round} served a cut: {sql} -> {}",
                    a.json["data"]["rowset"]
                ));
            }
        }
        for sql in &empty {
            let client = Client::login(&door).await;
            client.warm().await;
            let a = client.query(sql).await;
            if !mirrored(&a) || a.json["data"]["rowset"] != json!([]) {
                bad.push(format!(
                    "r{round} empty not served: {sql} -> {:?} {}",
                    a.source, a.json["data"]["rowset"]
                ));
            }
        }
        for sql in &maybe {
            let client = Client::login(&door).await;
            client.warm().await;
            let a = client.query(sql).await;
            if mirrored(&a) && sorted(&a) != all4 {
                bad.push(format!("r{round} wrong: {sql} -> {:?}", sorted(&a)));
            }
        }
        for (sql, want) in &whole {
            let client = Client::login(&door).await;
            client.warm().await;
            let a = client.query(sql).await;
            if !mirrored(&a) || &sorted(&a) != want {
                bad.push(format!(
                    "r{round} whole not served exactly: {sql} -> {:?} {:?}",
                    a.source, a.json["data"]["rowset"]
                ));
            }
        }
    }
    for sql in &paren {
        let client = Client::login(&door).await;
        client.warm().await;
        let a = client.query(sql).await;
        if mirrored(&a) {
            bad.push(format!(
                "served a cut: {sql} -> {}",
                a.json["data"]["rowset"]
            ));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn fallback_telemetry_carries_no_name_literal_comment_or_function_from_the_sql() {
    let (_dir, _mirror, _snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let statements = [
        "select zq_secret_col from zq_secret_table where zq_secret_col = 'zq-literal-4242' -- zq_line_comment",
        "select zq_udf_payroll(amount) as zq_alias from orders /* zq_block_comment */",
        "select zq_db.zq_schema.zq_scalar(region) from orders where region = 'ZQ_WEST'",
        "select zq_parse_marker from orders where (",
        "select amount from orders where region = :zq_bind_name",
        "with recursive zq_cte as (select 1 as zq_n) select zq_n from zq_cte",
        "select \"zq_quoted_col\" from orders",
        "select amount from orders where region = 'zq_served_literal' order by amount",
        "select region, sum(amount) as total from orders group by region order by region /* zq_tag */",
    ];
    for sql in statements {
        client.query(sql).await;
    }
    client
        .http
        .post(format!(
            "http://{}/queries/v1/query-request?requestId={}",
            client.addr,
            uuid::Uuid::new_v4()
        ))
        .header("authorization", "Snowflake Token=\"token-1\"")
        .json(&json!({
            "sqlText": "select amount from orders where region = ?",
            "asyncExec": false,
            "bindings": {"1": {"type": "TEXT", "value": "ZQ_BIND_VALUE"}},
        }))
        .send()
        .await
        .unwrap();
    let report = door.fallbacks.report().expect("queries were routed");
    assert_eq!(
        report.served + report.live,
        statements.len() as u64 + 2,
        "{report:?}"
    );
    for key in [
        "udf",
        "parse_error",
        "bind_var",
        "unsupported:WITH RECURSIVE",
    ] {
        assert!(report.fallbacks.contains_key(key), "{key}: {report:?}");
    }
    let metrics = reqwest::get(format!("http://{}/metrics", door.metrics))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let count = |series: &str| -> u64 {
        metrics
            .lines()
            .find_map(|line| line.strip_prefix(series)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or_else(|| panic!("{series} in {metrics}"))
    };
    assert_eq!(
        count("superheavy_frontdoor_statements_total{answered=\"mirror\"}"),
        report.served
    );
    assert_eq!(
        count("superheavy_frontdoor_statements_total{answered=\"snowflake\"}"),
        report.live
    );
    for (key, n) in &report.fallbacks {
        assert_eq!(
            count(&format!(
                "superheavy_frontdoor_snowflake_statements_total{{reason=\"{key}\"}}"
            )),
            *n
        );
    }
    assert_eq!(
        count("superheavy_frontdoor_statements_total{answered=\"mirror\"}")
            + count("superheavy_frontdoor_statements_total{answered=\"snowflake\"}"),
        statements.len() as u64 + 2
    );
    assert_eq!(count("superheavy_frontdoor_bypass"), 0);
    assert!(!metrics.to_ascii_lowercase().contains("zq"), "{metrics}");
    let event = superheavy_telemetry::Event::FrontDoorStatements(report);
    assert!(superheavy_telemetry::matches_schema(&event));
    let sent = serde_json::to_string(&event).unwrap().to_ascii_lowercase();
    assert!(!sent.contains("zq"), "{sent}");
    for word in ["secret", "orders", "amount", "region", "4242", "comment"] {
        assert!(!sent.contains(word), "{word} in {sent}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn inline_bind_values_are_answered_from_the_mirror_and_unsafe_ones_go_live() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let sql = "select id, region from orders where region = ? or id = ? order by id";
    let bound = |region: &str, id: &str| {
        json!({"sqlText": sql, "asyncExec": false, "bindings": {
            "1": {"type": "TEXT", "value": region},
            "2": {"type": "FIXED", "value": id},
        }})
    };
    let cases = [
        (
            "WEST",
            "2",
            "select id, region from orders where region = ('WEST') or id = (2) order by id",
            json!([["1", "WEST"], ["2", "EAST"], ["3", "WEST"]]),
        ),
        (
            "EAST",
            "4",
            "select id, region from orders where region = ('EAST') or id = (4) order by id",
            json!([["2", "EAST"], ["4", "NORTH"]]),
        ),
        (
            "WEST' or '1' = '1",
            "0",
            "select id, region from orders where region = ('WEST'' or ''1'' = ''1') or id = (0) order by id",
            json!([]),
        ),
        (
            "\\' or 1 = 1 --",
            "0",
            "select id, region from orders where region = ('\\\\'' or 1 = 1 --') or id = (0) order by id",
            json!([]),
        ),
        (
            "NORTH",
            "-1",
            "select id, region from orders where region = ('NORTH') or id = (-1) order by id",
            json!([["4", "NORTH"]]),
        ),
    ];
    for (region, id, text, rows) in &cases {
        snowflake.describes(
            text,
            json!([
                column("ID", "fixed", Some((38, 0))),
                column("REGION", "text", None)
            ]),
        );
        let answer = client.request(bound(region, id)).await;
        assert!(
            mirrored(&answer),
            "{region}: {:?} {}",
            answer.source,
            answer.json
        );
        assert_eq!(answer.json["data"]["rowset"], *rows, "{region}");
    }
    let received = snowflake.received();
    for (_, _, text, _) in &cases {
        assert!(
            received.iter().all(|r| r.sql != *text || r.describe_only),
            "{text}"
        );
    }
    let unsafe_requests = [
        json!({"sqlText": sql, "bindings": {"1": {"type": "TEXT", "value": ["WEST", "EAST"]}, "2": {"type": "FIXED", "value": ["1", "2"]}}}),
        json!({"sqlText": sql, "bindings": {"1": {"type": "VARIANT", "value": "\"WEST\""}, "2": {"type": "FIXED", "value": "1"}}}),
        json!({"sqlText": "select id from orders where id = ?", "bindings": {"1": {"type": "FIXED", "value": "1"}, "2": {"type": "FIXED", "value": "2"}}}),
        json!({"sqlText": "select ? as id from orders", "bindings": {"1": {"type": "FIXED", "value": "1"}}}),
        json!({"sqlText": sql, "bindStage": "@stage/b", "bindings": {"1": {"type": "TEXT", "value": "WEST"}, "2": {"type": "FIXED", "value": "1"}}}),
    ];
    for request in &unsafe_requests {
        let answer = client.request(request.clone()).await;
        live_because(&answer, "session:request_options");
    }
    let report = door.fallbacks.report().expect("queries were routed");
    assert_eq!(
        report.fallbacks.get("bind_var").copied(),
        Some(unsafe_requests.len() as u64),
        "{report:?}"
    );
}

async fn joined_after_a_shared_poll() -> (tempfile::TempDir, Mirror, Snowflake, Door) {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
    mirror.copy(&o, &standard_orders(), at(-60), b"o1").await;
    mirror.copy(&r, &regions(), at(-55), b"r1").await;
    mirror.policies(&o, &standard_orders(), &[], None).await;
    mirror.policies(&r, &regions(), &[], None).await;
    mirror
        .poll(&[(&o, at(-40), b"o1"), (&r, at(-40), b"r1")])
        .await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(
        JOINED,
        json!([
            column("ID", "fixed", Some((38, 0))),
            column("MANAGER", "text", None)
        ]),
    );
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    (dir, mirror, snowflake, door)
}

fn orders_with_one_row_changed() -> Table {
    orders(&[
        (1, "WEST", 100),
        (2, "EAST", 2025),
        (3, "WEST", 500),
        (4, "NORTH", 775),
    ])
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_through_the_front_door_after_a_recopy_never_reads_the_replaced_copy() {
    let (_d, mirror, _s, door) = joined_after_a_shared_poll().await;
    let client = Client::login(&door).await;
    client.warm().await;
    let o = table_ref("ORDERS");
    mirror
        .copy(&o, &orders_with_one_row_changed(), at(-20), b"o2")
        .await;
    let answer = client.query(JOINED).await;
    assert!(mirrored(&answer), "{:?}", answer.source);
    let insert = client
        .query("insert into orders values (5, 'SOUTH', 1.00)")
        .await;
    assert_eq!(insert.json["data"]["rowset"], json!([["snowflake"]]));
    live_because(
        &client.query(JOINED).await,
        "write_fence:SALES.PUBLIC.ORDERS",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stored_fence_after_the_replaced_copys_read_leaves_nothing_to_serve() {
    let (_d, mirror, _s, door) = joined_after_a_shared_poll().await;
    let client = Client::login(&door).await;
    client.warm().await;
    let o = table_ref("ORDERS");
    let (mut state, token) = mirror.catalog.load(&o).await.unwrap().unwrap();
    state.fence(at(-30));
    mirror.catalog.commit(&state, Some(&token)).await.unwrap();
    mirror
        .copy(&o, &orders_with_one_row_changed(), at(-20), b"o2")
        .await;
    live_because(&client.query(JOINED).await, "no_common_instant");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loss_after_a_recopy_cuts_the_replaced_copys_claims() {
    let (_d, mirror, _s, door) = joined_after_a_shared_poll().await;
    let client = Client::login(&door).await;
    client.warm().await;
    let o = table_ref("ORDERS");
    mirror
        .copy(&o, &orders_with_one_row_changed(), at(-20), b"o2")
        .await;
    let latest = mirror
        .catalog
        .latest_poll(&SourceId(SOURCE.into()))
        .await
        .unwrap()
        .map(|(r, _)| r);
    let (mut state, token) = mirror.catalog.load(&o).await.unwrap().unwrap();
    state.lose(at(-50), latest.as_ref());
    mirror.catalog.commit(&state, Some(&token)).await.unwrap();
    live_because(&client.query(JOINED).await, "no_common_instant");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_read_of_another_version_cuts_the_replaced_copys_claims() {
    let (_d, mirror, _s, door) = joined_after_a_shared_poll().await;
    let client = Client::login(&door).await;
    client.warm().await;
    let o = table_ref("ORDERS");
    mirror
        .copy(&o, &orders_with_one_row_changed(), at(-20), b"o2")
        .await;
    let latest = mirror
        .catalog
        .latest_poll(&SourceId(SOURCE.into()))
        .await
        .unwrap()
        .map(|(r, _)| r);
    let (mut state, token) = mirror.catalog.load(&o).await.unwrap().unwrap();
    state.observe(
        &superheavy_core::Poll {
            lost_since: None,
            table: o.clone(),
            requested_at: at(-46),
            observed_at: at(-45),
            confirms: true,
            observed: superheavy_core::Observed::Present {
                version: SourceVersion::new(b"oX".to_vec()),
                rows: Some(3),
            },
        },
        latest.as_ref(),
    );
    mirror.catalog.commit(&state, Some(&token)).await.unwrap();
    live_because(&client.query(JOINED).await, "no_common_instant");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_snapshot_missing_from_the_metadata_goes_live() {
    let (_d, mirror, snowflake, door) = joined_after_a_shared_poll().await;
    let client = Client::login(&door).await;
    client.warm().await;
    let o = table_ref("ORDERS");
    let old = mirror
        .catalog
        .load(&o)
        .await
        .unwrap()
        .unwrap()
        .0
        .copy
        .unwrap();
    mirror
        .copy(&o, &orders_with_one_row_changed(), at(-20), b"o2")
        .await;
    let state = mirror.catalog.load(&o).await.unwrap().unwrap().0;
    assert_eq!(
        state.retired.as_ref().unwrap().copy.mirror.snapshot,
        old.mirror.snapshot
    );
    let path = mirror
        .root
        .join("mirror")
        .join("objects")
        .join(&state.copy.unwrap().metadata.0);
    let mut json: Json = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    json["snapshots"]
        .as_array_mut()
        .unwrap()
        .retain(|s| s["snapshot-id"] != old.mirror.snapshot.0);
    std::fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();
    let answer = client.query(JOINED).await;
    live_because(&answer, "engine_error");
    assert_eq!(answer.json["success"], json!(true));
    assert_eq!(snowflake.ran(JOINED), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn masking_added_after_a_recopy_goes_live() {
    let (_d, mirror, _s, door) = joined_after_a_shared_poll().await;
    let client = Client::login(&door).await;
    client.warm().await;
    let o = table_ref("ORDERS");
    mirror
        .copy(&o, &orders_with_one_row_changed(), at(-20), b"o2")
        .await;
    mirror
        .policies(&o, &standard_orders(), &["AMOUNT"], None)
        .await;
    let answer = client.query(JOINED).await;
    assert!(
        answer
            .source
            .as_deref()
            .unwrap()
            .starts_with("live; reason="),
        "{:?}",
        answer.source
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recopy_with_other_columns_keeps_no_replaced_copy() {
    let (_d, mirror, _s, door) = joined_after_a_shared_poll().await;
    let client = Client::login(&door).await;
    client.warm().await;
    let o = table_ref("ORDERS");
    let narrow = common::project(&orders_with_one_row_changed(), &[0, 1]);
    mirror.copy(&o, &narrow, at(-20), b"o2").await;
    let state = mirror.catalog.load(&o).await.unwrap().unwrap().0;
    assert!(state.retired.is_none(), "{:?}", state.retired);
}
