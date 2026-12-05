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
    _front_door: tokio::task::JoinHandle<()>,
}

async fn front_door(dir: &Path, mirror: &Mirror, snowflake: SocketAddr, extra: &str) -> Door {
    let config = dir.join("front-door.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{snowflake}\"\naudit_log = \"audit.jsonl\"\n\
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
        let response = self
            .http
            .post(format!(
                "http://{}/queries/v1/query-request?requestId={}",
                self.addr,
                uuid::Uuid::new_v4()
            ))
            .header("authorization", "Snowflake Token=\"token-1\"")
            .json(&json!({"sqlText": sql, "asyncExec": false}))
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
    live_because(&client.query(exact).await, "limit_reached");
    let answer = client.query(whole).await;
    assert!(mirrored(&answer), "{:?} {}", answer.source, answer.json);
    let mut rows: Vec<String> = answer.json["data"]["rowset"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[0].as_str().unwrap().to_owned())
        .collect();
    rows.sort();
    assert_eq!(rows, ["EAST", "NORTH", "WEST", "WEST"]);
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
