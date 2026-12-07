#![allow(dead_code, unused_imports)]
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
    current_role: String,
    session_parameters: Vec<(String, String)>,
    received: Vec<Received>,
    logins: u64,
    warehouses: HashMap<String, String>,
    grants: Vec<String>,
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
            current_role: "ANALYST".into(),
            session_parameters: vec![
                ("DEFAULT_NULL_ORDERING".into(), "LAST".into()),
                ("DATE_INPUT_FORMAT".into(), "AUTO".into()),
                ("TIMESTAMP_INPUT_FORMAT".into(), "AUTO".into()),
                ("TIMESTAMP_TYPE_MAPPING".into(), "TIMESTAMP_NTZ".into()),
            ],
            received: Vec::new(),
            logins: 0,
            warehouses: HashMap::new(),
            grants: Vec::new(),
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

    fn answer(&self, path: &str, auth: &str, body: &[u8]) -> Json {
        let mut state = self.0.lock().unwrap();
        let token = auth.split('"').nth(1).unwrap_or("").to_owned();
        if path.starts_with("/api/v2/statements") {
            let request: Json = serde_json::from_slice(body).unwrap();
            state.received.push(Received {
                sql: request["statement"].as_str().unwrap().to_owned(),
                describe_only: false,
            });
            return json!({"statementHandle": "h-1", "code": "090001",
                "message": "Statement executed successfully.", "data": [["1"]]});
        }
        if path.starts_with("/session/v1/login-request") {
            state.logins += 1;
            let token = format!("token-{}", state.logins);
            state.warehouses.insert(token.clone(), "WH".into());
            return json!({
                "success": true,
                "code": null,
                "data": {
                    "token": token,
                    "masterToken": "master-1",
                    "sessionId": 40 + state.logins,
                    "parameters": state.login_parameters,
                    "sessionInfo": {
                        "databaseName": "SALES",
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
        let lower = sql.to_ascii_lowercase();
        if !describe_only {
            if let Some(wh) = lower.strip_prefix("use warehouse ") {
                state
                    .warehouses
                    .insert(token.clone(), wh.trim().to_ascii_uppercase());
            }
            if lower.starts_with("grant ") {
                state.grants.push(sql.clone());
            }
            if lower.starts_with("revoke role ") {
                state.held.clear();
            }
        }
        let warehouse = state.warehouses.get(&token).cloned().unwrap_or_default();
        let names = json!({
            "finalDatabaseName": "SALES",
            "finalSchemaName": "PUBLIC",
            "finalWarehouseName": warehouse,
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
            let mut row = vec![json!(state.current_role)];
            for test in probe.split("IS_ROLE_IN_SESSION('").skip(1) {
                let role = test.split('\'').next().unwrap();
                row.push(json!(if state.held.contains(role) {
                    "TRUE"
                } else {
                    "FALSE"
                }));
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
        if lower.starts_with("show grants") {
            let mut data = names;
            data["queryId"] = json!(format!("live-{}", state.received.len()));
            data["rowtype"] = json!([column("GRANT", "text", None)]);
            data["rowset"] = json!(state.grants.iter().map(|g| json!([g])).collect::<Vec<_>>());
            data["queryResultFormat"] = json!(state.format);
            data["parameters"] = json!([]);
            return json!({"success": true, "code": null, "data": data});
        }
        if lower.starts_with("show warehouses") {
            let mut data = names;
            data["queryId"] = json!(format!("live-{}", state.received.len()));
            data["rowtype"] = json!([
                column("name", "text", None),
                column("is_current", "text", None)
            ]);
            let rows: Vec<Json> = ["WH", "WH2"]
                .iter()
                .map(|w| json!([w, if *w == warehouse { "Y" } else { "N" }]))
                .collect();
            data["rowset"] = json!(rows);
            data["queryResultFormat"] = json!(state.format);
            data["parameters"] = json!([]);
            return json!({"success": true, "code": null, "data": data});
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
                                let auth = parts
                                    .headers
                                    .get("authorization")
                                    .map(|v| v.to_str().unwrap().to_owned())
                                    .unwrap_or_default();
                                let answer = this.answer(parts.uri.path(), &auth, &body);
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
    let config = dir.join("superheavy.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{snowflake}\"\naudit_log = \"audit.jsonl\"\n\
             [clients]\nallow = [\"127.0.0.1/32\"]\n\
             [copy]\nsource = \"{SOURCE}\"\nstore = \"{}\"\nwork_dir = \"worker\"\n{extra}",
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
    token: String,
}

struct Answer {
    source: Option<String>,
    json: Json,
}

impl Client {
    async fn login(door: &Door) -> Self {
        let mut client = Self {
            http: reqwest::Client::new(),
            addr: door.addr,
            token: String::new(),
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
        client.token = answer["data"]["token"].as_str().unwrap().to_owned();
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
    answer.source.as_deref() == Some("superheavy")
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

impl Client {
    async fn sql_api(&self, sql: &str) -> Json {
        self.http
            .post(format!(
                "http://{}/api/v2/statements?requestId={}",
                self.addr,
                uuid::Uuid::new_v4()
            ))
            .header("authorization", "Bearer jwt-1")
            .header("x-snowflake-authorization-token-type", "KEYPAIR_JWT")
            .json(&json!({"statement": sql, "timeout": 60}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }
}

async fn served_then(write: impl AsyncFnOnce(&Client), login_parameters: Option<Json>) -> Answer {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::standard().await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(BY_REGION, by_region_rowtype());
    if let Some(p) = login_parameters {
        snowflake.0.lock().unwrap().login_parameters = p;
    }
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let before = client.query(BY_REGION).await;
    assert!(
        mirrored(&before),
        "precondition: {:?} {}",
        before.source,
        before.json
    );
    write(&client).await;
    let answer = client.query(BY_REGION).await;
    drop(door);
    drop(dir);
    answer
}

/// A1. An INSERT sent through the front door's SQL API endpoint must fence ORDERS like the same
/// INSERT sent through the driver endpoint.
#[tokio::test(flavor = "multi_thread")]
async fn a1_sql_api_write_fences_its_table() {
    let answer = served_then(
        async |c: &Client| {
            let r = c
                .sql_api("insert into orders values (5, 'SOUTH', 1.00)")
                .await;
            assert_eq!(r["code"], json!("090001"), "{r}");
        },
        None,
    )
    .await;
    assert!(
        !mirrored(&answer),
        "served pre-write rows after a SQL API insert: {}",
        answer.json["data"]["rowset"]
    );
}

/// A2. With QUOTED_IDENTIFIERS_IGNORE_CASE = TRUE (a value the router serves under), Snowflake
/// resolves "orders" to ORDERS, so the insert changed ORDERS.
#[tokio::test(flavor = "multi_thread")]
async fn a2_quoted_lowercase_write_under_ignore_case_fences_its_table() {
    let answer = served_then(
        async |c: &Client| {
            c.query("insert into \"orders\" values (5, 'SOUTH', 1.00)")
                .await;
        },
        Some(json!([
            {"name": "TIMEZONE", "value": "America/New_York"},
            {"name": "AUTOCOMMIT", "value": true},
            {"name": "QUOTED_IDENTIFIERS_IGNORE_CASE", "value": true},
        ])),
    )
    .await;
    assert!(
        !mirrored(&answer),
        "served pre-write rows after insert into \"orders\" under QUOTED_IDENTIFIERS_IGNORE_CASE: {}",
        answer.json["data"]["rowset"]
    );
}

/// A3. `SALES..ORDERS` is Snowflake's short form for SALES.PUBLIC.ORDERS.
#[tokio::test(flavor = "multi_thread")]
async fn a3_database_dot_dot_table_write_fences_its_table() {
    let answer = served_then(
        async |c: &Client| {
            c.query("insert into sales..orders values (5, 'SOUTH', 1.00)")
                .await;
        },
        None,
    )
    .await;
    assert!(
        !mirrored(&answer),
        "served pre-write rows after insert into sales..orders: {}",
        answer.json["data"]["rowset"]
    );
}

/// A4. Every write form below must leave ORDERS unservable until a later poll.
#[tokio::test(flavor = "multi_thread")]
async fn a4_write_forms_through_the_driver_all_fence() {
    let mut leaked = Vec::new();
    for sql in [
        "insert into orders values (5, 'SOUTH', 1.00)",
        "/* note */ insert into orders values (5, 'SOUTH', 1.00)",
        "-- note\ninsert into orders values (5, 'SOUTH', 1.00)",
        "INSERT INTO SALES.PUBLIC.ORDERS VALUES (5, 'SOUTH', 1.00)",
        "insert into \"ORDERS\" values (5, 'SOUTH', 1.00)",
        "insert overwrite into orders select * from orders",
        "insert all into orders into regions select 1, 'x', 1",
        "update orders set amount = 0",
        "delete from orders",
        "delete from orders using regions where orders.region = regions.region",
        "merge into orders o using regions r on o.region = r.region when matched then delete",
        "truncate orders",
        "truncate table if exists orders",
        "copy into orders from @s",
        "insert into identifier('orders') values (5, 'SOUTH', 1.00)",
        "insert into orders values (5, 'SOUTH', 1.00);",
        "begin; insert into orders values (5, 'SOUTH', 1.00); commit",
        "create or replace table orders as select * from orders",
        "alter table orders swap with regions",
        "call refresh_orders()",
        "execute immediate 'delete from orders'",
    ] {
        let sql = sql.to_owned();
        let answer = served_then(
            async |c: &Client| {
                c.query(&sql).await;
            },
            None,
        )
        .await;
        if mirrored(&answer) {
            leaked.push(sql);
        }
    }
    assert!(
        leaked.is_empty(),
        "served pre-write rows after: {leaked:#?}"
    );
}

/// Reads BY_REGION from a second session after the first sent `sql`. The first session is
/// pinned by any statement the front door does not classify, so only another session shows
/// whether `sql` fenced ORDERS.
async fn served_elsewhere_after(sql: &str) -> Answer {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::standard().await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(BY_REGION, by_region_rowtype());
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let first = Client::login(&door).await;
    first.warm().await;
    let before = first.query(BY_REGION).await;
    assert!(
        mirrored(&before),
        "precondition: {:?} {}",
        before.source,
        before.json
    );
    first.query(sql).await;
    let second = Client::login(&door).await;
    second.warm().await;
    let answer = second.query(BY_REGION).await;
    drop(door);
    drop(dir);
    answer
}

/// A5. A top-level parenthesized query reaches Snowflake as a statement the front door does not
/// classify, and it only reads, so ORDERS stays servable to other sessions after it.
#[tokio::test(flavor = "multi_thread")]
async fn a5_parenthesized_reads_leave_the_table_servable() {
    let mut fenced = Vec::new();
    for sql in [
        "(select * from orders)",
        "((select region from orders))",
        "/* note */ -- line\n(select region from orders) union all (select region from orders)",
        "(select region from orders) intersect (select region from orders)",
        "(select region from orders) except (select region from orders)",
        "(select region from orders order by region limit 1);",
    ] {
        let answer = served_elsewhere_after(sql).await;
        if !mirrored(&answer) {
            fenced.push((sql, answer.source));
        }
    }
    assert!(fenced.is_empty(), "fenced after a read: {fenced:#?}");
}

/// A6. Statements the front door does not classify still fence ORDERS for every session unless
/// they parse as one query that only reads.
#[tokio::test(flavor = "multi_thread")]
async fn a6_unclassified_statements_that_may_write_still_fence() {
    let mut leaked = Vec::new();
    for sql in [
        "(select 1); insert into orders values (5, 'SOUTH', 1.00)",
        "(select * into orders_copy from orders)",
        "(insert into orders values (5, 'SOUTH', 1.00))",
        "(call refresh_orders())",
        "frobnicate orders",
    ] {
        if mirrored(&served_elsewhere_after(sql).await) {
            leaked.push(sql);
        }
    }
    assert!(
        leaked.is_empty(),
        "served pre-write rows after: {leaked:#?}"
    );
}

/// A7. A request the front door counts as more than one statement may write in any of them, so it
/// fences every table even when the router's parser reads the text as one query. Snowflake has no
/// tagged dollar quotes or `#` comments, so `$a$` (a session variable named A$) and `#` do not
/// hide the statements after them from Snowflake.
#[tokio::test(flavor = "multi_thread")]
async fn a7_multi_statement_requests_fence_whatever_the_parser_sees() {
    let mut leaked = Vec::new();
    for sql in [
        "select 1; insert into orders values (5, 'SOUTH', 1.00)",
        "select $a$; insert into orders values (5, 'SOUTH', 1.00); select $a$",
        "(select $a$); insert into orders values (5, 'SOUTH', 1.00); (select $a$)",
        "select $t$ from orders; delete from orders; select $t$",
        "select 1 #; insert into orders values (5, 'SOUTH', 1.00)",
    ] {
        if mirrored(&served_elsewhere_after(sql).await) {
            leaked.push(sql);
        }
    }
    assert!(
        leaked.is_empty(),
        "writes that left ORDERS servable: {leaked:#?}"
    );
}

/// B1. A GRANT through the front door changes what SHOW GRANTS returns.
#[tokio::test(flavor = "multi_thread")]
async fn b1_show_grants_after_a_grant_is_not_the_cached_answer() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    let show = "show grants to role analyst";
    let first = client.query(show).await;
    assert_eq!(first.json["data"]["rowset"], json!([]));
    client
        .query("grant select on table orders to role analyst")
        .await;
    let second = client.query(show).await;
    assert_eq!(
        second.json["data"]["rowset"],
        json!([["grant select on table orders to role analyst"]]),
        "source {:?}; Snowflake ran SHOW GRANTS {} time(s)",
        second.source,
        snowflake.ran(show)
    );
}

/// B2. Two sessions of one user and role on different warehouses share a SHOW WAREHOUSES
/// entry; the second gets the first session's is_current flag and finalWarehouseName.
#[tokio::test(flavor = "multi_thread")]
async fn b2_metadata_cache_never_answers_with_another_sessions_warehouse() {
    let (_dir, _mirror, _snowflake, door) = setup("json").await;
    let a = Client::login(&door).await;
    a.warm().await;
    let b = Client::login(&door).await;
    b.warm().await;
    b.query("use warehouse wh2").await;
    a.query("show warehouses").await;
    a.query("show warehouses").await;
    let answer = b.query("show warehouses").await;
    assert_eq!(
        (
            answer.json["data"]["finalWarehouseName"].clone(),
            answer.json["data"]["rowset"].clone()
        ),
        (json!("WH2"), json!([["WH", "N"], ["WH2", "Y"]])),
        "source {:?}",
        answer.source
    );
}

/// C1. A division by zero Snowflake raises must not come back from the mirror as rows.
#[tokio::test(flavor = "multi_thread")]
async fn c1_division_by_zero_is_never_served() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let sql = "select id / (id - id) as q from orders";
    snowflake.describes(sql, json!([column("Q", "fixed", Some((38, 6)))]));
    let client = Client::login(&door).await;
    client.warm().await;
    let answer = client.query(sql).await;
    assert!(!mirrored(&answer), "{}", answer.json);
    println!("division by zero: {:?}", answer.source);
}

/// C2. LIMIT forms that may cut rows go live.
#[tokio::test(flavor = "multi_thread")]
async fn c2_limit_forms_that_cut_rows_go_live() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let rowtype = json!([
        column("ID", "fixed", Some((38, 0))),
        column("REGION", "text", None)
    ]);
    let forms = [
        "select id, region from orders order by region desc limit 1",
        "select id, region from orders order by region desc limit 1+0",
        "select id, region from orders order by region desc limit (1)",
        "select id, region from orders order by region desc limit 1.0",
        "select id, region from orders order by region desc limit '1'",
        "select top 1 id, region from orders order by region desc",
        "select id, region from orders order by region desc limit 1 offset 0",
        "select id, region from orders order by region desc fetch first 1 rows only",
        "select id, region from orders order by region desc offset 0 rows fetch next 1 rows only",
        "select * from (select id, region from orders order by region desc limit 1)",
        "select id, region from orders where id in (select id from orders order by region desc limit 1)",
        "select id, region from orders order by region desc limit 18446744073709551616",
    ];
    for sql in forms {
        snowflake.describes(sql, rowtype.clone());
    }
    let client = Client::login(&door).await;
    client.warm().await;
    let mut served = Vec::new();
    for sql in forms {
        let answer = client.query(sql).await;
        println!(
            "{sql} => {:?} {}",
            answer.source, answer.json["data"]["rowset"]
        );
        if mirrored(&answer) && answer.json["data"]["rowset"].as_array().unwrap().len() < 4 {
            served.push(sql);
        }
    }
    assert!(served.is_empty(), "cut rows served: {served:#?}");
}

/// D1. A refused describe-only is honoured on a result-cache hit once the 5 s TTL passes,
/// and a metadata-cache hit is never served when describe-only refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn d1_cache_hits_still_need_describe_only() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(BY_REGION).await));
    assert!(mirrored(&client.query(BY_REGION).await));
    client.query("show tables").await;
    snowflake.0.lock().unwrap().refused.insert(BY_REGION.into());
    snowflake
        .0
        .lock()
        .unwrap()
        .refused
        .insert("show tables".into());
    tokio::time::sleep(std::time::Duration::from_millis(5_100)).await;
    live_because(&client.query(BY_REGION).await, "snowflake_refused:002003");
    let show = client.query("show tables").await;
    assert_ne!(show.source.as_deref(), Some("metadata"));
}

/// D2. A second user, or the same user under another role, never gets a result-cache hit
/// without its own describe-only.
#[tokio::test(flavor = "multi_thread")]
async fn d2_no_cache_hit_across_roles_without_describe() {
    let (_dir, _mirror, snowflake, door) = setup("json").await;
    let a = Client::login(&door).await;
    a.warm().await;
    assert!(mirrored(&a.query(BY_REGION).await));
    snowflake.0.lock().unwrap().current_role = "INTERN".into();
    snowflake.0.lock().unwrap().refused.insert(BY_REGION.into());
    let b = Client::login(&door).await;
    b.warm().await;
    let answer = b.query(BY_REGION).await;
    assert!(!mirrored(&answer), "INTERN got ANALYST's cached rows");
}

/// E1. REVOKE ROLE through the front door: the cached class key must not keep serving the
/// revoked class for the rest of its 5 s lifetime.
#[tokio::test(flavor = "multi_thread")]
async fn e1_revoke_through_the_front_door_within_the_ttl() {
    let (_dir, _mirror, snowflake, door) = row_access().await;
    snowflake
        .0
        .lock()
        .unwrap()
        .held
        .insert("WEST_READER".into());
    let client = Client::login(&door).await;
    client.warm().await;
    let first = client.query(ROW_ACCESS).await;
    assert!(mirrored(&first));
    client
        .query("revoke role west_reader from user alice")
        .await;
    snowflake.0.lock().unwrap().held.clear();
    let answer = client.query(ROW_ACCESS).await;
    println!(
        "after revoke: {:?} {}",
        answer.source, answer.json["data"]["rowset"]
    );
    assert!(
        !(mirrored(&answer)
            && answer.json["data"]["rowset"] == json!([["1", "WEST"], ["3", "WEST"]])),
        "revoked class rows served"
    );
}

/// F1. A write to a table the router's view doesn't list yet (its first copy is still being
/// committed) must still fence that table once the copy appears.
#[tokio::test(flavor = "multi_thread")]
async fn f1_a_write_before_the_first_copy_appears_still_fences() {
    let dir = tempfile::tempdir().unwrap();
    let mirror = Mirror::new();
    let (o, r) = (table_ref("ORDERS"), table_ref("REGIONS"));
    mirror.copy(&r, &regions(), at(-20), b"r1").await;
    mirror.policies(&r, &regions(), &[], None).await;
    mirror.poll(&[(&r, at(-10), b"r1")]).await;
    let snowflake = Snowflake::new("json");
    snowflake.describes(BY_REGION, by_region_rowtype());
    let addr = snowflake.start().await;
    let door = front_door(dir.path(), &mirror, addr, "").await;
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(!mirrored(&client.query(BY_REGION).await));
    client
        .query("insert into orders values (5, 'SOUTH', 1.00)")
        .await;
    mirror.copy(&o, &standard_orders(), at(-20), b"o1").await;
    mirror.policies(&o, &standard_orders(), &[], None).await;
    mirror
        .poll(&[(&o, at(-10), b"o1"), (&r, at(-10), b"r1")])
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(5_500)).await;
    let answer = client.query(BY_REGION).await;
    assert!(
        !mirrored(&answer),
        "served pre-write rows: {}",
        answer.json["data"]["rowset"]
    );
}

/// E2. REVOKE ROLE through the SQL API endpoint drops the cached class key as well.
#[tokio::test(flavor = "multi_thread")]
async fn e2_revoke_through_the_sql_api_drops_cached_class_keys() {
    let (_dir, _mirror, snowflake, door) = row_access().await;
    snowflake
        .0
        .lock()
        .unwrap()
        .held
        .insert("WEST_READER".into());
    let client = Client::login(&door).await;
    client.warm().await;
    assert!(mirrored(&client.query(ROW_ACCESS).await));
    client
        .sql_api("revoke role west_reader from user alice")
        .await;
    snowflake.0.lock().unwrap().held.clear();
    let answer = client.query(ROW_ACCESS).await;
    assert!(
        !(mirrored(&answer)
            && answer.json["data"]["rowset"] == json!([["1", "WEST"], ["3", "WEST"]])),
        "revoked class rows served"
    );
}
