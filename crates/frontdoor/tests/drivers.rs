//! Snowflake's own drivers against a front door that answers from a local mirror, with a local
//! stand-in for Snowflake behind it, so no account is needed. The driver scripts hold the
//! values they expect; the stand-in refuses to run any read of the mirrored table, so a read
//! that is not answered from the mirror fails in the driver.

#[path = "../../mirror/tests/common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use serde_json::{Value as Json, json};
use superheavy_core::policy::{PolicyState, PolicyStates, ReadPolicies, TablePolicies};
use superheavy_core::{
    Catalog, FileCatalog, IcebergLocation, Ident, ObjectPath, PollRecord, Sighting, SourceId,
    SourceInstant, SourceVersion, TableRef, TableState,
};
use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;
use superheavy_mirror::{Destination, Layout, write_snapshot};
use superheavy_snowflake::RowType;
use superheavy_store::DirectoryStore;
use superheavy_testdata::{Column, ColumnType, Date, DateTime, Table, Time, Value};

/// 2026-12-04T18:00:00Z, the time every stand-in response is dated.
const BASE: i64 = 1_796_407_200;
const DATE: &str = "Fri, 04 Dec 2026 18:00:00 GMT";
const SECOND: i64 = 1_000_000_000;
const SOURCE: &str = "ACME";

fn table_ref() -> TableRef {
    TableRef {
        source: SourceId(SOURCE.into()),
        path: ["SALES", "PUBLIC", "TRIPS"]
            .map(|p| Ident(p.into()))
            .to_vec(),
    }
}

fn date(year: i32, month: u8, day: u8) -> Date {
    Date { year, month, day }
}

fn timestamp(day: Date, hour: u8, minute: u8, second: u8, micros: u32) -> Value {
    Value::TimestampNtz(DateTime {
        date: day,
        time: Time {
            hour,
            minute,
            second,
            nanos: micros * 1_000,
        },
    })
}

fn number(unscaled: i128, scale: u8) -> Value {
    Value::Number { unscaled, scale }
}

fn text(s: &str) -> Value {
    Value::Varchar(s.into())
}

/// The rows the driver scripts expect, in the same order.
fn trips() -> Table {
    let column = |name: &str, ty| Column {
        name: name.into(),
        ty,
    };
    Table {
        name: "TRIPS".into(),
        columns: vec![
            column(
                "ID",
                ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            ),
            column(
                "FARE",
                ColumnType::Number {
                    precision: 10,
                    scale: 2,
                },
            ),
            column("DISTANCE", ColumnType::Float),
            column("CITY", ColumnType::Varchar),
            column("PAID", ColumnType::Boolean),
            column("DAY", ColumnType::Date),
            column("STARTED", ColumnType::TimestampNtz { precision: 9 }),
        ],
        rows: vec![
            vec![
                number(1, 0),
                number(1250, 2),
                Value::Float(3.2),
                text("New York"),
                Value::Boolean(true),
                Value::Date(date(2026, 11, 30)),
                timestamp(date(2026, 11, 30), 8, 15, 0, 123_456),
            ],
            vec![
                number(2, 0),
                number(725, 2),
                Value::Float(1.75),
                text("Chicago"),
                Value::Boolean(false),
                Value::Date(date(2026, 12, 1)),
                timestamp(date(2026, 12, 1), 17, 45, 30, 0),
            ],
            vec![
                number(3, 0),
                number(-100, 2),
                Value::Float(0.0),
                text("São Paulo"),
                Value::Null,
                Value::Date(date(2026, 12, 2)),
                Value::Null,
            ],
            vec![
                number(4, 0),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Boolean(true),
                Value::Null,
                timestamp(date(1999, 12, 31), 23, 59, 59, 999_999),
            ],
            vec![
                number(12_345_678_901_234_567_890_123, 0),
                number(9_999_999_999, 2),
                Value::Float(-2.5e-10),
                text(""),
                Value::Boolean(false),
                Value::Date(date(1970, 1, 1)),
                timestamp(date(1970, 1, 1), 0, 0, 0, 0),
            ],
        ],
    }
}

/// Each column of TRIPS as Snowflake describes it.
fn trips_rowtype() -> Vec<(&'static str, Json)> {
    let text = |name| {
        json!({"name": name, "database": "SALES", "schema": "PUBLIC", "table": "TRIPS",
            "type": "text", "length": 16_777_216, "byteLength": 16_777_216, "precision": null,
            "scale": null, "nullable": true, "collation": null})
    };
    let typed = |name, kind, precision: Option<u32>, scale: Option<u32>| {
        json!({"name": name, "database": "SALES", "schema": "PUBLIC", "table": "TRIPS",
            "type": kind, "length": null, "byteLength": null, "precision": precision,
            "scale": scale, "nullable": true, "collation": null})
    };
    vec![
        ("ID", typed("ID", "fixed", Some(38), Some(0))),
        ("FARE", typed("FARE", "fixed", Some(10), Some(2))),
        ("DISTANCE", typed("DISTANCE", "real", None, None)),
        ("CITY", text("CITY")),
        ("PAID", typed("PAID", "boolean", None, None)),
        ("DAY", typed("DAY", "date", None, None)),
        (
            "STARTED",
            typed("STARTED", "timestamp_ntz", Some(0), Some(9)),
        ),
    ]
}

async fn mirror(root: &Path) -> PathBuf {
    let path = root.join("mirror");
    let store = DirectoryStore::open(&path).unwrap();
    let catalog = FileCatalog::new(store.clone());
    let target = table_ref();
    let table = trips();
    let read = SourceInstant(BASE * SECOND - 20 * SECOND);
    let version = SourceVersion::new(b"t1".to_vec());
    let mut staged = common::stage(&store, &table, 1).await;
    staged.read_at = read;
    staged.before_at = read;
    staged.after_at = SourceInstant(read.0 + 1);
    staged.before = version.clone();
    staged.after = version.clone();
    let object_root = ObjectPath(format!("tables/{}", target.key()));
    let destination = Destination {
        table: target.clone(),
        location: IcebergLocation(format!("{}{}", store.url(), object_root.0)),
        root: object_root,
    };
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let snapshot = write_snapshot(
        &store,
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
            version: Some(version.clone()),
            confirms: true,
        })
        .unwrap();
    state
        .commit(&staged, snapshot.mirror, snapshot.metadata)
        .unwrap();
    catalog.commit(&state, None).await.unwrap();
    PolicyStates::new(&store)
        .write(&PolicyState {
            table: target.clone(),
            read_from: SourceInstant(BASE * SECOND - 10 * SECOND),
            read_until: SourceInstant(BASE * SECOND - 9 * SECOND),
            max_age_seconds: 150,
            policies: TablePolicies::Read(Box::new(ReadPolicies {
                created_on: 0,
                columns: table
                    .columns
                    .iter()
                    .map(|c| (Ident(c.name.clone()), c.ty.sql()))
                    .collect(),
                excluded: Default::default(),
                live: Default::default(),
                row_access: None,
            })),
        })
        .await
        .unwrap();
    let polled = SourceInstant(BASE * SECOND - 10 * SECOND);
    let record = PollRecord::new(
        SourceId(SOURCE.into()),
        polled,
        None,
        BTreeMap::from([(
            target,
            Sighting {
                at: polled,
                version: Some(version),
                confirms: true,
            },
        )]),
        None,
    );
    catalog.publish_poll(&record, None).await.unwrap();
    path
}

#[derive(Default)]
struct StandIn {
    /// The result format of each session, by its token.
    formats: HashMap<String, String>,
    logins: usize,
    statements: Vec<(String, bool)>,
}

#[derive(Clone, Default)]
struct Snowflake(Arc<Mutex<StandIn>>);

fn column_names(sql: &str) -> Option<Vec<String>> {
    let lower = sql.to_ascii_lowercase();
    let select = lower.trim_start().strip_prefix("select ")?;
    let (list, _) = select.split_once(" from ")?;
    let list = list.trim();
    if list == "*" {
        return Some(trips_rowtype().iter().map(|(n, _)| n.to_string()).collect());
    }
    Some(
        list.split(',')
            .map(|c| c.trim().to_ascii_uppercase())
            .collect(),
    )
}

/// The rowtype Snowflake describes for a SELECT over TRIPS that names its columns, or that
/// counts its rows.
fn described(sql: &str) -> Option<Json> {
    let columns = trips_rowtype();
    let rowtype = column_names(sql)?
        .iter()
        .map(|name| {
            if name == "COUNT(*)" {
                return Some(json!({"name": "COUNT(*)", "database": "", "schema": "",
                    "table": "", "type": "fixed", "length": null, "byteLength": null,
                    "precision": 18, "scale": 0, "nullable": false, "collation": null}));
            }
            columns
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, c)| c.clone())
        })
        .collect::<Option<Vec<_>>>()?;
    Some(Json::Array(rowtype))
}

fn text_column(name: &str) -> Json {
    json!({"name": name, "database": "", "schema": "", "table": "", "type": "text",
        "length": 16_777_216, "byteLength": 16_777_216, "precision": null, "scale": null,
        "nullable": true, "collation": null})
}

impl Snowflake {
    fn session_format(&self, token: &str) -> String {
        self.0
            .lock()
            .unwrap()
            .formats
            .get(token)
            .cloned()
            .unwrap_or_else(|| "json".into())
    }

    fn login(&self, body: &Json) -> Json {
        let mut state = self.0.lock().unwrap();
        state.logins += 1;
        let token = format!("token-{}", state.logins);
        let parameters = &body["data"]["SESSION_PARAMETERS"];
        let format = [
            "PYTHON_CONNECTOR_QUERY_RESULT_FORMAT",
            "JDBC_QUERY_RESULT_FORMAT",
        ]
        .iter()
        .find_map(|p| parameters[p].as_str())
        .unwrap_or("arrow")
        .to_ascii_lowercase();
        state.formats.insert(token.clone(), format);
        json!({
            "success": true,
            "code": null,
            "message": null,
            "data": {
                "token": token,
                "masterToken": format!("master-{}", state.logins),
                "validityInSeconds": 3600,
                "masterValidityInSeconds": 14400,
                "sessionId": 1000 + state.logins,
                "parameters": [
                    {"name": "TIMEZONE", "value": "America/Los_Angeles"},
                    {"name": "AUTOCOMMIT", "value": true},
                    {"name": "CLIENT_SESSION_KEEP_ALIVE", "value": false},
                ],
                "sessionInfo": {
                    "databaseName": "SALES",
                    "schemaName": "PUBLIC",
                    "warehouseName": "WH",
                    "roleName": "ANALYST",
                },
            },
        })
    }

    fn rows(&self, token: &str, query_id: &str, columns: &[&str], rows: &[Vec<&str>]) -> Json {
        let format = self.session_format(token);
        let rowtype: Vec<Json> = columns.iter().map(|c| text_column(c)).collect();
        let mut data = json!({
            "rowtype": rowtype,
            "total": rows.len(),
            "returned": rows.len(),
            "queryId": query_id,
            "queryResultFormat": format,
            "finalDatabaseName": "SALES",
            "finalSchemaName": "PUBLIC",
            "finalWarehouseName": "WH",
            "finalRoleName": "ANALYST",
            "parameters": [],
            "statementTypeId": 4096,
            "version": 1,
        });
        if format == "arrow" {
            let parsed: Vec<RowType> = serde_json::from_value(Json::Array(rowtype)).unwrap();
            let arrays: Vec<ArrayRef> = (0..columns.len())
                .map(|i| {
                    Arc::new(StringArray::from(
                        rows.iter().map(|r| Some(r[i])).collect::<Vec<_>>(),
                    )) as ArrayRef
                })
                .collect();
            let batch =
                RecordBatch::try_from_iter(columns.iter().map(|c| c.to_string()).zip(arrays))
                    .unwrap();
            let ipc = superheavy_snowflake::arrow_rowset(&parsed, &[batch]).unwrap();
            data["rowsetBase64"] = json!(base64::engine::general_purpose::STANDARD.encode(ipc));
        } else {
            data["rowset"] = json!(rows);
        }
        json!({"success": true, "code": null, "message": null, "data": data})
    }

    fn statement(&self, token: &str, body: &Json) -> Json {
        let sql = body["sqlText"].as_str().unwrap_or_default().to_owned();
        let describe_only = body["describeOnly"] == json!(true);
        let query_id = {
            let mut state = self.0.lock().unwrap();
            state.statements.push((sql.clone(), describe_only));
            format!("01c0ffee-0000-0000-0000-{:012}", state.statements.len())
        };
        let refuse = |code: &str, message: &str| {
            json!({"success": false, "code": code, "message": message,
                "data": {"queryId": query_id, "errorCode": code, "sqlState": "42000"}})
        };
        let upper = sql.to_ascii_uppercase();
        if describe_only {
            return match described(&sql) {
                Some(rowtype) => json!({"success": true, "code": null, "message": null,
                    "data": {"rowtype": rowtype, "finalDatabaseName": "SALES",
                        "finalSchemaName": "PUBLIC", "finalWarehouseName": "WH",
                        "finalRoleName": "ANALYST", "queryId": query_id}}),
                None => refuse("002003", "SQL compilation error: unknown to the stand-in."),
            };
        }
        let mut reported = Vec::new();
        if let Some((name, format)) = upper
            .strip_prefix("ALTER SESSION SET ")
            .and_then(|rest| rest.split_once('='))
            .filter(|(name, _)| name.trim().ends_with("QUERY_RESULT_FORMAT"))
            .map(|(name, value)| {
                let value = value.trim_matches(|c: char| " '\";".contains(c));
                (name.trim().to_owned(), value.to_owned())
            })
        {
            reported.push(json!({"name": name, "value": format}));
            self.0
                .lock()
                .unwrap()
                .formats
                .insert(token.into(), format.to_ascii_lowercase());
        }
        if upper.starts_with("ALTER SESSION SET USE_CACHED_RESULT = FALSE") {
            reported.push(json!({"name": "USE_CACHED_RESULT", "value": false}));
        }
        if upper.starts_with("SELECT CURRENT_ROLE()") {
            return self.rows(token, &query_id, &["C0"], &[vec!["ANALYST"]]);
        }
        if upper == "SHOW PARAMETERS IN SESSION" {
            let parameters = [
                ("DEFAULT_NULL_ORDERING", "LAST"),
                ("DATE_INPUT_FORMAT", "AUTO"),
                ("TIMESTAMP_INPUT_FORMAT", "AUTO"),
                ("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_NTZ"),
            ];
            let rows: Vec<Vec<&str>> = parameters
                .iter()
                .map(|(k, v)| vec![*k, *v, *v, "", "", "STRING"])
                .collect();
            return self.rows(
                token,
                &query_id,
                &["key", "value", "default", "level", "description", "type"],
                &rows,
            );
        }
        if upper.starts_with("SHOW TABLES") {
            return self.rows(
                token,
                &query_id,
                &[
                    "created_on",
                    "name",
                    "database_name",
                    "schema_name",
                    "kind",
                    "rows",
                ],
                &[vec![
                    "2026-12-01 09:00:00.000 -0800",
                    "TRIPS",
                    "SALES",
                    "PUBLIC",
                    "TABLE",
                    "5",
                ]],
            );
        }
        if upper.starts_with("DESC") {
            let rows: Vec<Vec<&str>> = [
                ("ID", "NUMBER(38,0)"),
                ("FARE", "NUMBER(10,2)"),
                ("DISTANCE", "FLOAT"),
                ("CITY", "VARCHAR(16777216)"),
                ("PAID", "BOOLEAN"),
                ("DAY", "DATE"),
                ("STARTED", "TIMESTAMP_NTZ(9)"),
            ]
            .iter()
            .map(|(n, t)| vec![*n, *t, "COLUMN", "Y"])
            .collect();
            return self.rows(token, &query_id, &["name", "type", "kind", "null?"], &rows);
        }
        if upper.contains("INFORMATION_SCHEMA") {
            let rows: Vec<Vec<&str>> = [
                ("ID", "NUMBER"),
                ("FARE", "NUMBER"),
                ("DISTANCE", "FLOAT"),
                ("CITY", "TEXT"),
                ("PAID", "BOOLEAN"),
                ("DAY", "DATE"),
                ("STARTED", "TIMESTAMP_NTZ"),
            ]
            .iter()
            .map(|(n, t)| vec![*n, *t])
            .collect();
            return self.rows(token, &query_id, &["COLUMN_NAME", "DATA_TYPE"], &rows);
        }
        if upper.contains("TRIPS") {
            return refuse(
                "002003",
                "The stand-in never runs a read of the mirrored table.",
            );
        }
        if upper.starts_with("SELECT") {
            return self.rows(token, &query_id, &["VERSION"], &[vec!["9.40.1"]]);
        }
        let mut answer = self.rows(
            token,
            &query_id,
            &["status"],
            &[vec!["Statement executed successfully."]],
        );
        answer["data"]["parameters"] = Json::Array(reported);
        answer
    }

    fn answer(&self, path: &str, authorization: Option<&str>, body: &[u8]) -> Json {
        let token = authorization
            .and_then(|a| a.split('"').nth(1))
            .unwrap_or_default()
            .to_owned();
        let body = decompressed(body);
        let json: Json = serde_json::from_slice(&body).unwrap_or(Json::Null);
        match path {
            "/session/v1/login-request" => self.login(&json),
            "/queries/v1/query-request" => self.statement(&token, &json),
            _ => json!({"success": true, "code": null, "message": null, "data": null}),
        }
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
        addr
    }
}

fn decompressed(body: &[u8]) -> Vec<u8> {
    if body.starts_with(&[0x1f, 0x8b]) {
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(body), &mut out).unwrap();
        out
    } else {
        body.to_vec()
    }
}

async fn front_door(dir: &Path, snowflake: &Snowflake) -> SocketAddr {
    let snowflake = snowflake.start().await;
    let mirror = mirror(dir).await;
    let config = dir.join("front-door.toml");
    std::fs::write(
        &config,
        format!(
            "listen = \"127.0.0.1:0\"\nsnowflake = \"http://{snowflake}\"\naudit_log = \"audit.jsonl\"\n\
             [clients]\nallow = [\"127.0.0.1/32\"]\n\
             [mirror]\nsource = \"{SOURCE}\"\nstore = \"{}\"\nwork_dir = \"worker\"\n",
            mirror.display()
        ),
    )
    .unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let addr = door.local_addr();
    tokio::spawn(door.serve());
    addr
}

async fn run(program: &str, args: Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let snowflake = Snowflake::default();
    let addr = front_door(dir.path(), &snowflake).await;
    let program = program.to_owned();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(&program)
            .args(&args)
            .arg(addr.ip().to_string())
            .arg(addr.port().to_string())
            .output()
            .unwrap_or_else(|e| panic!("running {program}: {e}"))
    })
    .await
    .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let audit = std::fs::read_to_string(dir.path().join("audit.jsonl")).unwrap_or_default();
    assert!(
        output.status.success(),
        "{stdout}\n{stderr}\nfront door audit log:\n{audit}"
    );
    eprintln!("{stdout}");
    let formats: BTreeSet<String> = snowflake
        .0
        .lock()
        .unwrap()
        .formats
        .values()
        .cloned()
        .collect();
    assert_eq!(formats, BTreeSet::from(["arrow".into(), "json".into()]));
}

fn script(name: &str) -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/drivers")
        .join(name)
        .display()
        .to_string()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs uv and network access to PyPI; CI runs it in the drivers job"]
async fn the_python_connector_reads_the_mirror_through_the_front_door() {
    run(
        "uv",
        vec![
            "run".into(),
            "--script".into(),
            script("python_connector.py"),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Java 17 or later and network access to Maven Central; CI runs it in the drivers job"]
async fn the_jdbc_driver_reads_the_mirror_through_the_front_door() {
    run("sh", vec![script("jdbc.sh")]).await;
}
