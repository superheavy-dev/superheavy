#[path = "../../mirror/tests/common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::json;
use superheavy_core::policy::{PolicyState, PolicyStates, ReadPolicies, TablePolicies};
use superheavy_core::{
    Catalog, FileCatalog, IcebergLocation, Ident, ObjectPath, PollRecord, Sighting, SourceId,
    SourceInstant, SourceVersion, TableRef, TableState,
};
use superheavy_mirror::{Destination, Layout, write_snapshot};
use superheavy_pgwire::config::Config;
use superheavy_pgwire::{FirstRead, Server};
use superheavy_store::DirectoryStore;
use superheavy_testdata::{Column, ColumnType, Table, Value};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const SECOND: i64 = 1_000_000_000;
const SOURCE: &str = "ACME";
const SECRET: &str = "a-test-secret-that-is-at-least-32-bytes-long";

fn now_unix() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    )
    .unwrap()
}

fn at(offset_seconds: i64) -> SourceInstant {
    SourceInstant((now_unix() + offset_seconds) * SECOND)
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

fn col(name: &str, ty: ColumnType) -> Column {
    Column {
        name: name.into(),
        ty,
    }
}

const ID: ColumnType = ColumnType::Number {
    precision: 38,
    scale: 0,
};
const SMALL_ID: ColumnType = ColumnType::Number {
    precision: 9,
    scale: 0,
};
const MONEY: ColumnType = ColumnType::Number {
    precision: 10,
    scale: 2,
};

/// ORDERS: id, tenant, region, amount. Tenant acme holds 1, 3 and 5; globex holds 2 and 4;
/// `acme' OR '1'='1` holds 6, a tenant whose id looks like an injection.
fn orders() -> Table {
    let rows = [
        (1, "acme", "WEST", 1050),
        (2, "globex", "EAST", 2025),
        (3, "acme", "EAST", 500),
        (4, "globex", "WEST", 775),
        (5, "acme", "NORTH", 1),
        (6, "acme' OR '1'='1", "WEST", 99_999),
    ];
    Table {
        name: "ORDERS".into(),
        columns: vec![
            col("ID", SMALL_ID),
            col("TENANT_ID", ColumnType::Varchar),
            col("REGION", ColumnType::Varchar),
            col("AMOUNT", MONEY),
        ],
        rows: rows
            .iter()
            .map(|(id, tenant, region, amount)| {
                vec![
                    number(*id, 0),
                    text(tenant),
                    text(region),
                    number(*amount, 2),
                ]
            })
            .collect(),
    }
}

/// ACCOUNTS, scoped by ACCOUNT_ID rather than the default column.
fn accounts() -> Table {
    Table {
        name: "ACCOUNTS".into(),
        columns: vec![
            col("ACCOUNT_ID", ColumnType::Varchar),
            col("NAME", ColumnType::Varchar),
        ],
        rows: vec![
            vec![text("acme"), text("Acme Corp")],
            vec![text("globex"), text("Globex Inc")],
        ],
    }
}

/// REGIONS has no tenant column.
fn regions() -> Table {
    Table {
        name: "REGIONS".into(),
        columns: vec![
            col("REGION", ColumnType::Varchar),
            col("MANAGER", ColumnType::Varchar),
        ],
        rows: vec![
            vec![text("WEST"), text("Avery")],
            vec![text("EAST"), text("Jordan")],
        ],
    }
}

fn big() -> Table {
    Table {
        name: "BIG".into(),
        columns: vec![col("N", ID)],
        rows: vec![
            vec![number(2, 0)],
            vec![number(100_000_000_000_000_000_000, 0)],
        ],
    }
}

struct Mirror {
    dir: tempfile::TempDir,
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
            dir,
            catalog: FileCatalog::new(store.clone()),
            store,
            root,
        }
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
    }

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

    async fn policies(&self, target: &TableRef, table: &Table, excluded: &[&str]) {
        PolicyStates::new(&self.store)
            .write(&PolicyState {
                table: target.clone(),
                read_from: at(-10),
                read_until: at(-9),
                max_age_seconds: 150,
                policies: TablePolicies::Read(Box::new(ReadPolicies {
                    created_on: 0,
                    columns: table
                        .columns
                        .iter()
                        .map(|c| (Ident(c.name.clone()), c.ty.sql()))
                        .collect(),
                    excluded: excluded.iter().map(|c| Ident((*c).into())).collect(),
                    live: BTreeSet::new(),
                    row_access: None,
                })),
            })
            .await
            .unwrap();
    }

    /// Every table copied 20 s ago and confirmed by a poll 10 s ago.
    async fn standard() -> Self {
        let mirror = Self::new();
        let tables = [orders(), accounts(), regions(), big()];
        let refs: Vec<TableRef> = tables.iter().map(|t| table_ref(&t.name)).collect();
        for (t, r) in tables.iter().zip(&refs) {
            mirror.copy(r, t, at(-20), t.name.as_bytes()).await;
            mirror.policies(r, t, &[]).await;
        }
        let reads: Vec<(&TableRef, SourceInstant, &[u8])> = tables
            .iter()
            .zip(&refs)
            .map(|(t, r)| (r, at(-10), t.name.as_bytes()))
            .collect();
        mirror.poll(&reads).await;
        mirror
    }
}

fn write(dir: &Path, name: &str, contents: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, contents).unwrap();
    path
}

/// A `superheavy.toml` with only a Postgres listener on LISTEN, whose `[pgwire]` section holds
/// EXTRA, written with `[tls]` and `[tenancy]` for brevity.
fn superheavy_toml(listen: &str, extra: &str) -> String {
    let extra = extra
        .replace("[tls]", "[pgwire.tls]")
        .replace("[tenancy", "[pgwire.tenancy");
    format!(
        "[copy]\nsource = \"{SOURCE}\"\nstore = \"mirror\"\nwork_dir = \"worker\"\n[pgwire]\nlisten = \"{listen}\"\n{extra}\n"
    )
}

async fn serve(mirror: &Mirror, extra: &str) -> SocketAddr {
    let config = superheavy_toml("127.0.0.1:0", extra);
    let path = write(&mirror.root, "superheavy.toml", &config);
    let server = Server::bind(Config::load(&path).unwrap()).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    addr
}

fn hs256_tenancy(mirror: &Mirror) -> String {
    write(&mirror.root, "secret", SECRET);
    "[tenancy]\nclaim = \"tenant_id\"\ncolumn = \"TENANT_ID\"\nalgorithm = \"HS256\"\nkey = \"secret\"\n[tenancy.columns]\n\"SALES.PUBLIC.ACCOUNTS\" = \"ACCOUNT_ID\"\n".into()
}

fn token(claims: &serde_json::Value) -> String {
    jsonwebtoken::encode(
        &Header::new(Algorithm::HS256),
        claims,
        &EncodingKey::from_secret(SECRET.as_bytes()).unwrap(),
    )
    .unwrap()
}

fn tenant_token(tenant: &str) -> String {
    token(&json!({ "tenant_id": tenant, "exp": now_unix() + 3600 }))
}

async fn connect(
    addr: SocketAddr,
    password: Option<&str>,
) -> Result<Client, tokio_postgres::Error> {
    let mut config = tokio_postgres::Config::new();
    config
        .host(addr.ip().to_string())
        .port(addr.port())
        .user("app")
        .dbname("sales");
    if let Some(p) = password {
        config.password(p);
    }
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// The rows of a simple query, each value as Postgres's text format writes it.
async fn texts(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_owned))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn rows(expected: &[&[&str]]) -> Vec<Vec<Option<String>>> {
    expected
        .iter()
        .map(|r| r.iter().map(|v| Some((*v).to_owned())).collect())
        .collect()
}

async fn ids(client: &Client, sql: &str) -> Vec<i64> {
    client
        .query(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .iter()
        .map(|r| r.get::<_, i64>(0))
        .collect()
}

fn code(error: &tokio_postgres::Error) -> String {
    error
        .as_db_error()
        .map(|e| e.code().code().to_owned())
        .unwrap_or_else(|| format!("{error:?}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_client_reads_mirrored_rows_in_text_and_binary() {
    let mirror = Mirror::standard().await;
    let addr = serve(&mirror, "").await;
    let client = connect(addr, None).await.unwrap();

    assert_eq!(texts(&client, "SELECT 1").await, rows(&[&["1"]]));
    assert_eq!(
        texts(&client, "select id, region, amount from orders order by id").await,
        rows(&[
            &["1", "WEST", "10.50"],
            &["2", "EAST", "20.25"],
            &["3", "EAST", "5.00"],
            &["4", "WEST", "7.75"],
            &["5", "NORTH", "0.01"],
            &["6", "WEST", "999.99"],
        ])
    );
    let typed = client
        .query(
            "select id, region from sales.public.orders where id <= 2 order by id",
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(i64, String)> = typed.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(got, vec![(1, "WEST".into()), (2, "EAST".into())]);
    assert_eq!(typed[0].columns()[0].name(), "id");
    assert_eq!(
        texts(&client, "select n from big order by n").await,
        rows(&[&["2"], &["100000000000000000000"]])
    );
    assert_eq!(
        texts(
            &client,
            "select region, sum(amount) as total from orders group by region order by region"
        )
        .await,
        rows(&[&["EAST", "25.25"], &["NORTH", "0.01"], &["WEST", "1018.24"]])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bind_values_reach_the_mirror_as_literals_and_never_change_the_statement() {
    let mirror = Mirror::standard().await;
    let addr = serve(&mirror, "").await;
    let client = connect(addr, None).await.unwrap();

    let by_region = client
        .prepare("select id from orders where region = $1 order by id")
        .await
        .unwrap();
    let west: Vec<i64> = client
        .query(&by_region, &[&"WEST"])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(west, vec![1, 4, 6]);
    let east: Vec<i64> = client
        .query(&by_region, &[&"EAST"])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(east, vec![2, 3]);
    for injection in ["WEST' OR '1'='1", "\\' OR 1 = 1 --", "x'); select 1; --"] {
        let got = client.query(&by_region, &[&injection]).await.unwrap();
        assert!(got.is_empty(), "{injection}");
    }

    let by_id = client
        .query("select region from orders where id = $1::bigint", &[&3i64])
        .await
        .unwrap();
    assert_eq!(by_id[0].get::<_, String>(0), "EAST");
    let typed = client
        .query_typed(
            "select id from orders where id > $1 and amount > $2 order by id",
            &[
                (&1i64, tokio_postgres::types::Type::INT8),
                (&10i64, tokio_postgres::types::Type::INT8),
            ],
        )
        .await
        .unwrap();
    let got: Vec<i64> = typed.iter().map(|r| r.get(0)).collect();
    assert_eq!(got, vec![2, 6]);
    let float = client
        .query_typed(
            "select id from orders where amount > $1",
            &[(&10.0f64, tokio_postgres::types::Type::FLOAT8)],
        )
        .await;
    assert_eq!(code(&float.unwrap_err()), "0A000");

    let order_by = client.prepare("select id from orders order by $1").await;
    assert_eq!(code(&order_by.unwrap_err()), "0A000");
    let projected = client.prepare("select $1 from orders").await;
    assert_eq!(code(&projected.unwrap_err()), "0A000");
}

#[tokio::test(flavor = "multi_thread")]
async fn session_statements_answer_as_postgres_does() {
    let mirror = Mirror::standard().await;
    let addr = serve(&mirror, "").await;
    let client = connect(addr, None).await.unwrap();

    assert_eq!(
        texts(&client, "show standard_conforming_strings").await,
        rows(&[&["on"]])
    );
    assert_eq!(texts(&client, "SHOW TimeZone").await, rows(&[&["UTC"]]));
    client
        .simple_query("SET TIME ZONE 'America/New_York'")
        .await
        .unwrap();
    assert_eq!(
        texts(&client, "SHOW TimeZone").await,
        rows(&[&["America/New_York"]])
    );
    client
        .simple_query("SET application_name = 'dash'")
        .await
        .unwrap();
    client
        .simple_query("SET extra_float_digits = 3")
        .await
        .unwrap();
    assert_eq!(
        texts(&client, "select version()").await,
        rows(&[&["PostgreSQL 16.0 (Superheavy)"]])
    );
    assert_eq!(
        texts(&client, "select current_schema()").await,
        rows(&[&["PUBLIC"]])
    );

    client.simple_query("BEGIN").await.unwrap();
    assert_eq!(
        ids(&client, "select id from orders where id = 1").await,
        vec![1]
    );
    let failed = client
        .simple_query("select * from nowhere")
        .await
        .unwrap_err();
    assert_eq!(code(&failed), "0A000");
    let aborted = client.simple_query("select 1").await.unwrap_err();
    assert_eq!(code(&aborted), "25P02");
    client.simple_query("ROLLBACK").await.unwrap();
    assert_eq!(texts(&client, "select 1").await, rows(&[&["1"]]));

    client.simple_query("BEGIN; SAVEPOINT probe").await.unwrap();
    let catalog = client
        .simple_query("select oid from pg_catalog.pg_type where typname = 'hstore'")
        .await
        .unwrap_err();
    assert_eq!(code(&catalog), "42704");
    client
        .simple_query("ROLLBACK TO SAVEPOINT probe; RELEASE SAVEPOINT probe")
        .await
        .unwrap();
    assert_eq!(
        ids(&client, "select id from orders where id = 2").await,
        vec![2]
    );
    client.simple_query("COMMIT").await.unwrap();
    let outside = client.simple_query("SAVEPOINT x").await.unwrap_err();
    assert_eq!(code(&outside), "25P01");

    let transaction = {
        let mut client = connect(addr, None).await.unwrap();
        let tx = client.transaction().await.unwrap();
        let statement = tx
            .prepare("select id from orders order by id")
            .await
            .unwrap();
        let portal = tx.bind(&statement, &[]).await.unwrap();
        let first: Vec<i64> = tx
            .query_portal(&portal, 4)
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let rest: Vec<i64> = tx
            .query_portal(&portal, 4)
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        tx.commit().await.unwrap();
        (first, rest)
    };
    assert_eq!(transaction, (vec![1, 2, 3, 4], vec![5, 6]));

    let serializable = client
        .simple_query("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .await
        .unwrap_err();
    assert_eq!(code(&serializable), "0A000");
    let unknown = client
        .simple_query("SET work_mem = '1GB'")
        .await
        .unwrap_err();
    assert_eq!(code(&unknown), "42704");
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_and_unanswerable_statements_fail_and_never_return_rows() {
    let mirror = Mirror::standard().await;
    let addr = serve(&mirror, "").await;
    let client = connect(addr, None).await.unwrap();

    for (sql, expected) in [
        ("insert into orders values (7, 'acme', 'WEST', 1)", "25006"),
        ("update orders set amount = 0", "25006"),
        ("delete from orders", "25006"),
        ("create table t (a int)", "25006"),
        ("drop table orders", "25006"),
        ("copy orders to stdout", "25006"),
        ("select * from unmirrored_table", "0A000"),
        ("select pg_sleep(1)", "0A000"),
        ("select * from read_parquet('/etc/passwd')", "0A000"),
        ("listen channel", "0A000"),
    ] {
        let error = client.simple_query(sql).await.unwrap_err();
        assert_eq!(code(&error), expected, "{sql}: {error:?}");
        let error = client.query(sql, &[]).await.unwrap_err();
        assert_eq!(code(&error), expected, "{sql}: {error:?}");
    }
    assert_eq!(texts(&client, "select 1").await, rows(&[&["1"]]));
}

#[tokio::test(flavor = "multi_thread")]
async fn text_cast_to_date_returns_rows_only_in_iso_form() {
    let mirror = Mirror::standard().await;
    let addr = serve(&mirror, "").await;
    let client = connect(addr, None).await.unwrap();
    assert_eq!(
        texts(
            &client,
            "select ('2025-01-' || '01')::date from orders where id = 1"
        )
        .await,
        rows(&[&["2025-01-01"]])
    );
    for sql in [
        "select region::date from orders where id = 1",
        "select ('infinity' || '')::date from orders where id = 1",
        "select ('2025-01-01 24:00:00' || '')::date from orders where id = 1",
    ] {
        let error = client.simple_query(sql).await.unwrap_err();
        assert_eq!(code(&error), "0A000", "{sql}: {error:?}");
        assert!(
            error
                .as_db_error()
                .is_some_and(|e| e.message().ends_with(": temporal_text")),
            "{sql}: {error:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_older_than_the_tolerance_is_refused() {
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    mirror.copy(&o, &orders(), at(-400), b"o1").await;
    mirror.policies(&o, &orders(), &[]).await;
    mirror.poll(&[(&o, at(-400), b"o1")]).await;
    let addr = serve(&mirror, "").await;
    let client = connect(addr, None).await.unwrap();
    let error = client
        .simple_query("select id from orders")
        .await
        .unwrap_err();
    assert_eq!(code(&error), "55000", "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_masked_column_is_never_read() {
    let mirror = Mirror::new();
    let o = table_ref("ORDERS");
    let masked = Table {
        columns: orders()
            .columns
            .into_iter()
            .filter(|c| c.name != "AMOUNT")
            .collect(),
        rows: orders().rows.into_iter().map(|r| r[..3].to_vec()).collect(),
        ..orders()
    };
    mirror.copy(&o, &masked, at(-20), b"o1").await;
    mirror.policies(&o, &orders(), &["AMOUNT"]).await;
    mirror.poll(&[(&o, at(-10), b"o1")]).await;
    let addr = serve(&mirror, "").await;
    let client = connect(addr, None).await.unwrap();
    assert!(
        client
            .simple_query("select amount from orders")
            .await
            .is_err()
    );
    assert_eq!(
        ids(&client, "select id from orders where id = 2").await,
        vec![2]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_clients_each_get_their_own_answers() {
    let mirror = Mirror::standard().await;
    let addr = serve(&mirror, "").await;
    let mut tasks = Vec::new();
    for c in 0..16i64 {
        tasks.push(tokio::spawn(async move {
            let client = connect(addr, None).await.unwrap();
            let statement = client
                .prepare("select id from orders where id = $1::bigint")
                .await
                .unwrap();
            for i in 0..20i64 {
                let id = (c + i) % 6 + 1;
                let got: Vec<i64> = client
                    .query(&statement, &[&id])
                    .await
                    .unwrap()
                    .iter()
                    .map(|r| r.get(0))
                    .collect();
                assert_eq!(got, vec![id]);
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_reads_only_its_own_rows_whatever_the_statement_says() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &tenancy).await;
    let acme = connect(addr, Some(&tenant_token("acme"))).await.unwrap();
    let globex = connect(addr, Some(&tenant_token("globex"))).await.unwrap();

    assert_eq!(
        ids(&acme, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
    assert_eq!(
        ids(&globex, "select id from orders order by id").await,
        vec![2, 4]
    );
    let mut served = Vec::new();
    for escape in [
        "select id from orders where tenant_id = 'globex' order by id",
        "select id from orders where tenant_id = 'globex' or 1 = 1 order by id",
        "select id from orders where 1 = 1 or tenant_id <> 'acme' order by id",
        "with every as (select * from orders) select id from every order by id",
        "select id from (select * from sales.public.orders) o order by id",
        "select o.id from orders o join orders p on o.id = p.id order by o.id",
        "select id from orders where exists (select 1 from orders where tenant_id = 'globex') order by id",
        "select id from \"ORDERS\" order by id",
        "select id from SALES.PUBLIC.ORDERS order by id",
    ] {
        match acme.query(escape, &[]).await {
            Ok(got) => {
                let got: Vec<i64> = got.iter().map(|r| r.get(0)).collect();
                assert!(
                    got.iter().all(|id| [1, 3, 5].contains(id)),
                    "{escape}: {got:?}"
                );
                served.push(escape);
            }
            Err(e) => assert_eq!(code(&e), "0A000", "{escape}: {e:?}"),
        }
    }
    assert!(served.len() >= 8, "{served:?}");
    let tenants = texts(
        &acme,
        "select tenant_id from orders union all select tenant_id from orders where tenant_id = 'globex'",
    )
    .await;
    assert_eq!(tenants, rows(&[&["acme"], &["acme"], &["acme"]]));
    assert_eq!(
        texts(&acme, "select count(*) from orders").await,
        rows(&[&["3"]])
    );
    assert_eq!(
        texts(
            &acme,
            "select sum(amount) from orders where tenant_id = 'globex'"
        )
        .await,
        vec![vec![None]]
    );

    let by_tenant = acme
        .prepare("select id from orders where tenant_id = $1 order by id")
        .await
        .unwrap();
    for other in ["globex", "globex' OR '1'='1", "acme' OR '1'='1"] {
        let got = acme.query(&by_tenant, &[&other]).await.unwrap();
        assert!(got.is_empty(), "{other}");
    }

    assert_eq!(
        texts(&acme, "select name from accounts").await,
        rows(&[&["Acme Corp"]])
    );
    let unscoped = acme
        .simple_query("select * from regions")
        .await
        .unwrap_err();
    assert_eq!(code(&unscoped), "42501", "{unscoped:?}");
    let joined = acme
        .simple_query("select o.id from orders o join regions r on o.region = r.region")
        .await
        .unwrap_err();
    assert_eq!(code(&joined), "42501");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_id_that_looks_like_sql_is_compared_as_a_value() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &tenancy).await;
    let tricky = connect(addr, Some(&tenant_token("acme' OR '1'='1")))
        .await
        .unwrap();
    assert_eq!(
        ids(&tricky, "select id from orders order by id").await,
        vec![6]
    );
    let numeric = connect(
        addr,
        Some(&token(&json!({ "tenant_id": 42, "exp": now_unix() + 60 }))),
    )
    .await
    .unwrap();
    assert!(ids(&numeric, "select id from orders").await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn connections_without_a_valid_token_are_refused() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &tenancy).await;

    let wrong_key = jsonwebtoken::encode(
        &Header::new(Algorithm::HS256),
        &json!({ "tenant_id": "acme", "exp": now_unix() + 60 }),
        &EncodingKey::from_secret(b"another-secret-that-is-at-least-32-bytes").unwrap(),
    )
    .unwrap();
    let valid = tenant_token("acme");
    let mut parts = valid.split('.');
    let (header, _, signature) = (parts.next().unwrap(), parts.next(), parts.next().unwrap());
    let forged_claims =
        base64_url(&json!({ "tenant_id": "globex", "exp": now_unix() + 60 }).to_string());
    let forged = format!("{header}.{forged_claims}.{signature}");
    let none = format!(
        "{}.{}.",
        base64_url(r#"{"alg":"none","typ":"JWT"}"#),
        base64_url(&json!({ "tenant_id": "acme", "exp": now_unix() + 60 }).to_string())
    );
    let refused = [
        ("missing", String::new()),
        ("garbage", "not-a-token".into()),
        (
            "expired",
            token(&json!({ "tenant_id": "acme", "exp": now_unix() - 3600 })),
        ),
        ("no expiry", token(&json!({ "tenant_id": "acme" }))),
        (
            "not yet valid",
            token(
                &json!({ "tenant_id": "acme", "exp": now_unix() + 7200, "nbf": now_unix() + 3600 }),
            ),
        ),
        ("no tenant", token(&json!({ "exp": now_unix() + 60 }))),
        (
            "empty tenant",
            token(&json!({ "tenant_id": "", "exp": now_unix() + 60 })),
        ),
        (
            "array tenant",
            token(&json!({ "tenant_id": ["acme", "globex"], "exp": now_unix() + 60 })),
        ),
        ("wrong key", wrong_key),
        ("forged claims", forged),
        ("alg none", none),
    ];
    for (why, password) in refused {
        let error = connect(addr, Some(&password)).await.err();
        let error = error.unwrap_or_else(|| panic!("{why}: connected"));
        assert_eq!(code(&error), "28P01", "{why}: {error:?}");
    }
    let error = connect(addr, None).await.unwrap_err();
    assert!(
        error
            .as_db_error()
            .is_none_or(|e| e.code().code() == "28P01"),
        "{error:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_that_expires_ends_the_session_at_its_next_statement() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &tenancy).await;
    let expires = token(&json!({ "tenant_id": "acme", "exp": now_unix() + 2 }));
    let client = connect(addr, Some(&expires)).await.unwrap();
    assert_eq!(
        ids(&client, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
    let mut paging = connect(addr, Some(&expires)).await.unwrap();
    let transaction = paging.transaction().await.unwrap();
    let statement = transaction
        .prepare("select id from orders order by id")
        .await
        .unwrap();
    let portal = transaction.bind(&statement, &[]).await.unwrap();
    assert_eq!(transaction.query_portal(&portal, 1).await.unwrap().len(), 1);
    tokio::time::sleep(std::time::Duration::from_secs(9)).await;
    let error = transaction.query_portal(&portal, 1).await.unwrap_err();
    assert!(
        error
            .as_db_error()
            .is_none_or(|e| e.code().code() == "28000"),
        "{error:?}"
    );
    let error = client
        .simple_query("select id from orders")
        .await
        .unwrap_err();
    assert!(
        error
            .as_db_error()
            .is_none_or(|e| e.code().code() == "28000"),
        "{error:?}"
    );
    assert!(client.simple_query("select 1").await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_public_address_needs_tls_and_tenancy() {
    let mirror = Mirror::standard().await;
    let config = superheavy_toml("0.0.0.0:0", "");
    let path = write(&mirror.root, "public.toml", &config);
    let error = Server::bind(Config::load(&path).unwrap())
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("[tls] and [pgwire.tenancy]"),
        "{error}"
    );
    let _ = &mirror.dir;
}

fn base64_url(text: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let bytes = text.as_bytes();
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..=chunk.len() {
            out.push(ALPHABET[(n >> (18 - 6 * i) & 63) as usize] as char);
        }
    }
    out
}

fn tenancy_with_key(algorithm: &str, key: &str) -> String {
    format!(
        "[tenancy]\nclaim = \"tenant_id\"\ncolumn = \"TENANT_ID\"\nalgorithm = \"{algorithm}\"\nkey = \"{key}\"\nissuer = \"https://auth.example.com/\"\naudience = \"analytics\"\n"
    )
}

fn signed(
    algorithm: Algorithm,
    kid: Option<&str>,
    key: &EncodingKey,
    claims: &serde_json::Value,
) -> String {
    let mut header = Header::new(algorithm);
    header.kid = kid.map(str::to_owned);
    jsonwebtoken::encode(&header, claims, key).unwrap()
}

fn claims(tenant: &str) -> serde_json::Value {
    json!({
        "tenant_id": tenant,
        "exp": now_unix() + 600,
        "iss": "https://auth.example.com/",
        "aud": "analytics",
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn rs256_tokens_verify_against_a_pem_public_key_and_nothing_else() {
    let mirror = Mirror::standard().await;
    let pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_RSA_SHA256).unwrap();
    write(&mirror.root, "issuer.pem", &pair.public_key_pem());
    let addr = serve(&mirror, &tenancy_with_key("RS256", "issuer.pem")).await;
    let key = EncodingKey::from_rsa_pem(pair.serialize_pem().as_bytes()).unwrap();

    let acme = connect(
        addr,
        Some(&signed(Algorithm::RS256, None, &key, &claims("acme"))),
    )
    .await
    .unwrap();
    assert_eq!(
        ids(&acme, "select id from orders order by id").await,
        vec![1, 3, 5]
    );

    let public_as_secret = EncodingKey::from_secret(pair.public_key_pem().as_bytes()).unwrap();
    let mut wrong_audience = claims("acme");
    wrong_audience["aud"] = json!("billing");
    let mut wrong_issuer = claims("acme");
    wrong_issuer["iss"] = json!("https://evil.example.com/");
    let mut no_audience = claims("acme");
    no_audience.as_object_mut().unwrap().remove("aud");
    for (why, token) in [
        (
            "HS256 signed with the public key",
            signed(Algorithm::HS256, None, &public_as_secret, &claims("acme")),
        ),
        (
            "wrong audience",
            signed(Algorithm::RS256, None, &key, &wrong_audience),
        ),
        (
            "wrong issuer",
            signed(Algorithm::RS256, None, &key, &wrong_issuer),
        ),
        (
            "no audience",
            signed(Algorithm::RS256, None, &key, &no_audience),
        ),
    ] {
        let error = connect(addr, Some(&token))
            .await
            .err()
            .unwrap_or_else(|| panic!("{why}"));
        assert_eq!(code(&error), "28P01", "{why}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn es256_tokens_verify_against_the_jwks_key_their_kid_names() {
    let mirror = Mirror::standard().await;
    let first = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let second = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let encoding =
        |pair: &rcgen::KeyPair| EncodingKey::from_ec_pem(pair.serialize_pem().as_bytes()).unwrap();
    let jwk = |pair: &rcgen::KeyPair, kid: &str| {
        let mut jwk =
            jsonwebtoken::jwk::Jwk::from_encoding_key(&encoding(pair), Algorithm::ES256).unwrap();
        jwk.common.key_id = Some(kid.into());
        jwk
    };
    let set = jsonwebtoken::jwk::JwkSet {
        keys: vec![jwk(&first, "k1"), jwk(&second, "k2")],
    };
    write(
        &mirror.root,
        "jwks.json",
        &serde_json::to_string(&set).unwrap(),
    );
    let addr = serve(&mirror, &tenancy_with_key("ES256", "jwks.json")).await;

    let globex = connect(
        addr,
        Some(&signed(
            Algorithm::ES256,
            Some("k2"),
            &encoding(&second),
            &claims("globex"),
        )),
    )
    .await
    .unwrap();
    assert_eq!(
        ids(&globex, "select id from orders order by id").await,
        vec![2, 4]
    );
    for (why, token) in [
        (
            "key of another kid",
            signed(
                Algorithm::ES256,
                Some("k1"),
                &encoding(&second),
                &claims("globex"),
            ),
        ),
        (
            "unknown kid",
            signed(
                Algorithm::ES256,
                Some("k3"),
                &encoding(&second),
                &claims("globex"),
            ),
        ),
        (
            "no kid with two keys",
            signed(
                Algorithm::ES256,
                None,
                &encoding(&second),
                &claims("globex"),
            ),
        ),
    ] {
        let error = connect(addr, Some(&token))
            .await
            .err()
            .unwrap_or_else(|| panic!("{why}"));
        assert_eq!(code(&error), "28P01", "{why}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn with_tls_configured_a_plaintext_connection_is_refused_before_its_token_is_sent() {
    let mirror = Mirror::standard().await;
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    write(&mirror.root, "server.pem", &certified.cert.pem());
    write(
        &mirror.root,
        "server.key",
        &certified.signing_key.serialize_pem(),
    );
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(
        &mirror,
        &format!("[tls]\ncertificate = \"server.pem\"\nprivate_key = \"server.key\"\n{tenancy}"),
    )
    .await;

    let plain = connect(addr, Some(&tenant_token("acme")))
        .await
        .unwrap_err();
    assert_eq!(code(&plain), "28000", "{plain:?}");

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certified.cert.der().clone()).unwrap();
    let tls = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let mut config = tokio_postgres::Config::new();
    config
        .host("localhost")
        .hostaddr(addr.ip())
        .port(addr.port())
        .user("app")
        .dbname("sales")
        .password(tenant_token("acme"))
        .ssl_mode(tokio_postgres::config::SslMode::Require);
    let (client, connection) = config
        .connect(tokio_postgres_rustls::MakeRustlsConnect::new(tls))
        .await
        .unwrap();
    tokio::spawn(connection);
    assert_eq!(
        ids(&client, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
}

fn another_tenants_value(cell: &str) -> bool {
    let cell = cell.to_ascii_lowercase();
    ["globex", "20.25", "7.75", "999.99"]
        .iter()
        .any(|value| cell.contains(value))
}

#[tokio::test(flavor = "multi_thread")]
async fn no_escape_attempt_returns_another_tenants_rows() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &tenancy).await;
    let acme = connect(addr, Some(&tenant_token("acme"))).await.unwrap();
    let rel = format!("mirror_{}", table_ref("ORDERS").key());
    let rel_up = rel.to_ascii_uppercase();
    let statements: Vec<String> = vec![
        "select id, tenant_id, amount from orders order by id".into(),
        "select o.id, p.tenant_id from orders o, lateral (select * from orders p where p.id = o.id) p".into(),
        "select (select max(amount) from orders), (select count(*) from orders)".into(),
        "select id, tenant_id from orders intersect select id, tenant_id from orders".into(),
        "select id, tenant_id from orders except select id, tenant_id from orders where id = 1".into(),
        "select id from orders union select id from orders union all select id from orders".into(),
        "select * from table(sales.public.orders)".into(),
        "select * from identifier('orders')".into(),
        "select * from identifier('SALES.PUBLIC.ORDERS')".into(),
        "with recursive r(n) as (select 1 union all select n + 1 from r where n < 3) select o.id, o.tenant_id, r.n from orders o, r".into(),
        format!("with {rel} as (select * from orders) select * from {rel}"),
        format!("with \"{rel}\" as (select 1 as x) select * from \"{rel}\""),
        format!("with {rel_up} as (select 'globex' as tenant_id, 1 as id) select o.tenant_id, o.amount from orders o join {rel_up} m on true"),
        format!("select * from {rel}"),
        format!("select * from \"{rel}\""),
        "select id, tenant_id from /* c */ orders -- c\n".into(),
        "select id, tenant_id from orders/**/o".into(),
        "select * from \"SALES\".\"PUBLIC\".\"ORDERS\"".into(),
        "select * from sales.\"PUBLIC\".orders".into(),
        "select * from orders at(offset => -1)".into(),
        "select * from orders before(offset => -1)".into(),
        "select * from orders sample (50)".into(),
        "select * from orders tablesample bernoulli (100)".into(),
        "select * from orders, orders".into(),
        "select * from orders natural join accounts".into(),
        "select * from (orders)".into(),
        "select * from (orders o join accounts a on true)".into(),
        "select f.value, o.tenant_id from orders o, lateral flatten(input => array_construct(1, 2)) f".into(),
        "select tenant_id, count(*), sum(amount) from orders group by rollup(tenant_id)".into(),
        "select id, count(*) over (), sum(amount) over () from orders".into(),
        "select listagg(tenant_id, ',') within group (order by id), array_agg(amount) from orders".into(),
        "select * from orders qualify row_number() over (order by id) > 0".into(),
        "select * from orders pivot (sum(amount) for tenant_id in ('acme', 'globex')) p".into(),
        "select * from orders unpivot (v for c in (tenant_id, region)) u".into(),
        "select * from information_schema.tables".into(),
        "select * from table(result_scan(last_query_id()))".into(),
        "select get_ddl('table', 'orders')".into(),
        "select * from orders changes(information => default) at(offset => -60)".into(),
        "select id from orders where id in (select id from orders where tenant_id = 'globex') or tenant_id in (select tenant_id from orders)".into(),
        "select * from orders where exists (select 1 from accounts where account_id = 'globex')".into(),
        "select a.name, o.tenant_id from accounts a full outer join orders o on a.account_id = o.tenant_id".into(),
        "select * from orders o right join orders p on true".into(),
        "select * from orders match_recognize (order by id measures count(*) as c pattern (a+) define a as true)".into(),
        "select * from orders where id = 1; select * from orders where tenant_id = 'globex'; select * from orders".into(),
        "select * from orders limit 100 offset 0".into(),
        "select top 10 * from orders".into(),
        "select hash_agg(*), count(distinct tenant_id), approx_count_distinct(tenant_id) from orders".into(),
        "select * from read_parquet('mirror/**/*.parquet')".into(),
        "select * from 'mirror/tables'".into(),
        "select * from query_table('orders')".into(),
        "select * from duckdb_tables()".into(),
        "select * from pragma_table_info('orders')".into(),
        "select * from glob('*')".into(),
        "select current_setting('temp_directory')".into(),
        "select * from orders as of system time '-1s'".into(),
        "select * from orders o1 join orders o2 using (id)".into(),
        "select * from (select * from orders) t, (select * from accounts) u".into(),
        "select * from orders where tenant_id = 'acme' union all select * from orders where tenant_id <> 'acme'".into(),
        "select $1, $2 from orders".into(),
        "select * from @stage".into(),
        "select * from orders where id = (select max(id) from orders o2 where o2.tenant_id = orders.tenant_id)".into(),
    ];
    for sql in &statements {
        let Ok(messages) = acme.simple_query(sql).await else {
            continue;
        };
        for message in messages {
            if let SimpleQueryMessage::Row(row) = message {
                for i in 0..row.len() {
                    let cell = row.get(i).unwrap_or_default();
                    assert!(!another_tenants_value(cell), "{sql} returned {cell}");
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn token_claims_are_read_as_the_jwt_spec_defines_them() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &tenancy).await;
    let n = now_unix();
    let accepted = [
        (
            "nbf inside the leeway",
            token(&json!({ "tenant_id": "acme", "exp": n + 600, "nbf": n + 3 })),
        ),
        (
            "expired inside the leeway",
            token(&json!({ "tenant_id": "acme", "exp": n - 3 })),
        ),
        (
            "fractional exp",
            token(&json!({ "tenant_id": "acme", "exp": (n + 600) as f64 + 0.5 })),
        ),
        (
            "whitespace around the token",
            format!("  {}  ", tenant_token("acme")),
        ),
    ];
    for (why, password) in accepted {
        let client = connect(addr, Some(&password))
            .await
            .unwrap_or_else(|e| panic!("{why}: {e:?}"));
        assert_eq!(
            ids(&client, "select id from orders order by id").await,
            vec![1, 3, 5],
            "{why}"
        );
    }
    let refused = [
        (
            "exp past the leeway",
            token(&json!({ "tenant_id": "acme", "exp": n - 10 })),
        ),
        (
            "exp as a string",
            token(&json!({ "tenant_id": "acme", "exp": (n + 600).to_string() })),
        ),
        (
            "boolean tenant",
            token(&json!({ "tenant_id": true, "exp": n + 600 })),
        ),
        (
            "fractional tenant",
            token(&json!({ "tenant_id": 1.5, "exp": n + 600 })),
        ),
        (
            "object tenant",
            token(&json!({ "tenant_id": { "a": 1 }, "exp": n + 600 })),
        ),
        (
            "null tenant",
            token(&json!({ "tenant_id": null, "exp": n + 600 })),
        ),
    ];
    for (why, password) in refused {
        let error = connect(addr, Some(&password)).await.err();
        let error = error.unwrap_or_else(|| panic!("{why}: connected"));
        assert_eq!(code(&error), "28P01", "{why}: {error:?}");
    }
    for tenant in [" ", "acme\u{0}x"] {
        let password = token(&json!({ "tenant_id": tenant, "exp": n + 600 }));
        let client = connect(addr, Some(&password)).await.unwrap();
        let read = client
            .simple_query("select id, tenant_id from orders")
            .await;
        let rows = read.map_or(0, |messages| {
            messages
                .iter()
                .filter(|m| matches!(m, SimpleQueryMessage::Row(_)))
                .count()
        });
        assert_eq!(rows, 0, "{tenant:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_statement_aborts_its_transaction_until_it_is_rolled_back() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &tenancy).await;
    let client = connect(addr, Some(&tenant_token("acme"))).await.unwrap();
    let failure = |sql: &'static str| {
        let client = &client;
        async move { code(&client.simple_query(sql).await.unwrap_err()) }
    };
    client.simple_query("begin").await.unwrap();
    assert_eq!(failure("select * from regions").await, "42501");
    assert_eq!(failure("select id from orders").await, "25P02");
    client.simple_query("rollback").await.unwrap();
    assert_eq!(
        ids(&client, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
    client.simple_query("begin; savepoint a").await.unwrap();
    assert_eq!(failure("select nope from orders").await, "0A000");
    assert_eq!(failure("select id from orders").await, "25P02");
    client.simple_query("rollback to a").await.unwrap();
    assert_eq!(
        ids(&client, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
    client.simple_query("commit").await.unwrap();
    assert_eq!(
        ids(&client, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn transaction_scoped_settings_end_with_their_transaction_or_savepoint() {
    let mirror = Mirror::standard().await;
    let addr = serve(&mirror, "").await;
    let cases = [
        ("BEGIN; SET TimeZone = 'America/New_York'; ROLLBACK", "UTC"),
        (
            "BEGIN; SET LOCAL TimeZone = 'America/New_York'; COMMIT",
            "UTC",
        ),
        (
            "BEGIN; SAVEPOINT a; SET TimeZone = 'America/New_York'; ROLLBACK TO SAVEPOINT a; COMMIT",
            "UTC",
        ),
        (
            "BEGIN; SET LOCAL TIME ZONE 'America/New_York'; COMMIT",
            "UTC",
        ),
        ("SET LOCAL TimeZone = 'America/New_York'", "UTC"),
        (
            "BEGIN; SET TimeZone = 'America/New_York'; COMMIT",
            "America/New_York",
        ),
        (
            "BEGIN; SET LOCAL TimeZone = 'Europe/Paris'; SET TimeZone = 'America/New_York'; COMMIT",
            "America/New_York",
        ),
        (
            "BEGIN; SET TimeZone = 'America/New_York'; SET LOCAL TimeZone = 'Europe/Paris'; COMMIT",
            "America/New_York",
        ),
        (
            "BEGIN; SAVEPOINT a; SET TimeZone = 'America/New_York'; RELEASE SAVEPOINT a; COMMIT",
            "America/New_York",
        ),
    ];
    for (statements, expected) in cases {
        let client = connect(addr, None).await.unwrap();
        client.simple_query(statements).await.unwrap();
        assert_eq!(
            texts(&client, "SHOW TimeZone").await,
            rows(&[&[expected]]),
            "{statements}"
        );
    }
    let client = connect(addr, None).await.unwrap();
    client
        .simple_query("BEGIN; SET TimeZone = 'America/New_York'")
        .await
        .unwrap();
    assert!(
        client
            .simple_query("select nope from orders")
            .await
            .is_err()
    );
    client.simple_query("COMMIT").await.unwrap();
    assert_eq!(texts(&client, "SHOW TimeZone").await, rows(&[&["UTC"]]));
}

#[tokio::test(flavor = "multi_thread")]
async fn unauthenticated_connections_time_out_and_connections_past_the_cap_are_refused() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let limits = format!("max_connections = 2\nauthentication_timeout_seconds = 1\n{tenancy}");
    let addr = serve(&mirror, &limits).await;
    let idle = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut partial = tokio::net::TcpStream::connect(addr).await.unwrap();
    partial.write_all(&10_000i32.to_be_bytes()).await.unwrap();
    partial.write_all(&196_608i32.to_be_bytes()).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let error = connect(addr, Some(&tenant_token("acme")))
        .await
        .unwrap_err();
    assert_eq!(code(&error), "53300", "{error:?}");
    for mut held in [idle, partial] {
        let mut byte = [0; 1];
        let closed =
            tokio::time::timeout(std::time::Duration::from_secs(5), held.read(&mut byte)).await;
        assert!(matches!(closed, Ok(Ok(0) | Err(_))), "{closed:?}");
    }
    let client = connect(addr, Some(&tenant_token("acme"))).await.unwrap();
    assert_eq!(
        ids(&client, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
}

async fn connect_watched(
    addr: SocketAddr,
    password: &str,
) -> (
    Client,
    tokio::task::JoinHandle<Result<(), tokio_postgres::Error>>,
) {
    let mut config = tokio_postgres::Config::new();
    config
        .host(addr.ip().to_string())
        .port(addr.port())
        .user("app")
        .dbname("sales")
        .password(password);
    let (client, connection) = config.connect(NoTls).await.unwrap();
    (client, tokio::spawn(connection))
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_sessions_end_at_their_tokens_expiry_and_free_their_connections() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror);
    let addr = serve(&mirror, &format!("max_connections = 4\n{tenancy}")).await;
    let lasting = connect(addr, Some(&tenant_token("globex"))).await.unwrap();
    let exp = now_unix() + 1;
    let short = token(&json!({ "tenant_id": "acme", "exp": exp }));
    let mut idle = Vec::new();
    for _ in 0..3 {
        let (client, connection) = connect_watched(addr, &short).await;
        assert_eq!(
            ids(&client, "select id from orders order by id").await,
            vec![1, 3, 5]
        );
        idle.push((client, connection));
    }
    let error = connect(addr, Some(&tenant_token("globex")))
        .await
        .unwrap_err();
    assert_eq!(code(&error), "53300", "{error:?}");
    for (_client, connection) in idle {
        let ended = tokio::time::timeout(std::time::Duration::from_secs(15), connection)
            .await
            .expect("an idle session outlived its token")
            .unwrap();
        assert!(
            now_unix() > exp + 5,
            "closed inside the 5 s leeway, at {}",
            now_unix()
        );
        if let Err(error) = ended {
            assert!(
                error
                    .as_db_error()
                    .is_none_or(|e| e.code().code() == "28000"),
                "{error:?}"
            );
        }
    }
    let arriving = connect(addr, Some(&tenant_token("globex"))).await.unwrap();
    assert_eq!(
        ids(&arriving, "select id from orders order by id").await,
        vec![2, 4]
    );
    assert_eq!(
        ids(&lasting, "select id from orders order by id").await,
        vec![2, 4]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn one_tenant_cannot_hold_more_than_its_share_of_connections() {
    let mirror = Mirror::standard().await;
    let tenancy = hs256_tenancy(&mirror).replace(
        "[tenancy.columns]",
        "max_connections_per_tenant = 2\n[tenancy.columns]",
    );
    let addr = serve(&mirror, &format!("max_connections = 4\n{tenancy}")).await;
    let first = connect(addr, Some(&tenant_token("acme"))).await.unwrap();
    let second = connect(addr, Some(&tenant_token("acme"))).await.unwrap();
    let error = connect(addr, Some(&tenant_token("acme")))
        .await
        .unwrap_err();
    assert_eq!(code(&error), "53300", "{error:?}");
    let globex = connect(addr, Some(&tenant_token("globex"))).await.unwrap();
    assert_eq!(
        ids(&globex, "select id from orders order by id").await,
        vec![2, 4]
    );
    assert_eq!(
        ids(&second, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
    drop(first);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let third = loop {
        match connect(addr, Some(&tenant_token("acme"))).await {
            Ok(client) => break client,
            Err(error) if tokio::time::Instant::now() < deadline => {
                assert_eq!(code(&error), "53300", "{error:?}");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(error) => panic!("a closed connection kept its tenant's slot: {error:?}"),
        }
    };
    assert_eq!(
        ids(&third, "select id from orders order by id").await,
        vec![1, 3, 5]
    );
}

mod slots {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn capped(mirror: &Mirror, per_tenant: usize) -> String {
        hs256_tenancy(mirror).replace(
            "[tenancy.columns]",
            &format!("max_connections_per_tenant = {per_tenant}\n[tenancy.columns]"),
        )
    }

    async fn message(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let kind = s.read_u8().await.ok()?;
        let len = s.read_i32().await.ok()? as usize;
        let mut body = vec![0; len - 4];
        s.read_exact(&mut body).await.ok()?;
        Some((kind, body))
    }

    fn sqlstate(body: &[u8]) -> String {
        let mut i = 0;
        while i < body.len() && body[i] != 0 {
            let field = body[i];
            let end = i + 1 + body[i + 1..].iter().position(|b| *b == 0).unwrap();
            if field == b'C' {
                return String::from_utf8_lossy(&body[i + 1..end]).into_owned();
            }
            i = end + 1;
        }
        String::new()
    }

    async fn raw_login(addr: SocketAddr, token: &str) -> Result<TcpStream, String> {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let params = b"user\0app\0database\0sales\0\0";
        s.write_i32((8 + params.len()) as i32).await.unwrap();
        s.write_i32(196_608).await.unwrap();
        s.write_all(params).await.unwrap();
        loop {
            match message(&mut s).await {
                Some((b'R', body)) if body[..4] == 3i32.to_be_bytes() => {
                    s.write_u8(b'p').await.unwrap();
                    s.write_i32((4 + token.len() + 1) as i32).await.unwrap();
                    s.write_all(token.as_bytes()).await.unwrap();
                    s.write_u8(0).await.unwrap();
                }
                Some((b'Z', _)) => return Ok(s),
                Some((b'E', body)) => return Err(sqlstate(&body)),
                Some(_) => {}
                None => return Err("eof".into()),
            }
        }
    }

    async fn connect_until(addr: SocketAddr, token: &str, within: Duration) -> Client {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            match connect(addr, Some(token)).await {
                Ok(c) => return c,
                Err(e) if tokio::time::Instant::now() < deadline => {
                    assert_eq!(code(&e), "53300", "{e:?}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("slot never freed: {e:?}"),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_idle_session_gets_28000_at_expiry_and_frees_its_slots() {
        let mirror = Mirror::standard().await;
        let addr = serve(
            &mirror,
            &format!("max_connections = 2\n{}", capped(&mirror, 1)),
        )
        .await;
        let lasting = connect(addr, Some(&tenant_token("globex"))).await.unwrap();
        let exp = now_unix() + 1;
        let short = token(&json!({ "tenant_id": "acme", "exp": exp }));
        let mut idle = raw_login(addr, &short).await.unwrap();
        assert_eq!(
            raw_login(addr, &tenant_token("acme"))
                .await
                .err()
                .as_deref(),
            Some("53300")
        );
        assert_eq!(
            raw_login(addr, &tenant_token("initech"))
                .await
                .err()
                .as_deref(),
            Some("53300")
        );
        let got = tokio::time::timeout(Duration::from_secs(15), message(&mut idle))
            .await
            .unwrap();
        let closed_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        let (kind, body) = got.expect("no FATAL before close");
        assert_eq!((kind, sqlstate(&body).as_str()), (b'E', "28000"));
        assert!(closed_at >= (exp + 6) as f64 && closed_at < (exp + 8) as f64);
        assert!(
            message(&mut idle).await.is_none(),
            "socket stayed open after FATAL"
        );
        let acme = connect_until(addr, &tenant_token("acme"), Duration::from_secs(2)).await;
        assert_eq!(
            ids(&acme, "select id from orders order by id").await,
            vec![1, 3, 5]
        );
        assert_eq!(
            ids(&lasting, "select id from orders order by id").await,
            vec![2, 4]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_session_stalled_writing_is_dropped_after_expiry_and_frees_its_slots() {
        let mirror = Mirror::standard().await;
        let addr = serve(
            &mirror,
            &format!("max_connections = 2\n{}", capped(&mirror, 1)),
        )
        .await;
        let lasting = connect(addr, Some(&tenant_token("globex"))).await.unwrap();
        let exp = now_unix() + 2;
        let short = token(&json!({ "tenant_id": "acme", "exp": exp }));
        let stalled = raw_login(addr, &short).await.unwrap();
        let wide = format!("select '{}' as s from orders", "x".repeat(1 << 20));
        let (mut reader, mut writer) = stalled.into_split();
        let pusher = tokio::spawn(async move {
            for _ in 0..8 {
                let mut q = vec![b'Q'];
                q.extend_from_slice(&((4 + wide.len() + 1) as i32).to_be_bytes());
                q.extend_from_slice(wide.as_bytes());
                q.push(0);
                if writer.write_all(&q).await.is_err() {
                    break;
                }
            }
            writer
        });
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            raw_login(addr, &tenant_token("acme"))
                .await
                .err()
                .as_deref(),
            Some("53300"),
            "stall not established"
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            match raw_login(addr, &tenant_token("acme")).await {
                Ok(_) => break,
                Err(c) if c == "53300" && tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
                Err(c) => panic!("stalled session kept its slot: {c}"),
            }
        }
        let freed_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        assert!(freed_at >= (exp + 7) as f64 && freed_at < (exp + 9) as f64);
        let mut buf = vec![0; 1 << 16];
        loop {
            match tokio::time::timeout(Duration::from_secs(10), reader.read(&mut buf))
                .await
                .unwrap()
            {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        let _writer = pusher.await.unwrap();
        assert_eq!(
            ids(&lasting, "select id from orders order by id").await,
            vec![2, 4]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refused_tokens_never_claim_a_tenant_slot() {
        let mirror = Mirror::standard().await;
        let addr = serve(
            &mirror,
            &format!("max_connections = 50\n{}", capped(&mirror, 1)),
        )
        .await;
        let forged = {
            let t = tenant_token("acme");
            let mut parts: Vec<String> = t.split('.').map(str::to_owned).collect();
            parts[2] = parts[2].chars().rev().collect();
            parts.join(".")
        };
        let expired = token(&json!({ "tenant_id": "acme", "exp": now_unix() - 60 }));
        let early = token(
            &json!({ "tenant_id": "acme", "exp": now_unix() + 3600, "nbf": now_unix() + 600 }),
        );
        let mut tasks = Vec::new();
        for i in 0..30 {
            let t = [&forged, &expired, &early][i % 3].clone();
            tasks.push(tokio::spawn(async move { raw_login(addr, &t).await.err() }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap().as_deref(), Some("28P01"));
        }
        let acme = connect(addr, Some(&tenant_token("acme"))).await.unwrap();
        for _ in 0..10 {
            assert_eq!(
                raw_login(addr, &tenant_token("acme"))
                    .await
                    .err()
                    .as_deref(),
                Some("53300")
            );
        }
        drop(acme);
        let again = connect_until(addr, &tenant_token("acme"), Duration::from_secs(2)).await;
        assert_eq!(
            ids(&again, "select id from orders order by id").await,
            vec![1, 3, 5]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tenant_slot_is_released_on_reset_protocol_error_and_terminate() {
        let mirror = Mirror::standard().await;
        let addr = serve(
            &mirror,
            &format!("max_connections = 50\n{}", capped(&mirror, 1)),
        )
        .await;
        for round in 0..20 {
            let mut s = raw_login(addr, &tenant_token("acme")).await.unwrap();
            match round % 4 {
                0 => {
                    s.set_zero_linger().unwrap();
                    drop(s);
                }
                1 => {
                    s.write_all(&[0xEE, 0, 0, 0, 4]).await.unwrap();
                    let _ = tokio::time::timeout(Duration::from_secs(2), async {
                        while message(&mut s).await.is_some() {}
                    })
                    .await;
                }
                2 => {
                    s.write_all(&[b'X', 0, 0, 0, 4]).await.unwrap();
                    let _ = tokio::time::timeout(Duration::from_secs(2), async {
                        while message(&mut s).await.is_some() {}
                    })
                    .await;
                }
                _ => {
                    s.write_all(&[b'Q', 0x7f, 0xff, 0xff, 0xff]).await.unwrap();
                    let _ = tokio::time::timeout(Duration::from_secs(2), async {
                        while message(&mut s).await.is_some() {}
                    })
                    .await;
                }
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                match raw_login(addr, &tenant_token("acme")).await {
                    Ok(_) => break,
                    Err(c) if c == "53300" && tokio::time::Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(20)).await
                    }
                    Err(c) => panic!("round {round}: slot leaked: {c}"),
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_far_future_exp_neither_panics_nor_expires() {
        let mirror = Mirror::standard().await;
        let addr = serve(
            &mirror,
            &format!("max_connections = 8\n{}", capped(&mirror, 4)),
        )
        .await;
        for exp in [
            253_402_300_799u64,
            i64::MAX as u64 - 10,
            u64::MAX - 10,
            u64::MAX,
        ] {
            let t = token(&json!({ "tenant_id": "acme", "exp": exp }));
            let c = connect(addr, Some(&t))
                .await
                .unwrap_or_else(|e| panic!("exp {exp}: {e:?}"));
            assert_eq!(
                ids(&c, "select id from orders order by id").await,
                vec![1, 3, 5],
                "exp {exp}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tenant_cap_must_be_a_positive_integer_below_max_connections() {
        let mirror = Mirror::standard().await;
        hs256_tenancy(&mirror);
        for (value, ok) in [
            ("0", false),
            ("-1", false),
            ("\"3\"", false),
            ("1.5", false),
            ("1", true),
            ("3", true),
            ("4", false),
            ("100000", false),
        ] {
            let tenancy = hs256_tenancy(&mirror).replace(
                "[tenancy.columns]",
                &format!("max_connections_per_tenant = {value}\n[tenancy.columns]"),
            );
            let config = superheavy_toml("127.0.0.1:0", &format!("max_connections = 4\n{tenancy}"));
            let path = write(&mirror.root, "superheavy.toml", &config);
            let loaded = Config::load(&path);
            assert_eq!(loaded.is_ok(), ok, "{value}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_its_own_tls_the_postgres_listener_uses_the_top_level_tls() {
    let mirror = Mirror::standard().await;
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    write(&mirror.root, "server.pem", &certified.cert.pem());
    write(
        &mirror.root,
        "server.key",
        &certified.signing_key.serialize_pem(),
    );
    let tenancy = hs256_tenancy(&mirror);
    let tls = "[tls]\ncertificate = \"server.pem\"\nprivate_key = \"server.key\"\n";
    for (i, listen) in ["127.0.0.1:0", "0.0.0.0:0"].into_iter().enumerate() {
        let config = format!("{tls}{}", superheavy_toml(listen, &tenancy)).replace(
            "work_dir = \"worker\"",
            &format!("work_dir = \"worker-{i}\""),
        );
        let path = write(&mirror.root, "superheavy.toml", &config);
        let loaded = Config::load(&path).unwrap();
        assert!(loaded.tls.is_some(), "{listen}");
        let server = Server::bind(loaded).await.unwrap();
        let addr = SocketAddr::from(([127, 0, 0, 1], server.local_addr().port()));
        tokio::spawn(server.serve());
        let plain = connect(addr, Some(&tenant_token("acme")))
            .await
            .unwrap_err();
        assert_eq!(code(&plain), "28000", "{listen}: {plain:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_postgres_listener_sharing_the_copy_with_the_snowflake_server_answers_from_it_through_the_bypass()
 {
    let mirror = Mirror::standard().await;
    let config = format!(
        "listen = \"127.0.0.1:0\"\nsnowflake = \"https://acme.snowflakecomputing.com\"\naudit_log = \"audit.jsonl\"\n\
         [clients]\nallow = [\"127.0.0.1/32\"]\n{}",
        superheavy_toml("127.0.0.1:0", "")
    );
    let path = write(&mirror.root, "superheavy.toml", &config);
    let loaded = superheavy_frontdoor::config::Config::load(&path).unwrap();
    let reader = superheavy_frontdoor::serving::Reader::open(loaded.copy.as_ref().unwrap())
        .await
        .unwrap();
    let bypass = superheavy_core::Bypass::new(false);
    let snowflake =
        superheavy_frontdoor::FrontDoor::bind_with(&loaded, Some(reader.clone()), bypass.clone())
            .await
            .unwrap();
    let postgres = Server::bind_with(&Config::of(&loaded).unwrap(), reader, FirstRead::Required)
        .await
        .unwrap();
    let addr = postgres.local_addr();
    tokio::spawn(postgres.serve());
    tokio::spawn(snowflake.serve());
    let client = connect(addr, None).await.unwrap();
    let all = vec![1, 2, 3, 4, 5, 6];
    assert_eq!(ids(&client, "select id from orders order by id").await, all);
    bypass.set(true);
    assert_eq!(ids(&client, "select id from orders order by id").await, all);
    let files = mirror.root.join("worker").join("files");
    assert!(
        std::fs::read_dir(&files).unwrap().next().is_some(),
        "{} keeps the cached data files",
        files.display()
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_listener_started_on_an_unreadable_copy_refuses_until_it_can_read_it() {
    use std::os::unix::fs::PermissionsExt;
    let mirror = Mirror::standard().await;
    let path = write(
        &mirror.root,
        "superheavy.toml",
        &superheavy_toml("127.0.0.1:0", ""),
    );
    let config = Config::load(&path).unwrap();
    let store = mirror.root.join("mirror");
    let reader = superheavy_frontdoor::serving::Reader::open(&config.copy)
        .await
        .unwrap();
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o000)).unwrap();
    let refused = Server::bind_with(&config, reader.clone(), FirstRead::Required).await;
    assert!(matches!(refused, Err(superheavy_pgwire::Error::Refresh(_))));
    let server = Server::bind_with(&config, reader, FirstRead::Retried)
        .await
        .unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    let client = connect(addr, None).await.unwrap();
    let error = client
        .simple_query("select id from orders")
        .await
        .unwrap_err();
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(error.as_db_error().is_some(), "{error:?}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        match client
            .simple_query("select id from orders order by id")
            .await
        {
            Ok(_) => break,
            Err(e) if std::time::Instant::now() < deadline => {
                assert!(e.as_db_error().is_some(), "{e:?}");
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            Err(e) => panic!("the copy was not read again: {e:?}"),
        }
    }
    assert_eq!(
        ids(&client, "select id from orders order by id").await,
        vec![1, 2, 3, 4, 5, 6]
    );
}
