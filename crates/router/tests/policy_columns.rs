use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, RecordBatch, StringArray};
use serde_json::{Value as Json, json};
use superheavy_core::policy::{PolicyStates, TablePolicies};
use superheavy_core::{
    Catalog, ColumnSpec, ETag, FileCatalog, IcebergLocation, Ident, MirrorColumn, MirrorTable,
    MirrorType, Object, ObjectPath, ObjectStore, PollRecord, PutMode, Sighting, SnapshotId,
    SourceId, SourceInstant, SourceType, SourceVersion, StagedCopy, StoreError, TableRef,
    TableState,
};
use superheavy_router::{Config, Context, Format, Route, Router, SourceClock, Upstream, Worker};
use superheavy_snowflake::fake::fake_account;
use superheavy_snowflake::{PolicyPoller, Rows};
use superheavy_store::MemoryStore;
use superheavy_translate::Allowlist;

const SECOND: i64 = 1_000_000_000;
const NOW: i64 = 1_796_407_200 * SECOND;
const SHOW_COLUMNS: &str =
    include_str!("../../snowflake/tests/recorded/show_columns_testdata.json");
const BY_REGION: &str =
    "select s as region, sum(n10_2) as total from type_matrix group by s order by s";
const PRIVILEGES: [&str; 6] = [
    "APPLY MASKING POLICY",
    "APPLY ROW ACCESS POLICY",
    "APPLY AGGREGATION POLICY",
    "APPLY PROJECTION POLICY",
    "APPLY JOIN POLICY",
    "APPLY PRIVACY POLICY",
];

#[derive(Clone, Default)]
struct Store(Arc<MemoryStore>);

impl ObjectStore for Store {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.0.get(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        self.0.put(path, bytes, mode).await
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.0.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.0.delete(path).await
    }
}

fn at(offset_seconds: i64) -> SourceInstant {
    SourceInstant(NOW + offset_seconds * SECOND)
}

fn type_matrix() -> TableRef {
    TableRef {
        source: SourceId("snowflake".into()),
        path: ["SUPERHEAVY_TEST", "TESTDATA", "TYPE_MATRIX"]
            .map(|p| Ident(p.into()))
            .to_vec(),
    }
}

fn copied_columns() -> Vec<(String, String, MirrorType)> {
    let decimal = |precision, scale| MirrorType::Decimal { precision, scale };
    let mut columns = vec![
        ("ID", "NUMBER(38,0)", decimal(38, 0)),
        ("N38_0", "NUMBER(38,0)", decimal(38, 0)),
        ("N38_37", "NUMBER(38,37)", decimal(38, 37)),
        ("N10_2", "NUMBER(10,2)", decimal(10, 2)),
        ("N18_6", "NUMBER(18,6)", decimal(18, 6)),
        ("F", "FLOAT", MirrorType::Double),
        ("S", "VARCHAR(16777216)", MirrorType::String),
        ("BIN", "BINARY(8388608)", MirrorType::Binary),
        ("BOOL", "BOOLEAN", MirrorType::Boolean),
        ("D", "DATE", MirrorType::Date),
    ]
    .into_iter()
    .map(|(n, t, m)| (n.to_string(), t.to_string(), m))
    .collect::<Vec<_>>();
    for scale in 0..=9 {
        columns.push((
            format!("T{scale}"),
            format!("TIME({scale})"),
            MirrorType::Time,
        ));
    }
    for scale in [0, 3, 6, 9] {
        columns.push((
            format!("NTZ{scale}"),
            format!("TIMESTAMP_NTZ({scale})"),
            MirrorType::Timestamp,
        ));
        columns.push((
            format!("LTZ{scale}"),
            format!("TIMESTAMP_LTZ({scale})"),
            MirrorType::TimestampUtc,
        ));
    }
    for (name, ty) in [("V", "VARIANT"), ("O", "OBJECT"), ("A", "ARRAY")] {
        columns.push((name.into(), ty.into(), MirrorType::Json));
    }
    columns
}

fn rows(columns: &[&str], rows: Vec<Vec<Option<String>>>) -> Rows {
    Rows {
        columns: columns.iter().map(|c| c.to_string()).collect(),
        rows,
    }
}

fn answer(statement: &str) -> Result<Rows, String> {
    if statement.starts_with("SELECT DATE_PART(EPOCH_NANOSECOND") {
        return Ok(rows(&["NOW"], vec![vec![Some(at(-10).0.to_string())]]));
    }
    if statement == "select current_role()" {
        return Ok(rows(
            &["CURRENT_ROLE()"],
            vec![vec![Some("POLICY_READER".into())]],
        ));
    }
    if statement.starts_with("show grants to role") {
        let granted = PRIVILEGES
            .iter()
            .map(|p| {
                [
                    Some(p.to_string()),
                    Some("ACCOUNT".into()),
                    Some("ACCT".into()),
                ]
                .to_vec()
            })
            .collect();
        return Ok(rows(&["privilege", "granted_on", "name"], granted));
    }
    if statement.starts_with("SHOW TABLES IN SCHEMA ") {
        let row = [
            "1796000000.000",
            "TYPE_MATRIX",
            "TABLE",
            "4",
            "1",
            "OFF",
            "N",
            "N",
            "N",
            "N",
            "N",
            "N",
        ]
        .map(|c| Some(c.to_string()))
        .to_vec();
        return Ok(rows(
            &[
                "created_on",
                "name",
                "kind",
                "rows",
                "retention_time",
                "change_tracking",
                "is_external",
                "is_event",
                "is_hybrid",
                "is_iceberg",
                "is_dynamic",
                "is_interactive",
            ],
            vec![row],
        ));
    }
    if statement.starts_with("SHOW COLUMNS IN ") {
        let recorded: Json = serde_json::from_str(SHOW_COLUMNS).unwrap();
        let columns: Vec<String> = serde_json::from_value(recorded["columns"].clone()).unwrap();
        let data_type = columns.iter().position(|c| c == "data_type").unwrap();
        let listed: Vec<Vec<Option<String>>> =
            serde_json::from_value(recorded["rows"].clone()).unwrap();
        let rows = listed
            .into_iter()
            .filter(|row| {
                !row[data_type]
                    .as_deref()
                    .unwrap()
                    .contains(r#""type":"TIMESTAMP_TZ""#)
            })
            .collect();
        return Ok(Rows { columns, rows });
    }
    if statement.contains("POLICY_REFERENCES") {
        return Ok(rows(
            &[
                "T",
                "POLICY_DB",
                "POLICY_SCHEMA",
                "POLICY_NAME",
                "POLICY_KIND",
                "REF_COLUMN_NAME",
                "POLICY_STATUS",
            ],
            Vec::new(),
        ));
    }
    Err(format!("002003 unexpected statement {statement}"))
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

struct Clock;

impl SourceClock for Clock {
    fn now(&self) -> Option<SourceInstant> {
        Some(at(-8))
    }
}

struct Snowflake;

impl Upstream for Snowflake {
    async fn describe(&self, _sql: &str) -> Option<Json> {
        Some(json!({"success": true, "code": null, "data": {"rowtype": [
            {"name": "REGION", "type": "text", "precision": null, "scale": null,
                "length": 16_777_216, "byteLength": 16_777_216, "nullable": true},
            {"name": "TOTAL", "type": "fixed", "precision": 38, "scale": 2,
                "length": null, "byteLength": null, "nullable": true},
        ]}}))
    }

    async fn run(&self, _sql: &str) -> Option<Json> {
        None
    }
}

async fn mirror(store: &Store) {
    mirror_with(store, copied_columns()).await;
}

async fn mirror_with(store: &Store, specs: Vec<(String, String, MirrorType)>) {
    let table = type_matrix();
    let version = SourceVersion::new(b"t1".to_vec());
    let mut columns = Vec::new();
    for (name, source_type, mirror_type) in specs {
        columns.push(MirrorColumn {
            name: Ident(name.clone()),
            mirror_type,
            source: Some(ColumnSpec {
                name: Ident(name),
                source_type: SourceType(source_type),
                nullable: true,
            }),
        });
    }
    let staged = StagedCopy {
        equal_at_read: true,
        read_at: at(-20),
        before: version.clone(),
        before_at: at(-20),
        after: version.clone(),
        after_at: at(-19),
        columns,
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
                iceberg: IcebergLocation("memory://type_matrix".into()),
                snapshot: SnapshotId(1),
            },
            ObjectPath("type_matrix/metadata.json".into()),
        )
        .unwrap();
    let catalog = FileCatalog::new(store.clone());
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
}

async fn route(store: &Store) -> Route {
    let table = type_matrix();
    let router = Router::new(
        store.clone(),
        Engine,
        Clock,
        Config::new(table.source.clone()),
        Allowlist::shipped(),
    )
    .unwrap();
    router.refresh().await.unwrap();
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
        database: Some("SUPERHEAVY_TEST"),
        schema: Some("TESTDATA"),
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

#[tokio::test]
async fn policies_read_from_recorded_show_columns_keep_every_type_servable() {
    let store = Store::default();
    mirror(&store).await;

    let (client, _) = fake_account(answer).await;
    let poller = PolicyPoller::new(
        client,
        type_matrix().source,
        std::time::Duration::from_secs(60),
    );
    let states = poller.cycle(&[type_matrix()]).await.unwrap().states;
    let [state] = states.as_slice() else {
        panic!("{states:?}")
    };
    let TablePolicies::Read(read) = &state.policies else {
        panic!("{:?}", state.policies)
    };
    assert_eq!(
        read.columns
            .iter()
            .map(|(name, ty)| (name.0.clone(), ty.clone()))
            .collect::<Vec<_>>(),
        copied_columns()
            .into_iter()
            .map(|(name, ty, _)| (name, ty))
            .collect::<Vec<_>>()
    );
    PolicyStates::new(&store).write(state).await.unwrap();

    served(&route(&store).await);
}

fn changed_s_type(statement: &str, replacement: &str) -> Result<Rows, String> {
    let mut result = answer(statement)?;
    if statement.starts_with("SHOW COLUMNS IN ") {
        let name = result
            .columns
            .iter()
            .position(|c| c == "column_name")
            .unwrap();
        let data_type = result
            .columns
            .iter()
            .position(|c| c == "data_type")
            .unwrap();
        let is_s = |row: &Vec<Option<String>>| row[name].as_deref() == Some("S");
        let row = result.rows.iter_mut().find(|row| is_s(row)).unwrap();
        row[data_type] = Some(replacement.into());
        result.rows.sort_by_key(is_s);
    }
    Ok(result)
}

fn s_last() -> Vec<(String, String, MirrorType)> {
    let mut columns = copied_columns();
    columns.sort_by_key(|(name, _, _)| name == "S");
    columns
}

async fn publish_changed_s(store: &Store, replacement: &'static str) -> TablePolicies {
    let (client, _) = fake_account(move |statement| changed_s_type(statement, replacement)).await;
    let poller = PolicyPoller::new(
        client,
        type_matrix().source,
        std::time::Duration::from_secs(60),
    );
    let states = poller.cycle(&[type_matrix()]).await.unwrap().states;
    let [state] = states.as_slice() else {
        panic!("{states:?}")
    };
    PolicyStates::new(store).write(state).await.unwrap();
    state.policies.clone()
}

#[tokio::test]
async fn malformed_show_columns_makes_the_policies_unknown_and_goes_live() {
    for replacement in ["{", r#"{"type":"FIXED","nullable":true}"#] {
        let store = Store::default();
        mirror_with(&store, s_last()).await;
        let policies = publish_changed_s(&store, replacement).await;
        assert!(
            matches!(policies, TablePolicies::Unknown { reason } if reason.contains("unexpected SHOW COLUMNS"))
        );
        let result = route(&store).await;
        assert!(matches!(result, Route::Live(reason) if reason.contains("policy_unknown")));
    }
}

#[tokio::test]
async fn an_unsupported_type_in_show_columns_goes_live() {
    const GEOGRAPHY: &str = r#"{"type":"GEOGRAPHY","nullable":true}"#;
    let store = Store::default();
    mirror_with(&store, s_last()).await;
    let policies = publish_changed_s(&store, GEOGRAPHY).await;
    let TablePolicies::Read(read) = policies else {
        panic!("{policies:?}")
    };
    assert_eq!(read.columns.last().unwrap().1, "GEOGRAPHY");
    match route(&store).await {
        Route::Live(reason) => assert_eq!(reason, "unsupported:type:GEOGRAPHY"),
        Route::Mirror(_) => panic!("GEOGRAPHY was served from the mirror"),
    }

    let store = Store::default();
    let mut columns = s_last();
    columns.last_mut().unwrap().1 = "GEOGRAPHY".into();
    mirror_with(&store, columns).await;
    publish_changed_s(&store, GEOGRAPHY).await;
    match route(&store).await {
        Route::Live(reason) => assert_eq!(reason, "unsupported:type:GEOGRAPHY"),
        Route::Mirror(_) => panic!("GEOGRAPHY was served from the mirror"),
    }
}

#[tokio::test]
async fn a_collated_replacement_column_cannot_use_the_uncollated_copy() {
    let store = Store::default();
    mirror_with(&store, s_last()).await;
    publish_changed_s(
        &store,
        r#"{"type":"TEXT","length":16777216,"byteLength":67108864,"nullable":true,"fixed":false}"#,
    )
    .await;
    served(&route(&store).await);
    publish_changed_s(
        &store,
        r#"{"type":"TEXT","length":16777216,"byteLength":67108864,"nullable":true,"fixed":false,"collation":"en-ci"}"#,
    ).await;
    match route(&store).await {
        Route::Live(reason) => {
            assert_eq!(reason, "unsupported:type:VARCHAR(16777216) COLLATE 'en-ci'")
        }
        Route::Mirror(_) => {
            panic!("served from the uncollated copy after the policy poll saw a collated column")
        }
    }
}
