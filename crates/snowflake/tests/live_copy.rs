use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use superheavy_core::{
    CopyOutcome, Ident, Ineligible, MirrorColumn, MirrorType, ObjectPath, ObjectStore, Observed,
    SourceAdapter, SourceId, StagedCopy, TableRef,
};
use superheavy_snowflake::{
    Client, Connection, KeyPair, SnowflakeSource, SourceError, Stage, StageKind,
};
use superheavy_store::{MemoryStore, S3Store};
use superheavy_testdata::{ColumnType, Date, DateTime, Digest, Table, Time, Value, digest};

struct Live {
    client: Client,
    source: SnowflakeSource<MemoryStore>,
    external: Option<SnowflakeSource<S3Store>>,
    database: String,
    schema: String,
}

fn connect() -> Option<Client> {
    let account = std::env::var("SNOWFLAKE_ACCOUNT").ok()?;
    let env = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    let key =
        KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH").as_ref()).expect("key");
    Some(
        Client::new(
            Connection {
                account,
                user: env("SNOWFLAKE_USER"),
                role: env("SNOWFLAKE_ROLE"),
                warehouse: env("SNOWFLAKE_WAREHOUSE"),
                database: env("SNOWFLAKE_DATABASE"),
                schema: None,
            },
            key,
        )
        .expect("client")
        .with_query_tag(env("SNOWFLAKE_QUERY_TAG")),
    )
}

async fn live() -> Option<Live> {
    let client = connect()?;
    let database = std::env::var("SNOWFLAKE_DATABASE").unwrap();
    let schema = std::env::var("SNOWFLAKE_SCHEMA").expect("SNOWFLAKE_SCHEMA is not set");
    let stage = |name: &str, kind: StageKind| Stage {
        database: Ident(database.clone()),
        schema: Ident(schema.clone()),
        name: Ident(name.into()),
        kind,
    };
    let internal = stage("SYNC_STAGE", StageKind::Internal);
    let external = match std::env::var("SUPERHEAVY_S3_BUCKET").ok() {
        None => None,
        Some(bucket) => {
            let prefix =
                std::env::var("SUPERHEAVY_S3_PREFIX").expect("SUPERHEAVY_S3_PREFIX is not set");
            let integration = std::env::var("SNOWFLAKE_STORAGE_INTEGRATION")
                .expect("SNOWFLAKE_STORAGE_INTEGRATION is not set");
            let store = S3Store::new(&bucket, &prefix).await.expect("S3 store");
            let stage = stage(
                "SYNC_S3",
                StageKind::External {
                    url: store.url(),
                    integration: Ident(integration),
                },
            );
            Some((stage, store))
        }
    };
    let mut setup = vec![
        format!("CREATE SCHEMA IF NOT EXISTS {database}.{schema}"),
        internal.create_statement(),
    ];
    setup.extend(external.iter().map(|(stage, _)| stage.create_statement()));
    for sql in setup {
        client.query(&sql, &[]).await.expect(&sql);
    }
    let source = SourceId("live".into());
    Some(Live {
        client,
        source: SnowflakeSource::new(connect()?, source.clone(), MemoryStore::default(), internal),
        external: match external {
            Some((stage, store)) => Some(SnowflakeSource::new(connect()?, source, store, stage)),
            None => None,
        },
        database,
        schema,
    })
}

impl Live {
    fn table(&self, schema: &str, name: &str) -> TableRef {
        TableRef {
            source: SourceId("live".into()),
            path: [self.database.as_str(), schema, name]
                .map(|p| Ident(p.to_string()))
                .to_vec(),
        }
    }

    async fn run(&self, sql: &str) {
        let sql = sql.replace("{s}", &format!("{}.{}", self.database, self.schema));
        self.client
            .query(&sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn staged(&self, name: &str, staging: &str) -> StagedCopy {
        copy_staged(&self.source, &self.table(&self.schema, name), staging).await
    }

    async fn oracle_in(&self, schema: &str, table: &Table, at: Option<i64>) -> Digest {
        let qualified = format!("{}.{schema}", self.database);
        let mut sql = superheavy_testdata::snowflake::digest_sql(&qualified, table);
        if let Some(at) = at {
            let from = format!("FROM {qualified}.{}", table.name);
            assert!(sql.contains(&from));
            sql = sql.replace(
                &from,
                &format!("{from} AT(TIMESTAMP => TO_TIMESTAMP_LTZ({at}, 9))"),
            );
        }
        let rows = self.client.query(&sql, &[]).await.expect("digest");
        superheavy_testdata::snowflake::parse_digest(&rows[0]).expect("digest row")
    }

    async fn oracle(&self, table: &Table, at: Option<i64>) -> Digest {
        self.oracle_in(&self.schema, table, at).await
    }

    async fn rows(&self, staged: &StagedCopy) -> Vec<Vec<Value>> {
        self.source.round_staged().await;
        staged_rows(self.source.store(), staged).await
    }

    fn source_store(&self) -> &MemoryStore {
        self.source.store()
    }
}

async fn copy_staged<S: ObjectStore + Send + Sync>(
    source: &SnowflakeSource<S>,
    table: &TableRef,
    staging: &str,
) -> StagedCopy {
    let outcome = source
        .full_copy(table, &ObjectPath(staging.into()))
        .await
        .unwrap_or_else(|e| panic!("{table:?}: {e}"));
    source.round_staged().await;
    match outcome {
        CopyOutcome::Staged(staged) => staged,
        other => panic!("{table:?}: {other:?}"),
    }
}

async fn staged_rows<S: ObjectStore + Sync>(store: &S, staged: &StagedCopy) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    let mut total = 0;
    for file in &staged.files {
        let bytes = store.get(file).await.expect("staged file").bytes;
        total += bytes.len() as u64;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .expect("Parquet")
            .build()
            .expect("reader");
        for batch in reader {
            let batch = batch.expect("batch");
            let names: Vec<&str> = batch
                .schema_ref()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            let expected: Vec<&str> = staged.columns.iter().map(|c| c.name.0.as_str()).collect();
            assert_eq!(names, expected);
            for row in 0..batch.num_rows() {
                let cells: Vec<Cell> = batch
                    .columns()
                    .iter()
                    .map(|a| cell(a.as_ref(), row))
                    .collect();
                rows.push(values(&staged.columns, &cells));
            }
        }
    }
    assert_eq!(total, staged.bytes);
    rows
}

fn testdata_type(source_type: &str) -> ColumnType {
    let (name, args) = source_type
        .split_once('(')
        .map_or((source_type, ""), |(n, a)| (n, a.trim_end_matches(')')));
    let args: Vec<u8> = args
        .split(',')
        .filter_map(|a| a.trim().parse().ok())
        .collect();
    match (name, args.as_slice()) {
        ("NUMBER", [precision, scale]) => ColumnType::Number {
            precision: *precision,
            scale: *scale,
        },
        ("FLOAT", _) => ColumnType::Float,
        ("VARCHAR", _) => ColumnType::Varchar,
        ("BINARY", _) => ColumnType::Binary,
        ("BOOLEAN", _) => ColumnType::Boolean,
        ("DATE", _) => ColumnType::Date,
        ("TIME", [precision]) => ColumnType::Time {
            precision: *precision,
        },
        ("TIMESTAMP_NTZ", [precision]) => ColumnType::TimestampNtz {
            precision: *precision,
        },
        ("TIMESTAMP_LTZ", [precision]) => ColumnType::TimestampLtz {
            precision: *precision,
        },
        ("TIMESTAMP_TZ", [precision]) => ColumnType::TimestampTz {
            precision: *precision,
        },
        ("VARIANT", _) => ColumnType::Variant,
        ("OBJECT", _) => ColumnType::Object,
        ("ARRAY", _) => ColumnType::Array,
        _ => panic!("no generator type for {source_type}"),
    }
}

async fn as_table<S: ObjectStore + Sync>(store: &S, name: &str, staged: &StagedCopy) -> Table {
    Table {
        name: name.into(),
        columns: staged
            .columns
            .iter()
            .filter_map(|c| c.source.as_ref())
            .map(|s| superheavy_testdata::Column {
                name: s.name.0.clone(),
                ty: testdata_type(&s.source_type.0),
            })
            .collect(),
        rows: staged_rows(store, staged).await,
    }
}

#[derive(Clone, Debug)]
enum Cell {
    Null,
    Int(i128, i8),
    Float(f64),
    Text(String),
    Bytes(Vec<u8>),
    Bool(bool),
    Days(i32),
}

fn cell(array: &dyn Array, row: usize) -> Cell {
    if array.is_null(row) {
        return Cell::Null;
    }
    let any = array.as_any();
    macro_rules! int {
        ($t:ty) => {
            if let Some(a) = any.downcast_ref::<$t>() {
                return Cell::Int(i128::from(a.value(row)), 0);
            }
        };
    }
    int!(Int8Array);
    int!(Int16Array);
    int!(Int32Array);
    int!(Int64Array);
    if let Some(a) = any.downcast_ref::<Decimal128Array>() {
        return Cell::Int(a.value(row), a.scale());
    }
    if let Some(a) = any.downcast_ref::<Float64Array>() {
        return Cell::Float(a.value(row));
    }
    if let Some(a) = any.downcast_ref::<StringArray>() {
        return Cell::Text(a.value(row).to_string());
    }
    if let Some(a) = any.downcast_ref::<LargeStringArray>() {
        return Cell::Text(a.value(row).to_string());
    }
    if let Some(a) = any.downcast_ref::<BinaryArray>() {
        return Cell::Bytes(a.value(row).to_vec());
    }
    if let Some(a) = any.downcast_ref::<LargeBinaryArray>() {
        return Cell::Bytes(a.value(row).to_vec());
    }
    if let Some(a) = any.downcast_ref::<BooleanArray>() {
        return Cell::Bool(a.value(row));
    }
    if let Some(a) = any.downcast_ref::<Date32Array>() {
        return Cell::Days(a.value(row));
    }
    panic!("unexpected staged type {:?}", array.data_type());
}

fn integer(cell: &Cell) -> i128 {
    match cell {
        Cell::Int(v, 0) => *v,
        other => panic!("expected an integer, got {other:?}"),
    }
}

fn civil(days: i64) -> Date {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    Date {
        year: i32::try_from(year).unwrap(),
        month: u8::try_from(month).unwrap(),
        day: u8::try_from(day).unwrap(),
    }
}

fn time_of_day(nanos: i128) -> Time {
    assert!((0..86_400_000_000_000).contains(&nanos), "{nanos}");
    let seconds = nanos / 1_000_000_000;
    Time {
        hour: u8::try_from(seconds / 3600).unwrap(),
        minute: u8::try_from(seconds / 60 % 60).unwrap(),
        second: u8::try_from(seconds % 60).unwrap(),
        nanos: u32::try_from(nanos % 1_000_000_000).unwrap(),
    }
}

fn date_time(epoch_nanos: i128) -> DateTime {
    let day = 86_400_000_000_000_i128;
    DateTime {
        date: civil(i64::try_from(epoch_nanos.div_euclid(day)).unwrap()),
        time: time_of_day(epoch_nanos.rem_euclid(day)),
    }
}

fn values(columns: &[MirrorColumn], cells: &[Cell]) -> Vec<Value> {
    let mut row = Vec::new();
    for (i, (column, cell)) in columns.iter().zip(cells).enumerate() {
        if matches!(column.mirror_type, MirrorType::OffsetMinutes { .. }) {
            continue;
        }
        if matches!(cell, Cell::Null) {
            row.push(Value::Null);
            continue;
        }
        let offset = columns.get(i + 1).filter(|next| {
            matches!(&next.mirror_type, MirrorType::OffsetMinutes { of } if *of == column.name)
        });
        row.push(match (&column.mirror_type, cell) {
            (MirrorType::Boolean, Cell::Bool(b)) => Value::Boolean(*b),
            (MirrorType::Decimal { scale, .. }, Cell::Int(unscaled, staged_scale)) => {
                assert_eq!(
                    i8::try_from(*scale).unwrap(),
                    *staged_scale,
                    "{}",
                    column.name.0
                );
                Value::Number {
                    unscaled: *unscaled,
                    scale: *scale,
                }
            }
            (MirrorType::Double, Cell::Float(f)) => Value::Float(*f),
            (MirrorType::String | MirrorType::Json, Cell::Text(s)) => Value::Varchar(s.clone()),
            (MirrorType::Binary, Cell::Bytes(b)) => Value::Binary(b.clone()),
            (MirrorType::Date, Cell::Days(d)) => Value::Date(civil(i64::from(*d))),
            (MirrorType::Time, c) => Value::Time(time_of_day(integer(c))),
            (MirrorType::Timestamp, c) => Value::TimestampNtz(date_time(integer(c))),
            (MirrorType::TimestampUtc, c) => match offset {
                None => Value::TimestampLtz(date_time(integer(c))),
                Some(_) => {
                    let minutes = integer(&cells[i + 1]);
                    Value::TimestampTz(
                        date_time(integer(c) + minutes * 60_000_000_000),
                        i16::try_from(minutes).unwrap(),
                    )
                }
            },
            (ty, c) => panic!("{}: {ty:?} staged as {c:?}", column.name.0),
        });
    }
    row
}

fn truncated_to_microseconds(name: &str, ty: ColumnType) -> String {
    match ty {
        ColumnType::Time { precision }
        | ColumnType::TimestampNtz { precision }
        | ColumnType::TimestampLtz { precision }
        | ColumnType::TimestampTz { precision }
            if precision > 6 =>
        {
            format!(
                "DATEADD(NANOSECOND, -(DATE_PART(NANOSECOND, {name}) % 1000), {name}) AS {name}"
            )
        }
        _ => name.to_string(),
    }
}

#[tokio::test]
async fn staged_copies_of_the_generated_tables_match_snowflake_digests() {
    let Some(live) = live().await else { return };
    let testdata =
        std::env::var("SNOWFLAKE_TESTDATA_SCHEMA").expect("SNOWFLAKE_TESTDATA_SCHEMA is not set");
    for generated in superheavy_testdata::generate(superheavy_testdata::SEED) {
        let name = format!("COPY_{}", generated.name);
        let select: Vec<String> = generated
            .columns
            .iter()
            .map(|c| truncated_to_microseconds(&c.name, c.ty))
            .collect();
        live.run(&format!(
            "CREATE OR REPLACE TABLE {{s}}.{name} AS SELECT {} FROM {}.{testdata}.{}",
            select.join(", "),
            live.database,
            generated.name
        ))
        .await;
        let staged = live.staged(&name, &format!("staging/{name}")).await;
        assert_eq!(staged.before, staged.after, "{name}");
        let table = Table {
            name: name.clone(),
            columns: generated.columns.clone(),
            rows: live.rows(&staged).await,
        };
        let copied = digest(&table);
        assert_eq!(copied.rows, staged.rows, "{name}");
        let oracle = live.oracle(&table, Some(staged.read_at.0)).await;
        println!(
            "{name}: {} rows in {} files, digest {copied:?}",
            copied.rows,
            staged.files.len()
        );
        assert_eq!(copied, oracle, "{name}");
        if let Some(external) = &live.external {
            let table_ref = live.table(&live.schema, &name);
            let direct = copy_staged(external, &table_ref, &format!("staging/{name}")).await;
            let table = as_table(external.store(), &name, &direct).await;
            assert_eq!(digest(&table), oracle, "{name} through the external stage");
        }
    }
}

#[tokio::test]
async fn sub_microsecond_values_make_a_table_ineligible() {
    let Some(live) = live().await else { return };
    let testdata =
        std::env::var("SNOWFLAKE_TESTDATA_SCHEMA").expect("SNOWFLAKE_TESTDATA_SCHEMA is not set");
    let table = live.table(&testdata, "TYPE_MATRIX");
    let polled = live
        .source
        .poll(std::slice::from_ref(&table))
        .await
        .expect("poll");
    let Observed::Present {
        version: polled, ..
    } = &polled[0].observed
    else {
        panic!("{polled:?}")
    };
    let outcome = live
        .source
        .full_copy(&table, &ObjectPath("unused".into()))
        .await
        .expect("copy");
    let CopyOutcome::Ineligible { version, reasons } = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(&version, polled);
    let columns: Vec<&str> = reasons
        .iter()
        .map(|r| match r {
            Ineligible::Precision { column, .. } => column.0.as_str(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(columns, ["T7", "T8", "T9", "NTZ9", "LTZ9", "TZ9"]);
}

#[tokio::test]
async fn timestamp_tz_offsets_round_trip_through_the_offset_column() {
    let Some(live) = live().await else { return };
    live.run(
        r#"CREATE OR REPLACE TABLE {s}.COPY_TZ ("semi;colon" TIMESTAMP_TZ(9), "TS$offset" INT)"#,
    )
    .await;
    live.run(
        "INSERT INTO {s}.COPY_TZ SELECT '2026-03-01 01:02:03.000004 +05:45'::TIMESTAMP_TZ(9), 1 \
         UNION ALL SELECT '1969-12-31 23:59:59.25 -03:30'::TIMESTAMP_TZ(9), 2 \
         UNION ALL SELECT NULL, 3",
    )
    .await;
    let staged = live.staged("COPY_TZ", "staging/COPY_TZ").await;
    let names: Vec<&str> = staged.columns.iter().map(|c| c.name.0.as_str()).collect();
    assert_eq!(names, ["semi;colon", "semi;colon$offset", "TS$offset"]);
    let mut rows = Vec::new();
    for file in &staged.files {
        let bytes = live.source_store().get(file).await.unwrap().bytes;
        for batch in ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            for row in 0..batch.num_rows() {
                let c = |i: usize| match cell(batch.column(i).as_ref(), row) {
                    Cell::Null => None,
                    c => Some(integer(&c)),
                };
                rows.push((c(2), c(0), c(1)));
            }
        }
    }
    rows.sort();
    assert_eq!(
        rows,
        [
            (Some(1), Some(1_772_306_223_000_004_000), Some(345)),
            (Some(2), Some(12_599_250_000_000), Some(-210)),
            (Some(3), None, None),
        ]
    );
}

#[tokio::test]
async fn copies_a_table_without_time_travel_when_it_does_not_change() {
    let Some(live) = live().await else { return };
    live.run(
        "CREATE OR REPLACE TABLE {s}.COPY_NO_RETENTION (X INT, S VARCHAR) DATA_RETENTION_TIME_IN_DAYS = 0 \
         AS SELECT SEQ4(), RANDSTR(8, RANDOM(7)) FROM TABLE(GENERATOR(ROWCOUNT => 500))",
    )
    .await;
    let staged = live
        .staged("COPY_NO_RETENTION", "staging/COPY_NO_RETENTION")
        .await;
    assert_eq!(staged.before, staged.after);
    assert!(staged.before_at < staged.read_at && staged.read_at < staged.after_at);
    let table = Table {
        name: "COPY_NO_RETENTION".into(),
        columns: vec![
            superheavy_testdata::Column {
                name: "X".into(),
                ty: ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            },
            superheavy_testdata::Column {
                name: "S".into(),
                ty: ColumnType::Varchar,
            },
        ],
        rows: live.rows(&staged).await,
    };
    assert_eq!(staged.rows, 500);
    assert_eq!(digest(&table), live.oracle(&table, None).await);
}

#[tokio::test]
async fn every_staged_file_keeps_a_decimal_column_at_its_declared_scale() {
    let Some(live) = live().await else { return };
    live.run(
        "CREATE OR REPLACE TABLE {s}.COPY_DECIMAL_SCALE (X NUMBER(38,20), S VARCHAR) AS \
         SELECT IFF(SEQ4() = 0, 0.12345678901234567890, SEQ4() % 1000), \
         RANDSTR(64, RANDOM(13)) FROM TABLE(GENERATOR(ROWCOUNT => 1500000))",
    )
    .await;
    let staged = live
        .staged("COPY_DECIMAL_SCALE", "staging/COPY_DECIMAL_SCALE")
        .await;
    assert!(staged.files.len() > 1, "{} files", staged.files.len());
    for file in &staged.files {
        let bytes = live.source_store().get(file).await.unwrap().bytes;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let x = reader
            .schema()
            .field_with_name("X")
            .unwrap()
            .data_type()
            .clone();
        assert_eq!(format!("{x:?}"), "Decimal128(38, 20)", "{file:?}");
    }
    let table = Table {
        name: "COPY_DECIMAL_SCALE".into(),
        columns: vec![
            superheavy_testdata::Column {
                name: "X".into(),
                ty: ColumnType::Number {
                    precision: 38,
                    scale: 20,
                },
            },
            superheavy_testdata::Column {
                name: "S".into(),
                ty: ColumnType::Varchar,
            },
        ],
        rows: live.rows(&staged).await,
    };
    assert_eq!(
        digest(&table),
        live.oracle(&table, Some(staged.read_at.0)).await
    );
}

#[tokio::test]
async fn an_empty_table_with_nanosecond_columns_copies_to_no_files() {
    let Some(live) = live().await else { return };
    live.run("CREATE OR REPLACE TABLE {s}.COPY_EMPTY (TS TIMESTAMP_NTZ(9), T TIME(9))")
        .await;
    let staged = live.staged("COPY_EMPTY", "staging/COPY_EMPTY").await;
    assert_eq!(staged.before, staged.after);
    assert_eq!((staged.rows, staged.bytes), (0, 0));
    assert!(staged.files.is_empty());
}

#[tokio::test]
async fn a_copy_without_time_travel_reads_at_an_instant_after_the_last_commit_it_saw() {
    let Some(live) = live().await else { return };
    live.run("CREATE OR REPLACE TABLE {s}.COPY_NO_RETENTION_RACE (X INT) DATA_RETENTION_TIME_IN_DAYS = 0")
        .await;
    live.run("INSERT INTO {s}.COPY_NO_RETENTION_RACE VALUES (0)")
        .await;
    let table = live.table(&live.schema, "COPY_NO_RETENTION_RACE");
    let token_sql = format!(
        "SELECT SYSTEM$LAST_CHANGE_COMMIT_TIME('{}.{}.COPY_NO_RETENTION_RACE')",
        live.database, live.schema
    );
    let staging = ObjectPath("staging/COPY_NO_RETENTION_RACE".into());
    let mut checked = 0;
    for delay in (0..8).map(|i| std::time::Duration::from_millis(i * 75)) {
        let copy = async {
            tokio::time::sleep(delay).await;
            live.source.full_copy(&table, &staging).await
        };
        let write = live.run("UPDATE {s}.COPY_NO_RETENTION_RACE SET X = X + 1");
        let (outcome, ()) = tokio::join!(copy, write);
        let Ok(CopyOutcome::Staged(staged)) = outcome else {
            continue;
        };
        if staged.before != staged.after {
            continue;
        }
        let token: i64 = live.client.query(&token_sql, &[]).await.unwrap()[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            staged.read_at.0 >= token,
            "read_at {} precedes the commit at {token} that the copy saw",
            staged.read_at.0
        );
        checked += 1;
    }
    println!("{checked} of 8 racing copies staged with equal versions");
    assert!(checked > 0);
}

#[tokio::test]
async fn a_write_during_the_copy_changes_the_closing_version_but_not_the_copy() {
    let Some(live) = live().await else { return };
    let create = "CREATE OR REPLACE TABLE {s}.COPY_RACE (X INT, S VARCHAR) \
         AS SELECT SEQ4(), RANDSTR(64, RANDOM(11)) FROM TABLE(GENERATOR(ROWCOUNT => 200000))";
    live.run(create).await;
    let table_ref = live.table(&live.schema, "COPY_RACE");
    let staging = ObjectPath("staging/COPY_RACE".into());
    let token_sql = format!(
        "SELECT SYSTEM$LAST_CHANGE_COMMIT_TIME('{}.{}.COPY_RACE')",
        live.database, live.schema
    );
    let mut raced = None;
    for delay in [2_000, 3_000, 4_000, 5_000, 6_000, 7_500] {
        let copy = live.source.full_copy(&table_ref, &staging);
        let write = async {
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            live.run("INSERT INTO {s}.COPY_RACE VALUES (-1, 'during the copy')")
                .await;
        };
        let staged = match tokio::join!(copy, write).0 {
            Ok(CopyOutcome::Staged(staged)) => staged,
            Err(SourceError::SharedVersion(_)) => {
                live.run(create).await;
                continue;
            }
            other => panic!("{other:?}"),
        };
        let token: i64 = live.client.query(&token_sql, &[]).await.unwrap()[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        if staged.before != staged.after && token > staged.read_at.0 {
            raced = Some(staged);
            break;
        }
    }
    let staged = raced.expect("no write committed between the copy's read and its closing read");
    let table = Table {
        name: "COPY_RACE".into(),
        columns: vec![
            superheavy_testdata::Column {
                name: "X".into(),
                ty: ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            },
            superheavy_testdata::Column {
                name: "S".into(),
                ty: ColumnType::Varchar,
            },
        ],
        rows: live.rows(&staged).await,
    };
    let copied = digest(&table);
    assert_eq!(copied, live.oracle(&table, Some(staged.read_at.0)).await);
    assert_ne!(
        copied,
        live.oracle(&table, None).await,
        "the copy predates the write"
    );
}

#[tokio::test]
async fn both_stages_copy_a_large_table_to_the_same_digest() {
    let Ok(qualified) = std::env::var("SUPERHEAVY_LARGE_TABLE") else {
        return;
    };
    let Some(live) = live().await else { return };
    let external = live
        .external
        .as_ref()
        .expect("SUPERHEAVY_S3_BUCKET is not set");
    let (schema, name) = qualified.split_once('.').expect("SCHEMA.TABLE");
    let table = live.table(schema, name);
    let staging = format!("staging/large/{name}");
    let started = std::time::Instant::now();
    let internal = copy_staged(&live.source, &table, &staging).await;
    let internal_time = started.elapsed();
    let started = std::time::Instant::now();
    let direct = copy_staged(external, &table, &staging).await;
    let external_time = started.elapsed();
    println!(
        "{qualified}: {} rows; internal stage {} files in {internal_time:?}; external stage {} files in {external_time:?}",
        internal.rows,
        internal.files.len(),
        direct.files.len()
    );
    assert_eq!(internal.before, direct.before);
    let internal = as_table(live.source.store(), name, &internal).await;
    let direct = as_table(external.store(), name, &direct).await;
    let oracle = live.oracle_in(schema, &direct, None).await;
    assert_eq!(digest(&internal), oracle);
    assert_eq!(digest(&direct), oracle);
}

#[tokio::test]
async fn the_internal_stage_fills_an_s3_store_with_a_large_table_at_its_digest() {
    let Ok(qualified) = std::env::var("SUPERHEAVY_LARGE_TABLE") else {
        return;
    };
    let Some(live) = live().await else { return };
    let external = live
        .external
        .as_ref()
        .expect("SUPERHEAVY_S3_BUCKET is not set");
    let bucket = std::env::var("SUPERHEAVY_S3_BUCKET").unwrap();
    let prefix = std::env::var("SUPERHEAVY_S3_PREFIX").unwrap();
    let store = S3Store::new(&bucket, &format!("{prefix}/internal"))
        .await
        .expect("S3 store");
    let internal = SnowflakeSource::new(
        connect().unwrap(),
        SourceId("live".into()),
        store,
        Stage {
            database: Ident(live.database.clone()),
            schema: Ident(live.schema.clone()),
            name: Ident("SYNC_STAGE".into()),
            kind: StageKind::Internal,
        },
    );
    let (schema, name) = qualified.split_once('.').expect("SCHEMA.TABLE");
    let table = live.table(schema, name);
    let staging = format!("staging/large/{name}");
    for (path, source) in [("internal stage", &internal), ("external stage", external)] {
        let started = std::time::Instant::now();
        let staged = copy_staged(source, &table, &staging).await;
        let elapsed = started.elapsed();
        println!(
            "{qualified} through the {path} into S3: {} rows, {} bytes in {} files, {elapsed:?}, {:.2} GB/min",
            staged.rows,
            staged.bytes,
            staged.files.len(),
            staged.bytes as f64 / 1e9 / elapsed.as_secs_f64() * 60.0
        );
        let copied = as_table(source.store(), name, &staged).await;
        let oracle = live.oracle_in(schema, &copied, None).await;
        assert_eq!(digest(&copied), oracle, "{qualified} through the {path}");
    }
}

#[tokio::test]
async fn semi_structured_values_stage_as_json_that_keeps_strings_numbers_and_nulls_apart() {
    let Some(live) = live().await else { return };
    live.run("CREATE OR REPLACE TABLE {s}.COPY_JSON (ID INT, V VARIANT, O OBJECT, A ARRAY)")
        .await;
    live.run(
        "INSERT INTO {s}.COPY_JSON SELECT 1, TO_VARIANT('1'), PARSE_JSON('{\"k\":\"1\"}')::OBJECT, \
         PARSE_JSON('[\"1\"]')::ARRAY UNION ALL \
         SELECT 2, TO_VARIANT(1), PARSE_JSON('{\"k\":1}')::OBJECT, PARSE_JSON('[1]')::ARRAY UNION ALL \
         SELECT 3, PARSE_JSON('null'), PARSE_JSON('{\"k\":null}')::OBJECT, \
         PARSE_JSON('[null]')::ARRAY UNION ALL \
         SELECT 4, NULL, NULL, NULL",
    )
    .await;
    let staged = live.staged("COPY_JSON", "staging/COPY_JSON").await;
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for file in &staged.files {
        let bytes = live.source_store().get(file).await.unwrap().bytes;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            for row in 0..batch.num_rows() {
                rows.push(
                    batch
                        .columns()
                        .iter()
                        .map(|a| {
                            if a.is_null(row) {
                                return None;
                            }
                            let any = a.as_any();
                            Some(match any.downcast_ref::<StringArray>() {
                                Some(s) => s.value(row).to_string(),
                                None => match any.downcast_ref::<LargeStringArray>() {
                                    Some(s) => s.value(row).to_string(),
                                    None => cell_debug(a.as_ref(), row),
                                },
                            })
                        })
                        .collect(),
                );
            }
        }
    }
    rows.sort_by_key(|r| r[0].clone());
    let text = |s: &str| Some(s.to_string());
    assert_eq!(
        rows,
        [
            [
                text("1"),
                text("\"1\""),
                text("{\"k\":\"1\"}"),
                text("[\"1\"]")
            ],
            [text("2"), text("1"), text("{\"k\":1}"), text("[1]")],
            [
                text("3"),
                text("null"),
                text("{\"k\":null}"),
                text("[null]")
            ],
            [text("4"), None, None, None],
        ]
    );
}

fn cell_debug(array: &dyn Array, row: usize) -> String {
    let any = array.as_any();
    if let Some(a) = any.downcast_ref::<Decimal128Array>() {
        return a.value(row).to_string();
    }
    if let Some(a) = any.downcast_ref::<Int64Array>() {
        return a.value(row).to_string();
    }
    format!("{:?}", array.data_type())
}
