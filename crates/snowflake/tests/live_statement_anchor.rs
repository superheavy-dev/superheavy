use superheavy_snowflake::{Client, Connection, Error, KeyPair};

const NOW: &str = "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";
const UNKNOWN: &str = "01b2c3d4-0000-1111-0000-abcdefabcdef";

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

async fn read(client: &Client) -> (i64, String) {
    let (rows, handle) = client.query_handle(NOW, &[]).await.expect(NOW);
    let nanos = rows[0][0].as_deref().unwrap().parse().unwrap();
    eprintln!("statement {handle} read the clock at {nanos}");
    (nanos, handle)
}

async fn cells(client: &Client, sql: &str) -> Vec<Option<String>> {
    let rows = client.query(sql, &[]).await.expect(sql);
    eprintln!("{sql}\n  -> {rows:?}");
    assert_eq!(rows.len(), 1, "{sql}");
    rows.into_iter().next().unwrap()
}

fn counts(name: &str, from: &str, to: &str) -> String {
    let changes = format!(
        "{name} CHANGES(INFORMATION => DEFAULT) AT(STATEMENT => '{from}') END(STATEMENT => '{to}')"
    );
    format!(
        "SELECT C.REMOVED, C.INSERTED, T.N, R.N FROM \
         (SELECT COALESCE(COUNT_IF(METADATA$ACTION = 'DELETE'), 0) AS REMOVED, \
         COALESCE(COUNT_IF(METADATA$ACTION = 'INSERT'), 0) AS INSERTED FROM {changes}) C, \
         (SELECT COUNT(*) AS N FROM {name} AT(STATEMENT => '{from}')) T, \
         (SELECT COUNT(*) AS N FROM {name} AT(STATEMENT => '{to}')) R"
    )
}

fn held_at(name: &str, at: i64, statement: &str) -> String {
    let (instant, statement) = (
        format!("TIMESTAMP => TO_TIMESTAMP_LTZ({at}, 9)"),
        format!("STATEMENT => '{statement}'"),
    );
    format!(
        "SELECT (SELECT COUNT(*) FROM {name} CHANGES(INFORMATION => DEFAULT) AT({instant}) \
         END({statement})) + (SELECT COUNT(*) FROM {name} CHANGES(INFORMATION => DEFAULT) \
         AT({statement}) END({instant})) AS MOVED"
    )
}

fn texts(cells: &[&str]) -> Vec<Option<String>> {
    cells.iter().map(|c| Some((*c).to_owned())).collect()
}

#[tokio::test]
async fn statement_handles_anchor_time_travel_and_changes() {
    let Some(client) = connect() else {
        eprintln!("SNOWFLAKE_ACCOUNT is not set; skipped");
        return;
    };
    let database = std::env::var("SNOWFLAKE_DATABASE").unwrap();
    let schema = std::env::var("SNOWFLAKE_SCHEMA").expect("SNOWFLAKE_SCHEMA is not set");
    let name = format!(
        "{database}.{schema}.ANCHOR_{}",
        uuid::Uuid::new_v4().simple().to_string()[..12].to_uppercase()
    );
    client
        .query(
            &format!("CREATE SCHEMA IF NOT EXISTS {database}.{schema}"),
            &[],
        )
        .await
        .unwrap();
    client
        .query(
            &format!(
                "CREATE TABLE {name} (ID NUMBER(38,0)) CHANGE_TRACKING = TRUE \
                 DATA_RETENTION_TIME_IN_DAYS = 1"
            ),
            &[],
        )
        .await
        .unwrap();
    let outcome = tokio::spawn({
        let (client, name) = (client.clone(), name.clone());
        async move { check(&client, &name).await }
    })
    .await;
    client
        .query(&format!("DROP TABLE IF EXISTS {name}"), &[])
        .await
        .unwrap();
    if let Err(failed) = outcome {
        std::panic::resume_unwind(failed.into_panic());
    }
}

async fn check(client: &Client, name: &str) {
    let sql = |s: String| async move { client.query(&s, &[]).await.expect(&s) };
    sql(format!("INSERT INTO {name} VALUES (1), (2), (3)")).await;
    let (at0, s0) = read(client).await;
    assert_eq!(cells(client, &held_at(name, at0, &s0)).await, texts(&["0"]));
    assert_eq!(
        cells(
            client,
            &format!("SELECT COUNT(*) FROM {name} AT(STATEMENT => '{s0}')")
        )
        .await,
        texts(&["3"])
    );
    let unloaded = sql(format!(
        "COPY INTO @{}.%{}/anchor/ FROM (SELECT ID FROM {name} AT(STATEMENT => '{s0}')) \
         FILE_FORMAT = (TYPE = PARQUET) OVERWRITE = TRUE",
        name.rsplit_once('.').unwrap().0,
        name.rsplit_once('.').unwrap().1
    ))
    .await;
    eprintln!("COPY INTO ... AT(STATEMENT => '{s0}') -> {unloaded:?}");
    assert_eq!(unloaded[0][0].as_deref(), Some("3"), "{unloaded:?}");

    sql(format!("INSERT INTO {name} VALUES (4)")).await;
    let (at1, s1) = read(client).await;
    assert_eq!(cells(client, &held_at(name, at1, &s1)).await, texts(&["0"]));
    assert_eq!(
        cells(client, &counts(name, &s0, &s1)).await,
        texts(&["0", "1", "3", "4"])
    );
    let inserted = sql(format!(
        "SELECT ID FROM {name} CHANGES(INFORMATION => DEFAULT) AT(STATEMENT => '{s0}') \
         END(STATEMENT => '{s1}') WHERE METADATA$ACTION = 'INSERT'"
    ))
    .await;
    assert_eq!(inserted, vec![texts(&["4"])]);

    let (_, s2) = read(client).await;
    let empty = cells(client, &counts(name, &s1, &s2)).await;
    assert_eq!(empty, texts(&["0", "0", "4", "4"]), "no DML");

    sql(format!("INSERT INTO {name} VALUES (5)")).await;
    sql(format!("DELETE FROM {name} WHERE ID = 5")).await;
    let (at3, s3) = read(client).await;
    assert_eq!(cells(client, &held_at(name, at3, &s3)).await, texts(&["0"]));
    let cancelled = cells(client, &counts(name, &s2, &s3)).await;
    assert_eq!(
        cancelled,
        texts(&["0", "0", "4", "4"]),
        "insert then delete"
    );

    let behind = cells(client, &held_at(name, at0, &s3)).await;
    assert_eq!(behind, texts(&["1"]), "a reading before an insert");

    let reversed = cells(client, &counts(name, &s3, &s0)).await;
    assert_eq!(
        reversed,
        texts(&["0", "0", "4", "3"]),
        "an END before its AT"
    );

    for unknown in [counts(name, UNKNOWN, &s3), held_at(name, at3, UNKNOWN)] {
        match client.query(&unknown, &[]).await {
            Err(Error::Statement { code, message, .. }) => {
                eprintln!("{unknown}\n  -> Snowflake error {code}: {message}");
            }
            other => panic!("{unknown}: {other:?}"),
        }
    }
}
