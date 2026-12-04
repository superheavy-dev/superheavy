use superheavy_core::{Ident, Observed, SourceAdapter, SourceId, TableRef};
use superheavy_snowflake::{
    Client, Connection, KeyPair, SnowflakeSource, SourceError, Stage, StageKind,
};
use superheavy_store::MemoryStore;

struct Live {
    client: Client,
    source: SnowflakeSource<MemoryStore>,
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
    client
        .query(
            &format!("CREATE SCHEMA IF NOT EXISTS {database}.{schema}"),
            &[],
        )
        .await
        .expect("create schema");
    Some(Live {
        client,
        source: SnowflakeSource::new(
            connect()?,
            SourceId("live".into()),
            MemoryStore::default(),
            Stage {
                database: Ident(database.clone()),
                schema: Ident(schema.clone()),
                name: Ident("SYNC_STAGE".into()),
                kind: StageKind::Internal,
            },
        ),
        database,
        schema,
    })
}

impl Live {
    fn table(&self, name: &str) -> TableRef {
        TableRef {
            source: SourceId("live".into()),
            path: [&self.database, &self.schema, name]
                .map(|p| Ident(p.to_string()))
                .to_vec(),
        }
    }
}

#[tokio::test]
async fn a_poll_fails_closed_only_for_names_the_user_default_ignoring_case_would_change() {
    let Some(live) = live().await else { return };
    let s = |sql: &str| sql.replace("{s}", &format!("{}.{}", live.database, live.schema));
    for sql in [
        "CREATE OR REPLACE TABLE {s}.\"lower.case\" (X INT)",
        "INSERT INTO {s}.\"lower.case\" VALUES (1)",
        "CREATE OR REPLACE TABLE {s}.\"LOWER.CASE\" (X INT)",
        "INSERT INTO {s}.\"LOWER.CASE\" VALUES (1), (2)",
    ] {
        live.client.query(&s(sql), &[]).await.unwrap();
    }
    let tables = [live.table("lower.case"), live.table("LOWER.CASE")];
    live.source.poll(&tables).await.unwrap();
    let apart = live.source.poll(&tables).await.unwrap();
    assert!(
        matches!(apart[0].observed, Observed::Present { rows: Some(1), .. })
            && matches!(apart[1].observed, Observed::Present { rows: Some(2), .. })
            && apart[0].observed != apart[1].observed,
        "{apart:?}"
    );
    let user = std::env::var("SNOWFLAKE_USER").unwrap();
    live.client
        .query(
            &format!("ALTER USER {user} SET QUOTED_IDENTIFIERS_IGNORE_CASE = TRUE"),
            &[],
        )
        .await
        .expect("ALTER USER needs OWNERSHIP or MODIFY on the user");
    let polled = live.source.poll(&tables).await;
    let upper = std::slice::from_ref(&tables[1]);
    let first_upper = live.source.poll(upper).await;
    let upper_polled = live.source.poll(upper).await;
    live.client
        .query(
            &format!("ALTER USER {user} UNSET QUOTED_IDENTIFIERS_IGNORE_CASE"),
            &[],
        )
        .await
        .expect("restore the user default");
    assert!(
        matches!(&polled, Err(SourceError::IdentifiersIgnoreCase { user: u }) if *u == user),
        "{polled:?}"
    );
    first_upper.unwrap();
    let upper_polled = upper_polled.unwrap();
    assert!(
        matches!(
            upper_polled[0].observed,
            Observed::Present { rows: Some(2), .. }
        ),
        "{upper_polled:?}"
    );
}
