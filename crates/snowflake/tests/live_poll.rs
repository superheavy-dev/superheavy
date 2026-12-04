//! Live change detection against Snowflake.
//!
//! Runs only when SNOWFLAKE_ACCOUNT is set, with SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH,
//! SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA (a scratch schema the
//! tests create and fill) and SNOWFLAKE_QUERY_TAG. SUPERHEAVY_POLL_BENCH also times polls of 1,
//! 10 and 100 tables.

use std::time::Instant;

use std::collections::BTreeMap;

use superheavy_core::{
    CopyOutcome, IcebergLocation, Ident, Ineligible, MirrorTable, ObjectPath, Observed, Poll,
    PollRecord, SnapshotId, SourceAdapter, SourceId, TableRef, TableState, Watermark,
};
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

    async fn observed(&self, name: &str) -> Observed {
        let polls = self.source.poll(&[self.table(name)]).await.expect("poll");
        assert_eq!(polls.len(), 1);
        polls.into_iter().next().unwrap().observed
    }

    async fn created_on(&self, name: &str) -> String {
        let rows = self
            .client
            .query_rows(
                &format!(
                    "SHOW TABLES LIKE '{name}' IN SCHEMA {}.{}",
                    self.database, self.schema
                ),
                &[],
            )
            .await
            .expect("show tables");
        let created_on = rows.columns.iter().position(|c| c == "created_on").unwrap();
        rows.rows[0][created_on].clone().unwrap()
    }
}

#[tokio::test]
async fn version_tracks_data_identity_and_shape_but_not_metadata() {
    let Some(live) = live().await else { return };
    let s = |sql: &str| sql.replace("{s}", &format!("{}.{}", live.database, live.schema));
    let changes: &[(&str, &[&str])] = &[
        ("INSERT", &["INSERT INTO {s}.POLL_T VALUES (1, 'a')"]),
        ("0-row DELETE", &["DELETE FROM {s}.POLL_T WHERE X < 0"]),
        ("TRUNCATE", &["TRUNCATE TABLE {s}.POLL_T"]),
        ("INSERT again", &["INSERT INTO {s}.POLL_T VALUES (2, 'b')"]),
        (
            "CREATE OR REPLACE with the same data",
            &["CREATE OR REPLACE TABLE {s}.POLL_T AS SELECT * FROM {s}.POLL_T"],
        ),
        ("ADD COLUMN", &["ALTER TABLE {s}.POLL_T ADD COLUMN Z INT"]),
        ("DROP COLUMN", &["ALTER TABLE {s}.POLL_T DROP COLUMN Z"]),
        (
            "change tracking on",
            &["ALTER TABLE {s}.POLL_T SET CHANGE_TRACKING = TRUE"],
        ),
        (
            "change tracking off",
            &["ALTER TABLE {s}.POLL_T SET CHANGE_TRACKING = FALSE"],
        ),
    ];
    let unchanged: &[(&str, &[&str])] = &[
        ("COMMENT", &["COMMENT ON TABLE {s}.POLL_T IS 'polled'"]),
        (
            "GRANT",
            &["GRANT SELECT ON TABLE {s}.POLL_T TO ROLE SUPERHEAVY_PROBE_SEL"],
        ),
        (
            "retention change",
            &["ALTER TABLE {s}.POLL_T SET DATA_RETENTION_TIME_IN_DAYS = 0"],
        ),
        (
            "retention change back",
            &["ALTER TABLE {s}.POLL_T SET DATA_RETENTION_TIME_IN_DAYS = 1"],
        ),
    ];
    live.client
        .query(
            &s("CREATE OR REPLACE TABLE {s}.POLL_T (X INT, S VARCHAR)"),
            &[],
        )
        .await
        .unwrap();
    for (expect_change, cases) in [(true, changes), (false, unchanged)] {
        for (label, statements) in cases {
            let before = live.observed("POLL_T").await;
            for statement in *statements {
                live.client
                    .query(&s(statement), &[])
                    .await
                    .unwrap_or_else(|e| panic!("{label}: {e}"));
            }
            let after = live.observed("POLL_T").await;
            assert!(
                matches!(after, Observed::Present { .. }),
                "{label}: {after:?}"
            );
            assert_eq!(before != after, expect_change, "{label}");
            println!("{label}: changed={}", before != after);
        }
    }
    let collation = live
        .client
        .query(
            &s("ALTER TABLE {s}.POLL_T ALTER COLUMN S SET DATA TYPE VARCHAR COLLATE 'en-ci'"),
            &[],
        )
        .await;
    println!(
        "ALTER COLUMN collation: {:?}",
        collation.as_ref().map(|_| ())
    );
    if collation.is_ok() {
        assert!(matches!(
            live.source
                .full_copy(&live.table("POLL_T"), &ObjectPath("unused".into()))
                .await,
            Ok(CopyOutcome::Ineligible { .. })
        ));
    }

    let before = live.observed("POLL_T").await;
    let created_on = live.created_on("POLL_T").await;
    live.client
        .query(&s("DROP TABLE {s}.POLL_T"), &[])
        .await
        .unwrap();
    assert_eq!(live.observed("POLL_T").await, Observed::Missing);
    live.client
        .query(&s("UNDROP TABLE {s}.POLL_T"), &[])
        .await
        .unwrap();
    let undropped = live.created_on("POLL_T").await;
    println!("created_on before DROP {created_on}, after UNDROP {undropped}");
    assert_eq!(live.observed("POLL_T").await, before, "DROP then UNDROP");
}

#[tokio::test]
async fn swap_changes_both_names() {
    let Some(live) = live().await else { return };
    let s = |sql: &str| sql.replace("{s}", &format!("{}.{}", live.database, live.schema));
    for sql in [
        "CREATE OR REPLACE TABLE {s}.POLL_A (X INT)",
        "CREATE OR REPLACE TABLE {s}.POLL_B (X INT)",
    ] {
        live.client.query(&s(sql), &[]).await.unwrap();
    }
    let tables = [live.table("POLL_A"), live.table("POLL_B")];
    let before = live.source.poll(&tables).await.unwrap();
    live.client
        .query(&s("ALTER TABLE {s}.POLL_A SWAP WITH {s}.POLL_B"), &[])
        .await
        .unwrap();
    let after = live.source.poll(&tables).await.unwrap();
    assert_ne!(before[0].observed, after[0].observed);
    assert_ne!(before[1].observed, after[1].observed);
    assert_eq!(
        before[0].observed, after[1].observed,
        "SWAP exchanges the versions"
    );
}

#[tokio::test]
async fn reports_missing_tables_views_and_schemas() {
    let Some(live) = live().await else { return };
    let s = |sql: &str| sql.replace("{s}", &format!("{}.{}", live.database, live.schema));
    for sql in [
        "CREATE OR REPLACE TABLE {s}.\"poll mixed\"\"Case\" (X INT)",
        "CREATE OR REPLACE VIEW {s}.POLL_VIEW AS SELECT 1 AS X",
        "CREATE OR REPLACE TABLE {s}.POLL_COLLATED (S VARCHAR COLLATE 'en-ci')",
        "CREATE OR REPLACE TABLE {s}.POLL_CASE (\"a\" INT, \"A\" INT)",
        "DROP TABLE IF EXISTS {s}.POLL_GONE",
    ] {
        live.client.query(&s(sql), &[]).await.unwrap();
    }
    let elsewhere = |database: &str, schema: &str| TableRef {
        source: SourceId("live".into()),
        path: [database, schema, "T"].map(|p| Ident(p.into())).to_vec(),
    };
    let tables = [
        live.table("poll mixed\"Case"),
        live.table("POLL_VIEW"),
        live.table("POLL_GONE"),
        live.table("poll mixed\"Case"),
        live.table("POLL_MIXED\"CASE"),
        elsewhere(&live.database, "NO_SUCH_SCHEMA_FOR_POLL"),
        elsewhere("NO_SUCH_DATABASE_FOR_POLL", "S"),
    ];
    let polls = live.source.poll(&tables).await.expect("poll");
    let observed: Vec<_> = polls.iter().map(|p| &p.observed).collect();
    assert!(matches!(observed[0], Observed::Present { rows: 0, .. }));
    assert_eq!(observed[0], observed[3]);
    for missing in [1, 2, 4, 5, 6] {
        assert_eq!(
            *observed[missing],
            Observed::Missing,
            "{:?}",
            tables[missing]
        );
    }
    assert!(polls.iter().zip(&tables).all(|(p, t)| p.table == *t));
    assert!(
        polls
            .windows(2)
            .all(|w| w[0].requested_at == w[1].requested_at)
    );

    let unused = ObjectPath("unused".into());
    assert!(matches!(
        live.source.full_copy(&live.table("POLL_VIEW"), &unused).await,
        Err(SourceError::NotATable { kind, .. }) if kind == "VIEW"
    ));
    let collated = live.table("POLL_COLLATED");
    let polled = live
        .source
        .poll(std::slice::from_ref(&collated))
        .await
        .unwrap();
    let Observed::Present {
        version: polled, ..
    } = &polled[0].observed
    else {
        panic!("{polled:?}")
    };
    assert_eq!(
        live.source.full_copy(&collated, &unused).await.unwrap(),
        CopyOutcome::Ineligible {
            version: polled.clone(),
            reasons: vec![Ineligible::Collation {
                column: Ident("S".into()),
                collation: "en-ci".into(),
            }],
        }
    );
    let case = live.table("POLL_CASE");
    let polled = live.source.poll(std::slice::from_ref(&case)).await.unwrap();
    let Observed::Present {
        version: polled, ..
    } = &polled[0].observed
    else {
        panic!("{polled:?}")
    };
    assert_eq!(
        live.source.full_copy(&case, &unused).await.unwrap(),
        CopyOutcome::Ineligible {
            version: polled.clone(),
            reasons: vec![Ineligible::CaseCollision {
                columns: vec![Ident("a".into()), Ident("A".into())],
            }],
        }
    );
    assert!(
        live.source
            .full_copy(&live.table("POLL_GONE"), &unused)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn poll_cost_and_latency() {
    if std::env::var_os("SUPERHEAVY_POLL_BENCH").is_none() {
        return;
    }
    let Some(live) = live().await else { return };
    let names: Vec<String> = (0..100).map(|i| format!("POLL_BENCH_{i:03}")).collect();
    for name in &names {
        live.client
            .query(
                &format!(
                    "CREATE TABLE IF NOT EXISTS {}.{}.{name} (X INT, S VARCHAR, T TIMESTAMP_TZ)",
                    live.database, live.schema
                ),
                &[],
            )
            .await
            .unwrap();
    }
    let warehouse = std::env::var("SNOWFLAKE_WAREHOUSE").unwrap();
    let state = || async {
        let rows = live
            .client
            .query_rows(&format!("SHOW WAREHOUSES LIKE '{warehouse}'"), &[])
            .await
            .unwrap();
        let state = rows.columns.iter().position(|c| c == "state").unwrap();
        rows.rows[0][state].clone().unwrap()
    };
    println!("warehouse before: {}", state().await);
    for count in [1, 10, 100] {
        let tables: Vec<TableRef> = names[..count].iter().map(|n| live.table(n)).collect();
        let mut millis = Vec::new();
        let start = live
            .client
            .query("SELECT CURRENT_TIMESTAMP()::VARCHAR", &[])
            .await
            .unwrap();
        for _ in 0..10 {
            let t = Instant::now();
            let polls = live.source.poll(&tables).await.unwrap();
            millis.push(t.elapsed().as_millis());
            assert!(
                polls
                    .iter()
                    .all(|p| matches!(p.observed, Observed::Present { .. }))
            );
        }
        let end = live
            .client
            .query("SELECT CURRENT_TIMESTAMP()::VARCHAR", &[])
            .await
            .unwrap();
        millis.sort_unstable();
        println!(
            "{count} tables: p50 {} ms, max {} ms, from {:?} to {:?}",
            millis[millis.len() / 2],
            millis[millis.len() - 1],
            start[0][0],
            end[0][0]
        );
    }
    println!("warehouse after: {}", state().await);
}

#[tokio::test]
async fn tables_cloned_together_never_confirm_a_copy_until_their_data_moves_apart() {
    let Some(live) = live().await else { return };
    let source_schema = format!("{}.{}_SIBLINGS_SRC", live.database, live.schema);
    let clones = format!("{}_SIBLINGS", live.schema);
    let s = |sql: &str| {
        sql.replace("{src}", &source_schema)
            .replace("{s}", &format!("{}.{clones}", live.database))
    };
    for sql in [
        "CREATE OR REPLACE SCHEMA {src}",
        "CREATE TABLE {src}.A (X INT, S VARCHAR) AS SELECT 1, 'a-data'",
        "CREATE TABLE {src}.B (X INT, S VARCHAR) AS SELECT 2, 'b-data'",
        "CREATE OR REPLACE SCHEMA {s} CLONE {src}",
    ] {
        live.client.query(&s(sql), &[]).await.unwrap();
    }
    let path = |name: &str| TableRef {
        source: SourceId("live".into()),
        path: [&live.database, &clones, name]
            .map(|p| Ident(p.to_string()))
            .to_vec(),
    };
    let (a, b) = (path("A"), path("B"));
    let version = |poll: &Poll| match &poll.observed {
        Observed::Present { version, .. } => version.clone(),
        other => panic!("{other:?}"),
    };
    let first = live.source.poll(&[a.clone(), b.clone()]).await.unwrap();
    let second = live.source.poll(&[a.clone(), b.clone()]).await.unwrap();
    assert_ne!(
        version(&first[0]),
        version(&second[0]),
        "A is never the same reading"
    );
    assert_ne!(
        version(&first[1]),
        version(&second[1]),
        "B is never the same reading"
    );

    let staged = match live
        .source
        .full_copy(&a, &ObjectPath("siblings/a".into()))
        .await
        .unwrap()
    {
        CopyOutcome::Staged(staged) => staged,
        other => panic!("{other:?}"),
    };
    assert_ne!(staged.before, staged.after);
    let mut state = TableState::new(a.clone(), staged.read_at);
    state.begin_copy(Some(staged.before.clone()));
    state
        .commit(
            &staged,
            MirrorTable {
                table: a.clone(),
                iceberg: IcebergLocation("s3://mirror/a".into()),
                snapshot: SnapshotId(1),
            },
            ObjectPath("manifest".into()),
        )
        .unwrap();

    live.client
        .query(&s("ALTER TABLE {s}.A SWAP WITH {s}.B"), &[])
        .await
        .unwrap();
    let after = live.source.poll(std::slice::from_ref(&a)).await.unwrap();
    state.observe(&after[0], None);
    let record = PollRecord {
        source: SourceId("live".into()),
        requested_at: after[0].requested_at,
        tables: BTreeMap::from([(a.clone(), Some(version(&after[0])))]),
    };
    match state.watermark(Some(&record)) {
        Watermark::Copied { equal_at, .. } => assert!(
            !equal_at.contains(&after[0].requested_at),
            "a mirror of A's old data is confirmed after A was swapped with B"
        ),
        other => panic!("{other:?}"),
    }

    live.client
        .query(&s("INSERT INTO {s}.A VALUES (3, 'moved apart')"), &[])
        .await
        .unwrap();
    let first = live.source.poll(&[a.clone(), b.clone()]).await.unwrap();
    let second = live.source.poll(&[a.clone(), b.clone()]).await.unwrap();
    assert_eq!(
        version(&first[0]),
        version(&second[0]),
        "A after its own write"
    );
    assert_eq!(
        version(&first[1]),
        version(&second[1]),
        "B once A moved apart"
    );
}
