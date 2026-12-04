use std::time::Instant;

use superheavy_core::{
    CopyOutcome, Ident, Ineligible, ObjectPath, Observed, Poll, SourceAdapter, SourceId,
    SourceVersion, TableRef,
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
    let stage = Stage {
        database: Ident(database.clone()),
        schema: Ident(schema.clone()),
        name: Ident("SYNC_STAGE".into()),
        kind: StageKind::Internal,
    };
    for sql in [
        format!("CREATE SCHEMA IF NOT EXISTS {database}.{schema}"),
        stage.create_statement(),
    ] {
        client.query(&sql, &[]).await.expect(&sql);
    }
    Some(Live {
        client,
        source: SnowflakeSource::new(
            connect()?,
            SourceId("live".into()),
            MemoryStore::default(),
            stage,
        ),
        database,
        schema,
    })
}

impl Live {
    fn source_stage(&self) -> Stage {
        Stage {
            database: Ident(self.database.clone()),
            schema: Ident(self.schema.clone()),
            name: Ident("SYNC_STAGE".into()),
            kind: StageKind::Internal,
        }
    }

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

    /// The version a poll reads, `None` for a missing table.
    async fn version(&self, name: &str) -> Option<SourceVersion> {
        match self.observed(name).await {
            Observed::Present { version, .. } => Some(version),
            Observed::Missing => None,
        }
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
            let before = live.version("POLL_T").await;
            for statement in *statements {
                live.client
                    .query(&s(statement), &[])
                    .await
                    .unwrap_or_else(|e| panic!("{label}: {e}"));
            }
            let after = live.version("POLL_T").await;
            assert!(after.is_some(), "{label}");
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

    let before = live.version("POLL_T").await;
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
    assert_eq!(live.version("POLL_T").await, before, "DROP then UNDROP");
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
    live.source.poll(&tables).await.expect("poll");
    let polls = live.source.poll(&tables).await.expect("poll");
    let observed: Vec<_> = polls.iter().map(|p| &p.observed).collect();
    assert!(matches!(
        observed[0],
        Observed::Present { rows: Some(0), .. }
    ));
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

/// Two polls right after each commit pair the commit's version with the commit's row count: the
/// row count SHOW TABLES reports does not lag the change token.
#[tokio::test]
async fn a_poll_after_each_commit_counts_the_committed_rows() {
    let Some(live) = live().await else { return };
    let name = "ROWS_AFTER_COMMIT";
    let qualified = format!("{}.{}.{name}", live.database, live.schema);
    live.client
        .query(&format!("CREATE OR REPLACE TABLE {qualified} (X INT)"), &[])
        .await
        .unwrap();
    let mut seen = Vec::new();
    for n in 1..=10u64 {
        live.client
            .query(&format!("INSERT INTO {qualified} VALUES ({n})"), &[])
            .await
            .unwrap();
        assert!(matches!(
            live.observed(name).await,
            Observed::Present { rows: None, .. }
        ));
        match live.observed(name).await {
            Observed::Present { version, rows } => {
                assert_eq!(rows, Some(n), "after insert {n}");
                assert!(!seen.contains(&version), "after insert {n}");
                seen.push(version);
            }
            Observed::Missing => panic!("{name} is missing"),
        }
    }
    live.client
        .query(&format!("DROP TABLE {qualified}"), &[])
        .await
        .unwrap();
}

/// Two adapters poll a table while one session inserts a row at a time into it, recording the
/// change token after each commit. Every count a poll reports must be the count the writer
/// recorded for the poll's token. Once the writes stop, two polls must pair the final count.
#[tokio::test]
async fn row_counts_under_steady_inserts_match_the_writer() {
    let Some(live) = live().await else { return };
    let qualified = format!("{}.{}.ROWS_UNDER_INSERTS", live.database, live.schema);
    let table = live.table("ROWS_UNDER_INSERTS");
    let token = || async {
        live.client
            .query("SELECT SYSTEM$LAST_CHANGE_COMMIT_TIME(?)", &[&qualified])
            .await
            .unwrap()[0][0]
            .clone()
            .unwrap()
    };
    live.client
        .query(&format!("CREATE OR REPLACE TABLE {qualified} (X INT)"), &[])
        .await
        .unwrap();
    let mut counts = std::collections::HashMap::from([(token().await, 0u64)]);
    let stop = std::sync::atomic::AtomicBool::new(false);
    let poller = || async {
        let source = SnowflakeSource::new(
            connect().unwrap(),
            SourceId("live".into()),
            MemoryStore::default(),
            live.source_stage(),
        );
        let mut seen = Vec::new();
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let t = Instant::now();
            let polls = source.poll(std::slice::from_ref(&table)).await.unwrap();
            let Observed::Present { version, rows } = &polls[0].observed else {
                panic!("{polls:?}")
            };
            let version = String::from_utf8(version.as_bytes().to_vec()).unwrap();
            let token = version.split('/').next().unwrap().to_owned();
            seen.push((token, *rows, t.elapsed().as_millis()));
        }
        seen
    };
    let writer = async {
        let mut pause = 0x2545_f491_4f6c_dd1d_u64;
        for n in 1..=16u64 {
            live.client
                .query(&format!("INSERT INTO {qualified} VALUES ({n})"), &[])
                .await
                .unwrap();
            assert!(counts.insert(token().await, n).is_none(), "token repeated");
            pause ^= pause << 13;
            pause ^= pause >> 7;
            pause ^= pause << 17;
            tokio::time::sleep(std::time::Duration::from_millis(pause % 4 * 150)).await;
        }
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
    };
    let (first, second, ()) = tokio::join!(poller(), poller(), writer);
    let samples: Vec<_> = first.into_iter().chain(second).collect();
    let counted = samples.iter().filter(|(_, rows, _)| rows.is_some()).count();
    let mut millis: Vec<u128> = samples.iter().map(|(_, _, ms)| *ms).collect();
    millis.sort_unstable();
    println!(
        "{} polls, {counted} with a count, p50 {} ms, max {} ms",
        samples.len(),
        millis[millis.len() / 2],
        millis[millis.len() - 1]
    );
    for (token, rows, _) in &samples {
        let written = counts.get(token).unwrap_or_else(|| panic!("token {token}"));
        assert!(
            rows.is_none_or(|r| r == *written),
            "{token}: {rows:?} {written}"
        );
    }
    let source = &live.source;
    source.poll(std::slice::from_ref(&table)).await.unwrap();
    let last = source.poll(std::slice::from_ref(&table)).await.unwrap();
    assert!(
        matches!(last[0].observed, Observed::Present { rows: Some(16), .. }),
        "{last:?}"
    );
    live.client
        .query(&format!("DROP TABLE {qualified}"), &[])
        .await
        .unwrap();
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
async fn tables_cloned_together_confirm_nothing_until_their_data_moves_apart() {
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
    let tables = [path("A"), path("B")];
    let version = |poll: &Poll| match &poll.observed {
        Observed::Present { version, .. } => version.clone(),
        other => panic!("{other:?}"),
    };
    live.source.check_siblings(&tables).await.unwrap();
    let first = live.source.poll(&tables).await.unwrap();
    let second = live.source.poll(&tables).await.unwrap();
    for (first, second) in first.iter().zip(&second) {
        assert!(!first.confirms && !second.confirms, "{first:?}");
        assert_ne!(version(first), version(second), "never the same reading");
    }
    let copy = live
        .source
        .full_copy(&tables[0], &ObjectPath("siblings/a".into()))
        .await;
    assert!(
        matches!(copy, Err(SourceError::SharedVersion(_))),
        "{copy:?}"
    );

    live.client
        .query(&s("INSERT INTO {s}.A VALUES (3, 'moved apart')"), &[])
        .await
        .unwrap();
    live.source.check_siblings(&tables).await.unwrap();
    let first = live.source.poll(&tables).await.unwrap();
    let second = live.source.poll(&tables).await.unwrap();
    for (first, second) in first.iter().zip(&second) {
        assert!(first.confirms && second.confirms, "{first:?}");
        assert_eq!(version(first), version(second));
    }
    match live
        .source
        .full_copy(&tables[0], &ObjectPath("siblings/a".into()))
        .await
    {
        Ok(CopyOutcome::Staged(staged)) => assert_eq!(staged.before, staged.after),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_column_added_during_a_poll_never_confirms_the_old_version() {
    let Some(live) = live().await else { return };
    let mut false_claims = 0;
    let mut changed_inside = 0;
    for round in 0..26u64 {
        let name = format!("POLL_ALTER_RACE_{round}");
        let qualified = format!("{}.{}.{name}", live.database, live.schema);
        live.client
            .query(&format!("CREATE OR REPLACE TABLE {qualified} (X INT)"), &[])
            .await
            .unwrap();
        let t = live.table(&name);
        live.source
            .check_siblings(std::slice::from_ref(&t))
            .await
            .unwrap();
        let Observed::Present { version: old, .. } = live.observed(&name).await else {
            panic!("{name} is missing")
        };
        let alter = async {
            tokio::time::sleep(std::time::Duration::from_millis(80 + 12 * round)).await;
            let results = live
                .client
                .query_session(&[
                    &format!("ALTER TABLE {qualified} ADD COLUMN Y INT"),
                    "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())",
                ])
                .await
                .unwrap();
            results[1].rows[0][0]
                .as_deref()
                .unwrap()
                .parse::<i64>()
                .unwrap()
        };
        let (polls, altered) = tokio::join!(live.source.poll(std::slice::from_ref(&t)), alter);
        let poll = &polls.unwrap()[0];
        let unchanged =
            matches!(&poll.observed, Observed::Present { version, .. } if *version == old);
        if unchanged && poll.observed_at.0 > altered {
            changed_inside += 1;
            if poll.confirms {
                false_claims += 1;
            }
        }
        live.client
            .query(&format!("DROP TABLE {qualified}"), &[])
            .await
            .unwrap();
    }
    println!("{changed_inside} of 26 polls read the old columns and a token after the ALTER");
    assert_eq!(
        false_claims, 0,
        "polls confirmed the old columns at an instant after a column was added"
    );
}

#[tokio::test]
async fn a_column_added_during_a_poll_of_many_schemas_is_never_equal_after_it() {
    use superheavy_core::{
        Catalog, FileCatalog, IcebergLocation, MirrorTable, PollRecord, Sighting, SnapshotId,
        TableState, Watermark,
    };
    let Some(live) = live().await else { return };
    let mut tables = vec![live.table("POLL_DDL")];
    for i in 0..6 {
        let schema = format!("{}.{}_Z{i}", live.database, live.schema);
        for sql in [
            format!("CREATE SCHEMA IF NOT EXISTS {schema}"),
            format!("CREATE TABLE IF NOT EXISTS {schema}.T (X INT)"),
        ] {
            live.client.query(&sql, &[]).await.expect(&sql);
        }
        tables.push(TableRef {
            source: SourceId("live".into()),
            path: [&live.database, &format!("{}_Z{i}", live.schema), "T"]
                .map(|p| Ident(p.to_string()))
                .to_vec(),
        });
    }
    let ddl = format!("{}.{}.POLL_DDL", live.database, live.schema);
    let t = tables[0].clone();
    let sighting = |poll: &Poll| Sighting {
        at: poll.observed_at,
        version: match &poll.observed {
            Observed::Present { version, .. } => Some(version.clone()),
            Observed::Missing => None,
        },
        confirms: poll.confirms,
    };
    for fifths in 1..=3u64 {
        live.client
            .query(
                &format!("CREATE OR REPLACE TABLE {ddl} (C0 INT) AS SELECT 1"),
                &[],
            )
            .await
            .unwrap();
        let staged = match live
            .source
            .full_copy(&t, &ObjectPath(format!("ddl/{fifths}")))
            .await
            .unwrap()
        {
            CopyOutcome::Staged(staged) => staged,
            other => panic!("{other:?}"),
        };
        assert_eq!(staged.before, staged.after);
        let mut state = TableState::new(t.clone(), staged.read_at);
        state.begin_copy(staged.before_at);
        state
            .open_copy(Sighting {
                at: staged.before_at,
                version: Some(staged.before.clone()),
                confirms: false,
            })
            .unwrap();
        state
            .commit(
                &staged,
                MirrorTable {
                    table: t.clone(),
                    iceberg: IcebergLocation("s3://mirror/ddl".into()),
                    snapshot: SnapshotId(1),
                },
                ObjectPath("manifest".into()),
            )
            .unwrap();
        live.source.check_siblings(&tables).await.unwrap();
        let started = Instant::now();
        live.source.poll(&tables).await.unwrap();
        let poll_ms = started.elapsed().as_millis() as u64;
        let alter = async {
            tokio::time::sleep(std::time::Duration::from_millis(poll_ms * fifths / 5)).await;
            let results = live
                .client
                .query_session(&[
                    &format!("ALTER TABLE {ddl} ADD COLUMN C1 INT"),
                    "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())",
                ])
                .await
                .unwrap();
            results[1].rows[0][0]
                .as_deref()
                .unwrap()
                .parse::<i64>()
                .unwrap()
        };
        let (altered, raced) = tokio::join!(alter, live.source.poll(&tables));
        let raced = raced.unwrap().remove(0);
        state.observe(&raced, None);
        let record = PollRecord::new(
            t.source.clone(),
            raced.requested_at,
            None,
            std::collections::BTreeMap::from([(t.clone(), sighting(&raced))]),
            None,
        );
        let catalog = FileCatalog::new(MemoryStore::default());
        catalog.publish_poll(&record, None).await.unwrap();
        catalog.commit(&state, None).await.unwrap();
        let Watermark::Copied { equal_at, .. } =
            catalog.reading(&t).await.unwrap().unwrap().watermark()
        else {
            panic!("the copy was committed")
        };
        println!(
            "ALTER at {fifths}/5 of the poll: observed_at - altered = {} ms, confirms {}",
            (raced.observed_at.0 - altered) / 1_000_000,
            raced.confirms
        );
        assert!(
            equal_at.iter().all(|at| at.0 <= altered),
            "the one-column mirror is equal at {equal_at:?}, after ADD COLUMN returned at {altered}"
        );
    }
    for i in 0..6 {
        let sql = format!("DROP SCHEMA {}.{}_Z{i}", live.database, live.schema);
        live.client.query(&sql, &[]).await.expect(&sql);
    }
}
