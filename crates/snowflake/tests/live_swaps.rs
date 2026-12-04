//! Live swaps and undrops between tables cloned together, which share created_on and change
//! token, around a full copy.
//!
//! Runs with the same environment as live_copy. Each test clones its own scratch schema.

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::{Array, LargeStringArray, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use superheavy_core::{
    CopyOutcome, IcebergLocation, Ident, MirrorTable, ObjectPath, ObjectStore, Observed,
    PollRecord, SnapshotId, SourceAdapter, SourceId, StagedCopy, TableRef, TableState, Watermark,
};
use superheavy_snowflake::{Client, Connection, KeyPair, SnowflakeSource, Stage, StageKind};
use superheavy_store::MemoryStore;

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

struct Live {
    client: Client,
    source: SnowflakeSource<MemoryStore>,
    database: String,
    clones: String,
}

/// Clones a schema holding A and B, set up by `tables`, so A and B share created_on.
async fn clones(suffix: &str, tables: &[&str]) -> Option<Live> {
    let client = connect()?;
    let database = std::env::var("SNOWFLAKE_DATABASE").unwrap();
    let schema = std::env::var("SNOWFLAKE_SCHEMA").expect("SNOWFLAKE_SCHEMA is not set");
    let origin = format!("{database}.{schema}_{suffix}_SRC");
    let clones = format!("{schema}_{suffix}");
    let mut statements = vec![format!("CREATE OR REPLACE SCHEMA {origin}")];
    statements.extend(tables.iter().map(|t| t.replace("{s}", &origin)));
    statements.push(format!(
        "CREATE OR REPLACE SCHEMA {database}.{clones} CLONE {origin}"
    ));
    for sql in statements {
        client
            .query(&sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let stage = Stage {
        database: Ident(database.clone()),
        schema: Ident(schema),
        name: Ident("SYNC_STAGE".into()),
        kind: StageKind::Internal,
    };
    Some(Live {
        source: SnowflakeSource::new(
            connect()?,
            SourceId("live".into()),
            MemoryStore::default(),
            stage,
        ),
        client,
        database,
        clones,
    })
}

impl Live {
    fn table(&self, name: &str) -> TableRef {
        TableRef {
            source: SourceId("live".into()),
            path: [self.database.as_str(), &self.clones, name]
                .map(|p| Ident(p.to_string()))
                .to_vec(),
        }
    }

    async fn run(&self, sql: &str) {
        let sql = sql.replace("{s}", &format!("{}.{}", self.database, self.clones));
        self.client
            .query(&sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn now(&self) -> i64 {
        self.client
            .query(
                "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())",
                &[],
            )
            .await
            .unwrap()[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap()
    }

    async fn texts(&self, staged: &StagedCopy) -> Vec<String> {
        let mut texts = Vec::new();
        for file in &staged.files {
            let bytes = self.source.store().get(file).await.unwrap().bytes;
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap();
            for batch in reader {
                for column in batch.unwrap().columns() {
                    let any = column.as_any();
                    for row in 0..column.len() {
                        if let Some(s) = any.downcast_ref::<StringArray>() {
                            texts.push(s.value(row).to_string());
                        }
                        if let Some(s) = any.downcast_ref::<LargeStringArray>() {
                            texts.push(s.value(row).to_string());
                        }
                    }
                }
            }
        }
        texts
    }
}

fn refused(error: &dyn std::error::Error) -> bool {
    let text = error.to_string();
    text.contains("changed during the copy") || text.contains("shares its created_on")
}

/// A SWAP of A with its clone sibling B while A is copied makes `A AT(t0)` read B's past, and
/// the two share created_on and token, so the reads around the copy cannot tell them apart.
#[tokio::test]
async fn a_swap_with_a_clone_sibling_during_a_copy_never_stages_or_judges_the_sibling() {
    let tables = [
        "CREATE TABLE {s}.A (ID INT, S VARCHAR, TS TIMESTAMP_NTZ(9)) AS \
         SELECT 1, 'a-data', '2026-01-01 00:00:00.000001'::TIMESTAMP_NTZ(9)",
        "CREATE TABLE {s}.B (ID INT, S VARCHAR, TS TIMESTAMP_NTZ(9)) AS \
         SELECT 2, 'b-data', '2026-01-01 00:00:00.000001'::TIMESTAMP_NTZ(9)",
        "CREATE TABLE {s}.C (ID INT, S VARCHAR, TS TIMESTAMP_NTZ(9)) AS \
         SELECT 3, 'c-data', '2026-01-01 00:00:00.000000001'::TIMESTAMP_NTZ(9)",
    ];
    let Some(_) = connect() else { return };
    let mut refusals = 0;
    for (round, sibling) in [(0, "B"), (1, "B"), (2, "B"), (3, "C"), (4, "C"), (5, "C")] {
        let live = clones("SWAP", &tables).await.unwrap();
        let a = live.table("A");
        let delay = Duration::from_millis(400 * (round % 3 + 1));
        let swap = async {
            tokio::time::sleep(delay).await;
            live.run(&format!("ALTER TABLE {{s}}.A SWAP WITH {{s}}.{sibling}"))
                .await;
        };
        let staging = ObjectPath(format!("swaps/{round}"));
        let (outcome, ()) = tokio::join!(live.source.full_copy(&a, &staging), swap);
        match outcome {
            Ok(CopyOutcome::Staged(staged)) => {
                let texts = live.texts(&staged).await;
                assert!(
                    texts == ["a-data"],
                    "round {round}: a copy of A staged {texts:?} after a swap with {sibling}"
                );
            }
            Ok(other) => panic!("round {round}: A is eligible, the copy returned {other:?}"),
            Err(e) => {
                assert!(refused(&e), "round {round}: {e}");
                refusals += 1;
            }
        }
    }
    println!("{refusals} of 6 copies refused");
}

/// Clones whose data moved apart after the clone keep a shared created_on but not a shared
/// token, so the checks around a copy find no collision, yet a SWAP after the copy's read still
/// moves B's past under `A AT(read_at)`.
#[tokio::test]
async fn a_swap_with_a_written_clone_sibling_during_a_copy_never_stages_the_sibling() {
    let Some(live) = clones(
        "SWAP_WRITTEN",
        &[
            "CREATE TABLE {s}.A (ID INT, S VARCHAR, TS TIMESTAMP_NTZ(9)) AS \
             SELECT 1, 'a-data', '2026-01-01 00:00:00.000001'::TIMESTAMP_NTZ(9)",
            "CREATE TABLE {s}.B (ID INT, S VARCHAR, TS TIMESTAMP_NTZ(9)) AS \
             SELECT 2, 'b-data', '2026-01-01 00:00:00.000001'::TIMESTAMP_NTZ(9)",
        ],
    )
    .await
    else {
        return;
    };
    live.run("UPDATE {s}.B SET S = 'b-written'").await;
    let a = live.table("A");
    let mut after_read = 0;
    for round in 0..12u64 {
        let swap = async {
            tokio::time::sleep(Duration::from_millis(2_000 + 250 * round)).await;
            let from = live.now().await;
            live.run("ALTER TABLE {s}.A SWAP WITH {s}.B").await;
            (from, live.now().await)
        };
        let staging = ObjectPath(format!("swaps-written/{round}"));
        let (outcome, (from, to)) = tokio::join!(live.source.full_copy(&a, &staging), swap);
        live.run("ALTER TABLE {s}.A SWAP WITH {s}.B").await;
        match outcome {
            Ok(CopyOutcome::Staged(staged)) => {
                let texts = live.texts(&staged).await;
                let read_at = staged.read_at.0;
                if from > read_at {
                    after_read += 1;
                    assert!(
                        texts == ["a-data"],
                        "round {round}: A held a-data at the copy's read, the copy staged {texts:?}"
                    );
                } else if to < read_at {
                    assert!(texts == ["b-written"], "round {round}: {texts:?}");
                }
            }
            Ok(other) => panic!("round {round}: A is eligible, the copy returned {other:?}"),
            Err(e) => assert!(refused(&e), "round {round}: {e}"),
        }
    }
    println!("{after_read} of 12 copies staged with the swap after their read");
}

/// A clone sibling dropped while A is copied, then undropped and renamed into A's place after A
/// is dropped, carries A's created_on and token.
#[tokio::test]
async fn a_dropped_clone_sibling_restored_in_place_never_confirms_the_copy() {
    let Some(live) = clones(
        "UNDROP",
        &[
            "CREATE TABLE {s}.A (X INT, S VARCHAR) AS SELECT 1, 'a-data'",
            "CREATE TABLE {s}.B (X INT, S VARCHAR) AS SELECT 2, 'b-data'",
        ],
    )
    .await
    else {
        return;
    };
    live.run("DROP TABLE {s}.B").await;
    let a = live.table("A");
    let staged = match live
        .source
        .full_copy(&a, &ObjectPath("undrop/a".into()))
        .await
    {
        Ok(CopyOutcome::Staged(staged)) => staged,
        Ok(other) => panic!("{other:?}"),
        Err(e) => {
            assert!(refused(&e), "{e}");
            return;
        }
    };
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
    for sql in [
        "DROP TABLE {s}.A",
        "UNDROP TABLE {s}.B",
        "ALTER TABLE {s}.B RENAME TO {s}.A",
    ] {
        live.run(sql).await;
    }
    let after = live.source.poll(std::slice::from_ref(&a)).await.unwrap();
    let Observed::Present { version, .. } = &after[0].observed else {
        panic!("{after:?}")
    };
    state.observe(&after[0], None);
    let record = PollRecord {
        source: SourceId("live".into()),
        requested_at: after[0].requested_at,
        tables: BTreeMap::from([(a.clone(), Some(version.clone()))]),
    };
    match state.watermark(Some(&record)) {
        Watermark::Copied { equal_at, .. } => assert!(
            !equal_at.contains(&after[0].requested_at),
            "a mirror of A's data is confirmed while A holds B's"
        ),
        other => panic!("{other:?}"),
    }
}
