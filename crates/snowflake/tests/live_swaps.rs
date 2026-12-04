//! Live swaps and undrops between tables cloned together, which share created_on and change
//! token, around a full copy.
//!
//! Runs with the same environment as live_copy. Each test clones its own scratch schema.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use arrow_array::{Array, LargeStringArray, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use superheavy_core::{
    Catalog, CopyOutcome, FileCatalog, IcebergLocation, Ident, MirrorTable, ObjectPath,
    ObjectStore, Observed, Poll, PollRecord, Sighting, SnapshotId, SourceAdapter, SourceId,
    StagedCopy, TableRef, TableState, Watermark,
};
use superheavy_snowflake::{
    Client, Connection, CreatedOnSibling, KeyPair, SnowflakeSource, Stage, StageKind,
    created_on_siblings,
};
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
    let stage = Stage {
        database: Ident(database.clone()),
        schema: Ident(schema.clone()),
        name: Ident("SYNC_STAGE".into()),
        kind: StageKind::Internal,
    };
    let mut statements = vec![
        format!("CREATE SCHEMA IF NOT EXISTS {database}.{schema}"),
        stage.create_statement(),
        format!("CREATE OR REPLACE SCHEMA {origin}"),
    ];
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

fn sighting(poll: &Poll) -> Sighting {
    Sighting {
        at: poll.observed_at,
        version: match &poll.observed {
            Observed::Present { version, .. } => Some(version.clone()),
            Observed::Missing => None,
        },
        confirms: poll.confirms,
    }
}

/// The record of a poll that read only `poll`'s table.
fn record(poll: &Poll, previous: Option<&PollRecord>) -> PollRecord {
    PollRecord::new(
        poll.table.source.clone(),
        poll.requested_at,
        None,
        BTreeMap::from([(poll.table.clone(), sighting(poll))]),
        previous,
    )
}

/// The watermark a reader of the catalog sees for `state` under `latest`.
async fn watermark(state: &TableState, latest: &PollRecord) -> Watermark {
    let catalog = FileCatalog::new(MemoryStore::default());
    catalog.publish_poll(latest, None).await.unwrap();
    catalog.commit(state, None).await.unwrap();
    catalog
        .reading(&state.table)
        .await
        .unwrap()
        .unwrap()
        .watermark()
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

/// The census the plan reads lists, for a table, the other tables with its created_on: its live
/// clone sibling, and the sibling again once it is dropped, but not the table it was cloned from.
/// Neither clone is written, so their change tokens match and the sibling stops every copy.
#[tokio::test]
async fn the_census_lists_a_clone_sibling_live_and_dropped() {
    let Some(live) = clones(
        "PLAN",
        &[
            "CREATE TABLE {s}.A (X INT) AS SELECT 1",
            "CREATE TABLE {s}.B (X INT) AS SELECT 2",
        ],
    )
    .await
    else {
        return;
    };
    let a = live.table("A");
    let origin = TableRef {
        source: a.source.clone(),
        path: [&live.database, &format!("{}_SRC", live.clones), "A"]
            .map(|p| Ident(p.to_string()))
            .to_vec(),
    };
    let tables = BTreeSet::from([a.clone(), origin.clone()]);
    let sibling = |dropped| CreatedOnSibling {
        table: live.table("B"),
        dropped,
        refuses_every_copy: true,
    };
    let census = created_on_siblings(&live.client, &tables).await.unwrap();
    assert_eq!(census.get(&a), Some(&vec![sibling(false)]), "{census:?}");
    assert!(!census.contains_key(&origin), "{census:?}");
    live.run("DROP TABLE {s}.B").await;
    let census = created_on_siblings(&live.client, &tables).await.unwrap();
    assert_eq!(census.get(&a), Some(&vec![sibling(true)]), "{census:?}");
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
    live.source
        .check_siblings(std::slice::from_ref(&a))
        .await
        .unwrap();
    let after = live.source.poll(std::slice::from_ref(&a)).await.unwrap();
    assert!(
        matches!(after[0].observed, Observed::Present { .. }),
        "{after:?}"
    );
    state.observe(&after[0], None);
    match watermark(&state, &record(&after[0], None)).await {
        Watermark::Copied { equal_at, .. } => assert!(
            !equal_at.contains(&after[0].observed_at),
            "a mirror of A's data is confirmed while A holds B's"
        ),
        other => panic!("{other:?}"),
    }
}

/// After a copy of A, A becomes another object with A's created_on: by a SWAP with its clone
/// sibling B, or by dropping A and restoring a dropped B in its place. Polls in the cycle of a
/// sibling check before and after that change either see different versions or confirm
/// nothing, and the core claims exactly what the polls confirm.
#[tokio::test]
async fn clone_sibling_routes_after_the_census() {
    let tables = [
        "CREATE TABLE {s}.A (X INT, S VARCHAR) AS SELECT 1, 'a-data'",
        "CREATE TABLE {s}.B (X INT, S VARCHAR) AS SELECT 2, 'b-data'",
    ];
    let Some(_) = connect() else { return };
    for (route, drop_b, change) in [
        (
            "plain swap",
            false,
            &["ALTER TABLE {s}.A SWAP WITH {s}.B"][..],
        ),
        (
            "dropped sibling restored in place",
            true,
            &[
                "DROP TABLE {s}.A",
                "UNDROP TABLE {s}.B",
                "ALTER TABLE {s}.B RENAME TO {s}.A",
            ][..],
        ),
    ] {
        let live = clones("ROUTES", &tables).await.unwrap();
        if drop_b {
            live.run("DROP TABLE {s}.B").await;
        }
        let a = live.table("A");
        let copy = live
            .source
            .full_copy(&a, &ObjectPath(format!("routes/{drop_b}")))
            .await;
        assert!(
            !matches!(&copy, Ok(CopyOutcome::Staged(s)) if s.before == s.after),
            "{route}: a copy came back known while a clone sibling shares its version"
        );
        live.source
            .check_siblings(std::slice::from_ref(&a))
            .await
            .unwrap();
        let pre = live
            .source
            .poll(std::slice::from_ref(&a))
            .await
            .unwrap()
            .remove(0);
        for sql in change {
            live.run(sql).await;
        }
        live.source
            .check_siblings(std::slice::from_ref(&a))
            .await
            .unwrap();
        let post = live
            .source
            .poll(std::slice::from_ref(&a))
            .await
            .unwrap()
            .remove(0);
        assert!(
            !(pre.confirms || post.confirms) || sighting(&pre).version != sighting(&post).version,
            "{route}: the version survived the change of object"
        );
        let first = record(&pre, None);
        let second = record(&post, Some(&first));
        assert_eq!(
            first.confirmed(&a),
            pre.confirms.then_some(pre.observed_at),
            "{route}"
        );
        assert_eq!(
            second.confirmed(&a),
            post.confirms
                .then_some(post.observed_at)
                .or(first.confirmed(&a)),
            "{route}"
        );
    }
}
