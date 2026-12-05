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
    connect_as(&std::env::var("SNOWFLAKE_ROLE").ok()?)
}

fn connect_as(role: &str) -> Option<Client> {
    let account = std::env::var("SNOWFLAKE_ACCOUNT").ok()?;
    let env = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    let key =
        KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH").as_ref()).expect("key");
    Some(
        Client::new(
            Connection {
                account,
                user: env("SNOWFLAKE_USER"),
                role: role.into(),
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
    let mut source = SnowflakeSource::new(
        connect()?,
        SourceId("live".into()),
        MemoryStore::default(),
        stage,
    );
    if let Ok(role) = std::env::var("SNOWFLAKE_POLICY_ROLE") {
        source = source.with_census_client(connect_as(&role)?);
    }
    Some(Live {
        source,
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
        self.source.round_staged().await;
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

fn record(poll: &Poll, previous: Option<&PollRecord>) -> PollRecord {
    PollRecord::new(
        poll.table.source.clone(),
        poll.requested_at,
        None,
        BTreeMap::from([(poll.table.clone(), sighting(poll))]),
        previous,
    )
}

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

/// A state holding the committed copy `staged` of `table`.
fn committed(table: &TableRef, staged: &StagedCopy) -> TableState {
    let mut state = TableState::new(table.clone(), staged.read_at);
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
            staged,
            MirrorTable {
                table: table.clone(),
                iceberg: IcebergLocation("s3://mirror/a".into()),
                snapshot: SnapshotId(1),
            },
            ObjectPath("manifest".into()),
        )
        .unwrap();
    state
}

/// A clone sibling B moved to a schema that is then dropped is listed by no check, so A
/// copies and confirms. UNDROP SCHEMA brings B back and a SWAP puts B's data in A with A's
/// created_on and token, which the polls in that check's cycle cannot see. The next check lists
/// B, and the poll after it withdraws every confirmation since the check before.
#[tokio::test]
async fn a_sibling_restored_with_its_schema_withdraws_the_confirmations_since_the_check_before() {
    let Some(live) = clones(
        "DSCHEMA",
        &[
            "CREATE TABLE {s}.A (X INT, S VARCHAR) AS SELECT 1, 'a-data'",
            "CREATE TABLE {s}.B (X INT, S VARCHAR) AS SELECT 2, 'b-data'",
        ],
    )
    .await
    else {
        return;
    };
    let other = format!("{}.{}_OTHER", live.database, live.clones);
    for sql in [
        format!("CREATE OR REPLACE SCHEMA {other}"),
        format!("ALTER TABLE {{s}}.B RENAME TO {other}.B"),
        format!("DROP SCHEMA {other}"),
    ] {
        live.run(&sql).await;
    }
    let a = live.table("A");
    let a_only = std::slice::from_ref(&a);
    live.source.check_siblings(a_only).await.unwrap();
    let staged = match live
        .source
        .full_copy(&a, &ObjectPath("dschema/a".into()))
        .await
    {
        Ok(CopyOutcome::Staged(staged)) => staged,
        other => panic!("no check lists B, so A copies: {other:?}"),
    };
    let mut state = committed(&a, &staged);
    live.source.check_siblings(a_only).await.unwrap();
    let before = live.source.poll(a_only).await.unwrap().remove(0);
    assert!(before.confirms && before.lost_since.is_none(), "{before:?}");
    state.observe(&before, None);
    let first = record(&before, None);

    live.run(&format!("UNDROP SCHEMA {other}")).await;
    live.run(&format!("ALTER TABLE {{s}}.A SWAP WITH {other}.B"))
        .await;
    let unseen = live.source.poll(a_only).await.unwrap().remove(0);
    assert!(
        unseen.confirms && sighting(&unseen).version == sighting(&before).version,
        "the swap is unseen until the next check: {unseen:?}"
    );
    state.observe(&unseen, Some(&first));
    let second = record(&unseen, Some(&first));

    live.source.check_siblings(a_only).await.unwrap();
    let after = live.source.poll(a_only).await.unwrap().remove(0);
    assert!(
        after
            .lost_since
            .is_some_and(|since| staged.read_at < since && since <= before.observed_at),
        "{after:?}"
    );
    state.observe(&after, Some(&second));
    match watermark(&state, &record(&after, Some(&second))).await {
        Watermark::Copied { equal_at, .. } => {
            assert_eq!(equal_at, BTreeSet::from([staged.read_at]))
        }
        other => panic!("{other:?}"),
    }
    assert!(state.needs_copy());
    live.run(&format!("DROP SCHEMA {other}")).await;
}

/// The same hiding place one level up: B moved to a database that is dropped and undropped.
/// Needs CREATE DATABASE on the account; without it the test reports the grant and stops.
#[tokio::test]
async fn a_sibling_restored_with_its_database_is_seen_as_appeared() {
    let Some(client) = connect() else {
        return;
    };
    let schema = std::env::var("SNOWFLAKE_SCHEMA").expect("SNOWFLAKE_SCHEMA is not set");
    let [origin, clone, other] = ["SRC", "CLONE", "OTHER"].map(|d| format!("{schema}_TWIN_{d}"));
    if let Err(e) = client
        .query(&format!("CREATE OR REPLACE DATABASE {origin}"), &[])
        .await
    {
        assert!(e.to_string().contains("CREATE DATABASE"), "{e}");
        println!("skipped: the role needs CREATE DATABASE on the account: {e}");
        return;
    }
    let live = Live {
        client,
        source: SnowflakeSource::new(
            connect().unwrap(),
            SourceId("live".into()),
            MemoryStore::default(),
            Stage {
                database: Ident(origin.clone()),
                schema: Ident("S".into()),
                name: Ident("UNUSED".into()),
                kind: StageKind::Internal,
            },
        ),
        database: clone.clone(),
        clones: "S".into(),
    };
    for sql in [
        format!("CREATE SCHEMA {origin}.S"),
        format!("CREATE TABLE {origin}.S.A (X INT)"),
        format!("CREATE TABLE {origin}.S.B (X INT)"),
        format!("CREATE OR REPLACE DATABASE {clone} CLONE {origin}"),
        format!("CREATE OR REPLACE DATABASE {other}"),
        format!("CREATE SCHEMA {other}.S"),
        format!("ALTER TABLE {clone}.S.B RENAME TO {other}.S.B"),
        format!("DROP DATABASE {other}"),
    ] {
        live.run(&sql).await;
    }
    let a = live.table("A");
    let a_only = std::slice::from_ref(&a);
    live.source.check_siblings(a_only).await.unwrap();
    let before = live.source.poll(a_only).await.unwrap().remove(0);
    assert!(before.lost_since.is_none(), "{before:?}");
    live.run(&format!("UNDROP DATABASE {other}")).await;
    live.source.check_siblings(a_only).await.unwrap();
    let after = live.source.poll(a_only).await.unwrap().remove(0);
    assert!(
        after
            .lost_since
            .is_some_and(|since| since <= before.observed_at),
        "{after:?}"
    );
    for database in [&origin, &clone, &other] {
        live.run(&format!("DROP DATABASE IF EXISTS {database}"))
            .await;
    }
}

/// The sources a census attack runs against: one whose checks list the account in the sync
/// role, and one in the policy-reader role when SNOWFLAKE_POLICY_ROLE is set.
fn census_roles() -> Vec<(String, SnowflakeSource<MemoryStore>)> {
    let database = std::env::var("SNOWFLAKE_DATABASE").unwrap();
    let schema = std::env::var("SNOWFLAKE_SCHEMA").unwrap();
    let source = || {
        SnowflakeSource::new(
            connect().unwrap(),
            SourceId("live".into()),
            MemoryStore::default(),
            Stage {
                database: Ident(database.clone()),
                schema: Ident(schema.clone()),
                name: Ident("SYNC_STAGE".into()),
                kind: StageKind::Internal,
            },
        )
    };
    let mut sources = vec![(std::env::var("SNOWFLAKE_ROLE").unwrap(), source())];
    if let Ok(role) = std::env::var("SNOWFLAKE_POLICY_ROLE") {
        let census = connect_as(&role).unwrap();
        sources.push((role, source().with_census_client(census)));
    }
    sources
}

impl Live {
    async fn rows_of(&self, table: &str) -> Vec<String> {
        let sql = format!("SELECT S FROM {{s}}.{table} ORDER BY X")
            .replace("{s}", &format!("{}.{}", self.database, self.clones));
        self.client
            .query(&sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .into_iter()
            .map(|row| row[0].clone().unwrap_or_default())
            .collect()
    }

    async fn drop_schemas(&self, schemas: &[&str]) {
        for schema in schemas {
            self.client
                .query(
                    &format!("DROP SCHEMA IF EXISTS {}.{schema}", self.database),
                    &[],
                )
                .await
                .unwrap();
        }
    }
}

/// Copies A, checks and polls A once in each census role, runs `change`, which must leave A
/// holding `now_holds` under the same created_on and change token, then polls, checks and
/// polls again. Each role must report A lost since a check before the change and withdraw
/// every confirmation after the copy's read.
async fn a_hidden_twin_swapped_in_is_lost(live: &Live, change: &[String], now_holds: &str) {
    let a = live.table("A");
    let a_only = std::slice::from_ref(&a);
    let roles = census_roles();
    for (_, source) in &roles {
        source.check_siblings(a_only).await.unwrap();
    }
    let staged = match roles[0].1.full_copy(&a, &ObjectPath("twin/a".into())).await {
        Ok(CopyOutcome::Staged(staged)) => staged,
        other => panic!("no check lists the twin, so A copies: {other:?}"),
    };
    let mut states = Vec::new();
    for (role, source) in &roles {
        source.check_siblings(a_only).await.unwrap();
        let before = source.poll(a_only).await.unwrap().remove(0);
        assert!(
            before.confirms && before.lost_since.is_none(),
            "{role}: {before:?}"
        );
        let mut state = committed(&a, &staged);
        state.observe(&before, None);
        states.push((state, record(&before, None), before));
    }
    for sql in change {
        live.run(sql).await;
    }
    assert_eq!(live.rows_of("A").await, [now_holds]);
    for ((role, source), (state, first, before)) in roles.iter().zip(&mut states) {
        let unseen = source.poll(a_only).await.unwrap().remove(0);
        state.observe(&unseen, Some(first));
        let second = record(&unseen, Some(first));
        source.check_siblings(a_only).await.unwrap();
        let after = source.poll(a_only).await.unwrap().remove(0);
        assert!(
            after
                .lost_since
                .is_some_and(|since| staged.read_at < since && since <= before.observed_at),
            "{role}: {after:?}"
        );
        state.observe(&after, Some(&second));
        match watermark(state, &record(&after, Some(&second))).await {
            Watermark::Copied { equal_at, .. } => assert_eq!(
                equal_at,
                BTreeSet::from([staged.read_at]),
                "{role}: the copy of A is claimed equal after A holds {now_holds}"
            ),
            other => panic!("{role}: {other:?}"),
        }
        assert!(state.needs_copy(), "{role}");
    }
}

/// A clone sibling B sits in a dropped schema. Within one cycle the schema is undropped, B is
/// swapped into A's place and the schema is dropped again, so both checks around the change
/// list the same siblings of A.
#[tokio::test]
async fn a_twin_undropped_swapped_in_and_dropped_again_within_one_cycle_is_lost() {
    let Some(live) = clones(
        "TWIN_CYCLE",
        &[
            "CREATE TABLE {s}.A (X INT, S VARCHAR) AS SELECT 1, 'a-data'",
            "CREATE TABLE {s}.B (X INT, S VARCHAR) AS SELECT 2, 'b-data'",
        ],
    )
    .await
    else {
        return;
    };
    let other = format!("{}.{}_OTHER", live.database, live.clones);
    for sql in [
        format!("CREATE OR REPLACE SCHEMA {other}"),
        format!("ALTER TABLE {{s}}.B RENAME TO {other}.B"),
        format!("DROP SCHEMA {other}"),
    ] {
        live.run(&sql).await;
    }
    let change = [
        format!("UNDROP SCHEMA {other}"),
        format!("ALTER TABLE {{s}}.A SWAP WITH {other}.B"),
        format!("DROP SCHEMA {other}"),
    ];
    a_hidden_twin_swapped_in_is_lost(&live, &change, "b-data").await;
    live.drop_schemas(&[&live.clones, &format!("{}_SRC", live.clones)])
        .await;
}

/// A has a written clone sibling at S1.B and an unwritten one, T, hidden as H.B in a dropped
/// schema. S1 is dropped, H undropped and renamed to S1, and T swapped into A's place, so the
/// check after lists a sibling at the same path as the check before.
#[tokio::test]
async fn a_twin_undropped_under_a_reused_schema_name_and_swapped_in_is_lost() {
    let Some(live) = clones(
        "TWIN_RENAME",
        &[
            "CREATE TABLE {s}.A (X INT, S VARCHAR) AS SELECT 1, 'a-data'",
            "CREATE TABLE {s}.B (X INT, S VARCHAR) AS SELECT 2, 'b-data'",
            "CREATE TABLE {s}.T (X INT, S VARCHAR) AS SELECT 3, 't-data'",
        ],
    )
    .await
    else {
        return;
    };
    let s1 = format!("{}.{}_S1", live.database, live.clones);
    let h = format!("{}.{}_H", live.database, live.clones);
    for sql in [
        format!("CREATE OR REPLACE SCHEMA {s1}"),
        format!("ALTER TABLE {{s}}.B RENAME TO {s1}.B"),
        format!("INSERT INTO {s1}.B VALUES (4, 'b-written')"),
        format!("CREATE OR REPLACE SCHEMA {h}"),
        format!("ALTER TABLE {{s}}.T RENAME TO {h}.B"),
        format!("DROP SCHEMA {h}"),
    ] {
        live.run(&sql).await;
    }
    let change = [
        format!("DROP SCHEMA {s1}"),
        format!("UNDROP SCHEMA {h}"),
        format!("ALTER SCHEMA {h} RENAME TO {s1}"),
        format!("ALTER TABLE {{s}}.A SWAP WITH {s1}.B"),
    ];
    a_hidden_twin_swapped_in_is_lost(&live, &change, "t-data").await;
    live.drop_schemas(&[
        &format!("{}_S1", live.clones),
        &live.clones,
        &format!("{}_SRC", live.clones),
    ])
    .await;
}
