use std::time::Duration;

use superheavy_snowflake::{Cancellation, Client, Connection, Error, KeyPair, Statements};
use tokio::time::Instant;

fn client() -> Option<Client> {
    let account = std::env::var("SNOWFLAKE_ACCOUNT").ok()?;
    let env = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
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
            KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH").as_ref()).expect("key"),
        )
        .expect("client")
        .with_query_tag(env("SNOWFLAKE_QUERY_TAG")),
    )
}

fn text(rows: &[Vec<Option<String>>]) -> Vec<Vec<&str>> {
    rows.iter()
        .map(|row| row.iter().map(|v| v.as_deref().unwrap_or("NULL")).collect())
        .collect()
}

#[tokio::test]
async fn a_stopped_client_cancels_its_running_statement_and_sends_no_new_one() {
    let Some(client) = client() else {
        return;
    };
    let statements = Statements::default();
    let tracked = client.clone().tracked_by(&statements);

    let session = tracked
        .query_session(&["SELECT 1 AS A", "SELECT 'two' AS B"])
        .await
        .unwrap();
    assert_eq!(text(&session[0].rows), [["1"]]);
    assert_eq!(text(&session[1].rows), [["two"]]);
    let (rows, _) = tracked.query_handle("SELECT 42", &[]).await.unwrap();
    assert_eq!(text(&rows), [["42"]]);

    let waiting = tokio::spawn({
        let tracked = tracked.clone();
        async move { tracked.query("SELECT SYSTEM$WAIT(120)", &[]).await }
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    statements.stop();
    waiting.abort();
    let started = Instant::now();
    let cancelled = statements.cancel(started + Duration::from_secs(15)).await;
    assert!(started.elapsed() < Duration::from_secs(15));
    assert_eq!(cancelled.len(), 1, "{cancelled:?}");
    assert_eq!(cancelled[0].statement, "SELECT SYSTEM$WAIT(120)");
    assert_eq!(
        cancelled[0].outcome,
        Cancellation::Confirmed,
        "{cancelled:?}"
    );
    let handle = cancelled[0].handle.clone().unwrap();

    assert!(matches!(
        tracked.query("SELECT 1", &[]).await,
        Err(Error::Stopping)
    ));

    let ended = Instant::now() + Duration::from_secs(60);
    loop {
        let rows = client
            .query(
                "SELECT EXECUTION_STATUS, ERROR_CODE FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(RESULT_LIMIT => 1000)) WHERE QUERY_ID = ?",
                &[&handle],
            )
            .await
            .unwrap();
        let status = text(&rows);
        if status.first().is_some_and(|row| row[0] != "RUNNING") {
            assert_eq!(status, [["FAILED_WITH_ERROR", "604"]]);
            break;
        }
        assert!(Instant::now() < ended, "{handle} still runs: {status:?}");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}
