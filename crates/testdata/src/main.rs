use std::process::ExitCode;

use serde_json::json;
use superheavy_snowflake::{Client, Connection, KeyPair};
use superheavy_testdata::{SEED, Table, digest, generate, snowflake};

const USAGE: &str = "usage: superheavy-testdata <command>

  expected   print the expected digest of every generated table as JSON
  snowflake  load every generated table into Snowflake and check its digest there

snowflake reads SNOWFLAKE_ACCOUNT (organization-account identifier), SNOWFLAKE_USER,
SNOWFLAKE_PRIVATE_KEY_PATH (unencrypted PKCS#8 PEM, mode 600), SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE,
SNOWFLAKE_DATABASE and optionally SNOWFLAKE_SCHEMA (default TESTDATA) and SNOWFLAKE_QUERY_TAG
(default superheavy). It replaces the generated tables in that schema and suspends the warehouse
when it finishes.";

const ROWS_PER_BATCH: usize = 250;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["expected"] => {
            println!("{}", expected_json());
            ExitCode::SUCCESS
        }
        ["snowflake"] => match check_in_snowflake().await {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(e) => {
                eprintln!("error: {e}");
                ExitCode::FAILURE
            }
        },
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn expected_json() -> String {
    let tables: Vec<_> = generate(SEED)
        .iter()
        .map(|table| {
            let d = digest(table);
            json!({
                "name": table.name,
                "rows": d.rows,
                "sum_high": d.sum_high.to_string(),
                "sum_low": d.sum_low.to_string(),
            })
        })
        .collect();
    serde_json::to_string_pretty(&json!({ "seed": SEED, "tables": tables }))
        .expect("JSON values always serialize")
}

async fn check_in_snowflake() -> Result<bool, Box<dyn std::error::Error>> {
    let env = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
    let key = KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH")?.as_ref())?;
    let schema = std::env::var("SNOWFLAKE_SCHEMA").unwrap_or_else(|_| "TESTDATA".into());
    let warehouse = env("SNOWFLAKE_WAREHOUSE")?;
    let client = Client::new(
        Connection {
            account: env("SNOWFLAKE_ACCOUNT")?,
            user: env("SNOWFLAKE_USER")?,
            role: env("SNOWFLAKE_ROLE")?,
            warehouse: warehouse.clone(),
            database: env("SNOWFLAKE_DATABASE")?,
            schema: None,
        },
        key,
    )?
    .with_query_tag(std::env::var("SNOWFLAKE_QUERY_TAG").unwrap_or_else(|_| "superheavy".into()));
    let result = load_and_check(&client, &schema).await;
    if let Err(e) = client
        .query(&format!("ALTER WAREHOUSE {warehouse} SUSPEND"), &[])
        .await
    {
        eprintln!("warning: could not suspend {warehouse}: {e}");
    }
    result
}

async fn load_and_check(client: &Client, schema: &str) -> Result<bool, Box<dyn std::error::Error>> {
    let version = client.query("SELECT CURRENT_VERSION()", &[]).await?;
    println!(
        "Snowflake {}",
        version
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .unwrap_or_default()
    );
    client
        .query(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"), &[])
        .await?;
    println!(
        "{:<16} {:>6}  {:<52} result",
        "table", "rows", "digest (sum_high:sum_low)"
    );
    let mut all_match = true;
    for table in generate(SEED) {
        load(client, schema, &table).await?;
        let expected = digest(&table);
        let rows = client
            .query(&snowflake::digest_sql(schema, &table), &[])
            .await?;
        let actual = rows.first().and_then(|r| snowflake::parse_digest(r));
        let matches = actual == Some(expected);
        all_match &= matches;
        println!(
            "{:<16} {:>6}  {:<52} {}",
            table.name,
            expected.rows,
            format!("{}:{}", expected.sum_high, expected.sum_low),
            if matches {
                "match".to_string()
            } else {
                format!("MISMATCH: Snowflake returned {rows:?}")
            }
        );
        if !matches {
            print_differences(client, schema, &table).await?;
        }
    }
    Ok(all_match)
}

async fn print_differences(
    client: &Client,
    schema: &str,
    table: &Table,
) -> Result<(), Box<dyn std::error::Error>> {
    const PER_COLUMN: usize = 3;
    let actual = client
        .query(&snowflake::canonical_rows_sql(schema, table), &[])
        .await?;
    if actual.len() != table.rows.len() {
        println!(
            "  {} rows in Snowflake, {} generated",
            actual.len(),
            table.rows.len()
        );
    }
    for (c, column) in table.columns.iter().enumerate() {
        let differing: Vec<_> = table
            .rows
            .iter()
            .zip(&actual)
            .filter_map(|(row, got)| {
                let want = row[c].canonical_text();
                (want != got[c]).then(|| (want, got[c].clone()))
            })
            .collect();
        for (want, got) in differing.iter().take(PER_COLUMN) {
            println!("  {}: expected {want:?}, Snowflake {got:?}", column.name);
        }
        if differing.len() > PER_COLUMN {
            println!("  {}: {} more", column.name, differing.len() - PER_COLUMN);
        }
    }
    Ok(())
}

async fn load(
    client: &Client,
    schema: &str,
    table: &Table,
) -> Result<(), Box<dyn std::error::Error>> {
    client
        .query(&snowflake::create_table_sql(schema, table), &[])
        .await?;
    let insert = snowflake::insert_sql(schema, table);
    for batch in snowflake::load_batches(table, ROWS_PER_BATCH) {
        client.query(&insert, &[&batch]).await?;
    }
    Ok(())
}
