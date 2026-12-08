use std::time::Duration;

use superheavy_core::policy::TablePolicies;
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_snowflake::{Client, Connection, KeyPair, PolicyPoller, missing_policy_privileges};

const NO_WAREHOUSE: &str = "SUPERHEAVY_NO_SUCH_WAREHOUSE";
const TABLES: &str = "SUPERHEAVY_VISIBILITY_TABLES";
const POLICIES: &str = "SUPERHEAVY_VISIBILITY_POLICIES";
const DIRECT: &str = "SUPERHEAVY_VISIBILITY_DIRECT";
const INHERITED: &str = "SUPERHEAVY_VISIBILITY_INHERITED";
const APPLY: &str = "SUPERHEAVY_VISIBILITY_APPLY";
const PRIVILEGES: [&str; 8] = [
    "APPLY MASKING POLICY",
    "APPLY ROW ACCESS POLICY",
    "APPLY AGGREGATION POLICY",
    "APPLY PROJECTION POLICY",
    "APPLY JOIN POLICY",
    "APPLY PRIVACY POLICY",
    "APPLY STORAGE LIFECYCLE POLICY",
    "APPLY DATA MOVEMENT POLICY",
];
const KINDS: [(&str, &str); 8] = [
    ("MASKING", "AS (V STRING) RETURNS STRING -> V"),
    ("ROW ACCESS", "AS (V STRING) RETURNS BOOLEAN -> TRUE"),
    (
        "AGGREGATION",
        "AS () RETURNS AGGREGATION_CONSTRAINT -> NO_AGGREGATION_CONSTRAINT()",
    ),
    (
        "PROJECTION",
        "AS () RETURNS PROJECTION_CONSTRAINT -> PROJECTION_CONSTRAINT(ALLOW => TRUE)",
    ),
    (
        "JOIN",
        "AS () RETURNS JOIN_CONSTRAINT -> JOIN_CONSTRAINT(JOIN_REQUIRED => FALSE)",
    ),
    (
        "PRIVACY",
        "AS () RETURNS PRIVACY_BUDGET -> NO_PRIVACY_POLICY()",
    ),
    (
        "STORAGE LIFECYCLE",
        "AS (TS TIMESTAMP_NTZ) RETURNS BOOLEAN -> TS < DATEADD(DAY, -3650, CURRENT_TIMESTAMP())",
    ),
    ("DATA MOVEMENT", ""),
];

fn client(role: &str, database: &str) -> Client {
    let env = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    Client::new(
        Connection {
            account: env("SNOWFLAKE_ACCOUNT"),
            user: env("SNOWFLAKE_USER"),
            role: role.into(),
            warehouse: NO_WAREHOUSE.into(),
            database: database.into(),
            schema: None,
        },
        KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH").as_ref()).expect("key"),
    )
    .expect("client")
    .with_query_tag(env("SNOWFLAKE_QUERY_TAG"))
}

async fn run(admin: &Client, sql: &str) -> Result<(), String> {
    admin
        .query(sql, &[])
        .await
        .map(|_| ())
        .map_err(|e| format!("{sql}: {e}"))
}

async fn gate_opens(role: &str, table: &TableRef) -> Result<bool, String> {
    let reader = client(role, TABLES);
    let missing = missing_policy_privileges(&reader)
        .await
        .map_err(|e| e.to_string())?;
    if !missing.is_empty() {
        return Err(format!("{role} lacks {missing:?}"));
    }
    let cycle = PolicyPoller::new(reader, SourceId("live".into()), Duration::from_secs(300))
        .cycle(std::slice::from_ref(table))
        .await?;
    match &cycle.states[0].policies {
        TablePolicies::Read(_) if !cycle.used_warehouse => Ok(true),
        TablePolicies::Unknown { reason } if cycle.used_warehouse && !reason.contains("lacks") => {
            Ok(false)
        }
        other => Err(format!("{role}: unexpected state {other:?}")),
    }
}

async fn probe(admin: &Client, user: &str, table: &TableRef) -> Result<Vec<String>, String> {
    let mut setup = vec![
        format!("CREATE OR REPLACE DATABASE {TABLES}"),
        format!("CREATE SCHEMA {TABLES}.T"),
        format!("CREATE TABLE {TABLES}.T.PROBE (ID INT)"),
        format!("CREATE OR REPLACE DATABASE {POLICIES}"),
        format!("CREATE SCHEMA {POLICIES}.P"),
        format!("CREATE OR REPLACE ROLE {DIRECT}"),
        format!("CREATE OR REPLACE ROLE {INHERITED}"),
        format!("CREATE OR REPLACE ROLE {APPLY}"),
        format!("GRANT ROLE {APPLY} TO ROLE {INHERITED}"),
    ];
    for role in [DIRECT, INHERITED] {
        setup.extend([
            format!("GRANT USAGE ON DATABASE {TABLES} TO ROLE {role}"),
            format!("GRANT USAGE ON SCHEMA {TABLES}.T TO ROLE {role}"),
            format!("GRANT REFERENCES ON TABLE {TABLES}.T.PROBE TO ROLE {role}"),
            format!("GRANT ROLE {role} TO USER {user}"),
        ]);
    }
    for privilege in PRIVILEGES {
        for role in [DIRECT, APPLY] {
            setup.push(format!("GRANT {privilege} ON ACCOUNT TO ROLE {role}"));
        }
    }
    for sql in &setup {
        run(admin, sql).await?;
    }
    let mut missed = Vec::new();
    for role in [DIRECT, INHERITED] {
        if !gate_opens(role, table).await? {
            return Err(format!(
                "{role}: the account already lists a policy, so absence cannot be tested"
            ));
        }
    }
    for (kind, body) in KINDS {
        let name = format!("{POLICIES}.P.PROBE_{}", kind.replace(' ', "_"));
        run(admin, &format!("CREATE {kind} POLICY {name} {body}")).await?;
        for role in [DIRECT, INHERITED] {
            let opened = gate_opens(role, table).await;
            println!("{kind} policy, {role}: gate opens = {opened:?}");
            if opened? {
                missed.push(format!("{kind} for {role}"));
            }
        }
        run(admin, &format!("DROP {kind} POLICY {name}")).await?;
    }
    Ok(missed)
}

// Snowflake: SHOW <kind> POLICIES lists only the policies the role may see, so an empty list
// proves nothing unless the account-level APPLY privilege reveals policies in databases and
// schemas the role has no USAGE on. Run against an account with no policy of any kind, as a
// role that may create databases and roles and grant account privileges.
#[tokio::test]
async fn every_listed_policy_kind_is_visible_without_usage_on_its_schema() {
    let Ok(admin_role) = std::env::var("SNOWFLAKE_POLICY_VISIBILITY_ADMIN_ROLE") else {
        return;
    };
    let user = std::env::var("SNOWFLAKE_USER").unwrap();
    let admin = client(&admin_role, &std::env::var("SNOWFLAKE_DATABASE").unwrap());
    let table = TableRef {
        source: SourceId("live".into()),
        path: [TABLES, "T", "PROBE"].map(|p| Ident(p.into())).to_vec(),
    };
    let outcome = probe(&admin, &user, &table).await;
    println!("outcome: {outcome:?}");
    for sql in [
        format!("DROP DATABASE IF EXISTS {POLICIES}"),
        format!("DROP DATABASE IF EXISTS {TABLES}"),
        format!("DROP ROLE IF EXISTS {DIRECT}"),
        format!("DROP ROLE IF EXISTS {INHERITED}"),
        format!("DROP ROLE IF EXISTS {APPLY}"),
    ] {
        run(&admin, &sql).await.unwrap();
    }
    assert_eq!(outcome, Ok(Vec::new()));
}
