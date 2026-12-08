use std::time::Duration;

use superheavy_core::policy::TablePolicies;
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_snowflake::{
    Client, Connection, Error, KeyPair, PolicyPoller, missing_policy_privileges,
};

const NO_WAREHOUSE: &str = "SUPERHEAVY_NO_SUCH_WAREHOUSE";

fn client(role: &str, warehouse: &str) -> Client {
    let env = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    Client::new(
        Connection {
            account: env("SNOWFLAKE_ACCOUNT"),
            user: env("SNOWFLAKE_USER"),
            role: role.into(),
            warehouse: warehouse.into(),
            database: env("SNOWFLAKE_DATABASE"),
            schema: None,
        },
        KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH").as_ref()).expect("key"),
    )
    .expect("client")
    .with_query_tag(env("SNOWFLAKE_QUERY_TAG"))
}

#[tokio::test]
async fn the_policy_privilege_check_runs_without_a_warehouse() {
    if std::env::var("SNOWFLAKE_ACCOUNT").is_err() {
        return;
    }
    let role = std::env::var("SNOWFLAKE_ROLE").unwrap();
    let policy_role = std::env::var("SNOWFLAKE_POLICY_ROLE").unwrap_or_else(|_| role.clone());
    let database = std::env::var("SNOWFLAKE_DATABASE").unwrap();
    let schema = std::env::var("SNOWFLAKE_SCHEMA").expect("SNOWFLAKE_SCHEMA is not set");
    let owner = client(&role, NO_WAREHOUSE);
    for sql in [
        format!("CREATE SCHEMA IF NOT EXISTS {database}.{schema}"),
        format!("CREATE OR REPLACE TABLE {database}.{schema}.POLICY_PROBE (ID INT)"),
        format!("GRANT USAGE ON SCHEMA {database}.{schema} TO ROLE {policy_role}"),
        format!("GRANT REFERENCES ON TABLE {database}.{schema}.POLICY_PROBE TO ROLE {policy_role}"),
    ] {
        owner.query(&sql, &[]).await.expect(&sql);
    }
    let reader = client(&policy_role, NO_WAREHOUSE);

    assert_eq!(
        missing_policy_privileges(&reader)
            .await
            .map_err(|e| e.to_string()),
        Ok(Vec::new())
    );

    let table = TableRef {
        source: SourceId("live".into()),
        path: [database.as_str(), schema.as_str(), "POLICY_PROBE"]
            .map(|p| Ident(p.into()))
            .to_vec(),
    };
    let states = PolicyPoller::new(reader, SourceId("live".into()), Duration::from_secs(300))
        .cycle(std::slice::from_ref(&table))
        .await
        .unwrap()
        .states;
    println!("cycle without a warehouse: {:?}", states[0].policies);
    assert!(matches!(states[0].policies, TablePolicies::Unknown { .. }));

    owner
        .query(&format!("DROP SCHEMA {database}.{schema}"), &[])
        .await
        .unwrap();
}

#[tokio::test]
async fn suspending_a_suspended_warehouse_is_refused_with_a_statement_error() {
    let Ok(warehouse) = std::env::var("SNOWFLAKE_SUSPENDED_WAREHOUSE") else {
        return;
    };
    let owner = client(&std::env::var("SNOWFLAKE_ROLE").unwrap(), &warehouse);
    let shown = owner
        .query_rows(&format!("SHOW WAREHOUSES LIKE '{warehouse}'"), &[])
        .await
        .unwrap();
    let state = shown.columns.iter().position(|c| c == "state").unwrap();
    let auto_resume = shown
        .columns
        .iter()
        .position(|c| c == "auto_resume")
        .unwrap();
    assert!(["true", "false"].contains(&shown.rows[0][auto_resume].as_deref().unwrap()));
    if shown.rows[0][state].as_deref() != Some("SUSPENDED") {
        return;
    }
    let again = owner
        .query(&format!("ALTER WAREHOUSE \"{warehouse}\" SUSPEND"), &[])
        .await;
    println!("suspending a suspended warehouse: {again:?}");
    assert!(matches!(again, Err(Error::Statement { .. })));
}
