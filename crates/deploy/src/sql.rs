//! What a deployment creates in Snowflake, as the SQL an admin runs or reads.

use base64::Engine;
use rsa::pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding};
use rsa::{PrivateKey, PublicKey};

use crate::names::{Deployment, SCHEMA};

pub const COMMENT: &str = "created by superheavy deploy";

/// A new key pair for the sync user: the unencrypted PKCS#8 PEM sync signs in with.
pub fn new_private_key() -> Result<String, String> {
    let key = PrivateKey::new(&mut rand::rng(), 2048).map_err(|e| e.to_string())?;
    Ok(key
        .to_pkcs8_pem(LineEnding::LF)
        .map_err(|e| e.to_string())?
        .to_string())
}

/// The public half of PEM in the form Snowflake's `RSA_PUBLIC_KEY` takes: base64 DER with no
/// header lines.
pub fn public_key(pem: &str) -> Result<String, String> {
    use rsa::pkcs8::DecodePrivateKey;
    let key = PrivateKey::from_pkcs8_pem(pem).map_err(|e| e.to_string())?;
    let der = PublicKey::from(&key)
        .to_public_key_der()
        .map_err(|e| e.to_string())?;
    Ok(base64::engine::general_purpose::STANDARD.encode(der.as_bytes()))
}

/// The statements that create the sync user, its role, warehouse and stage schema. Each one can
/// run again: a rerun after an admin ran some of them, or all, changes nothing but the key.
pub fn setup(deployment: &Deployment, public_key: &str) -> Vec<String> {
    let name = deployment.snowflake();
    let warehouse = deployment.warehouse();
    vec![
        format!("create role if not exists {name} comment = '{COMMENT}'"),
        format!(
            "create warehouse if not exists {warehouse} warehouse_size = xsmall auto_suspend = 60 \
             initially_suspended = true comment = '{COMMENT}'"
        ),
        format!(
            "create user if not exists {name} type = service default_role = {name} \
             default_warehouse = {warehouse} comment = '{COMMENT}'"
        ),
        format!("alter user {name} set rsa_public_key = '{public_key}'"),
        format!("grant role {name} to user {name}"),
        format!("grant database role snowflake.usage_viewer to role {name}"),
        format!("grant database role snowflake.governance_viewer to role {name}"),
        format!(
            "grant apply masking policy, apply row access policy, apply aggregation policy, \
             apply projection policy, apply join policy on account to role {name}"
        ),
        format!("grant usage, operate on warehouse {warehouse} to role {name}"),
        format!("create database if not exists {name} comment = '{COMMENT}'"),
        format!("create schema if not exists {name}.{SCHEMA}"),
        format!("grant usage on database {name} to role {name}"),
        format!("grant usage, create stage on schema {name}.{SCHEMA} to role {name}"),
    ]
}

/// The grants that let sync read exactly TABLES, each named `DATABASE.SCHEMA.TABLE`.
pub fn table_grants(deployment: &Deployment, tables: &[String]) -> Vec<String> {
    let role = deployment.snowflake();
    let mut statements = Vec::new();
    let mut push = |statement: String| {
        if !statements.contains(&statement) {
            statements.push(statement);
        }
    };
    for table in tables {
        let parts = split_name(table);
        if let [database, schema, _] = parts.as_slice() {
            push(format!("grant usage on database {database} to role {role}"));
            push(format!(
                "grant usage on schema {database}.{schema} to role {role}"
            ));
        }
        push(format!("grant select on table {table} to role {role}"));
    }
    statements
}

/// The query that names the schemas, as `DATABASE.SCHEMA`, holding the tables read in the last 7
/// days: the ones `sync plan` picks from.
pub const LOGGED_SCHEMAS: &str = "select distinct split_part(f.value:\"objectName\"::string, '.', 1), \
     split_part(f.value:\"objectName\"::string, '.', 2) \
     from snowflake.account_usage.access_history, lateral flatten(base_objects_accessed) f \
     where query_start_time > dateadd(day, -7, current_timestamp()) \
     and f.value:\"objectDomain\"::string = 'Table'";

/// The statements that let sync's role see, but not read, every table in SCOPE, a list of
/// `DATABASE.SCHEMA` names, or with REVOKE take that back. `sync plan` considers only the tables
/// its role lists with SHOW TABLES, and REFERENCES shows a table's structure without its data.
pub fn scope(deployment: &Deployment, schemas: &[String], revoke: bool) -> Vec<String> {
    let role = deployment.snowflake();
    let (verb, to) = if revoke {
        ("revoke", "from")
    } else {
        ("grant", "to")
    };
    let mut databases: Vec<&str> = schemas
        .iter()
        .filter_map(|s| split_name(s).first().copied())
        .collect();
    databases.dedup();
    let schema_grants = schemas.iter().flat_map(|schema| {
        [
            format!("{verb} usage on schema {schema} {to} role {role}"),
            format!("{verb} references on all tables in schema {schema} {to} role {role}"),
        ]
    });
    let database_grants = databases
        .iter()
        .map(|db| format!("{verb} usage on database {db} {to} role {role}"));
    if revoke {
        schema_grants.rev().chain(database_grants).collect()
    } else {
        database_grants.chain(schema_grants).collect()
    }
}

/// The statements that remove what [`setup`] created.
pub fn teardown(deployment: &Deployment) -> Vec<String> {
    let name = deployment.snowflake();
    vec![
        format!("drop user if exists {name}"),
        format!("drop database if exists {name}"),
        format!("drop warehouse if exists {}", deployment.warehouse()),
        format!("drop role if exists {name}"),
    ]
}

/// STATEMENTS as one block to paste into a worksheet.
pub fn block(statements: &[String]) -> String {
    statements.iter().map(|s| format!("{s};\n")).collect()
}

/// NAME as Snowflake stores it, written so that SQL resolves it to exactly that name.
pub fn ident(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_uppercase() || c == '_')
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_' || b == b'$');
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn split_name(name: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut quoted = false;
    for (i, c) in name.char_indices() {
        match c {
            '"' => quoted = !quoted,
            '.' if !quoted => {
                parts.push(&name[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&name[start..]);
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deployment() -> Deployment {
        Deployment::parse("trial").unwrap()
    }

    #[test]
    fn setup_creates_only_deployment_named_objects() {
        let statements = setup(&deployment(), "MIIB");
        for statement in &statements {
            let creates = statement.starts_with("create ");
            if creates {
                assert!(
                    statement.contains(" if not exists SUPERHEAVY_TRIAL"),
                    "{statement}"
                );
            }
        }
        assert!(
            statements.contains(&"alter user SUPERHEAVY_TRIAL set rsa_public_key = 'MIIB'".into())
        );
        assert!(!statements.iter().any(|s| s.contains("all tables")));
    }

    #[test]
    fn grants_name_each_table_and_each_container_once() {
        let grants = table_grants(
            &deployment(),
            &[
                "SALES.PUBLIC.ORDERS".into(),
                "SALES.PUBLIC.CUSTOMERS".into(),
                "\"Odd.Db\".S.T".into(),
            ],
        );
        assert_eq!(
            grants,
            [
                "grant usage on database SALES to role SUPERHEAVY_TRIAL",
                "grant usage on schema SALES.PUBLIC to role SUPERHEAVY_TRIAL",
                "grant select on table SALES.PUBLIC.ORDERS to role SUPERHEAVY_TRIAL",
                "grant select on table SALES.PUBLIC.CUSTOMERS to role SUPERHEAVY_TRIAL",
                "grant usage on database \"Odd.Db\" to role SUPERHEAVY_TRIAL",
                "grant usage on schema \"Odd.Db\".S to role SUPERHEAVY_TRIAL",
                "grant select on table \"Odd.Db\".S.T to role SUPERHEAVY_TRIAL",
            ]
        );
    }

    #[test]
    fn the_scope_shows_structure_and_is_taken_back_whole() {
        let schemas = ["SALES.PUBLIC".to_string(), "SALES.STAGING".to_string()];
        let grants = scope(&deployment(), &schemas, false);
        assert_eq!(
            grants[0],
            "grant usage on database SALES to role SUPERHEAVY_TRIAL"
        );
        assert_eq!(grants.len(), 5);
        assert!(grants.iter().all(|g| !g.contains("select")));
        let revokes = scope(&deployment(), &schemas, true);
        assert_eq!(revokes.len(), grants.len());
        for grant in &grants {
            let undo = grant
                .replacen("grant ", "revoke ", 1)
                .replace(" to role ", " from role ");
            assert!(revokes.contains(&undo), "{grant}");
        }
        assert!(revokes.last().unwrap().contains("on database SALES"));
    }

    #[test]
    fn stored_names_are_quoted_only_when_sql_would_change_them() {
        assert_eq!(ident("SALES"), "SALES");
        assert_eq!(ident("sales"), "\"sales\"");
        assert_eq!(ident("My.Db"), "\"My.Db\"");
        assert_eq!(ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(ident("1ST"), "\"1ST\"");
    }

    #[test]
    fn teardown_drops_what_setup_creates() {
        let created: Vec<String> = setup(&deployment(), "k")
            .iter()
            .filter_map(|s| s.strip_prefix("create "))
            .filter_map(|s| {
                let mut words = s.split_whitespace();
                let kind = words.next()?;
                let name = words.nth(3)?;
                (kind != "schema").then(|| format!("drop {kind} if exists {name}"))
            })
            .collect();
        let dropped = teardown(&deployment());
        for drop in &created {
            assert!(dropped.contains(drop), "{drop}");
        }
    }

    #[test]
    fn the_public_key_matches_the_private_key() {
        let pem = new_private_key().unwrap();
        let key = superheavy_snowflake::KeyPair::from_pkcs8_pem(&pem).unwrap();
        let der = base64::engine::general_purpose::STANDARD
            .decode(public_key(&pem).unwrap())
            .unwrap();
        let digest = <sha2::Sha256 as sha2::Digest>::digest(&der);
        let expected = format!(
            "SHA256:{}",
            base64::engine::general_purpose::STANDARD.encode(digest)
        );
        assert_eq!(key.fingerprint(), expected);
    }
}
