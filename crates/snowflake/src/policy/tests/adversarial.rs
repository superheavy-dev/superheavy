use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use superheavy_core::policy::{Classification, TablePolicies};

use super::*;

const CLOCK: &str = "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";
const ROLE_MESSAGE: &str =
    "Role 'POLICY_READER' specified in the connect string is not granted to this user.";

#[derive(Clone, Copy)]
enum Fault {
    None,
    RevokeAfterGrantWalk,
    MappingClock,
    MappingToken,
}

async fn faulty(fault: Fault) -> PolicyPoller {
    let world = World::reader();
    let revoked = Arc::new(AtomicBool::new(false));
    let clocks = Arc::new(AtomicUsize::new(0));
    let now = Arc::new(AtomicUsize::new(0));
    let (client, _) = fake_account(move |statement| {
        let tick = (1_796_000_000_000_000_000_i64
            + now.fetch_add(1, Ordering::SeqCst) as i64 * 1_000_000)
            .to_string();
        if statement.contains("SYSTEM$LAST_CHANGE_COMMIT_TIME") {
            if matches!(fault, Fault::MappingToken) {
                return Err(format!("390189 {ROLE_MESSAGE}"));
            }
            return Ok(rows(
                &["NOW", "TOKEN"],
                vec![vec![Some(tick), Some("1796000000000".into())]],
            ));
        }
        if statement == CLOCK {
            let n = clocks.fetch_add(1, Ordering::SeqCst);
            if matches!(fault, Fault::MappingClock) && n == 1 {
                return Err(format!("390189 {ROLE_MESSAGE}"));
            }
            return Ok(rows(&["NOW"], vec![vec![Some(tick)]]));
        }
        if statement == "select current_role()" {
            return Ok(rows(
                &["CURRENT_ROLE()"],
                vec![vec![Some("POLICY_READER".into())]],
            ));
        }
        if statement == "show grants on account" {
            let held: Vec<&str> = if revoked.load(Ordering::SeqCst) {
                Vec::new()
            } else {
                PRIVILEGES.to_vec()
            };
            if matches!(fault, Fault::RevokeAfterGrantWalk) {
                revoked.store(true, Ordering::SeqCst);
            }
            return Ok(rows(
                &["privilege", "granted_to", "grantee_name"],
                held.iter()
                    .map(|p| {
                        vec![
                            Some(p.to_string()),
                            Some("ROLE".into()),
                            Some("POLICY_READER".into()),
                        ]
                    })
                    .collect(),
            ));
        }
        if statement.ends_with(" POLICIES IN ACCOUNT") {
            return Ok(super::show_policies(!revoked.load(Ordering::SeqCst)));
        }
        if statement.starts_with("show grants to role") {
            let held: Vec<&str> = if revoked.load(Ordering::SeqCst) {
                Vec::new()
            } else {
                PRIVILEGES.to_vec()
            };
            if matches!(fault, Fault::RevokeAfterGrantWalk) {
                revoked.store(true, Ordering::SeqCst);
            }
            return Ok(rows(
                &["privilege", "granted_on", "name"],
                held.iter()
                    .map(|p| {
                        vec![
                            Some(p.to_string()),
                            Some("ACCOUNT".into()),
                            Some("ACCT".into()),
                        ]
                    })
                    .collect(),
            ));
        }
        if let Some(rest) = statement.strip_prefix("SHOW COLUMNS IN TABLE ") {
            let names = quoted_names(rest);
            let table = names[2].clone();
            return Ok(rows(
                &["table_name", "column_name", "data_type"],
                world
                    .columns(&table)
                    .into_iter()
                    .map(|(c, ty)| vec![Some(table.clone()), Some(c.into()), Some(ty.into())])
                    .collect(),
            ));
        }
        if statement.contains("POLICY_REFERENCES") {
            let mut found = Vec::new();
            for select in statement.split(" UNION ALL ") {
                let index = select
                    .strip_prefix("SELECT ")
                    .unwrap()
                    .split(' ')
                    .next()
                    .unwrap();
                let names = quoted_names(select.split("REF_ENTITY_NAME => ").nth(1).unwrap());
                let attached = match names.last().unwrap().as_str() {
                    _ if revoked.load(Ordering::SeqCst) => Vec::new(),
                    "REGION_MAP" => Vec::new(),
                    table => references(&world, table),
                };
                for row in attached {
                    found.push(
                        std::iter::once(Some(index.to_string()))
                            .chain(row)
                            .collect(),
                    );
                }
            }
            return Ok(rows(
                &[
                    "T",
                    "POLICY_DB",
                    "POLICY_SCHEMA",
                    "POLICY_NAME",
                    "POLICY_KIND",
                    "REF_COLUMN_NAME",
                    "POLICY_STATUS",
                ],
                found,
            ));
        }
        if let Some(rest) = statement.strip_prefix("DESCRIBE TABLE ") {
            let names = quoted_names(rest);
            return Ok(rows(
                &["name", "type"],
                world
                    .columns(&names[2])
                    .iter()
                    .map(|(c, _)| vec![Some(c.to_string()), Some("VARCHAR(16777216)".into())])
                    .collect(),
            ));
        }
        if statement.starts_with("DESCRIBE ") {
            if revoked.load(Ordering::SeqCst) {
                return Err("002003 not authorized".into());
            }
            return describe(&world, quoted_names(statement).last().unwrap());
        }
        if statement.starts_with("SHOW TABLES LIKE 'REGION_MAP'") {
            let row = [
                "1796345206.429",
                "REGION_MAP",
                "TABLE",
                "2",
                "1",
                "OFF",
                "N",
                "N",
                "N",
                "N",
                "N",
                "N",
            ];
            return Ok(rows(
                &[
                    "created_on",
                    "name",
                    "kind",
                    "rows",
                    "retention_time",
                    "change_tracking",
                    "is_external",
                    "is_event",
                    "is_hybrid",
                    "is_iceberg",
                    "is_dynamic",
                    "is_interactive",
                ],
                vec![row.map(|c| Some(c.to_string())).to_vec()],
            ));
        }
        if statement.starts_with("SHOW TABLES IN SCHEMA ") {
            return Ok(super::tables_in_schema("1796000000.000"));
        }
        if statement.starts_with("SELECT DISTINCT \"ROLE_NAME\"") {
            return Ok(rows(
                &["ROLE_NAME"],
                vec![
                    vec![Some("SALES_EMEA".into())],
                    vec![Some("SALES_AMER".into())],
                ],
            ));
        }
        panic!("unexpected statement {statement}");
    })
    .await;
    PolicyPoller::new(
        client,
        SourceId("ACME-PROD".into()),
        std::time::Duration::from_secs(60),
    )
}

#[tokio::test]
async fn adversarial_control_the_faultless_account_reads_ord_as_role_only() {
    let states = faulty(Fault::None)
        .await
        .cycle(&[table("ORD")])
        .await
        .unwrap()
        .states;
    let row_access = read(&states[0].policies).row_access.clone().unwrap();
    assert!(
        matches!(row_access.classification, Classification::RoleOnly { .. }),
        "{row_access:?}"
    );
}

#[tokio::test]
async fn adversarial_apply_revoked_after_the_grant_walk_never_reads_as_no_policies() {
    let states = faulty(Fault::RevokeAfterGrantWalk)
        .await
        .cycle(&[table("ORD")])
        .await
        .unwrap()
        .states;
    assert!(
        matches!(states[0].policies, TablePolicies::Unknown { .. }),
        "ORD carries RAP_REGION, but the cycle stored {:#?}",
        states[0].policies
    );
}

#[tokio::test]
async fn adversarial_a_failed_mapping_read_keeps_only_snowflake_s_code() {
    for fault in [Fault::MappingClock, Fault::MappingToken] {
        let states = faulty(fault)
            .await
            .cycle(&[table("ORD")])
            .await
            .unwrap()
            .states;
        let stored = serde_json::to_string(&states[0]).unwrap();
        assert!(stored.contains("390189"), "{stored}");
        assert!(
            !stored.contains("POLICY_READER") && !stored.contains("connect string"),
            "the stored state carries Snowflake's message: {stored}"
        );
    }
}
