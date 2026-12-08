use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::Value as Json;
use superheavy_core::policy::{Classification, MappingTable, ReadPolicies, TablePolicies};
use superheavy_core::{Ident, SourceId, TableRef};

use super::PolicyPoller;
use crate::Rows;
use crate::fake::fake_account;

const RECORDED: &str = include_str!("../testdata/policy_reads.json");
const DATABASE: &str = "SUPERHEAVY_TEST";
const SCHEMA: &str = "GOVERNED";
const TEXT: &str =
    r#"{"type":"TEXT","length":16777216,"byteLength":67108864,"nullable":true,"fixed":false}"#;
const INT: &str = r#"{"type":"FIXED","precision":38,"scale":0,"nullable":true}"#;
const AMOUNT: &str = r#"{"type":"FIXED","precision":10,"scale":2,"nullable":true}"#;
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
const SWEEP_ONLY_PRIVILEGES: [&str; 2] = [
    "APPLY STORAGE LIFECYCLE POLICY",
    "APPLY DATA MOVEMENT POLICY",
];
const POLICY_KINDS: [&str; 8] = [
    "MASKING",
    "ROW ACCESS",
    "AGGREGATION",
    "PROJECTION",
    "JOIN",
    "PRIVACY",
    "STORAGE LIFECYCLE",
    "DATA MOVEMENT",
];
const REFERENCE_KINDS: [&str; 8] = [
    "MASKING_POLICY",
    "ROW_ACCESS_POLICY",
    "AGGREGATION_POLICY",
    "PROJECTION_POLICY",
    "JOIN_POLICY",
    "PRIVACY_POLICY",
    "STORAGE_LIFECYCLE_POLICY",
    "DATA_MOVEMENT_POLICY",
];

fn show_policies(listed: bool) -> Rows {
    let shown = &recorded()["show_row_access_policies"]["before"];
    rows(
        &[
            "created_on",
            "name",
            "database_name",
            "schema_name",
            "kind",
            "owner",
            "comment",
            "owner_role_type",
        ],
        if listed {
            shown
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row.as_array().unwrap().iter().map(cell).collect())
                .collect()
        } else {
            Vec::new()
        },
    )
}

const RAP_REGION_BODY: &str = "is_role_in_session('EXECUTIVE') or exists (select 1 from SUPERHEAVY_TEST.GOVERNED.REGION_MAP m where m.region = r and is_role_in_session(m.role_name))";

#[derive(Clone, Copy, PartialEq)]
enum Grants {
    Direct,
    ThroughRole,
    RequiredDirectOptionalThroughRole,
    AccountShowRefused,
}

#[derive(Clone)]
struct World {
    privileges: Vec<&'static str>,
    grants: Grants,
    reader: bool,
    rap_region_body: String,
    column_added: bool,
    unreadable: BTreeSet<&'static str>,
    mapping_token_moves: bool,
    mapping_token_advance: i64,
    mapping_token_refused: bool,
    invalid_attachment_index: bool,
    invalid_empty_attachment_schema: bool,
    mapping_has_policy: bool,
    describe_refused: bool,
    replaced_while_read: bool,
    listed_kinds: BTreeSet<&'static str>,
    listed_from: usize,
    extra_table_policy: Option<&'static str>,
    show_error_at: Option<usize>,
    revoked_after_first_walk: Option<&'static str>,
}

impl World {
    fn reader() -> Self {
        Self {
            privileges: PRIVILEGES.to_vec(),
            grants: Grants::Direct,
            reader: true,
            rap_region_body: RAP_REGION_BODY.into(),
            column_added: false,
            unreadable: BTreeSet::new(),
            mapping_token_moves: false,
            mapping_token_advance: 0,
            mapping_token_refused: false,
            invalid_attachment_index: false,
            invalid_empty_attachment_schema: false,
            mapping_has_policy: false,
            describe_refused: false,
            replaced_while_read: false,
            listed_kinds: POLICY_KINDS.into(),
            listed_from: 0,
            extra_table_policy: None,
            show_error_at: None,
            revoked_after_first_walk: None,
        }
    }

    fn select_only() -> Self {
        Self {
            privileges: Vec::new(),
            reader: false,
            ..Self::reader()
        }
    }

    fn columns(&self, table: &str) -> Vec<(&'static str, &'static str)> {
        match table {
            "P" | "CUST" => vec![
                ("ID", INT),
                ("REGION", TEXT),
                ("EMAIL", TEXT),
                ("PHONE", TEXT),
                ("AMOUNT", AMOUNT),
            ],
            "P2" => vec![("ID", INT), ("EMAIL", TEXT), ("AMOUNT", AMOUNT)],
            "AG" | "J" | "MT" | "DT" | "ORD" => {
                vec![("ID", INT), ("REGION", TEXT), ("AMOUNT", AMOUNT)]
            }
            "CUST2" if self.column_added => vec![
                ("ID", INT),
                ("EMAIL", TEXT),
                ("CITY", TEXT),
                ("AMOUNT", AMOUNT),
                ("NOTE", TEXT),
            ],
            "CUST2" => vec![
                ("ID", INT),
                ("EMAIL", TEXT),
                ("CITY", TEXT),
                ("AMOUNT", AMOUNT),
            ],
            "REGION_MAP" => vec![("ROLE_NAME", TEXT), ("REGION", TEXT)],
            other => panic!("no table {other}"),
        }
    }
}

fn recorded() -> Json {
    serde_json::from_str(RECORDED).unwrap()
}

fn rows(columns: &[&str], rows: Vec<Vec<Option<String>>>) -> Rows {
    Rows {
        columns: columns.iter().map(|c| c.to_string()).collect(),
        rows,
    }
}

fn cell(value: &Json) -> Option<String> {
    value.as_str().map(String::from)
}

fn references(world: &World, table: &str) -> Vec<Vec<Option<String>>> {
    let recorded = recorded();
    let key = if table == "CUST2" && world.column_added {
        "CUST2_AFTER_ADD_COLUMN"
    } else {
        table
    };
    let set = if world.reader {
        "references"
    } else {
        "references_select_only"
    };
    let read = &recorded[set][key];
    let columns: Vec<&str> = read["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c.as_str().unwrap())
        .collect();
    let get = |row: &Json, name: &str| {
        columns
            .iter()
            .position(|c| *c == name)
            .map(|i| cell(&row[i]))
    };
    read["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            vec![
                Some(DATABASE.into()),
                Some(SCHEMA.into()),
                get(row, "POLICY_NAME").flatten(),
                get(row, "POLICY_KIND").unwrap_or(Some("MASKING_POLICY".into())),
                get(row, "REF_COLUMN_NAME").flatten(),
                get(row, "POLICY_STATUS").unwrap_or(Some("ACTIVE".into())),
            ]
        })
        .collect()
}

fn describe(world: &World, name: &str) -> Result<Rows, String> {
    let recorded = recorded();
    let set = if world.reader && !world.describe_refused {
        "describe"
    } else {
        "describe_select_only"
    };
    if let Some(read) = recorded[set].get(name) {
        if let Some(code) = read.get("error") {
            return Err(format!("{} not authorized", code.as_str().unwrap()));
        }
        let row = read["rows"][0]
            .as_array()
            .unwrap()
            .iter()
            .map(cell)
            .collect();
        return Ok(rows(
            &["name", "signature", "return_type", "body"],
            vec![row],
        ));
    }
    if !world.reader || world.describe_refused {
        return Err("002003 not authorized".into());
    }
    let (signature, return_type, body) = match name {
        "RAP_REGION" => ("(R VARCHAR)", "BOOLEAN", world.rap_region_body.as_str()),
        "MP_EMAIL" => (
            "(V VARCHAR)",
            "VARCHAR",
            "case when is_role_in_session('PII_READER') then v else '***' end",
        ),
        "MP_PHONE_COND" => (
            "(V VARCHAR, R VARCHAR)",
            "VARCHAR",
            "case when r = 'EMEA' and not is_role_in_session('PII_READER') then null else v end",
        ),
        "MP_TAG_STR" => (
            "(V VARCHAR)",
            "VARCHAR",
            "case when current_role() in ('PII_READER') then v else '#' end",
        ),
        "PP_NULL" => (
            "()",
            "PROJECTION_CONSTRAINT",
            "case when is_role_in_session('ANALYST') then projection_constraint(allow=>true) else projection_constraint(allow=>false, enforcement=>'NULLIFY') end",
        ),
        other => panic!("no policy {other}"),
    };
    let row = [name, signature, return_type, body]
        .map(|c| Some(c.to_string()))
        .to_vec();
    Ok(rows(
        &["name", "signature", "return_type", "body"],
        vec![row],
    ))
}

fn quoted_names(statement: &str) -> Vec<String> {
    statement
        .split('"')
        .skip(1)
        .step_by(2)
        .map(String::from)
        .collect()
}

const TABLES: [&str; 10] = [
    "P",
    "P2",
    "AG",
    "J",
    "MT",
    "DT",
    "CUST",
    "CUST2",
    "ORD",
    "REGION_MAP",
];

fn tables_in_schema(created_on: &str) -> Rows {
    rows(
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
        TABLES
            .iter()
            .map(|name| {
                [
                    created_on, name, "TABLE", "2", "1", "OFF", "N", "N", "N", "N", "N", "N",
                ]
                .map(|c| Some(c.to_string()))
                .to_vec()
            })
            .collect(),
    )
}

async fn account(world: Arc<Mutex<World>>) -> (PolicyPoller, crate::fake::Requests) {
    let clock = Arc::new(AtomicI64::new(1_796_000_000_000_000_000));
    let tokens = Arc::new(AtomicI64::new(1_796_000_000_000));
    let listings = Arc::new(AtomicI64::new(0));
    let shows = Arc::new(AtomicI64::new(0));
    let walks = Arc::new(AtomicI64::new(0));
    let (client, requests) = fake_account(move |statement| {
        let mut world = world.lock().unwrap().clone();
        if walks.load(Ordering::SeqCst) > 0
            && let Some(revoked) = world.revoked_after_first_walk
        {
            world.privileges.retain(|p| *p != revoked);
        }
        if let Some(kind) = statement
            .strip_prefix("SHOW ")
            .and_then(|s| s.strip_suffix(" POLICIES IN ACCOUNT"))
        {
            let shown = shows.fetch_add(1, Ordering::SeqCst) as usize;
            if world.show_error_at == Some(shown) {
                return Err("000904".into());
            }
            let visible = world
                .privileges
                .contains(&format!("APPLY {kind} POLICY").as_str());
            let attached = world
                .extra_table_policy
                .is_some_and(|k| k == format!("{}_POLICY", kind.replace(' ', "_")));
            return Ok(show_policies(
                visible
                    && (shown >= world.listed_from
                        || world.listed_kinds.contains(kind)
                        || attached),
            ));
        }
        if statement.starts_with("SHOW TABLES IN SCHEMA ") {
            let listing = listings.fetch_add(1, Ordering::SeqCst);
            let replaced = world.replaced_while_read && listing > 0;
            return Ok(tables_in_schema(if replaced {
                "1796100000.000"
            } else {
                "1796000000.000"
            }));
        }
        let now = clock.fetch_add(1_000_000, Ordering::SeqCst).to_string();
        if statement == "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())" {
            return Ok(rows(&["NOW"], vec![vec![Some(now)]]));
        }
        if statement == "select current_role()" {
            return Ok(rows(
                &["CURRENT_ROLE()"],
                vec![vec![Some("POLICY_READER".into())]],
            ));
        }
        if statement == "show grants on account" {
            walks.fetch_add(1, Ordering::SeqCst);
            if world.grants == Grants::AccountShowRefused {
                return Err("003001 Insufficient privileges to operate on account 'ACCT'".into());
            }
            let grantee = if world.grants == Grants::ThroughRole {
                "APPLIER"
            } else {
                "POLICY_READER"
            };
            return Ok(rows(
                &["privilege", "granted_to", "grantee_name"],
                world
                    .privileges
                    .iter()
                    .filter(|p| {
                        world.grants != Grants::RequiredDirectOptionalThroughRole
                            || !SWEEP_ONLY_PRIVILEGES.contains(p)
                    })
                    .map(|p| {
                        vec![
                            Some(p.to_string()),
                            Some("ROLE".into()),
                            Some(grantee.into()),
                        ]
                    })
                    .collect(),
            ));
        }
        if statement.starts_with("show grants to role") {
            walks.fetch_add(1, Ordering::SeqCst);
            let through_role = world.grants == Grants::ThroughRole;
            let granted: Vec<_> = if through_role && statement.ends_with(r#""POLICY_READER""#) {
                vec![vec![
                    Some("USAGE".into()),
                    Some("ROLE".into()),
                    Some("APPLIER".into()),
                ]]
            } else {
                world
                    .privileges
                    .iter()
                    .map(|p| {
                        vec![
                            Some(p.to_string()),
                            Some("ACCOUNT".into()),
                            Some("ACCT".into()),
                        ]
                    })
                    .collect()
            };
            let select = vec![
                Some("SELECT".into()),
                Some("TABLE".into()),
                Some("SUPERHEAVY_TEST.GOVERNED.P".into()),
            ];
            return Ok(rows(
                &["privilege", "granted_on", "name"],
                granted.into_iter().chain([select]).collect(),
            ));
        }
        if let Some(rest) = statement.strip_prefix("SHOW COLUMNS IN ") {
            let names = quoted_names(rest);
            let tables: Vec<&str> = match names.as_slice() {
                [_, _, table] => vec![table.as_str()],
                _ => vec![
                    "P",
                    "P2",
                    "AG",
                    "J",
                    "MT",
                    "DT",
                    "CUST",
                    "CUST2",
                    "ORD",
                    "REGION_MAP",
                ],
            };
            let listed = tables
                .iter()
                .flat_map(|t| {
                    world.columns(t).into_iter().map(move |(c, ty)| {
                        vec![Some(t.to_string()), Some(c.into()), Some(ty.into())]
                    })
                })
                .collect();
            return Ok(rows(&["table_name", "column_name", "data_type"], listed));
        }
        if statement.contains("POLICY_REFERENCES") {
            if world.invalid_empty_attachment_schema {
                return Ok(rows(&["UNEXPECTED"], Vec::new()));
            }
            let mut found = Vec::new();
            for select in statement.split(" UNION ALL ") {
                let index = select
                    .strip_prefix("SELECT ")
                    .unwrap()
                    .split(' ')
                    .next()
                    .unwrap();
                let names = quoted_names(select.split("REF_ENTITY_NAME => ").nth(1).unwrap());
                let table = names.last().unwrap().as_str();
                if world.unreadable.contains(table) {
                    return Err("002003 not authorized".into());
                }
                let attached = match table {
                    "REGION_MAP" if world.mapping_has_policy => references(&world, "ORD"),
                    "REGION_MAP" if world.extra_table_policy.is_some() => vec![vec![
                        Some(DATABASE.into()),
                        Some(SCHEMA.into()),
                        Some("TABLE_POLICY".into()),
                        world.extra_table_policy.map(str::to_owned),
                        None,
                        Some("ACTIVE".into()),
                    ]],
                    "REGION_MAP" => Vec::new(),
                    table => references(&world, table),
                };
                for row in attached {
                    found.push(
                        std::iter::once(Some(if world.invalid_attachment_index {
                            "not-an-index".to_string()
                        } else {
                            index.to_string()
                        }))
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
            let described = world
                .columns(&names[2])
                .iter()
                .map(|(c, _)| vec![Some(c.to_string()), Some("VARCHAR(16777216)".into())])
                .collect();
            return Ok(rows(&["name", "type"], described));
        }
        if statement.starts_with("DESCRIBE ") {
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
        if statement.contains("SYSTEM$LAST_CHANGE_COMMIT_TIME") {
            if world.mapping_token_refused {
                return Err("002003 role REDACTION_TEST_ROLE cannot read the token".into());
            }
            let token = if world.mapping_token_moves {
                tokens.fetch_add(1, Ordering::SeqCst)
            } else {
                tokens.load(Ordering::SeqCst)
            };
            return Ok(rows(
                &["NOW", "TOKEN"],
                vec![vec![
                    Some(now),
                    Some((token + world.mapping_token_advance).to_string()),
                ]],
            ));
        }
        if statement.starts_with("SELECT DISTINCT \"ROLE_NAME\"") {
            return Ok(rows(
                &["ROLE_NAME"],
                vec![
                    vec![Some("SALES_EMEA".into())],
                    vec![Some("SALES_AMER".into())],
                    vec![None],
                ],
            ));
        }
        panic!("unexpected statement {statement}");
    })
    .await;
    (
        PolicyPoller::new(
            client,
            SourceId("ACME-PROD".into()),
            std::time::Duration::from_secs(60),
        ),
        requests,
    )
}

fn table(name: &str) -> TableRef {
    TableRef {
        source: SourceId("ACME-PROD".into()),
        path: [DATABASE, SCHEMA, name].map(|p| Ident(p.into())).to_vec(),
    }
}

#[tokio::test]
async fn a_mapping_token_read_that_fails_stores_only_the_error_code() {
    let (poller, _) = account(Arc::new(Mutex::new(World {
        mapping_token_refused: true,
        ..World::reader()
    })))
    .await;
    let states = poller.cycle(&[table("ORD")]).await.unwrap().states;
    let classification = &read(&states[0].policies)
        .row_access
        .as_ref()
        .unwrap()
        .classification;
    assert!(matches!(
        classification,
        Classification::Unclassifiable { .. }
    ));
    let persisted = serde_json::to_string(&states[0]).unwrap();
    assert!(persisted.contains("002003"), "{persisted}");
    assert!(!persisted.contains("REDACTION_TEST_ROLE"), "{persisted}");
    assert!(!persisted.contains("02000"), "{persisted}");
}

#[tokio::test]
async fn an_attachment_response_the_poller_cannot_parse_makes_every_table_unknown() {
    let states = cycle(
        World {
            invalid_attachment_index: true,
            ..World::reader()
        },
        &["ORD", "REGION_MAP"],
    )
    .await;
    for (name, policies) in &states {
        assert!(
            matches!(policies, TablePolicies::Unknown { .. }),
            "{name}: {policies:?}"
        );
    }
}

#[tokio::test]
async fn an_empty_attachment_response_with_the_wrong_schema_is_unknown() {
    let states = cycle(
        World {
            invalid_empty_attachment_schema: true,
            ..World::reader()
        },
        &["ORD", "REGION_MAP"],
    )
    .await;
    for (name, policies) in &states {
        assert!(
            matches!(policies, TablePolicies::Unknown { .. }),
            "{name}: {policies:?}"
        );
    }
}

#[tokio::test]
async fn a_mapping_table_write_changes_its_token_and_not_the_body_hash() {
    let world = Arc::new(Mutex::new(World::reader()));
    let (poller, _) = account(world.clone()).await;
    for (advance, expected_token) in [(0, "1796000000000"), (23, "1796000000023")] {
        world.lock().unwrap().mapping_token_advance = advance;
        let states = poller.cycle(&[table("ORD")]).await.unwrap().states;
        let row = read(&states[0].policies).row_access.as_ref().unwrap();
        assert_eq!(
            row.body_hash,
            "52aa0792c3832329f25f9e4fcd8463fd5ada8fc7a7ac1b3c37c0c6a48ec812e8"
        );
        let Classification::RoleOnly { mapping_tables, .. } = &row.classification else {
            panic!("{row:?}");
        };
        assert_eq!(mapping_tables.len(), 1);
        assert_eq!(mapping_tables[0].table, table("REGION_MAP"));
        assert_eq!(mapping_tables[0].change_token, expected_token);
    }
}

fn idents(names: &[&str]) -> BTreeSet<Ident> {
    names.iter().map(|n| Ident(n.to_string())).collect()
}

async fn cycle(world: World, names: &[&str]) -> BTreeMap<String, TablePolicies> {
    let (poller, _) = account(Arc::new(Mutex::new(world))).await;
    let tables: Vec<TableRef> = names.iter().map(|n| table(n)).collect();
    let states = poller.cycle(&tables).await.unwrap().states;
    assert_eq!(
        states.iter().map(|s| s.table.clone()).collect::<Vec<_>>(),
        tables
    );
    assert!(states.iter().all(|s| s.read_from < s.read_until));
    names
        .iter()
        .map(|n| n.to_string())
        .zip(states.into_iter().map(|s| s.policies))
        .collect()
}

fn read(policies: &TablePolicies) -> &ReadPolicies {
    match policies {
        TablePolicies::Read(read) => read,
        TablePolicies::Unknown { reason } => panic!("unknown: {reason}"),
    }
}

const ALL: [&str; 9] = ["P", "P2", "AG", "J", "MT", "DT", "CUST", "CUST2", "ORD"];

#[tokio::test]
async fn the_reader_role_gets_each_table_s_excluded_columns_live_policies_and_row_access() {
    let states = cycle(World::reader(), &ALL).await;
    let excluded = |t: &str| read(&states[t]).excluded.clone();
    assert_eq!(excluded("P"), idents(&["EMAIL", "PHONE"]));
    assert_eq!(excluded("P2"), idents(&["EMAIL"]));
    assert_eq!(excluded("CUST"), idents(&["EMAIL", "PHONE"]));
    assert_eq!(excluded("CUST2"), idents(&["CITY", "EMAIL"]));
    for t in ["AG", "J", "MT", "DT", "ORD"] {
        assert_eq!(excluded(t), idents(&[]), "{t}");
    }
    assert_eq!(
        read(&states["AG"]).live,
        BTreeSet::from(["aggregation policy SUPERHEAVY_TEST.GOVERNED.AP".to_string()])
    );
    assert_eq!(
        read(&states["J"]).live,
        BTreeSet::from(["join policy SUPERHEAVY_TEST.GOVERNED.JP".to_string()])
    );
    for t in ["P", "P2", "CUST", "CUST2", "MT", "DT", "ORD"] {
        assert!(read(&states[t]).live.is_empty(), "{t}");
    }
    assert_eq!(
        read(&states["CUST"])
            .columns
            .iter()
            .map(|(c, ty)| (c.0.as_str(), ty.as_str()))
            .collect::<Vec<_>>(),
        [
            ("ID", "NUMBER(38,0)"),
            ("REGION", "VARCHAR(16777216)"),
            ("EMAIL", "VARCHAR(16777216)"),
            ("PHONE", "VARCHAR(16777216)"),
            ("AMOUNT", "NUMBER(10,2)"),
        ]
    );
    let row_access = read(&states["MT"]).row_access.as_ref().unwrap();
    assert!(matches!(
        row_access.classification,
        Classification::Unclassifiable { .. }
    ));
    assert_eq!(
        read(&states["DT"])
            .row_access
            .as_ref()
            .unwrap()
            .classification,
        Classification::RoleOnly {
            roles: BTreeSet::new(),
            database_roles: BTreeSet::from(["REGION_DB_ROLE".to_string()]),
            tests_current_role: false,
            mapping_tables: vec![],
        }
    );
    let row_access = read(&states["ORD"]).row_access.as_ref().unwrap();
    assert_eq!(row_access.policy, table("RAP_REGION"));
    let Classification::RoleOnly {
        roles,
        database_roles,
        tests_current_role,
        mapping_tables,
    } = &row_access.classification
    else {
        panic!("{:?}", row_access.classification);
    };
    assert_eq!(
        roles,
        &BTreeSet::from(["EXECUTIVE", "SALES_AMER", "SALES_EMEA"].map(String::from))
    );
    assert!(database_roles.is_empty());
    assert!(!tests_current_role);
    assert_eq!(
        mapping_tables,
        &vec![MappingTable {
            table: table("REGION_MAP"),
            created_on: 1_796_345_206_429_000_000,
            change_token: "1796000000000".into(),
        }]
    );
}

#[tokio::test]
async fn a_role_without_the_apply_privileges_makes_every_table_unknown() {
    let states = cycle(World::select_only(), &ALL).await;
    for (t, policies) in &states {
        let TablePolicies::Unknown { reason } = policies else {
            panic!("{t}: {policies:?}");
        };
        assert!(reason.contains("APPLY ROW ACCESS POLICY"), "{reason}");
    }
}

#[tokio::test]
async fn a_policy_its_describe_refuses_makes_every_table_unknown() {
    let states = cycle(
        World {
            describe_refused: true,
            ..World::reader()
        },
        &ALL,
    )
    .await;
    for (t, policies) in &states {
        assert!(
            matches!(policies, TablePolicies::Unknown { reason } if reason.contains("002003")),
            "{t}: {policies:?}"
        );
    }
}

#[tokio::test]
async fn a_body_changed_in_place_changes_its_hash_and_is_classified_again() {
    let world = Arc::new(Mutex::new(World::reader()));
    let (poller, _) = account(world.clone()).await;
    let hash = |states: Vec<superheavy_core::policy::PolicyState>| {
        read(&states[0].policies).row_access.clone().unwrap()
    };
    let first = hash(poller.cycle(&[table("ORD")]).await.unwrap().states);
    let again = hash(poller.cycle(&[table("ORD")]).await.unwrap().states);
    assert_eq!(first.body_hash, again.body_hash);
    let after: Json = recorded()["describe"]["RAP_REGION_AFTER_SET_BODY"]["rows"][0][3].clone();
    world.lock().unwrap().rap_region_body = after.as_str().unwrap().into();
    let changed = hash(poller.cycle(&[table("ORD")]).await.unwrap().states);
    assert_ne!(changed.body_hash, first.body_hash);
    assert!(matches!(
        first.classification,
        Classification::RoleOnly { .. }
    ));
    assert!(matches!(
        changed.classification,
        Classification::Unclassifiable { .. }
    ));
    let shown = &recorded()["show_row_access_policies"];
    assert_eq!(shown["before"], shown["after"]);
}

#[tokio::test]
async fn a_mapping_table_that_moves_while_read_or_carries_a_policy_is_unclassifiable() {
    for world in [
        World {
            mapping_token_moves: true,
            ..World::reader()
        },
        World {
            mapping_has_policy: true,
            ..World::reader()
        },
    ] {
        let states = cycle(world, &["ORD"]).await;
        let row_access = read(&states["ORD"]).row_access.clone().unwrap();
        assert!(
            matches!(
                row_access.classification,
                Classification::Unclassifiable { .. }
            ),
            "{row_access:?}"
        );
    }
}

#[tokio::test]
async fn a_column_added_to_a_tagged_table_is_read_with_the_tag_s_mask() {
    let states = cycle(
        World {
            column_added: true,
            ..World::reader()
        },
        &["CUST2"],
    )
    .await;
    let read = read(&states["CUST2"]);
    assert_eq!(read.excluded, idents(&["CITY", "EMAIL", "NOTE"]));
    assert_eq!(read.columns.last().map(|(c, _)| c.0.as_str()), Some("NOTE"));
}

#[tokio::test]
async fn a_table_the_role_cannot_read_is_unknown_and_the_rest_of_its_batch_is_read() {
    let world = World {
        unreadable: BTreeSet::from(["P2"]),
        ..World::reader()
    };
    let states = cycle(world, &["P", "P2", "CUST"]).await;
    assert!(
        matches!(&states["P2"], TablePolicies::Unknown { reason } if reason.contains("002003"))
    );
    assert_eq!(read(&states["P"]).excluded, idents(&["EMAIL", "PHONE"]));
    assert_eq!(read(&states["CUST"]).excluded, idents(&["EMAIL", "PHONE"]));
}

mod adversarial;

#[tokio::test]
async fn a_table_replaced_while_its_policies_are_read_is_unknown() {
    let states = cycle(
        World {
            replaced_while_read: true,
            ..World::reader()
        },
        &["ORD"],
    )
    .await;
    assert!(
        matches!(&states["ORD"], TablePolicies::Unknown { reason } if reason.contains("replaced")),
        "{states:?}"
    );
}

#[tokio::test]
async fn each_state_records_the_created_on_of_the_table_it_read() {
    let states = cycle(World::reader(), &["ORD"]).await;
    assert_eq!(read(&states["ORD"]).created_on, 1_796_000_000_000_000_000);
}

fn without_policies() -> World {
    World {
        listed_kinds: BTreeSet::new(),
        listed_from: usize::MAX,
        ..World::reader()
    }
}

async fn read_with(world: World, names: &[&str]) -> (super::PolicyCycle, Vec<String>) {
    let (poller, requests) = account(Arc::new(Mutex::new(world))).await;
    let tables: Vec<TableRef> = names.iter().map(|n| table(n)).collect();
    let cycle = poller.cycle(&tables).await.unwrap();
    let sent = requests.lock().unwrap().clone();
    (cycle, sent)
}

fn references_read(sent: &[String]) -> usize {
    sent.iter()
        .filter(|s| s.contains("POLICY_REFERENCES"))
        .count()
}

#[tokio::test]
async fn other_table_policy_kinds_still_keep_the_table_live() {
    let mut accepted = Vec::new();
    for kind in ["PRIVACY_POLICY", "STORAGE_LIFECYCLE_POLICY"] {
        for listed_kinds in [["JOIN"].into(), BTreeSet::new()] {
            let listed = !listed_kinds.is_empty();
            let (cycle, _) = read_with(
                World {
                    listed_kinds,
                    extra_table_policy: Some(kind),
                    ..without_policies()
                },
                &["REGION_MAP"],
            )
            .await;
            let state = &cycle.states[0];
            let mirrorable = match &state.policies {
                TablePolicies::Unknown { .. } => false,
                TablePolicies::Read(read) => read.mirrorable(&state.table, &[]).is_ok(),
            };
            if listed {
                assert!(
                    !mirrorable,
                    "attachment-read control for {kind}: {state:#?}"
                );
            } else if mirrorable {
                accepted.push(kind);
            }
        }
    }
    assert!(
        accepted.is_empty(),
        "nonenumerated attached policies accepted as unprotected: {accepted:?}"
    );
}

#[tokio::test]
async fn a_failed_show_uses_attachment_reads_on_either_pass() {
    for at in [2, POLICY_KINDS.len() + 3] {
        let (cycle, sent) = read_with(
            World {
                show_error_at: Some(at),
                ..without_policies()
            },
            &["CUST"],
        )
        .await;
        assert!(references_read(&sent) > 0 && cycle.used_warehouse);
        assert_eq!(
            read(&cycle.states[0].policies).excluded,
            idents(&["EMAIL", "PHONE"])
        );
    }
}

#[tokio::test]
async fn an_account_without_policies_reads_tables_as_snowflake_does_without_policy_references() {
    let names = ["REGION_MAP", "ORD", "CUST2"];
    let (gated, sent) = read_with(without_policies(), &names).await;
    assert_eq!(references_read(&sent), 0, "{sent:#?}");
    assert!(!gated.used_warehouse);
    let listings: Vec<&String> = sent
        .iter()
        .filter(|s| s.ends_with(" POLICIES IN ACCOUNT"))
        .collect();
    assert_eq!(listings.len(), 2 * POLICY_KINDS.len(), "{sent:#?}");
    let (full, sent) = read_with(World::reader(), &["REGION_MAP"]).await;
    assert!(references_read(&sent) > 0);
    assert!(full.used_warehouse);
    let oracle = read(&full.states[0].policies);
    assert!(oracle.excluded.is_empty() && oracle.live.is_empty() && oracle.row_access.is_none());
    for state in &gated.states {
        let gated = read(&state.policies);
        assert!(gated.excluded.is_empty(), "{state:?}");
        assert!(gated.live.is_empty(), "{state:?}");
        assert!(gated.row_access.is_none(), "{state:?}");
    }
    let region_map = read(&gated.states[0].policies);
    assert_eq!(region_map.columns, oracle.columns);
    assert_eq!(region_map.created_on, oracle.created_on);
}

#[tokio::test]
async fn a_listed_policy_of_any_kind_reads_policy_references() {
    for kind in POLICY_KINDS {
        let (cycle, sent) = read_with(
            World {
                listed_kinds: [kind].into(),
                ..without_policies()
            },
            &["CUST"],
        )
        .await;
        assert!(references_read(&sent) > 0, "{kind}: {sent:#?}");
        assert!(cycle.used_warehouse, "{kind}");
        assert_eq!(
            read(&cycle.states[0].policies).excluded,
            idents(&["EMAIL", "PHONE"]),
            "{kind}"
        );
    }
}

#[tokio::test]
async fn a_policy_created_while_the_cycle_reads_is_read_through_policy_references() {
    let (cycle, sent) = read_with(
        World {
            listed_from: POLICY_KINDS.len(),
            ..without_policies()
        },
        &["CUST"],
    )
    .await;
    assert!(references_read(&sent) > 0, "{sent:#?}");
    assert!(cycle.used_warehouse);
    assert_eq!(
        read(&cycle.states[0].policies).excluded,
        idents(&["EMAIL", "PHONE"])
    );
}

#[tokio::test]
async fn every_kind_policy_references_returns_closes_the_gate() {
    for kind in REFERENCE_KINDS {
        let (cycle, sent) = read_with(
            World {
                extra_table_policy: Some(kind),
                ..without_policies()
            },
            &["REGION_MAP"],
        )
        .await;
        assert!(references_read(&sent) > 0, "{kind}: {sent:#?}");
        assert!(cycle.used_warehouse, "{kind}");
        let state = &cycle.states[0];
        let mirrorable = match &state.policies {
            TablePolicies::Unknown { .. } => false,
            TablePolicies::Read(read) => read.mirrorable(&state.table, &[]).is_ok(),
        };
        assert!(!mirrorable, "{kind}: {state:#?}");
    }
}

#[tokio::test]
async fn a_role_without_a_sweep_privilege_reads_policy_references() {
    for (privilege, kind) in [
        ("APPLY STORAGE LIFECYCLE POLICY", "STORAGE_LIFECYCLE_POLICY"),
        ("APPLY DATA MOVEMENT POLICY", "DATA_MOVEMENT_POLICY"),
    ] {
        let (cycle, sent) = read_with(
            World {
                privileges: PRIVILEGES.into_iter().filter(|p| *p != privilege).collect(),
                extra_table_policy: Some(kind),
                ..without_policies()
            },
            &["REGION_MAP"],
        )
        .await;
        assert!(references_read(&sent) > 0, "{privilege}: {sent:#?}");
        assert!(
            !read(&cycle.states[0].policies).live.is_empty(),
            "{privilege}: {:#?}",
            cycle.states[0].policies
        );
    }
}

#[tokio::test]
async fn a_role_with_only_the_required_privileges_reads_policy_references() {
    let (cycle, sent) = read_with(
        World {
            privileges: PRIVILEGES
                .into_iter()
                .filter(|p| !SWEEP_ONLY_PRIVILEGES.contains(p))
                .collect(),
            extra_table_policy: Some("PRIVACY_POLICY"),
            ..without_policies()
        },
        &["REGION_MAP"],
    )
    .await;
    assert!(references_read(&sent) > 0, "{sent:#?}");
    assert!(cycle.used_warehouse);
    assert!(
        !read(&cycle.states[0].policies).live.is_empty(),
        "{:#?}",
        cycle.states[0].policies
    );
}

#[tokio::test]
async fn a_role_without_a_required_privilege_makes_every_table_unknown() {
    for missing in &PRIVILEGES[..6] {
        let (cycle, sent) = read_with(
            World {
                privileges: PRIVILEGES.into_iter().filter(|p| p != missing).collect(),
                extra_table_policy: Some("PRIVACY_POLICY"),
                ..without_policies()
            },
            &["REGION_MAP", "ORD"],
        )
        .await;
        assert_eq!(references_read(&sent), 0, "{missing}: {sent:#?}");
        for state in &cycle.states {
            let TablePolicies::Unknown { reason } = &state.policies else {
                panic!("{missing}: {state:#?}");
            };
            assert!(reason.contains(missing), "{missing}: {reason}");
        }
    }
}

#[tokio::test]
async fn a_sweep_privilege_revoked_during_the_cycle_never_reads_as_no_policies() {
    for privilege in SWEEP_ONLY_PRIVILEGES {
        let (cycle, _) = read_with(
            World {
                revoked_after_first_walk: Some(privilege),
                ..without_policies()
            },
            &["REGION_MAP"],
        )
        .await;
        assert!(
            matches!(cycle.states[0].policies, TablePolicies::Unknown { .. }),
            "{privilege}: {:#?}",
            cycle.states[0].policies
        );
    }
}

#[tokio::test]
async fn a_required_privilege_revoked_during_the_cycle_makes_the_table_unknown() {
    for privilege in &PRIVILEGES[..6] {
        for world in [
            without_policies(),
            World {
                extra_table_policy: Some("PRIVACY_POLICY"),
                ..without_policies()
            },
        ] {
            let (cycle, _) = read_with(
                World {
                    revoked_after_first_walk: Some(privilege),
                    ..world
                },
                &["REGION_MAP"],
            )
            .await;
            let TablePolicies::Unknown { reason } = &cycle.states[0].policies else {
                panic!("{privilege}: {:#?}", cycle.states[0].policies);
            };
            assert!(reason.contains(privilege), "{privilege}: {reason}");
        }
    }
}

fn role_walks(sent: &[String]) -> usize {
    sent.iter()
        .filter(|s| s.starts_with("show grants to role"))
        .count()
}

#[tokio::test]
async fn privileges_granted_directly_are_read_from_show_grants_on_account_without_a_walk() {
    let (cycle, sent) = read_with(without_policies(), &["REGION_MAP"]).await;
    assert_eq!(role_walks(&sent), 0, "{sent:#?}");
    assert!(sent.iter().any(|s| s == "show grants on account"));
    assert!(!cycle.used_warehouse);
    assert!(matches!(cycle.states[0].policies, TablePolicies::Read(_)));
}

#[tokio::test]
async fn privileges_the_account_listing_does_not_show_are_read_by_the_role_walk() {
    for grants in [Grants::ThroughRole, Grants::AccountShowRefused] {
        let (cycle, sent) = read_with(
            World {
                grants,
                ..without_policies()
            },
            &["REGION_MAP"],
        )
        .await;
        assert!(role_walks(&sent) > 0, "{sent:#?}");
        assert_eq!(references_read(&sent), 0, "{sent:#?}");
        assert!(!cycle.used_warehouse);
        assert!(
            matches!(cycle.states[0].policies, TablePolicies::Read(_)),
            "{:#?}",
            cycle.states[0].policies
        );
    }
}

#[tokio::test]
async fn a_required_privilege_missing_from_both_reads_makes_every_table_unknown() {
    for grants in [
        Grants::Direct,
        Grants::ThroughRole,
        Grants::AccountShowRefused,
    ] {
        for missing in &PRIVILEGES[..6] {
            let (cycle, sent) = read_with(
                World {
                    grants,
                    privileges: PRIVILEGES.into_iter().filter(|p| p != missing).collect(),
                    extra_table_policy: Some("PRIVACY_POLICY"),
                    ..without_policies()
                },
                &["REGION_MAP"],
            )
            .await;
            assert_eq!(references_read(&sent), 0, "{missing}: {sent:#?}");
            let TablePolicies::Unknown { reason } = &cycle.states[0].policies else {
                panic!("{missing}: {:#?}", cycle.states[0].policies);
            };
            assert!(reason.contains(missing), "{missing}: {reason}");
        }
    }
}

#[tokio::test]
async fn required_privileges_granted_directly_and_optional_ones_through_a_role_skip_the_warehouse()
{
    let (cycle, sent) = read_with(
        World {
            grants: Grants::RequiredDirectOptionalThroughRole,
            ..without_policies()
        },
        &["REGION_MAP"],
    )
    .await;
    assert!(role_walks(&sent) > 0, "{sent:#?}");
    assert_eq!(references_read(&sent), 0, "{sent:#?}");
    assert!(!cycle.used_warehouse);
    assert!(matches!(cycle.states[0].policies, TablePolicies::Read(_)));
}
