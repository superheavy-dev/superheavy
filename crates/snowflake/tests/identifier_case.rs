#![cfg(feature = "fake")]

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
};

use superheavy_core::{
    CopyOutcome, Ident, ObjectPath, SourceAdapter, SourceId, SourceInstant, TableRef,
};
use superheavy_snowflake::{
    Client, Error, Rows, SnowflakeSource, SourceError, Stage, StageKind, fake::fake_account,
};
use superheavy_store::MemoryStore;

const CLOCK: &str = "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";
const CASE: &str = "SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE' IN SESSION";
const TABLES: &str = "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000";
const SCHEMAS: &str = "SHOW SCHEMAS HISTORY IN ACCOUNT LIMIT 10000";

fn rows(columns: &[&str], data: &[&[Option<&str>]]) -> Rows {
    Rows {
        columns: columns.iter().map(|s| s.to_string()).collect(),
        rows: data
            .iter()
            .map(|row| row.iter().map(|cell| cell.map(str::to_owned)).collect())
            .collect(),
    }
}

fn listing(table: &str, twins: bool) -> Rows {
    let mut listing: Rows = decode(include_str!("recorded/show_tables_history.json"));
    listing.rows.truncate(1);
    listing.rows[0][0] = Some("0.000000005".into());
    listing.rows[0][1] = Some(table.into());
    listing.rows[0][3] = Some("M2_ADAPTER".into());
    listing.rows[0][7] = Some("0".into());
    if twins {
        let mut twin = listing.rows[0].clone();
        twin[1] = Some("TWIN".into());
        listing.rows.push(twin);
    }
    listing
}

fn columns(table: &str, column: &str) -> Rows {
    let mut columns = decode(include_str!("recorded/show_columns_kinds.json"));
    columns.rows.truncate(1);
    columns.rows[0][0] = Some(table.into());
    columns.rows[0][2] = Some(column.into());
    columns
}

fn decode(json: &str) -> Rows {
    let value: serde_json::Value = serde_json::from_str(json).unwrap();
    Rows {
        columns: serde_json::from_value(value["columns"].clone()).unwrap(),
        rows: serde_json::from_value(value["rows"].clone()).unwrap(),
    }
}

fn case(ignore: bool) -> Rows {
    rows(
        &["key", "value"],
        &[&[
            Some("QUOTED_IDENTIFIERS_IGNORE_CASE"),
            Some(if ignore { "true" } else { "false" }),
        ]],
    )
}

fn time(now: i64) -> Rows {
    rows(&["NOW"], &[&[Some(&now.to_string())]])
}

fn adapter(
    main: Client,
    census: Option<Client>,
    table: &str,
) -> (SnowflakeSource<MemoryStore>, TableRef) {
    let id = SourceId("s".into());
    let source = SnowflakeSource::new(
        main,
        id.clone(),
        MemoryStore::default(),
        Stage {
            database: Ident("D".into()),
            schema: Ident("S".into()),
            name: Ident("STAGE".into()),
            kind: StageKind::Internal,
        },
    );
    let source = if let Some(client) = census {
        source.with_census_client(client)
    } else {
        source
    };
    (
        source,
        TableRef {
            source: id,
            path: ["SUPERHEAVY_TEST", "M2_ADAPTER", table]
                .map(|part| Ident(part.into()))
                .into(),
        },
    )
}

#[tokio::test]
async fn a_copy_of_an_uppercase_table_checks_the_case_setting_before_naming_a_lowercase_column() {
    for ignore in [false, true] {
        let (main, requests) = fake_account(move |sql| {
            Ok(match sql {
                CLOCK => time(1_000),
                CASE => case(ignore),
                TABLES | "SHOW TABLES IN SCHEMA \"SUPERHEAVY_TEST\".\"M2_ADAPTER\" LIMIT 10000" => {
                    listing("T", false)
                }
                "SHOW COLUMNS IN TABLE \"SUPERHEAVY_TEST\".\"M2_ADAPTER\".\"T\"" => {
                    columns("T", "amount")
                }
                "ALTER SESSION SET ENABLE_UNLOAD_PHYSICAL_TYPE_OPTIMIZATION = FALSE" => {
                    Rows::default()
                }
                _ if sql.starts_with(&format!("{CLOCK}, ")) => {
                    rows(&["NOW", "TOKEN"], &[&[Some("1000"), Some("7")]])
                }
                _ if sql.starts_with("REMOVE @") => Rows::default(),
                _ if sql.ends_with(") AS SAME") => rows(&["SAME"], &[&[Some("true")]]),
                _ if sql.starts_with("COPY INTO") => {
                    assert!(
                        sql.contains("SELECT \"amount\"::NUMBER(38,0) AS \"amount\" FROM"),
                        "{sql}"
                    );
                    if ignore {
                        return Err("000904 invalid identifier 'AMOUNT'".into());
                    }
                    rows(&["FILE_NAME", "FILE_SIZE", "ROW_COUNT"], &[])
                }
                _ => panic!("{sql}"),
            })
        })
        .await;
        let (source, table) = adapter(main, None, "T");
        let result = source
            .full_copy(&table, &ObjectPath("staging".into()))
            .await;
        let statements = requests.lock().unwrap();
        if ignore {
            assert!(
                matches!(result, Err(SourceError::IdentifiersIgnoreCase { .. })),
                "{result:?}\n{statements:#?}"
            );
            assert!(!statements.iter().any(|sql| sql.starts_with("COPY INTO")));
        } else {
            assert!(matches!(result, Ok(CopyOutcome::Staged(_))), "{result:?}");
            assert!(statements.iter().any(|sql| sql.starts_with("COPY INTO")));
        }
    }
}

fn containers(schema: bool, data: &[&[Option<&str>]]) -> Rows {
    let mut cols = vec!["name", "created_on", "dropped_on", "retention_time"];
    if schema {
        cols.push("database_name");
    }
    rows(&cols, data)
}

fn filler_schemas(db: &str, start: u32) -> Rows {
    let mut page = containers(true, &[]);
    page.rows = (start..start + 5000)
        .map(|i| {
            vec![
                Some(format!("FILLER_{i:05}")),
                Some("0.000000100".into()),
                Some("0.000000500".into()),
                Some("1".into()),
                Some(db.into()),
            ]
        })
        .collect();
    page
}

#[tokio::test]
async fn a_census_listing_schemas_by_lowercase_database_checks_the_case_setting() {
    for ignore in [false, true] {
        let clock = AtomicI64::new(1000);
        let (main, _) = fake_account(move |sql| {
            Ok(match sql {
                CLOCK => time(clock.fetch_add(1, Ordering::SeqCst)),
                CASE => case(false),
                "SHOW TABLES IN SCHEMA \"SUPERHEAVY_TEST\".\"M2_ADAPTER\" LIMIT 10000" => {
                    listing("T", false)
                }
                "SHOW COLUMNS IN TABLE \"SUPERHEAVY_TEST\".\"M2_ADAPTER\".\"T\"" => {
                    columns("T", "X")
                }
                _ if sql.starts_with(&format!("{CLOCK}, ")) => rows(
                    &["NOW", "TOKEN"],
                    &[&[Some(&clock.load(Ordering::SeqCst).to_string()), Some("7")]],
                ),
                _ => panic!("{sql}"),
            })
        })
        .await;
        let undropped = Arc::new(AtomicBool::new(false));
        let state = undropped.clone();
        let (census, requests) = fake_account(move |sql| {
            Ok(match sql {
                CASE => case(ignore),
                TABLES => listing("T", false),
                "SHOW DATABASES HISTORY LIMIT 10000" => containers(
                    false,
                    &[
                        &[
                            Some("SUPERHEAVY_TEST"),
                            Some("0.000000001"),
                            None,
                            Some("1"),
                        ],
                        &[Some("LOWERDB"), Some("0.000000002"), None, Some("1")],
                        &[Some("lowerdb"), Some("0.000000003"), None, Some("1")],
                        &[Some("FILLER_DB"), Some("0.000000007"), None, Some("1")],
                    ],
                ),
                SCHEMAS => {
                    let mut page = filler_schemas("FILLER_DB", 0);
                    page.rows.extend(filler_schemas("LOWERDB", 5000).rows);
                    page
                }
                "SHOW SCHEMAS HISTORY IN DATABASE \"SUPERHEAVY_TEST\" LIMIT 10000" => containers(
                    true,
                    &[&[
                        Some("M2_ADAPTER"),
                        Some("0.000000004"),
                        None,
                        Some("1"),
                        Some("SUPERHEAVY_TEST"),
                    ]],
                ),
                "SHOW SCHEMAS HISTORY IN DATABASE \"FILLER_DB\" LIMIT 10000" => {
                    filler_schemas("FILLER_DB", 0)
                }
                "SHOW SCHEMAS HISTORY IN DATABASE \"LOWERDB\" LIMIT 10000" => {
                    filler_schemas("LOWERDB", 5000)
                }
                "SHOW SCHEMAS HISTORY IN DATABASE \"lowerdb\" LIMIT 10000" if ignore => {
                    filler_schemas("LOWERDB", 5000)
                }
                "SHOW SCHEMAS HISTORY IN DATABASE \"lowerdb\" LIMIT 10000" => containers(
                    true,
                    &[&[
                        Some("OLD"),
                        Some("0.000000006"),
                        (!state.load(Ordering::SeqCst)).then_some("0.000000500"),
                        Some("1"),
                        Some("lowerdb"),
                    ]],
                ),
                _ => panic!("{sql}"),
            })
        })
        .await;
        let (source, table) = adapter(main, Some(census), "T");
        let tables = &[table];
        let first = source.check_siblings(tables).await;
        if ignore && matches!(first, Err(SourceError::IdentifiersIgnoreCase { .. })) {
            continue;
        }
        assert!(
            first.is_ok() || ignore && matches!(first, Err(SourceError::ContainersUnlisted { .. })),
            "{first:?}"
        );
        let first = &source.poll(tables).await.unwrap()[0];
        assert_eq!(first.lost_since, None);
        undropped.store(true, Ordering::SeqCst);
        let second = source.check_siblings(tables).await;
        if ignore && matches!(second, Err(SourceError::IdentifiersIgnoreCase { .. })) {
            continue;
        }
        assert!(
            second.is_ok()
                || ignore && matches!(second, Err(SourceError::ContainersUnlisted { .. })),
            "{second:?}"
        );
        let second = &source.poll(tables).await.unwrap()[0];
        assert_eq!(
            second.lost_since,
            Some(SourceInstant(1000)),
            "ignore={ignore}\n{:#?}",
            requests.lock().unwrap()
        );
    }
}

#[tokio::test]
async fn a_separate_census_reads_only_the_clock_on_the_main_connection() {
    for (clock_ok, census_error) in [
        (true, None),
        (false, None),
        (true, Some(TABLES)),
        (true, Some("token")),
        (true, Some("old token clock")),
    ] {
        let (main, main_sql) = fake_account(move |sql| match sql {
            CLOCK if clock_ok => Ok(time(1000)),
            CLOCK => Err("000903 main clock failure".into()),
            CASE => Ok(case(true)),
            _ => panic!("{sql}"),
        })
        .await;
        let (census, census_sql) = fake_account(move |sql| match sql {
            TABLES if census_error == Some(TABLES) => Err("000904 restricted detail".into()),
            TABLES => Ok(listing("T", true)),
            _ if sql.starts_with(&format!("{CLOCK}, ")) => {
                if census_error == Some("token") {
                    return Err("000905 restricted detail".into());
                }
                let now = if census_error == Some("old token clock") {
                    "999"
                } else {
                    "1000"
                };
                Ok(rows(
                    &["NOW", "TOKEN", "TOKEN"],
                    &[&[Some(now), Some("7"), Some("8")]],
                ))
            }
            "SHOW DATABASES HISTORY LIMIT 10000" => Ok(containers(false, &[])),
            SCHEMAS => Ok(containers(true, &[])),
            _ => panic!("{sql}"),
        })
        .await;
        let (source, table) = adapter(main, Some(census), "T");
        let result = source.check_siblings(&[table]).await;
        match (clock_ok, census_error) {
            (false, _) => {
                assert!(
                    matches!(result, Err(SourceError::Snowflake(Error::Statement { code, .. })) if code == "000903")
                );
                assert!(census_sql.lock().unwrap().is_empty());
            }
            (true, None) => result.unwrap(),
            (true, Some(TABLES)) => assert!(
                matches!(result, Err(SourceError::Census { operation: "list the account's tables", failure }) if failure.contains("000904") && !failure.contains("restricted detail"))
            ),
            (true, Some("token")) => assert!(
                matches!(result, Err(SourceError::Census { operation: "read change tokens", failure }) if failure.contains("000905") && !failure.contains("restricted detail"))
            ),
            (true, Some("old token clock")) => assert!(
                matches!(result, Err(SourceError::Census { operation: "read change tokens", failure }) if failure == "an unexpected result")
            ),
            _ => unreachable!(),
        }
        assert_eq!(*main_sql.lock().unwrap(), [CLOCK]);
    }
}

#[tokio::test]
async fn the_poll_case_check_follows_the_spelling_of_quoted_names() {
    for (name, quoted, stable) in [
        ("SELECT", "\"SELECT\"", true),
        ("9.A $%", "\"9.A $%\"", true),
        ("A\"B", "\"A\"\"B\"", true),
        ("A\\B", "\"A\\B\"", true),
        ("A\\u0061", "\"A\\u0061\"", false),
        ("MiXeD", "\"MiXeD\"", false),
        ("É", "\"É\"", false),
        ("e\u{301}", "\"e\u{301}\"", false),
    ] {
        let (main, requests) = fake_account(move |sql| {
            Ok(match sql {
                CLOCK => time(1000),
                CASE => case(true),
                "SHOW TABLES IN SCHEMA \"SUPERHEAVY_TEST\".\"M2_ADAPTER\" LIMIT 10000" => {
                    listing(name, false)
                }
                _ if sql.starts_with("SHOW COLUMNS IN TABLE") => {
                    assert_eq!(
                        sql,
                        format!(
                            "SHOW COLUMNS IN TABLE \"SUPERHEAVY_TEST\".\"M2_ADAPTER\".{quoted}"
                        )
                    );
                    columns(name, "X")
                }
                _ if sql.starts_with(&format!("{CLOCK}, ")) => {
                    assert!(
                        sql.contains(&format!("'\"SUPERHEAVY_TEST\".\"M2_ADAPTER\".{quoted}'")),
                        "{sql}"
                    );
                    rows(&["NOW", "TOKEN"], &[&[Some("1000"), Some("7")]])
                }
                _ => panic!("{sql}"),
            })
        })
        .await;
        let (source, table) = adapter(main, None, name);
        let result = source.poll(&[table]).await;
        let requests = requests.lock().unwrap();
        if stable {
            assert!(matches!(
                result.unwrap()[0].observed,
                superheavy_core::Observed::Present { .. }
            ));
            assert!(!requests.iter().any(|r| r == CASE));
        } else {
            assert!(
                matches!(result, Err(SourceError::IdentifiersIgnoreCase { .. })),
                "{name}: {result:?}"
            );
            assert!(requests.iter().any(|r| r == CASE));
            assert!(requests.iter().all(|r| r == CASE || r == CLOCK));
        }
    }
}
