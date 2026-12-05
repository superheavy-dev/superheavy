use std::collections::{BTreeMap, BTreeSet};

use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_snowflake::{MappingColumn, Rejection, RoleOnly, TableColumns, classify};

fn name(path: &str) -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: path.split('.').map(|p| Ident(p.into())).collect(),
    }
}

fn describe(body: &str) -> Vec<Option<String>> {
    ["P", "(R VARCHAR)", "BOOLEAN", body]
        .map(|s| Some(s.to_string()))
        .to_vec()
}

fn varchar_table(table: &str, columns: &[&str]) -> (TableRef, TableColumns) {
    (
        name(table),
        columns
            .iter()
            .map(|c| (Ident((*c).into()), "VARCHAR(16777216)".to_string()))
            .collect(),
    )
}

fn literal_only(body: &str) -> Result<RoleOnly, Rejection> {
    classify(&name("DB.SEC.P"), &describe(body))
        .and_then(|b| b.confirm(&BTreeMap::new(), &BTreeMap::new()))
}

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

#[test]
fn account_and_database_role_with_one_name_stay_apart() {
    let r = literal_only("IS_ROLE_IN_SESSION('FOO') AND NOT IS_DATABASE_ROLE_IN_SESSION('FOO')")
        .unwrap();
    assert_eq!(r.roles(), &set(&["FOO"]));
    assert_eq!(r.database_roles(), &set(&["FOO"]));
    let r = literal_only("IS_DATABASE_ROLE_IN_SESSION('FOO')").unwrap();
    assert!(r.roles().is_empty(), "{:?}", r.roles());
    assert_eq!(r.database_roles(), &set(&["FOO"]));
}

#[test]
fn qualified_or_dotted_literals_are_unclassifiable() {
    for literal in ["\"A.B\"", "A.", ".A", "DB..R", "\"DB\".\"R\"", "DB . R"] {
        let body = format!("IS_DATABASE_ROLE_IN_SESSION('{literal}')");
        let result = literal_only(&body);
        assert!(
            matches!(result, Err(Rejection::Unclassifiable(_))),
            "{body}: {result:?}"
        );
    }
}

#[test]
fn non_plain_arguments_are_unclassifiable() {
    for body in [
        "IS_DATABASE_ROLE_IN_SESSION('DB\\x2ER')",
        "IS_DATABASE_ROLE_IN_SESSION('X' COLLATE 'en-ci')",
        "IS_DATABASE_ROLE_IN_SESSION(TRIM('X'))",
        "IS_DATABASE_ROLE_IN_SESSION(CAST('X' AS VARCHAR))",
        "IS_DATABASE_ROLE_IN_SESSION('X'::VARCHAR)",
        "IS_DATABASE_ROLE_IN_SESSION(CURRENT_DATABASE())",
        "IS_DATABASE_ROLE_IN_SESSION(r || '')",
        "SEC.IS_DATABASE_ROLE_IN_SESSION('X')",
        "DB.SEC.IS_DATABASE_ROLE_IN_SESSION('X')",
        "IS_DATABASE_ROLE_IN_SESSION('X') /* c */",
        "EXISTS (SELECT 1 FROM MAP m WHERE IS_DATABASE_ROLE_IN_SESSION(UPPER(m.n)))",
        "EXISTS (SELECT 1 FROM MAP m WHERE IS_DATABASE_ROLE_IN_SESSION(m.n || ''))",
    ] {
        let result = classify(&name("DB.SEC.P"), &describe(body)).and_then(|b| {
            b.confirm(
                &BTreeMap::from([varchar_table("DB.SEC.MAP", &["N"])]),
                &BTreeMap::from([(
                    MappingColumn {
                        table: name("DB.SEC.MAP"),
                        column: Ident("N".into()),
                    },
                    set(&["X"]),
                )]),
            )
        });
        assert!(
            matches!(result, Err(Rejection::Unclassifiable(_))),
            "{body}: {result:?}"
        );
    }
}

#[test]
fn dollar_quoted_and_lowercase_calls_never_test_another_name() {
    for body in [
        "IS_DATABASE_ROLE_IN_SESSION($$X$$)",
        "is_database_role_in_session('X')",
        "Is_Database_Role_In_Session('X')",
    ] {
        match literal_only(body) {
            Ok(r) => {
                assert_eq!(r.database_roles(), &set(&["X"]), "{body}");
                assert!(r.roles().is_empty(), "{body}");
            }
            Err(Rejection::Unclassifiable(_)) => {}
            Err(other) => panic!("{body}: {other:?}"),
        }
    }
}

fn mapped(values: &[&str]) -> Result<RoleOnly, Rejection> {
    let body = classify(
        &name("DB.SEC.P"),
        &describe(
            "EXISTS (SELECT 1 FROM MAP m WHERE m.region = r AND IS_DATABASE_ROLE_IN_SESSION(m.n))",
        ),
    )
    .unwrap();
    body.confirm(
        &BTreeMap::from([varchar_table("DB.SEC.MAP", &["N", "REGION"])]),
        &BTreeMap::from([(
            MappingColumn {
                table: name("DB.SEC.MAP"),
                column: Ident("N".into()),
            },
            values.iter().map(|v| v.to_string()).collect(),
        )]),
    )
}

#[test]
fn mapping_values_with_dots_are_rejected_and_others_kept_verbatim() {
    for bad in [&["A.B"][..], &["OK", "\"A.B\""], &["."], &["OK", "x.y.z"]] {
        assert!(
            matches!(mapped(bad), Err(Rejection::Unclassifiable(_))),
            "{bad:?}"
        );
    }
    let odd = [
        "",
        " EAST ",
        "O'BRIEN",
        "a\"b",
        "BACK\\SLASH",
        "east_analyst",
    ];
    let r = mapped(&odd).unwrap();
    assert_eq!(r.database_roles(), &set(&odd));
    assert!(r.roles().is_empty());
    let r = mapped(&[]).unwrap();
    assert!(r.database_roles().is_empty());
}
