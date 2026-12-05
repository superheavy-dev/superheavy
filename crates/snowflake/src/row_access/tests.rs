use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;
use superheavy_core::{Ident, SourceId, TableRef};

use super::*;
use crate::parse_table_name;

#[derive(Deserialize)]
struct Fixtures {
    row_access: Vec<RowAccessFixture>,
    masking: Vec<MaskingFixture>,
}

#[derive(Deserialize)]
struct RowAccessFixture {
    source: String,
    policy: String,
    describe: Vec<Option<String>>,
    expected: Expected,
}

#[derive(Deserialize)]
struct MaskingFixture {
    source: String,
    signature: String,
    body: String,
    expected: Expected,
}

#[derive(Deserialize, Debug, PartialEq)]
#[serde(untagged)]
enum Expected {
    Unclassifiable(Unclassifiable),
    RoleOnly {
        roles: BTreeSet<String>,
        role_columns: BTreeSet<String>,
        mapping_tables: BTreeSet<String>,
        current_role: bool,
        #[serde(default)]
        tables: BTreeMap<String, BTreeMap<String, String>>,
        #[serde(default)]
        confirmed: bool,
    },
}

#[derive(Deserialize, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Unclassifiable {
    Unclassifiable,
}

fn fixtures() -> Fixtures {
    serde_json::from_str(include_str!("../testdata/policy_bodies.json")).unwrap()
}

fn name(path: &str) -> TableRef {
    parse_table_name(&SourceId("acct".into()), path).unwrap()
}

fn column_name(column: &MappingColumn) -> String {
    format!("{}.{}", dotted(&column.table), column.column.0)
}

fn observed(body: &RoleOnlyBody) -> (BTreeSet<String>, BTreeSet<String>, BTreeSet<String>, bool) {
    (
        body.literal_roles().clone(),
        body.role_columns().iter().map(column_name).collect(),
        body.mapping_tables().iter().map(dotted).collect(),
        body.tests_current_role(),
    )
}

fn tables(
    described: &BTreeMap<String, BTreeMap<String, String>>,
) -> BTreeMap<TableRef, TableColumns> {
    described
        .iter()
        .map(|(table, columns)| {
            let columns = columns
                .iter()
                .map(|(c, t)| (Ident(c.clone()), t.clone()))
                .collect();
            (name(table), columns)
        })
        .collect()
}

fn role_values(body: &RoleOnlyBody) -> BTreeMap<MappingColumn, BTreeSet<String>> {
    body.role_columns()
        .iter()
        .map(|c| (c.clone(), BTreeSet::from([format!("{}_ROLE", c.column.0)])))
        .collect()
}

fn describe(name: &str, signature: &str, body: &str) -> Vec<Option<String>> {
    [name, signature, "BOOLEAN", body]
        .map(|s| Some(s.to_string()))
        .to_vec()
}

#[test]
fn every_row_access_fixture_gets_its_expected_class() {
    let fixtures = fixtures().row_access;
    assert_eq!(fixtures.len(), 44);
    for fixture in fixtures {
        let result = classify(&name(&fixture.policy), &fixture.describe);
        let source = &fixture.source;
        match (result, fixture.expected) {
            (Err(Rejection::Shape(shape)), _) => panic!("{source}: {shape}"),
            (Err(Rejection::Unclassifiable(_)), Expected::Unclassifiable(_)) => {}
            (Err(e), expected) => panic!("{source}: {e}, expected {expected:?}"),
            (Ok(body), Expected::Unclassifiable(_)) => panic!("{source}: accepted {body:?}"),
            (
                Ok(body),
                Expected::RoleOnly {
                    roles,
                    role_columns,
                    mapping_tables,
                    current_role,
                    tables: described,
                    confirmed,
                },
            ) => {
                assert_eq!(
                    observed(&body),
                    (roles.clone(), role_columns, mapping_tables, current_role),
                    "{source}"
                );
                let values = role_values(&body);
                match body.confirm(&tables(&described), &values) {
                    Ok(role_only) => {
                        assert!(confirmed, "{source}: confirmed {role_only:?}");
                        let mut expected = roles;
                        expected.extend(values.into_values().flatten());
                        assert_eq!(role_only.roles(), &expected, "{source}");
                        assert_eq!(role_only.tests_current_role(), current_role, "{source}");
                    }
                    Err(e) => assert!(!confirmed, "{source}: {e}"),
                }
            }
        }
    }
}

#[test]
fn every_published_masking_body_gets_the_class_the_whitelist_gives_it() {
    let fixtures = fixtures().masking;
    assert_eq!(fixtures.len(), 30);
    for fixture in fixtures {
        let source = &fixture.source;
        let result = signature_args(&fixture.signature)
            .expect(source)
            .and_then(|args| classify_body(&name("DB.SECURITY.MASK"), args, &fixture.body));
        match (result, fixture.expected) {
            (Err(_), Expected::Unclassifiable(_)) => {}
            (
                Ok((body, _)),
                Expected::RoleOnly {
                    roles,
                    role_columns,
                    mapping_tables,
                    current_role,
                    ..
                },
            ) => assert_eq!(
                observed(&body),
                (roles, role_columns, mapping_tables, current_role),
                "{source}"
            ),
            (result, expected) => {
                panic!("{source}: {:?}, expected {expected:?}", result.map(|r| r.0))
            }
        }
    }
}

#[test]
fn confirmation_needs_every_mapping_table_and_role_column() {
    let body = classify(
        &name("DB.SEC.P"),
        &describe(
            "P",
            "(REGION VARCHAR)",
            "IS_ROLE_IN_SESSION('ADMIN') OR EXISTS (SELECT 1 FROM ROLE_MAP m \
             WHERE m.region_name = region AND IS_ROLE_IN_SESSION(m.role_name))",
        ),
    )
    .unwrap();
    let column = MappingColumn {
        table: name("DB.SEC.ROLE_MAP"),
        column: Ident("ROLE_NAME".into()),
    };
    let described = BTreeMap::from([(
        name("DB.SEC.ROLE_MAP"),
        TableColumns::from([
            (Ident("ROLE_NAME".into()), "VARCHAR(16777216)".into()),
            (Ident("REGION_NAME".into()), "VARCHAR(16777216)".into()),
        ]),
    )]);
    let values = BTreeMap::from([(
        column,
        BTreeSet::from(["EMEA_SALES".into(), "AMER_SALES".into()]),
    )]);
    assert!(body.confirm(&BTreeMap::new(), &values).is_err());
    assert!(body.confirm(&described, &BTreeMap::new()).is_err());
    assert_eq!(
        body.confirm(&described, &values).unwrap().roles(),
        &BTreeSet::from(["ADMIN".into(), "AMER_SALES".into(), "EMEA_SALES".into()])
    );
}

#[test]
fn table_names_resolve_against_the_policy_schema_and_quoted_names_keep_their_case() {
    let body = classify(
        &name("DB.SEC.P"),
        &describe(
            "P",
            "(\"Region\" VARCHAR)",
            "EXISTS (SELECT 1 FROM a WHERE IS_ROLE_IN_SESSION(a.\"role\")) \
             OR EXISTS (SELECT 1 FROM other.b WHERE b.r = CURRENT_ROLE() AND b.region = \"Region\") \
             OR EXISTS (SELECT 1 FROM db2.s2.\"c\" x WHERE x.r = CURRENT_ROLE())",
        ),
    )
    .unwrap();
    assert_eq!(
        body.mapping_tables().iter().map(dotted).collect::<Vec<_>>(),
        ["DB.OTHER.B", "DB.SEC.A", "DB2.S2.c"]
    );
    assert!(body.role_columns().contains(&MappingColumn {
        table: name("DB.SEC.A"),
        column: Ident("role".into()),
    }));
}

#[test]
fn a_long_chain_of_terms_is_rejected_without_exhausting_the_stack() {
    let chain = |n: usize| {
        (0..n)
            .map(|i| format!("IS_ROLE_IN_SESSION('R{i}')"))
            .collect::<Vec<_>>()
            .join(" OR ")
    };
    let run = |body: String| {
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || classify(&name("DB.SEC.P"), &describe("P", "(A VARCHAR)", &body)))
            .unwrap()
            .join()
            .expect("the classifier must not overflow its stack")
    };
    assert!(run(chain(50)).is_ok());
    assert!(run(format!("{}TRUE", "TRUE OR ".repeat(2_040))).is_err());
    assert!(run(format!("{}TRUE{}", "(".repeat(5_000), ")".repeat(5_000))).is_err());
    for n in [150, 2_000, 30_000] {
        assert!(
            matches!(run(chain(n)), Err(Rejection::Unclassifiable(_))),
            "{n} terms"
        );
    }
}

#[test]
fn an_unexpected_describe_row_is_a_shape_error_not_a_classification() {
    let policy = name("DB.SEC.P");
    let body = "CURRENT_ROLE() = 'A'";
    for row in [
        describe("P", "(A VARCHAR)", body)[..3].to_vec(),
        vec![
            Some("P".into()),
            None,
            Some("BOOLEAN".into()),
            Some(body.into()),
        ],
        describe("Q", "(A VARCHAR)", body),
        describe("P", "A VARCHAR", body),
        [Some("P"), Some("(A VARCHAR)"), Some("VARCHAR"), Some(body)]
            .map(|s| s.map(String::from))
            .to_vec(),
    ] {
        assert!(
            matches!(classify(&policy, &row), Err(Rejection::Shape(_))),
            "{row:?}"
        );
    }
    assert!(matches!(
        classify(&name("SEC.P"), &describe("P", "(A VARCHAR)", body)),
        Err(Rejection::Shape(_))
    ));
}

fn region_map(database_role_column: &str) -> BTreeMap<TableRef, TableColumns> {
    BTreeMap::from([(
        name("DB.SEC.REGION_MAP"),
        TableColumns::from([
            (
                Ident(database_role_column.into()),
                "VARCHAR(16777216)".into(),
            ),
            (Ident("REGION".into()), "VARCHAR(16777216)".into()),
        ]),
    )])
}

#[test]
fn database_role_literals_and_columns_join_roles_p_apart_from_account_roles() {
    let body = classify(
        &name("DB.SEC.P"),
        &describe(
            "P",
            "(R VARCHAR)",
            "IS_ROLE_IN_SESSION('ADMIN') OR IS_DATABASE_ROLE_IN_SESSION('SH_DBR') OR r = 'APAC' \
             OR EXISTS (SELECT 1 FROM REGION_MAP d WHERE d.region = r \
             AND is_database_role_in_session(d.dbrole))",
        ),
    )
    .unwrap();
    let column = MappingColumn {
        table: name("DB.SEC.REGION_MAP"),
        column: Ident("DBROLE".into()),
    };
    assert_eq!(body.literal_roles(), &BTreeSet::from(["ADMIN".into()]));
    assert!(body.role_columns().is_empty());
    assert_eq!(
        body.literal_database_roles(),
        &BTreeSet::from(["SH_DBR".into()])
    );
    assert_eq!(
        body.database_role_columns(),
        &BTreeSet::from([column.clone()])
    );
    assert_eq!(body.name_columns(), BTreeSet::from([column.clone()]));
    let values = BTreeMap::from([(
        column,
        BTreeSet::from(["EMEA_ANALYST".into(), "AMER_ANALYST".into()]),
    )]);
    let role_only = body.confirm(&region_map("DBROLE"), &values).unwrap();
    assert_eq!(role_only.roles(), &BTreeSet::from(["ADMIN".into()]));
    assert_eq!(
        role_only.database_roles(),
        &BTreeSet::from([
            "AMER_ANALYST".into(),
            "EMEA_ANALYST".into(),
            "SH_DBR".into()
        ])
    );
    assert!(!role_only.tests_current_role());
}

#[test]
fn one_mapping_column_can_name_account_roles_and_database_roles() {
    let body = classify(
        &name("DB.SEC.P"),
        &describe(
            "P",
            "(R VARCHAR)",
            "EXISTS (SELECT 1 FROM REGION_MAP d WHERE d.region = r \
             AND (IS_ROLE_IN_SESSION(d.name) OR IS_DATABASE_ROLE_IN_SESSION(d.name)))",
        ),
    )
    .unwrap();
    let column = MappingColumn {
        table: name("DB.SEC.REGION_MAP"),
        column: Ident("NAME".into()),
    };
    assert_eq!(body.role_columns(), &BTreeSet::from([column.clone()]));
    assert_eq!(
        body.database_role_columns(),
        &BTreeSet::from([column.clone()])
    );
    let values = BTreeMap::from([(column, BTreeSet::from(["WEST".into()]))]);
    let role_only = body.confirm(&region_map("NAME"), &values).unwrap();
    assert_eq!(role_only.roles(), &BTreeSet::from(["WEST".into()]));
    assert_eq!(role_only.database_roles(), &BTreeSet::from(["WEST".into()]));
}

#[test]
fn a_body_without_database_roles_tests_none() {
    let body = classify(
        &name("DB.SEC.P"),
        &describe("P", "(R VARCHAR)", "IS_ROLE_IN_SESSION('ADMIN')"),
    )
    .unwrap();
    let role_only = body.confirm(&BTreeMap::new(), &BTreeMap::new()).unwrap();
    assert!(role_only.database_roles().is_empty());
}

#[test]
fn a_qualified_database_role_is_unclassifiable_as_a_literal_or_a_mapped_value() {
    for literal in [
        "DB.SH_DBR",
        "OTHER.SH_DBR",
        "\"DB\".SH_DBR",
        "DB.\"Analyst.East\"",
        ".",
    ] {
        let result = classify(
            &name("DB.SEC.P"),
            &describe(
                "P",
                "(R VARCHAR)",
                &format!("IS_DATABASE_ROLE_IN_SESSION('{literal}')"),
            ),
        );
        assert!(
            matches!(result, Err(Rejection::Unclassifiable(_))),
            "{literal}: {result:?}"
        );
    }
    let body = classify(
        &name("DB.SEC.P"),
        &describe(
            "P",
            "(R VARCHAR)",
            "EXISTS (SELECT 1 FROM REGION_MAP d WHERE d.region = r \
             AND IS_DATABASE_ROLE_IN_SESSION(d.dbrole))",
        ),
    )
    .unwrap();
    let column = MappingColumn {
        table: name("DB.SEC.REGION_MAP"),
        column: Ident("DBROLE".into()),
    };
    let values = BTreeMap::from([(
        column,
        BTreeSet::from(["EMEA_ANALYST".into(), "DB.AMER_ANALYST".into()]),
    )]);
    assert!(matches!(
        body.confirm(&region_map("DBROLE"), &values),
        Err(Rejection::Unclassifiable(_))
    ));
}

#[test]
fn is_database_role_in_session_takes_only_a_role_literal_or_a_mapping_column() {
    for body in [
        "IS_DATABASE_ROLE_IN_SESSION(r)",
        "IS_DATABASE_ROLE_IN_SESSION(CURRENT_ROLE())",
        "IS_DATABASE_ROLE_IN_SESSION('A', 'B')",
        "IS_DATABASE_ROLE_IN_SESSION()",
        "IS_DATABASE_ROLE_IN_SESSION(UPPER('a'))",
        "IS_DATABASE_ROLE_IN_SESSION('A' || 'B')",
        "IS_DATABASE_ROLE_IN_SESSION(NULL)",
        "IS_DATABASE_ROLE_IN_SESSION(1)",
        "\"IS_DATABASE_ROLE_IN_SESSION\"('A')",
        "SNOWFLAKE.CORE.IS_DATABASE_ROLE_IN_SESSION('A')",
        "IS_DATABASE_ROLE_IN_SESSION('A') = 1",
        "IS_APPLICATION_ROLE_IN_SESSION('A')",
        "IS_DATABASE_ROLE_IN_SESSION(role => 'A')",
    ] {
        let result = classify(&name("DB.SEC.P"), &describe("P", "(R VARCHAR)", body))
            .and_then(|b| b.confirm(&BTreeMap::new(), &BTreeMap::new()));
        assert!(
            matches!(result, Err(Rejection::Unclassifiable(_))),
            "{body}: {result:?}"
        );
    }
}
