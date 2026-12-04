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
    return_type: String,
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

fn source() -> SourceId {
    SourceId("acct".into())
}

fn name(path: &str) -> TableRef {
    parse_table_name(&source(), path).unwrap()
}

fn dotted(path: &[Ident]) -> String {
    path.iter()
        .map(|i| i.0.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

fn observed(result: Result<RoleOnly, String>) -> Expected {
    match result {
        Err(_) => Expected::Unclassifiable(Unclassifiable::Unclassifiable),
        Ok(role_only) => Expected::RoleOnly {
            roles: role_only.literal_roles().clone(),
            role_columns: role_only
                .role_columns()
                .iter()
                .map(|c| format!("{}.{}", dotted(&c.table.path), c.column.0))
                .collect(),
            mapping_tables: role_only
                .mapping_tables()
                .iter()
                .map(|t| dotted(&t.path))
                .collect(),
            current_role: role_only.tests_current_role(),
        },
    }
}

fn describe(name: &str, signature: &str, body: &str) -> Vec<Option<String>> {
    [name, signature, "BOOLEAN", body]
        .map(|s| Some(s.to_string()))
        .to_vec()
}

#[test]
fn every_published_row_access_body_gets_its_expected_class() {
    let fixtures = fixtures().row_access;
    assert_eq!(fixtures.len(), 14);
    for fixture in fixtures {
        let result = classify(&name(&fixture.policy), &fixture.describe);
        if let Err(Rejection::Shape(shape)) = &result {
            panic!("{}: {shape}", fixture.source);
        }
        let result = result.map_err(|e| e.to_string());
        assert_eq!(observed(result), fixture.expected, "{}", fixture.source);
    }
}

#[test]
fn every_published_masking_body_gets_the_class_the_whitelist_gives_it() {
    let fixtures = fixtures().masking;
    assert_eq!(fixtures.len(), 30);
    for fixture in fixtures {
        assert_ne!(fixture.return_type, "", "{}", fixture.source);
        let args = signature_args(&fixture.signature).expect(&fixture.source);
        let result = classify_body(&name("DB.SECURITY.MASK"), args, &fixture.body);
        assert_eq!(observed(result), fixture.expected, "{}", fixture.source);
    }
}

#[test]
fn roles_are_the_literals_plus_every_value_of_the_role_columns() {
    let policy = name("GOVERNANCE.POLICIES.RAP_REGION");
    let role_only = classify(
        &policy,
        &describe(
            "RAP_REGION",
            "(REGION VARCHAR)",
            "IS_ROLE_IN_SESSION('SALES_GLOBAL') OR EXISTS (SELECT 1 FROM ROLE_REGION_MAP m \
             WHERE m.REGION = region AND IS_ROLE_IN_SESSION(m.ROLE_NAME))",
        ),
    )
    .unwrap();
    let column = MappingColumn {
        table: name("GOVERNANCE.POLICIES.ROLE_REGION_MAP"),
        column: Ident("ROLE_NAME".into()),
    };
    assert_eq!(role_only.roles(&BTreeMap::new()), None);
    let values = BTreeMap::from([(
        column,
        BTreeSet::from(["EMEA_SALES".into(), "AMER_SALES".into()]),
    )]);
    assert_eq!(
        role_only.roles(&values),
        Some(BTreeSet::from([
            "AMER_SALES".into(),
            "EMEA_SALES".into(),
            "SALES_GLOBAL".into()
        ]))
    );
}

#[test]
fn table_names_resolve_against_the_policy_schema_and_quoted_names_keep_their_case() {
    let role_only = classify(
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
        role_only
            .mapping_tables()
            .iter()
            .map(|t| dotted(&t.path))
            .collect::<Vec<_>>(),
        ["DB.OTHER.B", "DB.SEC.A", "DB2.S2.c"]
    );
    assert!(role_only.role_columns().contains(&MappingColumn {
        table: name("DB.SEC.A"),
        column: Ident("role".into()),
    }));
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
