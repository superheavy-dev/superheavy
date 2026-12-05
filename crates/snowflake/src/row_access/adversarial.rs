use std::collections::BTreeSet;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use superheavy_core::SourceId;

use super::*;
use crate::parse_table_name;

const SIGNATURE: &str = "(REGION VARCHAR, AMOUNT NUMBER(38,0))";

const POISONS: &[&str] = &[
    "CURRENT_USER() = 'ALICE'",
    "CURRENT_ACCOUNT() = 'XY12345'",
    "CURRENT_SESSION() = '1'",
    "CURRENT_SECONDARY_ROLES() = '{}'",
    "SYS_CONTEXT('SNOWFLAKE$CURRENT', 'IS_AGENT_ACTIVATED') = 'TRUE'",
    "SYS_CONTEXT('SNOWFLAKE$CURRENT', 'IS_AGENT_ACTIVATED')::BOOLEAN",
    "SYSTEM$GET_TAG_ON_CURRENT_TABLE('DB.SEC.T') = 'x'",
    "SYSTEM$GET_TAG_ON_CURRENT_COLUMN('DB.SEC.T') = 'x'",
    "INVOKER_ROLE() = 'ANALYST'",
    "IS_GRANTED_TO_INVOKER_ROLE('ANALYST')",
    "IS_DATABASE_ROLE_IN_SESSION('DB.ANALYST')",
    "IS_DATABASE_ROLE_IN_SESSION(region)",
    "IS_DATABASE_ROLE_IN_SESSION(CURRENT_ROLE())",
    "IS_DATABASE_ROLE_IN_SESSION('A', 'B')",
    "\"IS_DATABASE_ROLE_IN_SESSION\"('A')",
    "IS_APPLICATION_ROLE_IN_SESSION('A')",
    "EXISTS (SELECT 1 FROM M9 WHERE IS_DATABASE_ROLE_IN_SESSION(UPPER(M9.role_name)))",
    "is_allowed(region)",
    "sec.is_allowed(region)",
    "db.sec.allowed_regions() = region",
    "\"CURRENT_ROLE\"() = 'A'",
    "\"IS_ROLE_IN_SESSION\"('A')",
    "current_rОle() = 'A'",
    "region = $owner",
    "region = ?",
    "region = :1",
    "region = $1",
    "CURRENT_DATE > '2026-01-01'",
    "CURRENT_TIMESTAMP() > '2026-01-01'",
    "CURRENT_TIMESTAMP > '2026-01-01'",
    "LOCALTIMESTAMP > '2026-01-01'",
    "SYSDATE() > '2026-01-01'",
    "region = CURRENT_USER",
    "RANDOM() > 0",
    "CURRENT_ROLE() > 'M'",
    "CURRENT_ROLE() <= 'M'",
    "CURRENT_ROLE() BETWEEN 'A' AND 'M'",
    "CURRENT_ROLE() LIKE 'SALES%'",
    "CURRENT_ROLE() ILIKE 'sales'",
    "CURRENT_ROLE() RLIKE 'S.*'",
    "UPPER(CURRENT_ROLE()) = 'SALES'",
    "CURRENT_ROLE()::VARCHAR = 'SALES'",
    "CAST(CURRENT_ROLE() AS VARCHAR) = 'SALES'",
    "CURRENT_ROLE() = 'SALES' COLLATE 'en-ci'",
    "COLLATE(CURRENT_ROLE(), 'en-ci') = 'sales'",
    "CURRENT_ROLE() || 'X' = 'SALESX'",
    "CURRENT_ROLE() = region",
    "region = CURRENT_ROLE()",
    "CURRENT_ROLE() = amount",
    "CURRENT_ROLE() = 1",
    "CURRENT_ROLE() = NULL",
    "CURRENT_ROLE() IN ('A', region)",
    "CURRENT_ROLE() IN (CURRENT_ROLE())",
    "CURRENT_ROLE() = CURRENT_ROLE()",
    "CURRENT_ROLE() IS NULL",
    "CURRENT_ROLE() IS DISTINCT FROM region",
    "COALESCE(CURRENT_ROLE(), 'ANY') = 'A'",
    "CASE WHEN TRUE THEN CURRENT_ROLE() ELSE 'A' END = 'A'",
    "CASE CURRENT_ROLE() WHEN region THEN TRUE ELSE FALSE END",
    "CASE region WHEN CURRENT_ROLE() THEN TRUE ELSE FALSE END",
    "IS_ROLE_IN_SESSION(region)",
    "IS_ROLE_IN_SESSION(amount)",
    "IS_ROLE_IN_SESSION(CURRENT_ROLE())",
    "IS_ROLE_IN_SESSION('A', 'B')",
    "IS_ROLE_IN_SESSION()",
    "IS_ROLE_IN_SESSION(role => 'A')",
    "IS_ROLE_IN_SESSION(DISTINCT 'A')",
    "CURRENT_ROLE(1) = 'A'",
    "CURRENT_ROLE = 'A'",
    "IS_ROLE_IN_SESSION(UPPER('a'))",
    "IS_ROLE_IN_SESSION('A' || 'B')",
    "IS_ROLE_IN_SESSION($$A$$)",
    "IS_ROLE_IN_SESSION(NULL)",
    "IS_ROLE_IN_SESSION(1)",
    "CURRENT_ROLE() = 'A\\x42'",
    "CURRENT_ROLE() = 'A\\'' OR CURRENT_USER() = 'B'",
    "IFF(IS_ROLE_IN_SESSION('A'), TRUE, FALSE)",
    "NVL(IS_ROLE_IN_SESSION('A'), FALSE)",
    "region:owner = 'A'",
    "region['owner'] = 'A'",
    "(SELECT CURRENT_USER()) = 'A'",
    "(SELECT role_name FROM M9) = 'A'",
    "/* note */ CURRENT_USER() = 'B'",
    "TRUE) OR (CURRENT_USER() = 'B'",
    "amount + 1 > 2",
    "amount % 2 = 0",
    "-amount > 1",
    "COUNT(*) > 0",
    "MAX(amount) OVER () > 0",
    "ARRAY_CONTAINS(region::VARIANT, allowed_regions())",
    "region = X'00'",
    "region = DATE '2026-01-01'",
    "region IN (SELECT role_name, region FROM M9)",
    "region IN UNNEST(['A'])",
    "EXISTS (SELECT 1 FROM M9 m WHERE m.user_name = CURRENT_USER())",
    "EXISTS (SELECT 1 FROM M9 WHERE user_name = current_user)",
    "EXISTS (SELECT 1 FROM M9 WHERE created < current_date)",
    "EXISTS (SELECT 1 FROM M9 WHERE created < localtimestamp)",
    "EXISTS (SELECT 1 FROM M9 WHERE role_name = sysdate)",
    "EXISTS (SELECT 1 FROM M9 WHERE role_name = $owner)",
    "EXISTS (SELECT 1 FROM M9 WHERE role_name = $1)",
    "EXISTS (SELECT CURRENT_ROLE() FROM M9)",
    "EXISTS (SELECT * FROM M9)",
    "EXISTS (SELECT 1 FROM M9 AT(OFFSET => -60) WHERE IS_ROLE_IN_SESSION(role_name))",
    "EXISTS (SELECT 1 FROM M9 BEFORE(STATEMENT => '01a2') WHERE IS_ROLE_IN_SESSION(role_name))",
    "EXISTS (SELECT 1 FROM M9 SAMPLE (10))",
    "EXISTS (SELECT 1 FROM M9 LIMIT 1)",
    "EXISTS (SELECT 1 FROM M9 ORDER BY 1)",
    "EXISTS (SELECT 1 FROM TABLE(my_rows()) t)",
    "EXISTS (SELECT 1 FROM M9 g9 JOIN M8 h9 ON g9.k = h9.k)",
    "EXISTS (SELECT 1 FROM M9, LATERAL FLATTEN(input => M9.roles) f)",
    "EXISTS (SELECT 1 FROM M9, M8 WHERE IS_ROLE_IN_SESSION(role_name))",
    "EXISTS (SELECT 1 FROM (SELECT * FROM M9) s)",
    "EXISTS (WITH c AS (SELECT 1) SELECT 1 FROM M9)",
    "EXISTS (SELECT 1 FROM M9 UNION SELECT 1 FROM M8)",
    "EXISTS (SELECT 1 FROM M9 GROUP BY role_name)",
    "EXISTS (SELECT 1 FROM M9 HAVING COUNT(*) > 0)",
    "EXISTS (SELECT 1 FROM M9 QUALIFY TRUE)",
    "EXISTS (SELECT DISTINCT 1 FROM M9)",
    "EXISTS (SELECT TOP 1 1 FROM M9)",
    "EXISTS (SELECT 1 FROM M9 WHERE zz9.role_name = CURRENT_ROLE())",
    "EXISTS (SELECT 1 FROM a.b.c.d)",
    "EXISTS (SELECT 1 FROM M9 WHERE IS_ROLE_IN_SESSION(M9.role_name || ''))",
    "EXISTS (SELECT 1 FROM M9 WHERE IS_ROLE_IN_SESSION(UPPER(M9.role_name)))",
    "EXISTS (SELECT 1 FROM M9 WHERE M9.role_name LIKE CURRENT_ROLE())",
    "EXISTS (SELECT 1 FROM M9 WHERE M9.role_name > CURRENT_ROLE())",
    "EXISTS (SELECT 1 FROM M9 WHERE IS_ROLE_IN_SESSION(region))",
    "EXISTS (SELECT 1 FROM M9 WHERE M9.owner = CURRENT_ROLE() || '')",
    "EXISTS (SELECT 1 FROM M9 g9(a, b) WHERE IS_ROLE_IN_SESSION(g9.a))",
    "EXISTS (SELECT 1 FROM M9 WHERE EXISTS (SELECT 1 FROM v_users WHERE name = CURRENT_USER()))",
    "IS_ROLE_IN_SESSION('A') -- note\rOR CURRENT_USER() = 'B'",
    "IS_ROLE_IN_SESSION('A') // note\rOR CURRENT_USER() = 'B'",
    "IS_ROLE_IN_SESSION('A') -- note\u{2028}OR CURRENT_USER() = 'B'",
    "IS_ROLE_IN_SESSION('A') -- note\u{85}OR CURRENT_USER() = 'B'",
    "IS_ROLE_IN_SESSION('A')\u{b}OR TRUE",
    "IS_ROLE_IN_SESSION('A')\u{c}OR TRUE",
    "IS_ROLE_IN_SESSION('A') /* /* */ OR CURRENT_USER() = 'B' -- */",
    "IS_ROLE_IN_SESSION('A') /* note */",
    "IS_ROLE_IN_SESSION('A') # OR CURRENT_USER() = 'B'",
    "region = 1",
    "amount = '100'",
    "amount > 'A'",
    "region",
    "amount",
    "IS_ROLE_IN_SESSION('A') = 1",
    "COALESCE(region, 1) = 'A'",
    "CASE WHEN TRUE THEN region ELSE 1 END = 'A'",
    "region IN ('A', 1)",
    "NOT region",
    "region IS TRUE",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE g9.created < '2026-01-01')",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE g9.visible_from IS NOT NULL AND IS_ROLE_IN_SESSION(g9.role_name))",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE g9.label = CURRENT_ROLE())",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE g9.roles IS NOT NULL)",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE g9.no_such_column = 'A')",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE g9.amount_cap = region)",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE g9.region_name = amount)",
    "EXISTS (SELECT 1 FROM SHADOW s WHERE s.k = region AND IS_ROLE_IN_SESSION(s.role_name))",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE EXISTS (SELECT 1 FROM M8 h9 WHERE role_name = CURRENT_ROLE()))",
    "EXISTS (SELECT 1 FROM M9 g9 WHERE EXISTS (SELECT 1 FROM M8 h9 WHERE h9.k = k))",
    "EXISTS (SELECT 1 FROM db2..m x WHERE IS_ROLE_IN_SESSION(x.role_name))",
    "EXISTS (SELECT 1 FROM UNDESCRIBED u WHERE IS_ROLE_IN_SESSION(u.role_name))",
];

const STANDALONE_POISONS: &[&str] = &[
    "unknown_name = 'A'",
    "IS_ROLE_IN_SESSION(role_name)",
    "M9.role_name = CURRENT_ROLE()",
    "db.region = 'A'",
    "CURRENT_ROLE() = 'A'; DROP TABLE t",
    "CURRENT_ROLE() = 'A' CURRENT_USER()",
    "",
];

struct Expectation {
    roles: BTreeSet<String>,
    role_columns: BTreeSet<MappingColumn>,
    database_roles: BTreeSet<String>,
    database_role_columns: BTreeSet<MappingColumn>,
    tables: BTreeSet<TableRef>,
    current_role: bool,
}

struct Generator {
    rng: StdRng,
    aliases: usize,
    expected: Expectation,
    leaves: Vec<String>,
}

fn policy() -> TableRef {
    parse_table_name(&SourceId("acct".into()), "DB.SEC.P").unwrap()
}

fn table(name: &str) -> TableRef {
    parse_table_name(&SourceId("acct".into()), &format!("DB.SEC.{name}")).unwrap()
}

const ROLE_VALUE: &str = "MAPPED_ROLE";

fn described(table: &TableRef) -> Option<TableColumns> {
    let name = table.path.last()?.0.as_str();
    if name == "UNDESCRIBED" || table.path[..2] != policy().path[..2] {
        return None;
    }
    let mut columns: TableColumns = [
        ("ROLE_NAME", "VARCHAR(16777216)"),
        ("REGION_NAME", "VARCHAR(16777216)"),
        ("REGION_CODE", "VARCHAR(2)"),
        ("AMOUNT_CAP", "NUMBER(38,2)"),
        ("USER_NAME", "VARCHAR(16777216)"),
        ("OWNER", "VARCHAR(16777216)"),
        ("K", "VARCHAR(16777216)"),
        ("CREATED", "TIMESTAMP_NTZ(9)"),
        ("VISIBLE_FROM", "TIMESTAMP_LTZ(9)"),
        ("ROLES", "VARIANT"),
        ("LABEL", "VARCHAR(16) COLLATE 'en-ci'"),
    ]
    .into_iter()
    .map(|(c, t)| (Ident(c.into()), t.into()))
    .collect();
    if name == "SHADOW" {
        columns.insert(Ident("REGION".into()), "VARCHAR(16777216)".into());
    }
    Some(columns)
}

const HOLE: char = '\u{1}';

impl Generator {
    fn new(seed: u64) -> Self {
        Generator {
            rng: StdRng::seed_from_u64(seed),
            aliases: 0,
            expected: Expectation {
                roles: BTreeSet::new(),
                role_columns: BTreeSet::new(),
                database_roles: BTreeSet::new(),
                database_role_columns: BTreeSet::new(),
                tables: BTreeSet::new(),
                current_role: false,
            },
            leaves: Vec::new(),
        }
    }

    fn role(&mut self) -> String {
        let role = format!("R{}", self.rng.random_range(0..10));
        self.expected.roles.insert(role.clone());
        role
    }

    fn mapping(&mut self, role_column: bool) -> (String, String) {
        let name = format!("M{}", self.rng.random_range(0..4));
        self.expected.tables.insert(table(&name));
        if role_column {
            self.expected.role_columns.insert(MappingColumn {
                table: table(&name),
                column: Ident("ROLE_NAME".into()),
            });
        }
        self.aliases += 1;
        (name, format!("gen{}", self.aliases))
    }

    fn database_role(&mut self) -> String {
        let role = format!("D{}", self.rng.random_range(0..10));
        self.expected.database_roles.insert(role.clone());
        role
    }

    fn database_role_mapping(&mut self) -> (String, String) {
        let (t, g) = self.mapping(false);
        self.expected.database_role_columns.insert(MappingColumn {
            table: table(&t),
            column: Ident("ROLE_NAME".into()),
        });
        (t, g)
    }

    fn current_role(&mut self) -> &'static str {
        self.expected.current_role = true;
        "CURRENT_ROLE()"
    }

    fn leaf(&mut self, in_subquery: bool) -> String {
        let text = match self.rng.random_range(0..17) {
            15 => format!("IS_DATABASE_ROLE_IN_SESSION('{}')", self.database_role()),
            16 => {
                let (t, g) = self.database_role_mapping();
                format!(
                    "EXISTS (SELECT 1 FROM {t} {g} WHERE {g}.region_name = region AND IS_DATABASE_ROLE_IN_SESSION({g}.role_name))"
                )
            }
            0 => format!("IS_ROLE_IN_SESSION('{}')", self.role()),
            1 => format!("{} = '{}'", self.current_role(), self.role()),
            2 => format!("'{}' <> {}", self.role(), self.current_role()),
            3 => format!(
                "{} {}IN ('{}', '{}')",
                self.current_role(),
                if self.rng.random_bool(0.5) {
                    "NOT "
                } else {
                    ""
                },
                self.role(),
                self.role()
            ),
            4 => "region = 'US'".into(),
            5 => "amount >= 100".into(),
            6 => "region IS NOT NULL".into(),
            7 => "TRUE".into(),
            8 => {
                let (t, g) = self.mapping(true);
                format!(
                    "EXISTS (SELECT 1 FROM {t} {g} WHERE {g}.region_name = region AND IS_ROLE_IN_SESSION({g}.role_name))"
                )
            }
            9 => {
                let (t, g) = self.mapping(true);
                let current_role = self.current_role();
                format!(
                    "EXISTS (SELECT 1 FROM {t} {g} WHERE {g}.role_name = {current_role} AND {g}.amount_cap >= amount)"
                )
            }
            10 => {
                let (t, g) = self.mapping(true);
                format!(
                    "region IN (SELECT {g}.region_name FROM {t} {g} WHERE IS_ROLE_IN_SESSION({g}.role_name))"
                )
            }
            11 => {
                let (t, g) = self.mapping(true);
                let current_role = self.current_role();
                format!("{current_role} IN (SELECT {g}.role_name FROM {t} {g})")
            }
            12 => format!(
                "CASE {} WHEN '{}' THEN TRUE ELSE FALSE END",
                self.current_role(),
                self.role()
            ),
            13 if !in_subquery => {
                let (t, _) = self.mapping(true);
                let current_role = self.current_role();
                format!(
                    "EXISTS (SELECT 1 FROM {t} WHERE role_name = {current_role} AND amount_cap >= amount)"
                )
            }
            _ => format!(
                "IS_ROLE_IN_SESSION('{}') IS NOT DISTINCT FROM TRUE",
                self.role()
            ),
        };
        self.leaves.push(text);
        HOLE.to_string()
    }

    fn boolean(&mut self, depth: u32, in_subquery: bool) -> String {
        if depth == 0 || self.rng.random_bool(0.2) {
            return self.leaf(in_subquery);
        }
        let d = depth - 1;
        match self.rng.random_range(0..7) {
            0 => format!(
                "({} AND {})",
                self.boolean(d, in_subquery),
                self.boolean(d, in_subquery)
            ),
            1 => format!(
                "({} OR {})",
                self.boolean(d, in_subquery),
                self.boolean(d, in_subquery)
            ),
            2 => format!("NOT ({})", self.boolean(d, in_subquery)),
            3 => format!(
                "CASE WHEN {} THEN {} ELSE {} END",
                self.boolean(d, in_subquery),
                self.boolean(d, in_subquery),
                self.boolean(d, in_subquery)
            ),
            4 => format!("COALESCE({}, FALSE)", self.boolean(d, in_subquery)),
            5 => format!(
                "CASE {} WHEN '{}' THEN {} ELSE {} END",
                self.current_role(),
                self.role(),
                self.boolean(d, in_subquery),
                self.boolean(d, in_subquery)
            ),
            _ => {
                let (t, g) = self.mapping(false);
                format!(
                    "EXISTS (SELECT 1 FROM {t} {g} WHERE {g}.region_code = region AND ({}))",
                    self.boolean(d, true)
                )
            }
        }
    }

    fn fill(template: &str, leaves: &[String]) -> String {
        let mut leaves = leaves.iter();
        template
            .chars()
            .map(|c| match c {
                HOLE => leaves.next().unwrap().clone(),
                c => c.to_string(),
            })
            .collect()
    }
}

fn run(body: &str) -> Result<(RoleOnlyBody, RoleOnly), Rejection> {
    let describe = ["P", SIGNATURE, "BOOLEAN", body].map(|s| Some(s.to_string()));
    let classified = classify(&policy(), &describe)?;
    let tables = classified
        .mapping_tables()
        .iter()
        .filter_map(|t| Some((t.clone(), described(t)?)))
        .collect();
    let values = classified
        .name_columns()
        .iter()
        .map(|c| (c.clone(), BTreeSet::from([ROLE_VALUE.to_string()])))
        .collect();
    let role_only = classified.confirm(&tables, &values)?;
    Ok((classified, role_only))
}

fn full_sweep() -> bool {
    std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some()
}

fn cases() -> u64 {
    if full_sweep() { 200_000 } else { 3_000 }
}

#[test]
fn every_poison_is_rejected_on_its_own() {
    for poison in POISONS.iter().chain(STANDALONE_POISONS) {
        assert!(
            matches!(run(poison), Err(Rejection::Unclassifiable(_))),
            "accepted {poison:?}"
        );
    }
}

#[test]
fn whitelisted_bodies_are_role_only_with_exactly_the_roles_they_test() {
    for seed in 0..cases() {
        let mut generator = Generator::new(seed);
        let depth = generator.rng.random_range(0..6);
        let template = generator.boolean(depth, false);
        let body = Generator::fill(&template, &generator.leaves);
        let (classified, role_only) =
            run(&body).unwrap_or_else(|e| panic!("seed {seed}: {e}\n{body}"));
        let expected = &generator.expected;
        let mut roles = expected.roles.clone();
        if !expected.role_columns.is_empty() {
            roles.insert(ROLE_VALUE.into());
        }
        assert_eq!(
            classified.literal_roles(),
            &expected.roles,
            "seed {seed}: {body}"
        );
        assert_eq!(
            classified.role_columns(),
            &expected.role_columns,
            "seed {seed}: {body}"
        );
        assert_eq!(role_only.roles(), &roles, "seed {seed}: {body}");
        let mut database_roles = expected.database_roles.clone();
        if !expected.database_role_columns.is_empty() {
            database_roles.insert(ROLE_VALUE.into());
        }
        assert_eq!(
            classified.literal_database_roles(),
            &expected.database_roles,
            "seed {seed}: {body}"
        );
        assert_eq!(
            classified.database_role_columns(),
            &expected.database_role_columns,
            "seed {seed}: {body}"
        );
        assert_eq!(
            role_only.database_roles(),
            &database_roles,
            "seed {seed}: {body}"
        );
        assert_eq!(
            role_only.mapping_tables(),
            &expected.tables,
            "seed {seed}: {body}"
        );
        assert_eq!(
            role_only.tests_current_role(),
            expected.current_role,
            "seed {seed}: {body}"
        );
    }
}

#[test]
fn one_poisoned_leaf_at_any_depth_makes_the_body_unclassifiable() {
    for seed in 0..cases() {
        let mut generator = Generator::new(seed);
        let depth = generator.rng.random_range(0..6);
        let template = generator.boolean(depth, false);
        let mut leaves = generator.leaves.clone();
        let at = generator.rng.random_range(0..leaves.len());
        let poison = POISONS[(seed as usize) % POISONS.len()];
        leaves[at] = poison.to_string();
        let body = Generator::fill(&template, &leaves);
        assert!(
            matches!(run(&body), Err(Rejection::Unclassifiable(_))),
            "seed {seed}: accepted {body}"
        );
    }
}
