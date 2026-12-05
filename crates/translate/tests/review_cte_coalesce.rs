//! Review repros: statements the shipped allowlist serves whose DuckDB answer differs from
//! Snowflake 10.43.102. Expected answers were recorded live from Snowflake over the same rows as
//! golden/bi-shapes.toml (ORDERS, CUSTOMERS); none are computed through the translator.

mod oracle;

use duckdb::Connection;
use serde::Deserialize;
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    Allowlist, ColumnDef, Lookup, MemoryCatalog, Session, SqlType, TableDef, TimestampMapping,
    translate,
};

use oracle::{NULL, run_engine};

#[derive(Deserialize)]
struct Area {
    table: Vec<TableSpec>,
}

#[derive(Deserialize)]
struct TableSpec {
    name: String,
    columns: Vec<ColumnSpec>,
    rows: Vec<Vec<String>>,
}

#[derive(Deserialize)]
struct ColumnSpec {
    name: String,
    #[serde(rename = "type")]
    source_type: String,
}

enum Snowflake {
    Rows(&'static [&'static [Option<&'static str>]]),
    Error(&'static str),
}

const CASES: &[(&str, &str, Snowflake)] = &[
    (
        "coalesce-scale-2-with-number-38-0",
        "SELECT id, COALESCE(amount, customer_id) AS x FROM orders ORDER BY id",
        Snowflake::Rows(&[
            &[Some("1"), Some("100.00")],
            &[Some("2"), Some("100.00")],
            &[Some("3"), Some("50.50")],
            &[Some("4"), Some("75.25")],
            &[Some("5"), Some("20.00")],
            &[Some("6"), Some("5.00")],
            &[Some("7"), Some("11.00")],
            &[Some("8"), Some("12.34")],
        ]),
    ),
    (
        "duplicate-cte-name-first-wins",
        "WITH a AS (SELECT 'first' AS x), a AS (SELECT 'second' AS x) SELECT x FROM a",
        Snowflake::Rows(&[&[Some("first")]]),
    ),
    (
        "duplicate-cte-name-differing-in-case",
        "WITH a AS (SELECT 'first' AS x), A AS (SELECT 'second' AS x) SELECT x FROM a",
        Snowflake::Rows(&[&[Some("first")]]),
    ),
    (
        "nested-cte-does-not-shadow-outer-cte",
        "WITH b AS (SELECT 1 AS id), a AS (WITH b AS (SELECT id FROM orders) SELECT COUNT(*) AS n FROM b) SELECT n FROM a",
        Snowflake::Rows(&[&[Some("1")]]),
    ),
    (
        "cte-body-naming-itself-is-recursive",
        "WITH orders AS (SELECT id FROM orders WHERE region IN ('West')) SELECT COUNT(*) AS n FROM orders",
        Snowflake::Error("1100 SQL compilation error: 'ORDERS' is an invalid Recursive CTE"),
    ),
    (
        "cte-body-naming-itself-in-a-derived-table",
        "WITH orders AS (SELECT id FROM (SELECT id FROM orders) d) SELECT COUNT(*) AS n FROM orders",
        Snowflake::Error("1100 SQL compilation error: 'ORDERS' is an invalid Recursive CTE"),
    ),
];

fn setup() -> (MemoryCatalog, Connection) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("golden/bi-shapes.toml");
    let area: Area = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let mut catalog = MemoryCatalog::default();
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("SET default_null_order = 'nulls_last'")
        .unwrap();
    for t in &area.table {
        let relation = format!("review_{}", t.name.to_lowercase());
        catalog.insert(
            ["GOLDEN", "PUBLIC", &t.name],
            Lookup::Table(TableDef {
                table: TableRef {
                    source: SourceId("review".into()),
                    path: ["GOLDEN", "PUBLIC", &t.name]
                        .map(|p| Ident(p.into()))
                        .to_vec(),
                },
                engine_relation: relation.clone(),
                columns: t
                    .columns
                    .iter()
                    .map(|c| ColumnDef {
                        name: Ident(c.name.clone()),
                        source_type: c.source_type.clone(),
                        collation: None,
                        protected: false,
                    })
                    .collect(),
            }),
        );
        let types: Vec<String> = t
            .columns
            .iter()
            .map(|c| {
                SqlType::parse(&c.source_type, TimestampMapping::Ntz)
                    .and_then(SqlType::duckdb)
                    .unwrap()
            })
            .collect();
        let cols: Vec<String> = t
            .columns
            .iter()
            .zip(&types)
            .map(|(c, ty)| format!("\"{}\" {ty}", c.name))
            .collect();
        let mut ddl = format!("CREATE TABLE {relation} ({});", cols.join(", "));
        for row in &t.rows {
            let vals: Vec<String> = row
                .iter()
                .zip(&types)
                .map(|(v, ty)| {
                    if v == NULL {
                        "NULL".into()
                    } else {
                        format!("CAST('{}' AS {ty})", v.replace('\'', "''"))
                    }
                })
                .collect();
            ddl.push_str(&format!(
                "INSERT INTO {relation} VALUES ({});",
                vals.join(", ")
            ));
        }
        conn.execute_batch(&ddl).unwrap();
    }
    (catalog, conn)
}

#[test]
fn served_statements_answer_as_snowflake_does() {
    let (catalog, conn) = setup();
    let allowlist = Allowlist::shipped();
    let session = Session::new(Some(Ident("GOLDEN".into())), Some(Ident("PUBLIC".into())));
    let mut failures = Vec::new();
    for (name, sql, snowflake) in CASES {
        let translation = translate(sql, &session, &catalog);
        let Ok(servable) = allowlist.admit(&translation) else {
            continue;
        };
        let Ok(result) = run_engine(&conn, servable.sql()) else {
            continue;
        };
        let got: Vec<Vec<Option<String>>> = result.rows;
        match snowflake {
            Snowflake::Error(e) => failures.push(format!(
                "{name}: served {got:?} where Snowflake fails with {e:?}\n  {sql}"
            )),
            Snowflake::Rows(want) => {
                let want: Vec<Vec<Option<String>>> = want
                    .iter()
                    .map(|r| r.iter().map(|v| v.map(str::to_owned)).collect())
                    .collect();
                if got != want {
                    failures.push(format!(
                        "{name}: served {got:?} ({:?}), Snowflake returns {want:?}\n  {sql}",
                        result.columns
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
