//! Review repros: statements the shipped allowlist serves whose DuckDB answer differs from
//! Snowflake 10.43.102. Expected answers were recorded live from Snowflake over the same rows
//! (as VALUES lists); none are computed through the translator.

mod oracle;

use duckdb::Connection;
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    Allowlist, ColumnDef, Lookup, MemoryCatalog, Session, SqlType, TableDef, TimestampMapping,
    translate,
};

use oracle::run_engine;

enum Snowflake {
    Rows(&'static [&'static [Option<&'static str>]]),
    Error(&'static str),
}

const NO_ORDER: &str =
    "002305 (42601): SQL compilation error: Window frame requires an ORDER BY clause.";

type Table = (
    &'static str,
    &'static [(&'static str, &'static str)],
    &'static [&'static [Option<&'static str>]],
);

const TABLES: &[Table] = &[
    (
        "V3",
        &[
            ("ID", "NUMBER(38,0)"),
            ("G", "VARCHAR"),
            ("A", "NUMBER(12,2)"),
        ],
        &[
            &[Some("1"), Some("x"), Some("1")],
            &[Some("2"), Some("x"), Some("2")],
            &[Some("3"), Some("y"), Some("3")],
            &[Some("4"), Some("x"), Some("4")],
        ],
    ),
    (
        "NEG",
        &[("ID", "NUMBER(38,0)"), ("A", "NUMBER(12,2)")],
        &[
            &[Some("1"), Some("-1.00")],
            &[Some("2"), Some("-1.00")],
            &[Some("3"), Some("-0.01")],
            &[Some("4"), Some("-2.00")],
            &[Some("5"), Some("1.00")],
            &[Some("6"), None],
        ],
    ),
    (
        "R",
        &[("R", "VARCHAR"), ("S", "VARCHAR"), ("A", "NUMBER(12,2)")],
        &[
            &[Some("x"), Some("p"), Some("1")],
            &[Some("x"), Some("q"), Some("2")],
            &[Some("y"), Some("p"), Some("3")],
            &[None, Some("p"), Some("4")],
        ],
    ),
];

const CASES: &[(&str, &str, Snowflake)] = &[
    (
        "rows-frame-without-order-by-in-a-partition",
        "SELECT id, SUM(a) OVER (PARTITION BY g ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM v3 ORDER BY id",
        Snowflake::Error(NO_ORDER),
    ),
    (
        "rows-frame-without-order-by",
        "SELECT id, SUM(a) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM v3 ORDER BY id",
        Snowflake::Error(NO_ORDER),
    ),
    (
        "unbounded-rows-frame-without-order-by",
        "SELECT id, SUM(a) OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS s FROM v3 ORDER BY id",
        Snowflake::Error(NO_ORDER),
    ),
    (
        "rollup-over-no-rows-returns-no-rows",
        "SELECT r, s, SUM(a) AS revenue FROM r WHERE r = 'none' GROUP BY ROLLUP (r, s)",
        Snowflake::Rows(&[]),
    ),
    (
        "grouping-sets-with-empty-set-over-no-rows-returns-no-rows",
        "SELECT r, COUNT(*) AS n, GROUPING(r, s) AS g FROM r WHERE r = 'none' GROUP BY GROUPING SETS ((r, s), (r), ())",
        Snowflake::Rows(&[]),
    ),
    (
        "windowed-average-truncates-negative-toward-zero",
        "SELECT id, AVG(a) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS m FROM (SELECT id, SUM(a) AS a FROM neg GROUP BY id) t ORDER BY id",
        Snowflake::Rows(&[
            &[Some("1"), Some("-1.00000")],
            &[Some("2"), Some("-1.00000")],
            &[Some("3"), Some("-0.67000")],
            &[Some("4"), Some("-1.00333")],
            &[Some("5"), Some("-0.33666")],
            &[Some("6"), Some("-0.50000")],
        ]),
    ),
    (
        "duplicate-grouping-sets-keep-duplicates",
        "SELECT r, COUNT(*) AS n FROM r GROUP BY GROUPING SETS ((r), (r), ()) ORDER BY r, n",
        Snowflake::Rows(&[
            &[Some("x"), Some("2")],
            &[Some("x"), Some("2")],
            &[Some("y"), Some("1")],
            &[Some("y"), Some("1")],
            &[None, Some("1")],
            &[None, Some("1")],
            &[None, Some("4")],
        ]),
    ),
];

fn setup(reverse: bool) -> (MemoryCatalog, Connection) {
    let mut catalog = MemoryCatalog::default();
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("SET default_null_order = 'nulls_last'")
        .unwrap();
    for (name, columns, rows) in TABLES {
        let relation = format!("review_{}", name.to_lowercase());
        catalog.insert(
            ["GOLDEN", "PUBLIC", name],
            Lookup::Table(TableDef {
                table: TableRef {
                    source: SourceId("review".into()),
                    path: ["GOLDEN", "PUBLIC", name].map(|p| Ident(p.into())).to_vec(),
                },
                engine_relation: relation.clone(),
                columns: columns
                    .iter()
                    .map(|(c, t)| ColumnDef {
                        name: Ident((*c).into()),
                        source_type: (*t).into(),
                        collation: None,
                        protected: false,
                    })
                    .collect(),
            }),
        );
        let types: Vec<String> = columns
            .iter()
            .map(|(_, t)| {
                SqlType::parse(t, TimestampMapping::Ntz)
                    .and_then(SqlType::duckdb)
                    .unwrap()
            })
            .collect();
        let cols: Vec<String> = columns
            .iter()
            .zip(&types)
            .map(|((c, _), ty)| format!("\"{c}\" {ty}"))
            .collect();
        let mut ddl = format!("CREATE TABLE {relation} ({});", cols.join(", "));
        let mut rows: Vec<&&[Option<&str>]> = rows.iter().collect();
        if reverse {
            rows.reverse();
        }
        for row in rows {
            let vals: Vec<String> = row
                .iter()
                .zip(&types)
                .map(|(v, ty)| match v {
                    None => "NULL".into(),
                    Some(v) => format!("CAST('{v}' AS {ty})"),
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

fn failures(reverse: bool) -> Vec<String> {
    let (catalog, conn) = setup(reverse);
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
        let got = result.rows;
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
                        "{name}: served {got:?}, Snowflake returns {want:?}\n  {sql}"
                    ));
                }
            }
        }
    }
    failures
}

#[test]
fn served_statements_answer_as_snowflake_does() {
    let f = failures(false);
    assert!(f.is_empty(), "{}", f.join("\n"));
}

#[test]
fn served_statements_answer_as_snowflake_does_whatever_the_row_order() {
    let f = failures(true);
    assert!(f.is_empty(), "{}", f.join("\n"));
}
