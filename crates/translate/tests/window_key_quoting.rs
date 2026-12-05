//! Quoting attacks on the window-key guard rewrite: identifiers and literals that hold quote
//! characters or the guard text, next to a real division guard. Expected answers are derived by
//! hand from three rows: (ID, Q) = (1, 1), (2, 2), (3, 0); only ID 3 divides by zero.

mod common;
mod oracle;

use common::{add_table, col};
use duckdb::Connection;
use superheavy_translate::{MemoryCatalog, translate};

use oracle::{ErrorClass, error_class, run_engine};

const GUARD_COL: &str = "error('Division by zero')";
const REWRITE_COL: &str = "(CASE WHEN CAST('Division by zero' AS BOOLEAN) THEN NULL END)";

enum Want {
    Raises(ErrorClass),
    Rows(Vec<Vec<&'static str>>),
}

#[test]
fn quoted_text_next_to_a_window_key_guard() {
    let mut catalog = MemoryCatalog::default();
    add_table(
        &mut catalog,
        ["DB", "S", "T"],
        vec![
            col("ID", "NUMBER(10,0)"),
            col("Q", "NUMBER(10,0)"),
            col("it's", "NUMBER(10,0)"),
            col("a\"b", "NUMBER(10,0)"),
            col("x\"error('Division by zero')", "NUMBER(10,0)"),
            col(GUARD_COL, "NUMBER(10,0)"),
            col(REWRITE_COL, "NUMBER(10,0)"),
            col("NAME", "VARCHAR"),
        ],
    );
    let session = superheavy_translate::Session::new(
        Some(superheavy_core::Ident("DB".into())),
        Some(superheavy_core::Ident("S".into())),
    );
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE db_s_t (\"ID\" DECIMAL(10,0), \"Q\" DECIMAL(10,0), \"it's\" DECIMAL(10,0), \"a\"\"b\" DECIMAL(10,0), \"x\"\"error('Division by zero')\" DECIMAL(10,0), \"{GUARD_COL}\" DECIMAL(10,0), \"{REWRITE_COL}\" DECIMAL(10,0), \"NAME\" VARCHAR); \
         INSERT INTO db_s_t VALUES (1, 1, 20, 20, 20, 20, 1, 'a'), (2, 2, 10, 10, 10, 10, 2, 'b'), (3, 0, 30, 30, 30, 30, 3, 'c')"
    ))
    .unwrap();
    use Want::*;
    let cases: Vec<(&str, Want)> = vec![
        (
            "select id, rank() over (order by \"it's\", id % q) as r from t",
            Raises(ErrorClass::DivisionByZero),
        ),
        (
            "select id, rank() over (order by \"it's\", id % q) as r from t where q > 0",
            Rows(vec![vec!["1", "2"], vec!["2", "1"]]),
        ),
        (
            "select id, rank() over (order by \"a\"\"b\", id % q) as r from t",
            Raises(ErrorClass::DivisionByZero),
        ),
        (
            "select id, rank() over (order by \"x\"\"error('Division by zero')\") as r from t where q > 0",
            Rows(vec![vec!["1", "2"], vec!["2", "1"]]),
        ),
        (
            "select id, rank() over (order by \"x\"\"error('Division by zero')\", id % q) as r from t",
            Raises(ErrorClass::DivisionByZero),
        ),
        (
            "select id, rank() over (partition by concat(name, '\"') order by id % q) as r from t",
            Raises(ErrorClass::DivisionByZero),
        ),
        (
            "select id, rank() over (partition by concat(name, '\"') order by id % q) as r from t where q > 0",
            Rows(vec![vec!["1", "1"], vec!["2", "1"]]),
        ),
        (
            "select id, rank() over (order by \"error('Division by zero')\" desc) as r from t",
            Rows(vec![vec!["1", "2"], vec!["2", "3"], vec!["3", "1"]]),
        ),
        (
            "select id, rank() over (order by \"(CASE WHEN CAST('Division by zero' AS BOOLEAN) THEN NULL END)\") as r from t",
            Rows(vec![vec!["1", "1"], vec!["2", "2"], vec!["3", "3"]]),
        ),
        (
            "select id, rank() over (order by name || '''', id % q) as r from t",
            Raises(ErrorClass::DivisionByZero),
        ),
        (
            "select id, rank() over (order by name || 'error(''Division by zero'')', id % q) as r from t where q > 0",
            Rows(vec![vec!["1", "1"], vec!["2", "2"]]),
        ),
        (
            "select id, rank() over (order by \"error('Division by zero')\", id % q) as r from t",
            Raises(ErrorClass::DivisionByZero),
        ),
        (
            "select id, rank() over (order by \"error('Division by zero')\" / q) as r from t where q > 0",
            Rows(vec![vec!["1", "2"], vec!["2", "1"]]),
        ),
        (
            "select id, rank() over (partition by cast(name as boolean) order by id) as r from t",
            Raises(ErrorClass::Conversion),
        ),
    ];
    let mut failures = Vec::new();
    for (sql, want) in cases {
        let t = translate(sql, &session, &catalog);
        let duck = match &t.outcome {
            Ok(c) => c.unproven_sql().to_string(),
            Err(r) => {
                eprintln!("REFUSED {sql}: {r:?}");
                continue;
            }
        };
        let got = run_engine(&conn, &duck);
        let verdict = match (&want, &got) {
            (Raises(class), Err(e)) if error_class(e) == Some(*class) => "OK",
            (Raises(_), Err(_)) => "FALLBACK",
            (Raises(_), Ok(_)) => "WRONG",
            (Rows(_), Err(_)) => "FALLBACK",
            (Rows(rows), Ok(r)) => {
                let mut ours: Vec<Vec<String>> = r
                    .rows
                    .iter()
                    .map(|row| row.iter().map(|v| v.clone().unwrap_or_default()).collect())
                    .collect();
                ours.sort();
                let theirs: Vec<Vec<String>> = rows
                    .iter()
                    .map(|row| row.iter().map(|v| v.to_string()).collect())
                    .collect();
                if ours == theirs { "OK" } else { "WRONG" }
            }
        };
        let shown = match &got {
            Ok(r) => format!("{:?}", r.rows),
            Err(e) => e.lines().next().unwrap_or("").to_string(),
        };
        eprintln!("{verdict:8} {sql}\n    => {shown}\n    {duck}");
        if verdict != "OK" {
            failures.push(format!("{verdict} {sql}: {shown}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
