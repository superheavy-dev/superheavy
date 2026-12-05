//! NUMBER division against the documented rule, computed here with integer arithmetic: the
//! quotient rounded half away from zero to scale max(s1, min(s1 + 6, 12))
//! (https://docs.snowflake.com/en/sql-reference/operators-arithmetic). This checks the
//! translation implements the rule; whether Snowflake follows it is for the golden cases.

mod common;

use common::{add_table, col};
use duckdb::Connection;
use superheavy_translate::{MemoryCatalog, translate};

fn expected(a: i128, s1: u32, b: i128, s2: u32) -> String {
    let scale = s1.max((s1 + 6).min(12));
    let n = a * 10i128.pow(scale + s2 - s1);
    let (q, r) = (n.abs() / b.abs(), n.abs() % b.abs());
    let q = if r >= b.abs() - r { q + 1 } else { q };
    let negative = (n < 0) != (b < 0) && q != 0;
    let digits = format!("{q:0>width$}", width = scale as usize + 1);
    let (int, frac) = digits.split_at(digits.len() - scale as usize);
    format!(
        "{}{int}{}{frac}",
        if negative { "-" } else { "" },
        if scale > 0 { "." } else { "" }
    )
}

fn render(unscaled: i128, scale: u32) -> String {
    let digits = format!("{:0>width$}", unscaled.abs(), width = scale as usize + 1);
    let (int, frac) = digits.split_at(digits.len() - scale as usize);
    let sign = if unscaled < 0 { "-" } else { "" };
    if scale == 0 {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    }
}

#[test]
fn number_division_rounds_half_away_from_zero_at_the_documented_scale() {
    let scales: [(u32, u32); 5] = [(0, 0), (2, 0), (8, 0), (2, 8), (13, 3)];
    let mut state: u64 = 0x5eed;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as i128
    };
    let conn = Connection::open_in_memory().unwrap();
    let mut checked = 0;
    for (s1, s2) in scales {
        let mut catalog = MemoryCatalog::default();
        let path = ["DB", "S", "T"];
        add_table(
            &mut catalog,
            path,
            vec![
                col("A", &format!("NUMBER(30,{s1})")),
                col("B", &format!("NUMBER(20,{s2})")),
            ],
        );
        let session = superheavy_translate::Session::new(
            Some(superheavy_core::Ident("DB".into())),
            Some(superheavy_core::Ident("S".into())),
        );
        let translation = translate("select a / b as q from t", &session, &catalog);
        let sql = translation
            .outcome
            .expect("division translates")
            .unproven_sql()
            .to_string();
        let mut pairs = vec![(1, 3), (2, 3), (-1, 2), (1, -2), (-7, 2), (5, 10), (0, 7)];
        for _ in 0..40 {
            let b = next() % 100_000 - 50_000;
            pairs.push((
                next() * next() % 10i128.pow(15) - 5 * 10i128.pow(14),
                if b == 0 { 1 } else { b },
            ));
        }
        for (a, b) in pairs {
            conn.execute_batch(&format!(
                "CREATE OR REPLACE TABLE db_s_t (\"A\" DECIMAL(30,{s1}), \"B\" DECIMAL(20,{s2})); INSERT INTO db_s_t VALUES ('{}', '{}')",
                render(a, s1),
                render(b, s2)
            ))
            .unwrap();
            let got: String = conn
                .query_row(
                    &format!("SELECT CAST(q AS VARCHAR) FROM ({sql})"),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                got,
                expected(a, s1, b, s2),
                "{} / {}",
                render(a, s1),
                render(b, s2)
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 5 * 47);
}

#[test]
fn division_by_zero_errors_and_null_propagates() {
    let mut catalog = MemoryCatalog::default();
    add_table(
        &mut catalog,
        ["DB", "S", "T"],
        vec![col("A", "NUMBER(10,0)"), col("B", "NUMBER(10,0)")],
    );
    let session = superheavy_translate::Session::new(
        Some(superheavy_core::Ident("DB".into())),
        Some(superheavy_core::Ident("S".into())),
    );
    let sql = translate("select a / b as q from t", &session, &catalog)
        .outcome
        .unwrap()
        .unproven_sql()
        .to_string();
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE db_s_t (\"A\" DECIMAL(10,0), \"B\" DECIMAL(10,0)); INSERT INTO db_s_t VALUES (1, 0)").unwrap();
    assert!(
        conn.query_row(&sql, [], |row| row.get::<_, Option<String>>(0))
            .is_err()
    );
    conn.execute_batch("DELETE FROM db_s_t; INSERT INTO db_s_t VALUES (NULL, 0)")
        .unwrap();
    let null: Option<String> = conn
        .query_row(
            &format!("SELECT CAST(q AS VARCHAR) FROM ({sql})"),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(null, None);
}

#[test]
fn a_column_named_like_a_division_guard_is_read_as_itself_in_a_window_key() {
    let mut catalog = MemoryCatalog::default();
    add_table(
        &mut catalog,
        ["DB", "S", "T"],
        vec![
            col("ID", "NUMBER(10,0)"),
            col("error('Division by zero')", "NUMBER(10,0)"),
            col(
                "(CASE WHEN CAST('Division by zero' AS BOOLEAN) THEN NULL END)",
                "NUMBER(10,0)",
            ),
        ],
    );
    let session = superheavy_translate::Session::new(
        Some(superheavy_core::Ident("DB".into())),
        Some(superheavy_core::Ident("S".into())),
    );
    let sql = translate(
        "select id, rank() over (order by \"error('Division by zero')\") as r from t order by id",
        &session,
        &catalog,
    )
    .outcome
    .unwrap()
    .unproven_sql()
    .to_string();
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE db_s_t (\"ID\" DECIMAL(10,0), \"error('Division by zero')\" DECIMAL(10,0), \"(CASE WHEN CAST('Division by zero' AS BOOLEAN) THEN NULL END)\" DECIMAL(10,0)); INSERT INTO db_s_t VALUES (1, 10, 2), (2, 20, 1)",
    )
    .unwrap();
    let mut stmt = conn
        .prepare(&format!("SELECT CAST(\"R\" AS VARCHAR) FROM ({sql})"))
        .unwrap();
    let ranks: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(ranks, ["1", "2"]);
}
