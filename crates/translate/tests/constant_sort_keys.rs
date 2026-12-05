//! Adversarial cases for constant sort keys and raising expressions in window keys. Each
//! expectation is Snowflake's answer derived by hand from the SALES rows in the generator:
//! QTY is 0 only for ID 6, FLAG_TEXT is 'maybe' only for ID 10, ID 4 is NULL in most columns.

mod generator;
mod oracle;

use std::fmt::Write as _;

use duckdb::Connection;
use superheavy_translate::{Allowlist, translate};

use oracle::{ErrorClass, error_class, run_engine};

enum Sf {
    Error(ErrorClass),
    Ordered(Vec<Vec<&'static str>>),
    Unordered(Vec<Vec<&'static str>>),
    Count(usize),
    Info,
}

use ErrorClass::{Conversion, DivisionByZero};
use Sf::*;

fn cases() -> Vec<(&'static str, &'static str, Sf)> {
    let all_rank_one_but_6: Vec<Vec<&str>> =
        ["1", "2", "3", "4", "5", "7", "8", "9", "10", "11", "12"]
            .into_iter()
            .map(|id| vec![id, "1"])
            .collect();
    let ids = |v: &[&'static str]| v.iter().map(|i| vec![*i]).collect::<Vec<_>>();
    let ids_1_12 = ids(&[
        "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12",
    ]);
    let all = [
        "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12",
    ];
    vec![
        (
            "C01 NULL then key + LIMIT",
            "SELECT id FROM sales ORDER BY NULL, id DESC LIMIT 3",
            Ordered(ids(&["12", "11", "10"])),
        ),
        (
            "C02 text then key",
            "SELECT id FROM sales ORDER BY 'x', id",
            Ordered(ids_1_12.clone()),
        ),
        (
            "C03 key then text + LIMIT",
            "SELECT id FROM sales ORDER BY id DESC, 'x' LIMIT 2",
            Ordered(ids(&["12", "11"])),
        ),
        (
            "C04 text only + LIMIT",
            "SELECT id FROM sales ORDER BY 'x' LIMIT 3",
            Count(3),
        ),
        (
            "C05 NULL only",
            "SELECT id FROM sales ORDER BY NULL",
            Unordered(ids_1_12.clone()),
        ),
        (
            "C06 concat constant",
            "SELECT id FROM sales ORDER BY 'a' || 'b', id",
            Ordered(ids_1_12.clone()),
        ),
        (
            "C07 parenthesised text",
            "SELECT id FROM sales ORDER BY ('x'), id",
            Ordered(ids_1_12.clone()),
        ),
        (
            "C08 typed NULL",
            "SELECT id FROM sales ORDER BY CAST(NULL AS NUMBER), id",
            Ordered(ids_1_12.clone()),
        ),
        (
            "C09 NULL NULLS FIRST",
            "SELECT id FROM sales ORDER BY NULL NULLS FIRST, id DESC LIMIT 2",
            Ordered(ids(&["12", "11"])),
        ),
        (
            "C10 text DESC NULLS LAST",
            "SELECT id FROM sales ORDER BY 'z' DESC NULLS LAST, id LIMIT 2",
            Ordered(ids(&["1", "2"])),
        ),
        (
            "C11 digit string is not a position",
            "SELECT id, -id AS n FROM sales ORDER BY '2', id LIMIT 2",
            Ordered(vec![vec!["1", "-1"], vec!["2", "-2"]]),
        ),
        (
            "C12 DISTINCT + NULL",
            "SELECT DISTINCT store_id FROM sales ORDER BY NULL",
            Unordered(vec![
                vec!["1"],
                vec!["2"],
                vec!["3"],
                vec!["4"],
                vec!["5"],
                vec!["\\N"],
            ]),
        ),
        (
            "C13 DISTINCT + text + key",
            "SELECT DISTINCT store_id FROM sales ORDER BY 'x', store_id DESC NULLS LAST LIMIT 2",
            Ordered(ids(&["5", "4"])),
        ),
        (
            "C14 GROUP BY + NULL",
            "SELECT store_id, COUNT(*) AS n FROM sales GROUP BY store_id ORDER BY NULL, store_id NULLS LAST LIMIT 2",
            Ordered(vec![vec!["1", "3"], vec!["2", "3"]]),
        ),
        (
            "C15 TOP + text",
            "SELECT TOP 2 id FROM sales ORDER BY 'x', id DESC",
            Ordered(ids(&["12", "11"])),
        ),
        (
            "C16 subquery NULL + LIMIT",
            "SELECT COUNT(*) AS n FROM (SELECT id FROM sales ORDER BY NULL LIMIT 3)",
            Ordered(ids(&["3"])),
        ),
        (
            "C17 subquery text + key + LIMIT",
            "SELECT id FROM (SELECT id FROM sales ORDER BY 'x', id DESC LIMIT 3) ORDER BY id",
            Ordered(ids(&["10", "11", "12"])),
        ),
        (
            "C18 UNION ALL + text",
            "SELECT id FROM sales UNION ALL SELECT id FROM stores ORDER BY 'x'",
            Count(18),
        ),
        (
            "C19 UNION ALL + NULL + position",
            "SELECT id FROM sales UNION ALL SELECT id FROM stores ORDER BY NULL, 1 DESC LIMIT 2",
            Ordered(ids(&["12", "11"])),
        ),
        (
            "C20 dollar-quoted",
            "SELECT id FROM sales ORDER BY $$x$$, id",
            Ordered(ids_1_12.clone()),
        ),
        (
            "C21 window ROW_NUMBER ORDER BY NULL",
            "SELECT COUNT(DISTINCT r) AS n FROM (SELECT ROW_NUMBER() OVER (ORDER BY NULL) AS r FROM sales)",
            Ordered(ids(&["12"])),
        ),
        (
            "C22 window RANK ORDER BY text",
            "SELECT id, RANK() OVER (ORDER BY 'x') AS r FROM sales",
            Unordered(ids_1_12.iter().map(|r| vec![r[0], "1"]).collect()),
        ),
        (
            "C23 window + top-level NULL",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) AS r FROM sales ORDER BY NULL, r LIMIT 2",
            Ordered(vec![vec!["12", "1"], vec!["11", "2"]]),
        ),
        (
            "C24 window SUM ORDER BY NULL",
            "SELECT id, SUM(id) OVER (ORDER BY NULL) AS s FROM sales",
            Info,
        ),
        (
            "C25 QUALIFY + text",
            "SELECT id FROM sales QUALIFY ROW_NUMBER() OVER (ORDER BY id) <= 2 ORDER BY 'x', id",
            Ordered(ids(&["1", "2"])),
        ),
        (
            "C26 alias of constant",
            "SELECT 'x' AS c, id FROM sales ORDER BY c, id LIMIT 2",
            Ordered(vec![vec!["x", "1"], vec!["x", "2"]]),
        ),
        (
            "C27 empty string",
            "SELECT id FROM sales ORDER BY '', id LIMIT 1",
            Ordered(ids(&["1"])),
        ),
        (
            "C28 typed DATE literal",
            "SELECT id FROM sales ORDER BY DATE '2024-01-01', id LIMIT 1",
            Ordered(ids(&["1"])),
        ),
        (
            "C29 TRUE literal",
            "SELECT id FROM sales ORDER BY TRUE, id LIMIT 1",
            Ordered(ids(&["1"])),
        ),
        (
            "D01 window PARTITION BY id/qty",
            "SELECT id, RANK() OVER (PARTITION BY id / qty ORDER BY id) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D02 same, zero row filtered",
            "SELECT id, RANK() OVER (PARTITION BY id / qty ORDER BY id) AS r FROM sales WHERE id <> 6",
            Unordered(all_rank_one_but_6.clone()),
        ),
        (
            "D03 same, empty input",
            "SELECT id, RANK() OVER (PARTITION BY id / qty ORDER BY id) AS r FROM sales WHERE id > 100",
            Unordered(vec![]),
        ),
        (
            "D04 window ORDER BY modulo",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id % qty, id) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D05 window ORDER BY float division",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY score / qty, id) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D06 window PARTITION BY bool cast",
            "SELECT id, RANK() OVER (PARTITION BY CAST(flag_text AS BOOLEAN) ORDER BY id) AS r FROM sales",
            Error(Conversion),
        ),
        (
            "D07 bool cast, bad row filtered",
            "SELECT id, RANK() OVER (PARTITION BY CAST(flag_text AS BOOLEAN) ORDER BY id) AS r FROM sales WHERE id <> 10",
            Unordered(vec![
                vec!["1", "1"],
                vec!["3", "2"],
                vec!["7", "3"],
                vec!["9", "4"],
                vec!["11", "5"],
                vec!["2", "1"],
                vec!["5", "2"],
                vec!["6", "3"],
                vec!["8", "4"],
                vec!["12", "5"],
                vec!["4", "1"],
            ]),
        ),
        (
            "D08 constant 1/0 in PARTITION BY",
            "SELECT id, RANK() OVER (PARTITION BY 1 / 0 ORDER BY id) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D09 column/0 in window ORDER BY",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id / 0) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D10 column%0 in window ORDER BY",
            "SELECT id, RANK() OVER (ORDER BY id % 0) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D11 constant bad bool cast in ORDER BY",
            "SELECT id, RANK() OVER (ORDER BY CAST('maybe' AS BOOLEAN)) AS r FROM sales",
            Error(Conversion),
        ),
        (
            "D12 constant bad bool cast in PARTITION BY",
            "SELECT id, RANK() OVER (PARTITION BY CAST('maybe' AS BOOLEAN) ORDER BY id) AS r FROM sales",
            Error(Conversion),
        ),
        (
            "D13 constant 1/0 PARTITION BY over empty input",
            "SELECT id, RANK() OVER (PARTITION BY 1 / 0 ORDER BY id) AS r FROM sales WHERE id > 100",
            Info,
        ),
        (
            "D14 float score/0 in window ORDER BY",
            "SELECT id, RANK() OVER (ORDER BY score / 0) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D15 qty/(qty-qty) PARTITION BY",
            "SELECT id, RANK() OVER (PARTITION BY qty / (qty - qty) ORDER BY id) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D16 QUALIFY window ORDER BY id/qty",
            "SELECT id FROM sales QUALIFY RANK() OVER (ORDER BY id / qty) = 1",
            Error(DivisionByZero),
        ),
        (
            "D17 select-list division + window key division",
            "SELECT id, id / qty AS d, RANK() OVER (ORDER BY id / qty) AS r FROM sales WHERE id = 6",
            Error(DivisionByZero),
        ),
        (
            "D18 window ORDER BY CASE mixing text and division",
            "SELECT id, RANK() OVER (ORDER BY CASE WHEN id > 0 THEN TO_VARCHAR(id / qty) ELSE city END) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D19 window ORDER BY COALESCE(division, 0)",
            "SELECT id, RANK() OVER (ORDER BY COALESCE(id / qty, 0)) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "D20 window ORDER BY division, aggregate query",
            "SELECT store_id, RANK() OVER (ORDER BY SUM(id) / SUM(qty)) AS r FROM sales WHERE store_id = 3 GROUP BY store_id",
            Ordered(vec![vec!["3", "1"]]),
        ),
        (
            "D21 window ORDER BY SUM/SUM zero",
            "SELECT store_id, RANK() OVER (ORDER BY SUM(id) / SUM(qty - qty)) AS r FROM sales WHERE store_id = 3 GROUP BY store_id",
            Error(DivisionByZero),
        ),
        (
            "D22 window ORDER BY division, LIMIT drops nothing",
            "SELECT id, RANK() OVER (ORDER BY id / qty) AS r FROM sales ORDER BY id LIMIT 20",
            Error(DivisionByZero),
        ),
        (
            "D23 PARTITION BY IFF short-circuit",
            "SELECT id, RANK() OVER (PARTITION BY IFF(qty = 0, 0, id / qty) ORDER BY id) AS r FROM sales WHERE id IN (6, 7)",
            Unordered(vec![vec!["6", "1"], vec!["7", "1"]]),
        ),
        (
            "D24 frame after division key",
            "SELECT id, SUM(id / divisor) OVER (ORDER BY id / qty ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM sales WHERE id <> 6",
            Info,
        ),
        (
            "D25 window ORDER BY 0/0 constant",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY 0 / 0, id) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R01 constant 3%0 in window ORDER BY",
            "SELECT id, RANK() OVER (ORDER BY (3 % 0)) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R02 id%0 in window ORDER BY",
            "SELECT id, DENSE_RANK() OVER (ORDER BY (id % 0)) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R03 id%qty in window ORDER BY",
            "SELECT id, RANK() OVER (ORDER BY (id % qty)) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R04 id%qty, zero row filtered",
            "SELECT id, RANK() OVER (ORDER BY (id % qty)) AS r FROM sales WHERE qty > 0",
            Unordered(vec![
                vec!["7", "1"],
                vec!["10", "1"],
                vec!["1", "3"],
                vec!["3", "3"],
                vec!["11", "5"],
                vec!["9", "6"],
                vec!["5", "7"],
            ]),
        ),
        (
            "R05 id%qty, one row",
            "SELECT id, RANK() OVER (ORDER BY (id % qty)) AS r FROM sales WHERE qty > 100",
            Ordered(vec![vec!["5", "1"]]),
        ),
        (
            "R06 id%qty, empty input",
            "SELECT id, RANK() OVER (ORDER BY (id % qty)) AS r FROM sales WHERE qty > 99999999999",
            Ordered(vec![]),
        ),
        (
            "R07 QUALIFY on id%qty",
            "SELECT id FROM sales QUALIFY RANK() OVER (ORDER BY (id % qty)) = 1",
            Error(DivisionByZero),
        ),
        (
            "R08 SUM OVER PARTITION BY city ORDER BY store_id%qty",
            "SELECT id, SUM(price) OVER (PARTITION BY city ORDER BY (store_id % qty)) AS s FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R09 score/(qty-qty) NULLS FIRST",
            "SELECT id, RANK() OVER (ORDER BY (score / (qty - qty)) NULLS FIRST) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R10 score/divisor never zero",
            "SELECT id, RANK() OVER (ORDER BY (score / divisor) NULLS FIRST) AS r FROM sales",
            Count(12),
        ),
        (
            "R11 constant 0%0 over empty input",
            "SELECT id, RANK() OVER (PARTITION BY city ORDER BY (0 % 0)) AS r FROM sales WHERE qty > 99999999999",
            Info,
        ),
        (
            "R12 id%0 DESC NULLS FIRST",
            "SELECT id, DENSE_RANK() OVER (ORDER BY (id % 0) DESC NULLS FIRST) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R13 window error + top-level text key",
            "SELECT id, RANK() OVER (ORDER BY (id % qty)) AS r FROM sales ORDER BY 'x', id",
            Error(DivisionByZero),
        ),
        (
            "R14 window error + LIMIT 1",
            "SELECT id, RANK() OVER (ORDER BY (id % qty)) AS r FROM sales LIMIT 1",
            Error(DivisionByZero),
        ),
        (
            "R15 only the zero row",
            "SELECT id, RANK() OVER (ORDER BY (id % qty)) AS r FROM sales WHERE qty = 0",
            Error(DivisionByZero),
        ),
        (
            "R16 constant score/0 with QUALIFY",
            "SELECT id FROM sales QUALIFY DENSE_RANK() OVER (ORDER BY (score / 0) NULLS FIRST) = 1",
            Error(DivisionByZero),
        ),
        (
            "R17 CONCAT text and modulo",
            "SELECT id, RANK() OVER (ORDER BY CONCAT(city, id % qty)) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "R18 ORDER BY text + constant 3%3 window key",
            "SELECT id, DENSE_RANK() OVER (ORDER BY (3 % 3)) AS r FROM sales ORDER BY 'x', id LIMIT 2",
            Ordered(vec![vec!["1", "1"], vec!["2", "1"]]),
        ),
        (
            "L01 AVG in window ORDER BY",
            "SELECT store_id, RANK() OVER (ORDER BY AVG(price)) AS r FROM sales GROUP BY store_id",
            Unordered(vec![
                vec!["1", "1"],
                vec!["5", "2"],
                vec!["3", "3"],
                vec!["\\N", "4"],
                vec!["4", "5"],
                vec!["2", "6"],
            ]),
        ),
        (
            "C30 text with COLLATE",
            "SELECT id FROM sales ORDER BY 'x' COLLATE 'en-ci', id LIMIT 1",
            Ordered(ids(&["1"])),
        ),
        (
            "C31 text key under nulls-first-free DESC position mix",
            "SELECT city, id FROM sales ORDER BY 'x' DESC, 2 DESC LIMIT 1",
            Ordered(vec![vec!["Mexico City", "12"]]),
        ),
        (
            "N01 window ORDER BY ('x')",
            "SELECT id, RANK() OVER (ORDER BY ('x')) AS r FROM sales",
            Unordered(all.iter().map(|i| vec![*i, "1"]).collect()),
        ),
        (
            "N02 window ORDER BY $$x$$",
            "SELECT id, RANK() OVER (ORDER BY $$x$$) AS r FROM sales",
            Unordered(all.iter().map(|i| vec![*i, "1"]).collect()),
        ),
        (
            "N03 window PARTITION BY NULL",
            "SELECT id, RANK() OVER (PARTITION BY NULL ORDER BY id) AS r FROM sales",
            Unordered(all.iter().map(|i| vec![*i, *i]).collect()),
        ),
        (
            "N04 alias of id%qty in window ORDER BY",
            "SELECT id, (id % qty) AS v, RANK() OVER (ORDER BY v) AS r FROM sales",
            Error(DivisionByZero),
        ),
        (
            "N05 alias of id%qty, zero row filtered",
            "SELECT id, (id % qty) AS v, RANK() OVER (ORDER BY v) AS r FROM sales WHERE qty > 0",
            Unordered(vec![
                vec!["7", "0", "1"],
                vec!["10", "0", "1"],
                vec!["1", "1", "3"],
                vec!["3", "1", "3"],
                vec!["11", "2", "5"],
                vec!["9", "4", "6"],
                vec!["5", "5", "7"],
            ]),
        ),
        (
            "N06 alias of bool cast in PARTITION BY",
            "SELECT id, CAST(flag_text AS BOOLEAN) AS b, RANK() OVER (PARTITION BY b ORDER BY id) AS r FROM sales",
            Error(Conversion),
        ),
        (
            "N07 guard text inside a user literal, PARTITION BY",
            "SELECT id, RANK() OVER (PARTITION BY city || 'error(''Division by zero'')' ORDER BY id) AS r FROM sales WHERE city = 'Boston'",
            Unordered(vec![vec!["1", "1"], vec!["11", "2"]]),
        ),
        (
            "N08 guard text inside a dollar literal, ORDER BY",
            "SELECT id, DENSE_RANK() OVER (ORDER BY city || $$error('Division by zero')$$) AS r FROM sales WHERE city = 'Boston'",
            Unordered(vec![vec!["1", "1"], vec!["11", "1"]]),
        ),
        (
            "N09 guard text inside a literal, ORDER BY, two cities",
            "SELECT id, DENSE_RANK() OVER (ORDER BY CONCAT(city, 'error(''Boolean value is not recognized'')')) AS r FROM sales WHERE city = 'Boston' OR city = 'boston'",
            Unordered(vec![vec!["1", "1"], vec!["11", "1"], vec!["8", "2"]]),
        ),
        (
            "N10 guard text as a quoted alias",
            "SELECT RANK() OVER (ORDER BY \"error('Division by zero')\") AS r FROM (SELECT id AS \"error('Division by zero')\" FROM sales)",
            Unordered(all.iter().map(|i| vec![*i]).collect()),
        ),
        (
            "N11 AVG in window ORDER BY",
            "SELECT store_id, RANK() OVER (ORDER BY AVG(price)) AS r FROM sales GROUP BY store_id",
            Unordered(vec![
                vec!["1", "1"],
                vec!["5", "2"],
                vec!["3", "3"],
                vec!["\\N", "4"],
                vec!["4", "5"],
                vec!["2", "6"],
            ]),
        ),
        (
            "N12 doubly nested NULL",
            "SELECT id FROM sales ORDER BY ((NULL)), id DESC LIMIT 2",
            Ordered(ids(&["12", "11"])),
        ),
        (
            "N13 hex binary literal",
            "SELECT id FROM sales ORDER BY X'AB', id LIMIT 1",
            Ordered(ids(&["1"])),
        ),
        (
            "N14 national string literal",
            "SELECT id FROM sales ORDER BY N'x', id LIMIT 1",
            Ordered(ids(&["1"])),
        ),
        (
            "N15 FALSE literal",
            "SELECT id FROM sales ORDER BY FALSE, id DESC LIMIT 1",
            Ordered(ids(&["12"])),
        ),
        (
            "N16 parenthesised position",
            "SELECT id, -id AS n FROM sales ORDER BY (2) LIMIT 1",
            Info,
        ),
        (
            "N17 NOT TRUE",
            "SELECT id FROM sales ORDER BY NOT TRUE, id LIMIT 1",
            Ordered(ids(&["1"])),
        ),
        (
            "N18 alias of score/divisor + top-level text",
            "SELECT id, score / divisor AS v, DENSE_RANK() OVER (ORDER BY v) AS r FROM sales ORDER BY 'x', id LIMIT 2",
            Count(2),
        ),
        (
            "N19 alias of score/(qty-qty), QUALIFY",
            "SELECT id, score / (qty - qty) AS v FROM sales QUALIFY DENSE_RANK() OVER (ORDER BY v) = 1",
            Error(DivisionByZero),
        ),
        (
            "N20 select-list division outside key still error()",
            "SELECT id, score / (qty - qty) AS v FROM sales",
            Error(DivisionByZero),
        ),
        (
            "N21 constant key only + LIMIT + OFFSET",
            "SELECT id FROM sales ORDER BY NULL LIMIT 3 OFFSET 2",
            Count(3),
        ),
        (
            "N22 NULL key with DISTINCT ON-like GROUP BY ALL",
            "SELECT store_id FROM sales GROUP BY ALL ORDER BY NULL, store_id NULLS FIRST LIMIT 2",
            Ordered(vec![vec!["\\N"], vec!["1"]]),
        ),
    ]
}

#[test]
fn constant_sort_keys_and_window_key_errors() {
    let catalog = generator::catalog();
    let session = generator::VARIANTS[0].session();
    let allowlist = Allowlist::shipped();
    let conn = Connection::open_in_memory().expect("in-memory DuckDB");
    conn.execute_batch("SET default_null_order = 'nulls_last'")
        .expect("setting");
    conn.execute_batch(&generator::duckdb_ddl())
        .expect("fuzz tables load");
    let mut report = String::new();
    let mut wrong = Vec::new();
    for (name, sql, expected) in cases() {
        let t = translate(sql, &session, &catalog);
        let (mode, duck_sql) = match (allowlist.admit(&t), &t.outcome) {
            (Ok(s), _) => ("served", s.sql().to_string()),
            (Err(_), Ok(c)) => ("latent", c.unproven_sql().to_string()),
            (Err(refusals), Err(_)) => {
                let r: Vec<String> = refusals.iter().map(ToString::to_string).collect();
                writeln!(report, "UNSUPPORTED {name}: {}\n    {sql}", r.join("; ")).unwrap();
                continue;
            }
        };
        let result = run_engine(&conn, &duck_sql);
        let (verdict, detail) = match (&expected, &result) {
            (Info, Ok(r)) => ("INFO", format!("{:?}", r.rows)),
            (Info, Err(e)) => ("INFO", e.lines().next().unwrap_or("").to_string()),
            (_, Err(e)) => {
                let class = error_class(e);
                match &expected {
                    Error(want) if class == Some(*want) => ("OK", format!("raises {class:?}")),
                    Error(_) => (
                        "FALLBACK",
                        format!("different error: {}", e.lines().next().unwrap_or("")),
                    ),
                    _ => (
                        "FALLBACK",
                        format!(
                            "DuckDB errors where Snowflake answers: {}",
                            e.lines().next().unwrap_or("")
                        ),
                    ),
                }
            }
            (Error(want), Ok(r)) => (
                "WRONG",
                format!("Snowflake raises {want:?}, DuckDB returns {:?}", r.rows),
            ),
            (Count(n), Ok(r)) => (
                if r.rows.len() == *n { "OK" } else { "WRONG" },
                format!("{} rows", r.rows.len()),
            ),
            (Ordered(want) | Unordered(want), Ok(r)) => {
                let mut ours: Vec<Vec<String>> = r
                    .rows
                    .iter()
                    .map(|row| {
                        row.iter()
                            .map(|v| v.clone().unwrap_or_else(|| "\\N".into()))
                            .collect()
                    })
                    .collect();
                let mut theirs: Vec<Vec<String>> = want
                    .iter()
                    .map(|row| row.iter().map(|v| v.to_string()).collect())
                    .collect();
                if matches!(expected, Unordered(_)) {
                    ours.sort();
                    theirs.sort();
                }
                if ours == theirs {
                    ("OK", format!("{ours:?}"))
                } else {
                    (
                        "WRONG",
                        format!("{ours:?} where Snowflake returns {theirs:?}"),
                    )
                }
            }
        };
        writeln!(
            report,
            "{verdict:8} {mode:6} {name}: {detail}\n    {sql}\n    => {duck_sql}"
        )
        .unwrap();
        if verdict == "WRONG" {
            wrong.push(format!("{mode} {name}: {detail}"));
        }
    }
    eprintln!("{report}");
    assert!(wrong.is_empty(), "wrong answers:\n{}", wrong.join("\n"));
}
