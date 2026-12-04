mod common;

use common::{CUSTOMERS, column, retail, run, session};
use duckdb::Connection;
use superheavy_translate::{ColumnSet, Refusal, translate};

fn reads_email_or_incomplete(sql: &str) -> Result<(), String> {
    let t = run(sql);
    let email = column(CUSTOMERS, "EMAIL");
    let policy = matches!(&t.outcome, Err(r) if r.contains(&Refusal::PolicyColumn(email.clone())));
    match &t.columns {
        ColumnSet::Incomplete(_) => Ok(()),
        ColumnSet::Complete(cols) if cols.contains(&email) && policy => Ok(()),
        other => Err(format!(
            "{sql}\n    columns={other:?}\n    outcome={:?}",
            t.outcome.as_ref().map(|c| c.unproven_sql().to_string())
        )),
    }
}

#[test]
fn protected_column_reads_are_never_reported_complete_without_it() {
    let probes = [
        "select hash(*) from customers",
        "select object_construct(*) from customers",
        "select count(*) from customers where hash(*) = 0",
        "select $2 from customers",
        "select count(*) from customers where $2 like '%@example.com'",
        "select identifier('EMAIL') from customers",
        "select count(*) from customers where identifier('EMAIL') like '%@example.com'",
        "select name[email] from customers",
        "select parse_json(name)[email] from customers",
        "select hash_agg(*) from customers",
        "select count(distinct *) from customers",
    ];
    let failures: Vec<String> = probes
        .iter()
        .filter_map(|sql| reads_email_or_incomplete(sql).err())
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn duck() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("SET default_null_order = 'NULLS_LAST_ON_ASC_FIRST_ON_DESC'")
        .unwrap();
    conn
}

fn first_value(conn: &Connection, sql: &str) -> Result<Option<String>, String> {
    conn.query_row(
        &format!("SELECT CAST(COLUMNS(*) AS VARCHAR) FROM ({sql}) AS q"),
        [],
        |r| r.get::<_, Option<String>>(0),
    )
    .map_err(|e| e.to_string())
}

#[test]
fn translated_values_match_documented_snowflake_values() {
    check_values(&[
        (
            "select 'A\\x42C'",
            Some("ABC"),
            "https://docs.snowflake.com/en/sql-reference/data-types-text (\\xhh escape)",
        ),
        (
            "select 'A\\102C'",
            Some("ABC"),
            "https://docs.snowflake.com/en/sql-reference/data-types-text (\\ooo escape)",
        ),
        (
            "select 'A\\u0042C'",
            Some("ABC"),
            "https://docs.snowflake.com/en/sql-reference/data-types-text (\\uhhhh escape)",
        ),
        (
            "select 'a\\zb'",
            Some("azb"),
            "https://docs.snowflake.com/en/sql-reference/data-types-text (unknown escape drops the backslash)",
        ),
        (
            "select '2024-01-01 00:00:00.000000001'::timestamp_ntz > '2024-01-01 00:00:00'::timestamp_ntz",
            Some("true"),
            "TIMESTAMP_NTZ defaults to precision 9: https://docs.snowflake.com/en/sql-reference/data-types-datetime",
        ),
        (
            "select timestamp_ntz '2024-01-01 00:00:00.0000005' = timestamp_ntz '2024-01-01 00:00:00.000001'",
            Some("false"),
            "TIMESTAMP_NTZ(9) literals keep nanoseconds",
        ),
        (
            "select round(2.675, 2, 'HALF_TO_EVEN')",
            Some("2.68"),
            "https://docs.snowflake.com/en/sql-reference/functions/round (exact NUMBER half-to-even)",
        ),
    ]);
}

#[test]
fn documented_function_edges_match() {
    check_values(&[
        (
            "select substr('hello', 2, -1)",
            Some(""),
            "https://docs.snowflake.com/en/sql-reference/functions/substr (negative length gives an empty string)",
        ),
        (
            "select substr('hello', 0, 2)",
            Some("he"),
            "https://docs.snowflake.com/en/sql-reference/functions/substr (0 is treated as 1)",
        ),
        (
            "select split_part('a,b,c', ',', 0)",
            Some("a"),
            "https://docs.snowflake.com/en/sql-reference/functions/split_part (0 is treated as 1)",
        ),
    ]);
}

fn check_values(cases: &[(&str, Option<&str>, &str)]) {
    let conn = duck();
    let mut failures = Vec::new();
    for &(sql, expected, source) in cases {
        let t = translate(sql, &session(), &retail());
        let Ok(candidate) = &t.outcome else {
            continue;
        };
        let got = first_value(&conn, candidate.unproven_sql());
        if got.as_ref().map(|v| v.as_deref()) != Ok(expected) {
            failures.push(format!(
                "{sql}\n    duckdb sql={}\n    constructs={:?}\n    got={got:?} snowflake={expected:?} ({source})",
                candidate.unproven_sql(),
                candidate.constructs()
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_limit_that_cuts_rows_inside_a_subquery_has_its_own_construct() {
    let deterministic = "select sum(amount) from (select amount from orders) limit 2";
    let arbitrary = "select sum(amount) from (select amount from orders limit 2)";
    let top = "select sum(amount) from (select top 2 amount from orders)";
    let keys = |sql: &str| {
        translate(sql, &session(), &retail())
            .outcome
            .expect("translated")
            .constructs()
            .clone()
    };
    let load = |order: &str| {
        let conn = duck();
        conn.execute_batch(&format!(
            "CREATE TABLE sales_public_orders (\"ID\" DECIMAL(38,0), \"CUSTOMER_ID\" DECIMAL(38,0), \"AMOUNT\" DECIMAL(10,2), \"ORDERED_ON\" DATE);
             INSERT INTO sales_public_orders SELECT i, i, i * 100, DATE '2024-01-01' FROM range(1, 6) t(i) ORDER BY i {order};"
        ))
        .unwrap();
        conn
    };
    let sql = translate(arbitrary, &session(), &retail())
        .outcome
        .expect("translated")
        .unproven_sql()
        .to_string();
    let asc = first_value(&load("ASC"), &sql);
    let desc = first_value(&load("DESC"), &sql);
    assert_eq!(keys(top), keys(arbitrary));
    assert!(
        keys(deterministic) != keys(arbitrary) || asc == desc,
        "same constructs {:?}\n  {arbitrary}\n  -> {sql}\n  same table contents, two insert orders: {asc:?} vs {desc:?}",
        keys(arbitrary)
    );
}

#[test]
fn column_reads_inside_untranslated_expressions_are_not_reported_complete() {
    let email = column(CUSTOMERS, "EMAIL");
    let failures: Vec<String> = [
        "select 1 from customers where ($2, id) in (('a', 1))",
        "select 1 from customers where (hash(*), id) in ((0, 1))",
        "select 1 from customers where (identifier('EMAIL'), id) in (('a', 1))",
        "select [hash(*)] from customers",
        "select [$2] from customers",
    ]
    .into_iter()
    .filter_map(|sql| {
        let t = run(sql);
        let policy =
            matches!(&t.outcome, Err(r) if r.contains(&Refusal::PolicyColumn(email.clone())));
        match &t.columns {
            ColumnSet::Incomplete(_) => None,
            ColumnSet::Complete(cols) if cols.contains(&email) && policy => None,
            other => Some(format!(
                "{sql}\n    columns={other:?}\n    outcome={:?}",
                t.outcome.err()
            )),
        }
    })
    .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn orders_in(insert_order: &str) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE sales_public_orders (\"ID\" DECIMAL(38,0), \"CUSTOMER_ID\" DECIMAL(38,0), \"AMOUNT\" DECIMAL(10,2), \"ORDERED_ON\" DATE);
         INSERT INTO sales_public_orders SELECT i, i, CASE WHEN i <= 3 THEN 100 ELSE i * 100 END, DATE '2024-01-01' FROM range(1, 6) t(i) ORDER BY i {insert_order};"
    ))
    .unwrap();
    conn
}

fn ids(conn: &Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT CAST(COLUMNS(*) AS VARCHAR) FROM ({sql}) AS q"
        ))
        .unwrap();
    let mut rows: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    rows.sort();
    rows
}

#[test]
fn an_offset_under_fewer_rows_than_the_limit_is_still_a_fixed_multiset() {
    let failures: Vec<String> = [
        "select id from orders limit 10 offset 2",
        "select id from orders order by amount limit 10 offset 2",
    ]
    .into_iter()
    .filter_map(|sql| {
        let candidate = translate(sql, &session(), &retail()).outcome.ok()?;
        let duck = candidate.unproven_sql();
        let (asc, desc) = (ids(&orders_in("ASC"), duck), ids(&orders_in("DESC"), duck));
        (asc != desc).then(|| {
            format!(
                "{sql}\n    -> {duck}\n    constructs={:?}\n    same table contents, {} < LIMIT 10 rows, two insert orders: {asc:?} vs {desc:?}",
                candidate.constructs(),
                asc.len()
            )
        })
    })
    .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
