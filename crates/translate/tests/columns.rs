mod common;

use std::collections::BTreeSet;

use common::{CUSTOMERS, ORDERS, column, run};
use superheavy_translate::{ColumnSet, Refusal};

const READS_EMAIL: &[(&str, &str)] = &[
    (
        "WHERE",
        "select id from customers where email like '%@example.com'",
    ),
    (
        "JOIN condition",
        "select o.id from orders o join customers c on o.customer_id = c.id and c.email = 'a@example.com'",
    ),
    (
        "USING",
        "select a.id from customers a join customers b using (email)",
    ),
    ("GROUP BY", "select count(*) from customers group by email"),
    (
        "HAVING",
        "select region from customers group by region having max(email) > 'a'",
    ),
    (
        "QUALIFY",
        "select id from customers qualify rank() over (order by email) = 1",
    ),
    ("ORDER BY", "select id from customers order by email"),
    (
        "window PARTITION BY",
        "select sum(id) over (partition by email) from customers",
    ),
    (
        "window ORDER BY",
        "select rank() over (order by email) from customers",
    ),
    ("function argument", "select length(email) from customers"),
    ("aggregate argument", "select count(email) from customers"),
    (
        "CASE condition",
        "select case when email is null then 1 else 0 end from customers",
    ),
    (
        "view that filters without projecting",
        "select sum(amount) from v_cust",
    ),
    ("SELECT *", "select * from customers"),
    ("qualified *", "select c.* from customers c"),
    (
        "* REPLACE expression",
        "select o.* replace (c.email as amount) from orders o cross join customers c",
    ),
    (
        "CTE",
        "with x as (select email from customers) select count(*) from x",
    ),
    (
        "derived table",
        "select n from (select email as n from customers) d",
    ),
    (
        "correlated EXISTS",
        "select id from orders o where exists (select 1 from customers c where c.id = o.customer_id and c.email is not null)",
    ),
    (
        "IN subquery",
        "select id from orders where customer_id in (select id from customers where email = 'x')",
    ),
    (
        "scalar subquery",
        "select (select max(email) from customers)",
    ),
    (
        "second branch of a set operation",
        "select name from customers union all select email from customers",
    ),
    (
        "three-part name",
        "select 1 from sales.public.customers where email = 'x'",
    ),
    ("quoted name", "select \"EMAIL\" from customers"),
    (
        "table-qualified name",
        "select customers.email from customers",
    ),
    (
        "select alias used in WHERE",
        "select upper(email) as e, id from customers where e = 'X'",
    ),
    (
        "argument of an untranslatable function",
        "select my_udf(email) from customers",
    ),
    (
        "COLLATE operand",
        "select id from customers where email collate 'en-ci' = 'x'",
    ),
    (
        "NATURAL join",
        "select 1 from customers natural join customers c2",
    ),
    (
        "conditional aggregate",
        "select count_if(email is null) from customers",
    ),
    (
        "WITHIN GROUP ordering",
        "select listagg(name) within group (order by email) from customers",
    ),
];

#[test]
fn a_protected_column_in_any_clause_sends_the_statement_live() {
    let email = column(CUSTOMERS, "EMAIL");
    let mut failures = Vec::new();
    for (clause, sql) in READS_EMAIL {
        let translation = run(sql);
        let recorded = translation.columns.known().contains(&email);
        let refused = matches!(&translation.outcome, Err(r) if r.contains(&Refusal::PolicyColumn(email.clone())));
        if !recorded || !refused {
            failures.push(format!(
                "{clause}: recorded={recorded} policy refusal={refused} outcome={:?}",
                translation.outcome.as_ref().err()
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn select_star_excluding_every_protected_column_is_translated() {
    let translation = run("select * exclude (email) from customers");
    assert_eq!(
        translation.columns,
        ColumnSet::Complete(BTreeSet::from([
            column(CUSTOMERS, "ID"),
            column(CUSTOMERS, "NAME"),
            column(CUSTOMERS, "REGION"),
        ]))
    );
    let candidate = translation.outcome.expect("translated");
    let names: Vec<_> = candidate
        .output()
        .iter()
        .map(|c| c.name.clone().unwrap().0)
        .collect();
    assert_eq!(names, ["ID", "NAME", "REGION"]);
}

#[test]
fn unprotected_columns_only_are_translated() {
    let translation = run("select id, name from customers where region = 'US' order by id");
    assert_eq!(
        translation.columns,
        ColumnSet::Complete(BTreeSet::from([
            column(CUSTOMERS, "ID"),
            column(CUSTOMERS, "NAME"),
            column(CUSTOMERS, "REGION"),
        ]))
    );
    assert!(translation.outcome.is_ok(), "{:?}", translation.outcome);
}

#[test]
fn count_star_reads_no_column() {
    let translation = run("select count(*) from customers");
    assert_eq!(translation.columns, ColumnSet::Complete(BTreeSet::new()));
    assert!(translation.outcome.is_ok());
}

#[test]
fn view_expansion_records_every_column_the_view_reads() {
    let translation = run("select sum(amount) from v_orders");
    assert_eq!(
        translation.columns,
        ColumnSet::Complete(BTreeSet::from([
            column(ORDERS, "ID"),
            column(ORDERS, "CUSTOMER_ID"),
            column(ORDERS, "AMOUNT"),
        ]))
    );
    assert!(translation.outcome.is_ok(), "{:?}", translation.outcome);
}

#[test]
fn view_over_a_protected_filter_records_the_filter_column() {
    let translation = run("select sum(amount) from v_cust");
    let known = translation.columns.known();
    assert!(known.contains(&column(CUSTOMERS, "EMAIL")));
    assert!(known.contains(&column(CUSTOMERS, "ID")));
    assert!(known.contains(&column(ORDERS, "CUSTOMER_ID")));
}

#[test]
fn a_secure_view_leaves_the_set_incomplete_and_goes_live() {
    let translation = run("select id from v_secure");
    assert!(matches!(translation.columns, ColumnSet::Incomplete(_)));
    assert!(
        translation
            .outcome
            .unwrap_err()
            .contains(&Refusal::Unsupported("secure view".into()))
    );
}

#[test]
fn an_unknown_table_leaves_the_set_incomplete() {
    let translation = run("select email from missing_table");
    assert!(matches!(translation.columns, ColumnSet::Incomplete(_)));
    assert!(translation.outcome.is_err());
}
