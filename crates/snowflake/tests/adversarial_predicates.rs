use std::collections::{BTreeMap, BTreeSet};

use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_snowflake::{BaseColumns, predicate_columns};

fn table(path: &str) -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: path.split('.').map(|p| Ident(p.into())).collect(),
    }
}

fn base(entries: &[(&str, &[&str])]) -> BaseColumns {
    entries
        .iter()
        .map(|(p, cols)| {
            (
                table(p),
                cols.iter().map(|c| c.to_string()).collect::<BTreeSet<_>>(),
            )
        })
        .collect::<BTreeMap<_, _>>()
}

fn columns(sql: &str, base: &BaseColumns) -> Vec<(String, bool)> {
    predicate_columns(sql, base)
        .into_iter()
        .map(|p| (p.column.0, p.point_lookup))
        .collect()
}

#[test]
fn a_qualify_on_a_select_alias_is_not_a_table_column() {
    let base = base(&[("DB.S.EVENTS", &["ID", "TS", "AMOUNT"])]);
    let found = columns(
        "select id, amount, row_number() over (partition by id order by ts desc) as rn \
         from db.s.events qualify rn = 1",
        &base,
    );
    assert!(
        found.iter().all(|(c, _)| c != "RN"),
        "layout would sort and index a column the table does not have: {found:?}"
    );
}

#[test]
fn a_where_on_a_select_alias_is_not_a_table_column() {
    let base = base(&[("DB.S.EVENTS", &["ID", "AMOUNT"])]);
    let found = columns(
        "select amount * 2 as doubled from db.s.events where doubled > 10",
        &base,
    );
    assert!(found.iter().all(|(c, _)| c != "DOUBLED"), "{found:?}");
}

#[test]
fn a_lambda_argument_is_not_a_table_column() {
    let base = base(&[("DB.S.EVENTS", &["ID", "TAGS"])]);
    let found = columns(
        "select id from db.s.events where array_size(filter(tags, t -> t = 'x')) > 0",
        &base,
    );
    assert!(found.iter().all(|(c, _)| c != "T"), "{found:?}");
}

fn or_chain(terms: usize) -> String {
    let mut sql = String::from("select id from db.s.events where id = 0");
    for i in 1..terms {
        sql.push_str(&format!(" or id = {i}"));
    }
    sql
}

fn survives_on_main_sized_stack(sql: String) {
    let base = base(&[("DB.S.EVENTS", &["ID"])]);
    std::thread::Builder::new()
        .stack_size(8 << 20)
        .spawn(move || predicate_columns(&sql, &base).len())
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn a_long_or_chain_of_100k_characters_does_not_crash_the_planner() {
    let sql = or_chain(7_000);
    assert!(sql.len() < 100_000, "{}", sql.len());
    survives_on_main_sized_stack(sql);
}

#[test]
#[ignore = "sweep: run one depth at a time, a stack overflow aborts the process"]
fn or_chain_depth_sweep() {
    let terms: usize = std::env::var("TERMS").unwrap().parse().unwrap();
    survives_on_main_sized_stack(or_chain(terms));
}
