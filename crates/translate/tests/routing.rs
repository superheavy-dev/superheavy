mod common;

use common::{add_table, col, retail, run, session};
use duckdb::Connection;
use superheavy_core::Ident;
use superheavy_translate::{
    Allowlist, ColumnDef, LIMIT_THROUGH_TIES, Lookup, MemoryCatalog, Refusal, Session, translate,
};

fn unsupported(sql: &str) -> Vec<String> {
    match run(sql).outcome {
        Ok(candidate) => panic!("{sql} translated to {}", candidate.unproven_sql()),
        Err(refusals) => refusals
            .into_iter()
            .filter_map(|r| match r {
                Refusal::Unsupported(what) => Some(what),
                _ => None,
            })
            .collect(),
    }
}

#[test]
fn constructs_outside_the_tested_domain_are_refused_with_a_reason() {
    let cases = [
        ("select random()", "function:RANDOM()"),
        (
            "select row_number() over (order by id) from orders",
            "window that picks among ties:ROW_NUMBER",
        ),
        (
            "select lag(id) over (order by id) from orders",
            "window that picks among ties:LAG",
        ),
        (
            "select sum(amount) over (order by ordered_on rows between 1 preceding and current row) from orders",
            "window that picks among ties:SUM",
        ),
        ("select id from orders at(offset => -60)", "AT or BEFORE"),
        ("select id from orders sample (10)", "SAMPLE"),
        ("select id from orders where id = ?", "bind variable"),
        ("select id from orders where id = :1", "bind variable"),
        (
            "select (select id from orders)",
            "scalar subquery that may return several rows",
        ),
        ("insert into orders (id) values (1)", "statement"),
        ("select 1; select 2", "statement"),
        ("show tables", "statement"),
        ("select id from identifier('orders')", "IDENTIFIER()"),
        (
            "select id from orders o, lateral (select o.id) x",
            "LATERAL",
        ),
        (
            "select id from orders where amount = 'x'",
            "op:=(NUMBER(*,2),VARCHAR)",
        ),
        ("select amount || 'x' from orders", "op:|| on NUMBER(*,2)"),
        (
            "select cast(amount as varchar(3)) from orders",
            "cast(NUMBER(*,2)->VARCHAR)",
        ),
        (
            "select id from orders where id in (select id, customer_id from orders)",
            "IN subquery arity",
        ),
        (
            "select a.id from orders a join orders b on true natural join orders c",
            "join constraint",
        ),
        (
            "select * from orders a join orders b using (id)",
            "* over a USING join",
        ),
        (
            "select id as amount from orders where amount > 1",
            "name is both a column and an alias:AMOUNT",
        ),
        (
            "select id from orders join customers on true where id = 1",
            "ambiguous column:ID",
        ),
        (
            "with recursive r as (select 1 as n) select n from r",
            "WITH RECURSIVE",
        ),
    ];
    let mut failures = Vec::new();
    for (sql, reason) in cases {
        let reasons = unsupported(sql);
        if !reasons.iter().any(|r| r == reason) {
            failures.push(format!("{sql}: expected {reason}, got {reasons:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn the_shipped_allowlist_admits_only_recorded_constructs() {
    let proven = run("select id from orders where amount > 10 order by id");
    assert!(Allowlist::shipped().admit(&proven).is_ok());
    let unproven = run("select ltrim(name) from customers");
    assert!(unproven.outcome.is_ok());
    let refusals = Allowlist::shipped().admit(&unproven).unwrap_err();
    assert_eq!(
        refusals.iter().map(ToString::to_string).collect::<Vec<_>>(),
        ["not-allowlisted:fn:LTRIM(VARCHAR)"]
    );
}

#[test]
fn admission_needs_every_construct_of_the_statement() {
    let translation = run("select id from orders where amount > 10 order by id");
    let constructs: Vec<String> = translation
        .outcome
        .as_ref()
        .unwrap()
        .constructs()
        .iter()
        .map(|c| c.0.clone())
        .collect();
    let entries = |skip: usize| {
        constructs
            .iter()
            .skip(skip)
            .map(|c| format!("[[entry]]\nconstruct = {c:?}\ncases = [\"x/y\"]\n"))
            .collect::<String>()
    };
    let all = Allowlist::parse(&entries(0)).unwrap();
    assert!(all.admit(&translation).is_ok());
    let missing_one = Allowlist::parse(&entries(1)).unwrap();
    let refusals = missing_one.admit(&translation).unwrap_err();
    assert_eq!(refusals.len(), 1);
    let protected = run("select email from customers");
    assert!(all.admit(&protected).is_err());
}

#[test]
fn fetch_translates_to_the_limit_it_spells() {
    let sql = |t: &superheavy_translate::Translation| {
        t.outcome.as_ref().unwrap().unproven_sql().to_owned()
    };
    let limit = sql(&run("select id from orders order by id limit 2"));
    for fetch in [
        "select id from orders order by id fetch next 2 rows only",
        "select id from orders order by id fetch first 2 row only",
    ] {
        assert_eq!(sql(&run(fetch)), limit, "{fetch}");
    }
}

#[test]
fn a_served_row_limit_reads_one_row_more_in_a_single_statement() {
    let unproven = |q: &str| run(q).outcome.unwrap().unproven_sql().to_owned();
    let served = |q: &str| Allowlist::shipped().admit(&run(q)).unwrap();
    for (sql, one_more, n) in [
        (
            "select id from orders limit 2",
            "select id from orders limit 3",
            2,
        ),
        (
            "select sum(amount) as total from orders fetch next 1 rows only",
            "select sum(amount) as total from orders limit 2",
            1,
        ),
    ] {
        let servable = served(sql);
        assert_eq!(servable.sql(), unproven(sql), "{sql}");
        assert_eq!(servable.run_sql(), unproven(one_more), "{sql}");
        assert_eq!(servable.row_limit(), Some(n), "{sql}");
    }
    let plain = "select id from orders where amount > 10 order by id";
    assert_eq!(served(plain).run_sql(), unproven(plain));
    assert_eq!(served(plain).row_limit(), None);
}

#[test]
fn an_ordered_row_limit_runs_as_written_and_fails_on_tied_rows_at_the_cut() {
    let served = |q: &str| Allowlist::shipped().admit(&run(q)).unwrap();
    for (sql, n) in [
        ("select id from orders order by id limit 2", 2),
        (
            "select id from orders order by id fetch next 2 rows only",
            2,
        ),
        ("select top 2 id from orders order by id", 2),
        (
            "select id, amount from orders order by amount desc limit 3",
            3,
        ),
    ] {
        let servable = served(sql);
        assert_eq!(servable.run_sql(), servable.sql(), "{sql}");
        assert_eq!(servable.row_limit(), Some(n), "{sql}");
        assert!(servable.sql().contains(LIMIT_THROUGH_TIES), "{sql}");
        assert!(servable.sql().ends_with(&format!(" LIMIT {n}")), "{sql}");
    }
}

#[test]
fn a_zero_row_limit_runs_as_written() {
    let served = |q: &str| Allowlist::shipped().admit(&run(q)).unwrap();
    for sql in [
        "select id from orders order by id limit 0",
        "select top 0 id from orders",
        "select id from orders fetch first 0 rows only",
        "select id from orders fetch next 0 row only",
    ] {
        let servable = served(sql);
        assert_eq!(servable.run_sql(), servable.sql(), "{sql}");
        assert!(servable.run_sql().ends_with(" LIMIT 0"), "{sql}");
        assert_eq!(servable.row_limit(), Some(0), "{sql}");
    }
}

#[test]
fn fetch_forms_without_a_plain_row_count_are_refused() {
    for fetch in [
        "select id from orders order by id fetch next 1 rows with ties",
        "select id from orders order by id fetch first (2) rows only",
        "select id from orders order by id fetch first 10 percent rows only",
        "select id from orders order by id limit 3 fetch next 2 rows only",
        "select id from orders order by id offset 1 rows fetch next 2 rows only",
        "select count(*) from (select id from orders order by id fetch next 2 rows only)",
        "select id from orders union all select id from orders order by 1 fetch next 2 rows only",
        "select id from orders order by id fetch next 4611686018427387904 rows only",
    ] {
        assert!(run(fetch).outcome.is_err(), "{fetch}");
    }
}

#[test]
fn unqualified_names_follow_the_search_path() {
    let staging = Session::new(Some(Ident("SALES".into())), Some(Ident("STAGING".into())));
    let translation = translate("select id from orders", &staging, &retail());
    assert!(translation.outcome.is_ok(), "{:?}", translation.outcome);

    let mut catalog = retail();
    catalog.insert(["SALES", "STAGING", "ORDERS"], Lookup::Unmirrored);
    let translation = translate("select id from orders", &staging, &catalog);
    assert!(
        translation
            .outcome
            .unwrap_err()
            .contains(&Refusal::Unsupported("object not mirrored:ORDERS".into()))
    );

    let no_database = Session::new(None, None);
    assert!(
        translate("select id from orders", &no_database, &retail())
            .outcome
            .is_err()
    );
}

#[test]
fn quoted_identifiers_keep_their_case() {
    assert!(run("select \"ID\" from \"ORDERS\"").outcome.is_ok());
    assert!(run("select id from \"orders\"").outcome.is_err());
    assert!(run("select \"id\" from orders").outcome.is_err());
    let mut ignore_case = session();
    ignore_case.quoted_identifiers_ignore_case = true;
    assert!(
        translate("select \"id\" from \"orders\"", &ignore_case, &retail())
            .outcome
            .is_ok()
    );
}

#[test]
fn a_table_with_columns_differing_only_in_case_is_refused() {
    let mut catalog = MemoryCatalog::default();
    add_table(
        &mut catalog,
        ["DB", "S", "T"],
        vec![col("a", "NUMBER(38,0)"), col("A", "NUMBER(38,0)")],
    );
    let session = Session::new(Some(Ident("DB".into())), Some(Ident("S".into())));
    let refusals = translate("select \"A\" from t", &session, &catalog)
        .outcome
        .unwrap_err();
    assert!(refusals.contains(&Refusal::Unsupported(
        "column names that differ only in case".into()
    )));
}

#[test]
fn a_column_with_a_collation_is_refused_and_still_recorded() {
    let mut catalog = MemoryCatalog::default();
    let mut name = col("NAME", "VARCHAR");
    name.collation = Some("en-ci".into());
    add_table(
        &mut catalog,
        ["DB", "S", "T"],
        vec![col("ID", "NUMBER(38,0)"), name],
    );
    let session = Session::new(Some(Ident("DB".into())), Some(Ident("S".into())));
    let translation = translate("select id from t where name = 'x'", &session, &catalog);
    assert!(
        translation
            .columns
            .known()
            .contains(&common::column(["DB", "S", "T"], "NAME"))
    );
    assert!(
        translation
            .outcome
            .unwrap_err()
            .contains(&Refusal::Unsupported("collation:en-ci".into()))
    );
}

#[test]
fn types_without_a_settled_mirror_representation_are_refused() {
    let mut catalog = MemoryCatalog::default();
    add_table(
        &mut catalog,
        ["DB", "S", "T"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("V", "VARIANT"),
            ColumnDef {
                name: Ident("Z".into()),
                source_type: "TIMESTAMP_TZ(9)".into(),
                collation: None,
                protected: false,
            },
        ],
    );
    let session = Session::new(Some(Ident("DB".into())), Some(Ident("S".into())));
    assert!(
        translate("select id from t", &session, &catalog)
            .outcome
            .is_ok()
    );
    for sql in ["select v from t", "select z from t", "select * from t"] {
        assert!(translate(sql, &session, &catalog).outcome.is_err(), "{sql}");
    }
}

#[test]
fn output_names_follow_snowflake_identifier_rules() {
    let candidate = run("select id as order_id, \"ID\" as \"lower\", amount from orders")
        .outcome
        .unwrap();
    let names: Vec<String> = candidate
        .output()
        .iter()
        .map(|c| c.name.clone().unwrap().0)
        .collect();
    assert_eq!(names, ["ORDER_ID", "lower", "AMOUNT"]);
}

#[test]
fn a_name_merged_by_two_independent_using_joins_is_ambiguous() {
    let sql = "select id from a join b using (id), c join d using (id)";
    let reference = Connection::open_in_memory().unwrap();
    reference
        .execute_batch(
            "create table a(id int); create table b(id int); create table c(id int); create table d(id int);",
        )
        .unwrap();
    let Err(engine_error) = reference.prepare(sql) else {
        panic!("DuckDB resolves two ID columns");
    };
    assert!(
        engine_error
            .to_string()
            .to_lowercase()
            .contains("ambiguous")
    );

    let mut catalog = MemoryCatalog::default();
    for name in ["A", "B", "C", "D"] {
        add_table(
            &mut catalog,
            ["SALES", "PUBLIC", name],
            vec![col("ID", "NUMBER(10,0)")],
        );
    }
    let refusals = translate(sql, &session(), &catalog)
        .outcome
        .expect_err("ID names both the A/B key and the C/D key");
    assert!(
        refusals.iter().any(|r| r.to_string().contains("ambiguous")),
        "{refusals:?}"
    );
}
