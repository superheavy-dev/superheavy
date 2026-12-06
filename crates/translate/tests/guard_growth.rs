mod common;

use common::{add_table, col, retail, session};
use duckdb::Connection;
use superheavy_translate::{MemoryCatalog, text_not_iso, translate};

const STEPS: [&str; 2] = ["::date::varchar", "::boolean::varchar"];

fn inputs() -> (Connection, MemoryCatalog) {
    let mut catalog = retail();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "TEXTS"],
        vec![col("ID", "NUMBER(38,0)"), col("V", "VARCHAR(100)")],
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE sales_public_texts(ID DECIMAL(38,0), V VARCHAR);")
        .unwrap();
    (db, catalog)
}

fn nested(step: &str, depth: usize) -> String {
    format!("select v{} from texts", step.repeat(depth))
}

fn duckdb_sql(catalog: &MemoryCatalog, sql: &str) -> String {
    translate(sql, &session(), catalog)
        .outcome
        .expect("translates")
        .unproven_sql()
        .to_owned()
}

#[test]
fn each_nested_guard_adds_the_same_number_of_bytes() {
    let (_, catalog) = inputs();
    for step in STEPS {
        let sizes: Vec<usize> = (1..=10)
            .map(|depth| duckdb_sql(&catalog, &nested(step, depth)).len())
            .collect();
        let per_level = sizes[2] - sizes[1];
        for pair in sizes[1..].windows(2) {
            assert_eq!(pair[1] - pair[0], per_level, "{step}: {sizes:?}");
        }
        assert!(sizes[9] < 4096, "{step}: {sizes:?}");
    }
}

#[test]
fn deeply_nested_guards_answer_as_one_guard_does() {
    let (db, catalog) = inputs();
    let cases = [
        (
            "::date::varchar",
            Some("2025-01-31"),
            Ok(Some("2025-01-31")),
        ),
        ("::date::varchar", None, Ok(None)),
        ("::date::varchar", Some("2025-1-31"), Err(true)),
        ("::boolean::varchar", Some(" Yes "), Ok(Some("true"))),
        ("::boolean::varchar", Some("off"), Ok(Some("false"))),
        ("::boolean::varchar", None, Ok(None)),
        ("::boolean::varchar", Some("maybe"), Err(false)),
    ];
    for (step, stored, expected) in cases {
        db.execute("DELETE FROM sales_public_texts", []).unwrap();
        db.execute("INSERT INTO sales_public_texts VALUES (1, ?)", [stored])
            .unwrap();
        let run = duckdb_sql(&catalog, &nested(step, 10));
        let got = db.query_row(&run, [], |r| r.get::<_, Option<String>>(0));
        match (got, expected) {
            (Ok(value), Ok(want)) => assert_eq!(value.as_deref(), want, "{step} {stored:?}"),
            (Err(e), Err(temporal)) => {
                let message = e.to_string();
                assert_eq!(text_not_iso(&message), temporal, "{message}");
                if !temporal {
                    assert!(
                        message.contains("Boolean value is not recognized"),
                        "{message}"
                    );
                }
            }
            (got, want) => panic!("{step} {stored:?}: got {got:?}, want {want:?}"),
        }
    }
}

fn date_guard(v: &str) -> String {
    format!(
        "(CASE WHEN {v} IS NULL THEN NULL WHEN regexp_full_match({v}, '(000[1-9]|00[1-9][0-9]|0[1-9][0-9]{{2}}|[1-9][0-9]{{3}})-[0-9]{{2}}-[0-9]{{2}}') THEN coalesce(TRY_CAST({v} AS DATE), error('superheavy: no DuckDB answer: [superheavy:temporal_text]')) ELSE error('superheavy: no DuckDB answer: [superheavy:temporal_text]') END)"
    )
}

fn boolean_guard(v: &str) -> String {
    format!(
        "(CASE WHEN {v} IS NULL THEN NULL WHEN lower(trim({v}, ' ')) IN ('true', 't', 'yes', 'y', 'on', '1') THEN TRUE WHEN lower(trim({v}, ' ')) IN ('false', 'f', 'no', 'n', 'off', '0') THEN FALSE ELSE error('Boolean value is not recognized') END)"
    )
}

#[test]
fn a_guard_over_an_unguarded_input_is_the_inline_case() {
    let (_, catalog) = inputs();
    let cases = [
        ("v::date", date_guard(r#"r1."V""#)),
        (
            "('2025-01-' || '01')::date",
            date_guard("(('2025-01-' || '01'))"),
        ),
        ("v::boolean", boolean_guard(r#"r1."V""#)),
        ("'yes'::boolean", boolean_guard("'yes'")),
        ("('ye' || 's')::boolean", boolean_guard("(('ye' || 's'))")),
    ];
    for (select, guard) in cases {
        assert_eq!(
            duckdb_sql(&catalog, &format!("select {select} from texts")),
            format!(r#"SELECT {guard} FROM "sales_public_texts" AS r1"#),
        );
    }
}
