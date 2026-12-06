mod common;

use common::{add_table, col, retail, session};
use duckdb::Connection;
use superheavy_translate::{
    Allowlist, MemoryCatalog, TEXT_NOT_ISO, UNANSWERABLE, text_not_iso, translate,
};

fn inputs() -> (Connection, MemoryCatalog) {
    let mut catalog = retail();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "STAMPS"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("TS", "TIMESTAMP_NTZ(9)"),
            col("D", "DATE"),
        ],
    );
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "TEXTS"],
        vec![col("ID", "NUMBER(38,0)"), col("V", "VARCHAR(100)")],
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE sales_public_stamps(ID DECIMAL(38,0), TS TIMESTAMP, D DATE);
         INSERT INTO sales_public_stamps VALUES (1, '2025-01-01 00:00:00', '2025-01-01');
         CREATE TABLE sales_public_texts(ID DECIMAL(38,0), V VARCHAR);",
    )
    .unwrap();
    (db, catalog)
}

#[derive(Debug)]
enum Outcome {
    Refused,
    Unanswerable(String),
    Served(String),
}

fn run(db: &Connection, catalog: &MemoryCatalog, sql: &str, proven: bool) -> Outcome {
    let translation = translate(sql, &session(), catalog);
    let run_sql = if proven {
        match Allowlist::shipped().admit(&translation) {
            Ok(servable) => servable.sql().to_owned(),
            Err(_) => return Outcome::Refused,
        }
    } else {
        match &translation.outcome {
            Ok(candidate) => candidate.unproven_sql().to_owned(),
            Err(_) => return Outcome::Refused,
        }
    };
    let text = format!("SELECT CAST(x AS VARCHAR) FROM ({run_sql}) AS t(x)");
    match db.query_row(&text, [], |r| r.get::<_, Option<String>>(0)) {
        Ok(value) => Outcome::Served(value.unwrap_or_else(|| "NULL".into())),
        Err(e) => {
            let message = e.to_string();
            assert!(message.contains(UNANSWERABLE), "{sql}: {message}");
            Outcome::Unanswerable(message)
        }
    }
}

fn store(db: &Connection, value: Option<&str>) {
    db.execute("DELETE FROM sales_public_texts", []).unwrap();
    db.execute("INSERT INTO sales_public_texts VALUES (1, ?)", [value])
        .unwrap();
}

const LOOSE: [&str; 6] = [
    "infinity",
    "epoch",
    "2025-01-01 24:00:00",
    "2025-01-01 00:00:00+09:00",
    "2025-01-01 America/New_York",
    "2025-1-1",
];

const LOOSE_TEXT: [&str; 28] = [
    "infinity",
    "-infinity",
    "Infinity",
    "epoch",
    "today",
    "now",
    "2025-01-01 BC",
    "2025-01-01 00:00:00 BC",
    "-0001-01-01",
    "0000-01-01",
    "0000-01-01 00:00:00",
    "10000-01-01",
    "2025-01-01 24:00:00",
    "2025-01-01 00:00:60",
    "2025-01-01 00:00:00+09:00",
    "2025-01-01 00:00:00 UTC",
    "2025-01-01 00:00:00Z",
    "2025-01-01 America/New_York",
    "2025-01-01T00:00:00",
    "2025-01-01 00:00",
    "2025-01-01 00:00:00.",
    "2025-1-1",
    "20250101",
    " 2025-01-01",
    "2025-01-01 ",
    "2025-02-29",
    "2025-02-30",
    "２０２５-01-01",
];

fn spellings(text: &str, ty: &str) -> Vec<String> {
    vec![
        format!("select v::{ty} from texts"),
        format!("select cast(v as {ty}) from texts"),
        format!("select try_cast(v as {ty}) from texts"),
        format!("select (v || '')::{ty} from texts"),
        format!("select upper(v)::{ty} from texts"),
        format!("with c(w) as (select v from texts) select w::{ty} from c"),
        format!("select w::{ty} from (select v as w from texts)"),
        format!("select id from texts where v::{ty} is not null"),
    ]
    .into_iter()
    .chain((text == "infinity").then(|| format!("select max(v::{ty}) from texts")))
    .collect()
}

#[test]
fn loose_string_literal_date_casts_are_refused_in_every_spelling() {
    let (db, catalog) = inputs();
    let mut served = Vec::new();
    for text in LOOSE {
        for literal in [
            format!("('{text}')::date"),
            format!("((('{text}')))::date"),
            format!("cast(('{text}') as date)"),
            format!("$${text}$$::date"),
            format!("(($${text}$$))::date"),
            format!("cast($${text}$$ as date)"),
            format!("'{text}'::varchar::date"),
            format!("('{text}' collate 'en-ci')::date"),
            format!("cast('{text}' as char(30))::date"),
        ] {
            let sql = format!("select {literal} from stamps");
            if let Outcome::Served(value) = run(&db, &catalog, &sql, true) {
                served.push(format!("{sql}  =>  {value}"));
            }
        }
    }
    assert!(served.is_empty(), "served:\n{}", served.join("\n"));
}

#[test]
fn text_bind_spellings_of_loose_dates_are_refused() {
    let (db, catalog) = inputs();
    let mut served = Vec::new();
    for text in LOOSE {
        for sql in [
            format!("select count(*) from stamps where d >= ('{text}')::date"),
            format!("select count(*) from stamps where d >= cast(('{text}') as date)"),
            format!(
                "select count(*) from stamps where d between ('{text}')::date and ('{text}')::date"
            ),
        ] {
            if let Outcome::Served(value) = run(&db, &catalog, &sql, true) {
                served.push(format!("{sql}  =>  {value}"));
            }
        }
    }
    assert!(served.is_empty(), "served:\n{}", served.join("\n"));
}

#[test]
fn loose_dates_reached_through_expressions_are_refused() {
    let (db, catalog) = inputs();
    let mut served = Vec::new();
    for text in LOOSE {
        for sql in [
            format!("with c(v) as (select '{text}') select v::date from c"),
            format!("select v::date from (select '{text}' as v)"),
            format!("select ('{text}' || '')::date from stamps"),
            format!("select upper('{text}')::date from stamps"),
            format!("select rtrim('{text}')::date from stamps"),
        ] {
            if let Outcome::Served(value) = run(&db, &catalog, &sql, true) {
                served.push(format!("{sql}  =>  {value}"));
            }
        }
    }
    assert!(served.is_empty(), "served:\n{}", served.join("\n"));
}

#[test]
fn loose_text_in_a_column_is_never_cast() {
    let (db, catalog) = inputs();
    let mut served = Vec::new();
    for text in LOOSE_TEXT {
        store(&db, Some(text));
        for ty in ["date", "timestamp_ntz(6)"] {
            for sql in spellings(text, ty) {
                if let Outcome::Served(value) = run(&db, &catalog, &sql, false) {
                    served.push(format!("{text:?} {sql}  =>  {value}"));
                }
            }
        }
    }
    assert!(served.is_empty(), "served:\n{}", served.join("\n"));
}

#[test]
fn submicrosecond_text_in_a_column_is_never_cast() {
    let (db, catalog) = inputs();
    for text in [
        "2025-01-01 00:00:00.0000001",
        "2025-01-01 00:00:00.123456001",
        "2025-01-01 00:00:00.1234560000",
        "2025-01-01 00:00:00.000000000000",
    ] {
        store(&db, Some(text));
        for sql in spellings(text, "timestamp_ntz(6)") {
            assert!(
                matches!(run(&db, &catalog, &sql, false), Outcome::Unanswerable(m) if text_not_iso(&m)),
                "{text:?} {sql}"
            );
        }
    }
}

#[test]
fn iso_text_in_a_column_is_cast_as_snowflake_reads_it() {
    let (db, catalog) = inputs();
    let cases: [(&str, &str, &str); 10] = [
        ("date", "2025-01-01", "2025-01-01"),
        ("date", "2024-02-29", "2024-02-29"),
        ("date", "0001-01-01", "0001-01-01"),
        ("date", "9999-12-31", "9999-12-31"),
        (
            "timestamp_ntz(6)",
            "2025-01-01 00:00:00",
            "2025-01-01 00:00:00",
        ),
        ("timestamp_ntz(6)", "2025-01-01", "2025-01-01 00:00:00"),
        (
            "timestamp_ntz(6)",
            "2024-02-29 23:59:59.5",
            "2024-02-29 23:59:59.5",
        ),
        (
            "timestamp_ntz(6)",
            "9999-12-31 23:59:59.999999",
            "9999-12-31 23:59:59.999999",
        ),
        (
            "timestamp_ntz(6)",
            "2025-01-01 12:34:56.123456000",
            "2025-01-01 12:34:56.123456",
        ),
        (
            "timestamp_ntz(6)",
            "2025-01-01 00:00:00.000",
            "2025-01-01 00:00:00",
        ),
    ];
    for (ty, text, expected) in cases {
        store(&db, Some(text));
        for sql in spellings(text, ty) {
            let expected = if sql.starts_with("select id ") {
                "1"
            } else {
                expected
            };
            match run(&db, &catalog, &sql, false) {
                Outcome::Served(value) => assert_eq!(value, expected, "{sql}"),
                Outcome::Refused => panic!("{sql}: refused"),
                Outcome::Unanswerable(m) => panic!("{text:?} {sql}: {m}"),
            }
        }
    }
}

#[test]
fn a_column_value_is_cast_exactly_when_the_same_literal_is() {
    let (db, catalog) = inputs();
    let iso = [
        "2025-01-01",
        "2024-02-29",
        "0001-01-01",
        "9999-12-31",
        "2025-01-01 00:00:00",
        "2025-01-01 23:59:59.5",
        "2025-01-01 23:59:59.999999",
        "2025-01-01 23:59:59.999999000",
        "2025-01-01 23:59:59.9999990",
        "2025-01-01 23:59:59.9999991",
        "2025-01-01 23:59:59.999999001",
        "2025-01-01 23:59:59.1234567890",
        "2025-01-01 00:00:00.",
    ];
    let mut differ = Vec::new();
    for text in iso.into_iter().chain(LOOSE_TEXT) {
        store(&db, Some(text));
        for ty in ["date", "timestamp_ntz(6)"] {
            let literal = run(
                &db,
                &catalog,
                &format!("select '{text}'::{ty} from texts"),
                false,
            );
            let column = run(&db, &catalog, &format!("select v::{ty} from texts"), false);
            let agree = match (&literal, &column) {
                (Outcome::Served(a), Outcome::Served(b)) => a == b,
                (Outcome::Refused, Outcome::Unanswerable(m)) => text_not_iso(m),
                _ => false,
            };
            if !agree {
                differ.push(format!(
                    "{text:?}::{ty}: literal {literal:?}, column {column:?}"
                ));
            }
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

#[test]
fn null_text_casts_to_null() {
    let (db, catalog) = inputs();
    store(&db, None);
    for ty in ["date", "timestamp_ntz(6)"] {
        for sql in [
            format!("select v::{ty} from texts"),
            format!("select try_cast(v as {ty}) from texts"),
        ] {
            assert!(
                matches!(run(&db, &catalog, &sql, false), Outcome::Served(v) if v == "NULL"),
                "{sql}"
            );
        }
    }
}

#[test]
fn a_shipped_column_cast_to_date_is_served_with_the_guard() {
    let (db, catalog) = inputs();
    store(&db, Some("2025-03-04"));
    assert!(matches!(
        run(&db, &catalog, "select v::date from texts", true),
        Outcome::Served(v) if v == "2025-03-04"
    ));
    store(&db, Some("infinity"));
    assert!(matches!(
        run(&db, &catalog, "select v::date from texts", true),
        Outcome::Unanswerable(m) if text_not_iso(&m)
    ));
}

#[test]
fn only_the_guard_itself_raises_the_temporal_text_error() {
    let (db, catalog) = inputs();
    store(&db, Some("infinity"));
    let Outcome::Unanswerable(guard) = run(&db, &catalog, "select v::date from texts", true) else {
        panic!("the guard did not fire");
    };
    assert!(text_not_iso(&guard), "{guard}");
    for value in [
        TEXT_NOT_ISO.to_owned(),
        format!("{UNANSWERABLE}: {TEXT_NOT_ISO}"),
        guard.clone(),
    ] {
        store(&db, Some(&value));
        for sql in [
            "SELECT CAST(V AS DECIMAL(38,0)) FROM sales_public_texts",
            "SELECT CAST(V AS DATE) FROM sales_public_texts",
            "SELECT CAST(V AS INTEGER) FROM sales_public_texts",
        ] {
            let error = db
                .query_row(sql, [], |r| r.get::<_, Option<String>>(0))
                .unwrap_err()
                .to_string();
            assert!(!text_not_iso(&error), "{sql} on {value:?}: {error}");
        }
    }
}

#[test]
fn the_shipped_allowlist_reaches_the_guard_only_through_date_casts() {
    let (_, catalog) = inputs();
    let admitted = |sql: &str| {
        Allowlist::shipped()
            .admit(&translate(sql, &session(), &catalog))
            .is_ok()
    };
    for sql in [
        "select v::date from texts",
        "select cast(v as date) from texts",
    ] {
        assert!(admitted(sql), "{sql}");
    }
    for sql in [
        "select v::timestamp_ntz from texts",
        "select v::timestamp_ntz(9) from texts",
        "select v::timestamp_ntz(6) from texts",
        "select try_cast(v as date) from texts",
        "select try_cast(v as timestamp_ntz(6)) from texts",
    ] {
        assert!(!admitted(sql), "{sql}");
    }
}
