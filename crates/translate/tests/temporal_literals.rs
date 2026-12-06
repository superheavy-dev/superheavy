mod common;

use common::{add_table, col, retail, session};
use duckdb::Connection;
use superheavy_translate::{MemoryCatalog, translate};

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
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE sales_public_stamps(ID DECIMAL(38,0), TS TIMESTAMP, D DATE);
         INSERT INTO sales_public_stamps VALUES
         (1, '2025-01-01 00:00:00', '2025-01-01'),
         (2, '2025-01-01 23:59:59.999999', '2025-01-01'),
         (3, '2025-01-02 00:00:00', '2025-01-02'),
         (4, '2024-02-29 12:34:56.5', '2024-02-29')",
    )
    .unwrap();
    (db, catalog)
}

fn spellings(text: &str, ty: &str) -> Vec<String> {
    vec![
        format!("cast('{text}' as {ty})"),
        format!("'{text}'::{ty}"),
        format!("try_cast('{text}' as {ty})"),
        format!("{ty} '{text}'"),
    ]
}

fn disguised_spellings(text: &str, ty: &str) -> Vec<String> {
    let mut all = spellings(text, ty);
    for value in [
        format!("('{text}')"),
        format!("(('{text}'))"),
        format!("$${text}$$"),
    ] {
        all.push(format!("cast({value} as {ty})"));
        all.push(format!("{value}::{ty}"));
        all.push(format!("try_cast({value} as {ty})"));
    }
    all
}

const TIMESTAMPS: [&str; 4] = [
    "timestamp_ntz",
    "timestamp_ntz(9)",
    "timestamp",
    "timestamp_ntz(6)",
];

const LOOSE_TIMESTAMPS: [&str; 24] = [
    "2025-01-01 24:00:00",
    "2025-01-01 24:00:00.000000",
    "2025-01-01 00:00:00 BC",
    "2025-01-01 BC",
    "-0001-01-01",
    "-0001-01-01 00:00:00",
    "0000-01-01",
    "0000-01-01 00:00:00",
    "2025-01-01 00:00:00 America/New_York",
    "2025-01-01 00:00:00 UTC",
    "2025-01-01 00:00:00+09:00",
    "2025-01-01 00:00:00 +09:00",
    "2025-01-01 00:00:00Z",
    "2025-01-01T00:00:00",
    "2025-01-01 00:00",
    "2025-01-01 00:00:60",
    "2025-01-01 00:00:00.",
    "2025-1-1",
    "20250101",
    " 2025-01-01",
    "2025-01-01 ",
    "2025-02-30",
    "10000-01-01",
    "epoch",
];

const LOOSE_DATES: [&str; 14] = [
    "2025-01-01 BC",
    "-0001-01-01",
    "0000-01-01",
    "2025-01-01 00:00:00",
    "2025-01-01 24:00:00",
    "2025-01-01 America/New_York",
    "2025-01-01T00:00:00",
    "2025-1-1",
    "20250101",
    " 2025-01-01",
    "2025-02-29",
    "10000-01-01",
    "today",
    "infinity",
];

fn refused(catalog: &MemoryCatalog, sql: &str) -> bool {
    translate(sql, &session(), catalog).outcome.is_err()
}

#[test]
fn loose_timestamp_literals_are_refused() {
    let (_, catalog) = inputs();
    for text in LOOSE_TIMESTAMPS {
        for ty in TIMESTAMPS {
            for literal in disguised_spellings(text, ty) {
                for sql in [
                    format!("select {literal} from stamps"),
                    format!("select id from stamps where ts = {literal}"),
                ] {
                    assert!(refused(&catalog, &sql), "{sql:?}");
                }
            }
        }
    }
}

#[test]
fn loose_date_literals_are_refused() {
    let (_, catalog) = inputs();
    for text in LOOSE_DATES {
        for literal in disguised_spellings(text, "date") {
            for sql in [
                format!("select {literal} from stamps"),
                format!("select id from stamps where d = {literal}"),
            ] {
                assert!(refused(&catalog, &sql), "{sql:?}");
            }
        }
    }
}

#[test]
fn time_literals_are_refused() {
    let (_, catalog) = inputs();
    for text in ["24:00:00", "12:00:00", "12:00:00 America/New_York"] {
        for literal in disguised_spellings(text, "time") {
            let sql = format!("select {literal} from stamps");
            assert!(refused(&catalog, &sql), "{sql:?}");
        }
    }
}

fn served_ids(db: &Connection, catalog: &MemoryCatalog, sql: &str) -> Vec<i64> {
    let candidate = translate(sql, &session(), catalog)
        .outcome
        .unwrap_or_else(|e| panic!("{sql:?} refused: {e:?}"));
    let mut stmt = db.prepare(candidate.unproven_sql()).unwrap();
    stmt.query_map([], |r| r.get::<_, i64>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[test]
fn iso_timestamp_literals_are_still_served() {
    let (db, catalog) = inputs();
    let cases: [(&str, &[i64]); 6] = [
        ("2025-01-01", &[1]),
        ("2025-01-01 00:00:00", &[1]),
        ("2025-01-01 23:59:59.999999", &[2]),
        ("2025-01-01 23:59:59.999999000", &[2]),
        ("2025-01-02 00:00:00.000000", &[3]),
        ("2024-02-29 12:34:56.5", &[4]),
    ];
    for (text, ids) in cases {
        for ty in ["timestamp_ntz", "timestamp_ntz(9)", "timestamp"] {
            for literal in spellings(text, ty) {
                let sql = format!("select id from stamps where ts = {literal} order by id");
                assert_eq!(served_ids(&db, &catalog, &sql), ids, "{sql:?}");
            }
        }
    }
}

#[test]
fn iso_date_literals_are_still_served() {
    let (db, catalog) = inputs();
    let cases: [(&str, &[i64]); 3] = [
        ("2025-01-01", &[1, 2]),
        ("2025-01-02", &[3]),
        ("2024-02-29", &[4]),
    ];
    for (text, ids) in cases {
        for literal in spellings(text, "date") {
            let sql = format!("select id from stamps where d = {literal} order by id");
            assert_eq!(served_ids(&db, &catalog, &sql), ids, "{sql:?}");
        }
    }
}

#[test]
fn submicrosecond_digits_are_refused_in_any_literal_syntax() {
    let (_, catalog) = inputs();
    for ty in ["timestamp_ntz(6)", "timestamp_ntz(9)", "timestamp_ntz"] {
        for literal in disguised_spellings("2025-01-01 00:00:00.123456001", ty) {
            let sql = format!("select id from stamps where ts = {literal}");
            assert!(refused(&catalog, &sql), "{sql:?}");
        }
    }
}

#[test]
fn grouped_and_dollar_quoted_iso_casts_to_nanosecond_timestamps_stay_refused() {
    let (_, catalog) = inputs();
    for value in ["('2025-01-01')", "$$2025-01-01$$"] {
        for ty in ["timestamp_ntz(9)", "timestamp_ntz"] {
            let sql = format!("select cast({value} as {ty}) from stamps");
            assert!(refused(&catalog, &sql), "{sql:?}");
        }
    }
}
