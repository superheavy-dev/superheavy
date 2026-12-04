//! Adversarial probes of the compositional suite: the error outcomes the offline suite accepts,
//! and inputs the shared oracle accepts although they differ.

mod generator;
mod oracle;

use std::collections::BTreeMap;

use duckdb::Connection;
use superheavy_translate::{Allowlist, translate};

use generator::SEEDS;
use oracle::{EngineResult, Expected, error_class, run_engine};

type Example = (String, String, String);

fn duckdb() -> Connection {
    let conn = Connection::open_in_memory().expect("in-memory DuckDB");
    conn.execute_batch("SET default_null_order = 'nulls_last'")
        .expect("setting");
    conn.execute_batch(&generator::duckdb_ddl())
        .expect("fuzz tables load");
    conn
}

fn shape(message: &str) -> String {
    let mut out = String::new();
    let mut quoted = false;
    for c in message.chars() {
        if c == '\'' || c == '"' {
            quoted = !quoted;
            out.push(c);
        } else if !quoted && !c.is_ascii_digit() {
            out.push(c);
        } else if !quoted {
            out.push('9');
        }
    }
    out.split('\n')
        .next()
        .unwrap_or("")
        .chars()
        .take(140)
        .collect()
}

#[test]
#[ignore = "dumps every DuckDB error the offline suite accepts; run with --ignored --nocapture"]
fn dump_accepted_errors() {
    let catalog = generator::catalog();
    let allowlist = Allowlist::shipped();
    let conn = duckdb();
    let mut groups: BTreeMap<(String, String), (usize, Vec<Example>)> = BTreeMap::new();
    let mut outputs_without_type = 0usize;
    let mut outputs = 0usize;
    for seed in SEEDS {
        for query in generator::corpus(seed, 0, 3_400) {
            let t = translate(&query.sql, &query.variant.session(), &catalog);
            if allowlist.admit(&t).is_err() {
                continue;
            }
            let candidate = t.outcome.expect("admitted");
            for c in candidate.output() {
                outputs += 1;
                if c.ty.is_none() {
                    outputs_without_type += 1;
                }
            }
            if let Err(e) = run_engine(&conn, candidate.unproven_sql()) {
                let class = format!("{:?}", error_class(&e));
                let entry = groups.entry((class, shape(&e))).or_default();
                entry.0 += 1;
                if entry.1.len() < 3 {
                    entry.1.push((
                        query.id.clone(),
                        query.sql.clone(),
                        candidate.unproven_sql().to_string(),
                    ));
                }
            }
        }
    }
    eprintln!("{outputs} output columns, {outputs_without_type} without a promised type");
    for ((class, msg), (n, examples)) in &groups {
        eprintln!("\n{n:5} {class}  {msg}");
        for (id, sf, duck) in examples {
            eprintln!("    {id}\n      SF: {sf}\n      DD: {duck}");
        }
    }
}

fn varchar_column(rows: Vec<Vec<Option<&str>>>) -> Expected {
    Expected {
        columns: vec![["V".into(), "VARCHAR".into()]],
        rows: rows
            .into_iter()
            .map(|r| r.into_iter().map(|v| v.map(String::from)).collect())
            .collect(),
        error: None,
    }
}

#[test]
fn a_binder_error_is_not_a_numeric_overflow() {
    let duck = "Binder Error: ORDER term out of range - should be between 1 and 2";
    assert_eq!(error_class(duck), None, "{duck}");
}

#[test]
fn a_snowflake_overflow_does_not_excuse_a_duckdb_binder_error() {
    let expected = Expected {
        columns: Vec::new(),
        rows: Vec::new(),
        error: Some("100046 (22003): Number out of representable range: type FIXEDSB16".into()),
    };
    let verdict = oracle::compare(
        "probe",
        &expected,
        false,
        Err("Binder Error: ORDER term out of range - should be between 1 and 2".into()),
    );
    assert!(verdict.is_err(), "accepted");
}

#[test]
fn the_null_sentinel_and_the_string_backslash_n_differ() {
    let duck = EngineResult {
        columns: vec![("V".into(), "VARCHAR".into())],
        rows: vec![vec![Some("\\N".into())]],
    };
    let snowflake_null = varchar_column(vec![vec![None]]);
    assert!(
        oracle::compare("probe", &snowflake_null, false, Ok(duck)).is_err(),
        "DuckDB's string \\N is accepted as Snowflake's NULL"
    );
}

#[test]
fn a_bind_time_rejection_is_not_a_runtime_error_class() {
    let query = generator::query(SEEDS[0], 3360);
    let t = translate(&query.sql, &query.variant.session(), &generator::catalog());
    Allowlist::shipped().admit(&t).expect("admitted");
    let candidate = t.outcome.expect("admitted");
    let e = run_engine(&duckdb(), candidate.unproven_sql())
        .err()
        .expect("DuckDB rejects it");
    assert!(e.starts_with("Binder Error"), "{e}");
    assert_eq!(error_class(&e), None, "{}: {e}", query.id);
}

#[test]
fn a_binder_error_quoting_a_division_guard_is_not_a_division_by_zero() {
    let e = run_engine(
        &duckdb(),
        "SELECT CASE WHEN \"NO_SUCH\" = 0 THEN error('Division by zero') ELSE 1 END AS \"X\" FROM fuzz_sales",
    )
    .err().expect("unknown column");
    assert!(e.starts_with("Binder Error"), "{e}");
    let expected = Expected {
        columns: Vec::new(),
        rows: Vec::new(),
        error: Some("100051 (22012): Division by zero".into()),
    };
    assert!(
        oracle::compare("probe", &expected, false, Err(e.clone())).is_err(),
        "a Snowflake division by zero excuses {e}"
    );
}

#[test]
#[ignore = "counts DuckDB NUMBER answers wider than 28 digits at the promised scale; run with --ignored --nocapture"]
fn count_wide_numbers() {
    use superheavy_translate::SqlType;
    let catalog = generator::catalog();
    let allowlist = Allowlist::shipped();
    let conn = duckdb();
    let mut wide = Vec::new();
    for seed in SEEDS {
        for query in generator::corpus(seed, 0, 3_400) {
            let t = translate(&query.sql, &query.variant.session(), &catalog);
            if allowlist.admit(&t).is_err() {
                continue;
            }
            let candidate = t.outcome.expect("admitted");
            let Ok(result) = run_engine(&conn, candidate.unproven_sql()) else {
                continue;
            };
            for (i, (column, (_, duck))) in
                candidate.output().iter().zip(&result.columns).enumerate()
            {
                let Some(ty @ SqlType::Number { scale, .. }) = column.ty else {
                    continue;
                };
                if scale == 0 {
                    continue;
                }
                for row in &result.rows {
                    let Some(v) = &row[i] else { continue };
                    let Ok(text) = oracle::canonical(v, duck, ty) else {
                        continue;
                    };
                    let digits = text
                        .trim_start_matches('-')
                        .trim_start_matches('0')
                        .replace('.', "")
                        .len();
                    if digits > 28 {
                        wide.push(format!("{} {} {text}", query.id, ty));
                        break;
                    }
                }
            }
        }
    }
    eprintln!("{} answers wider than 28 digits", wide.len());
    for w in wide.iter().take(10) {
        eprintln!("  {w}");
    }
}
