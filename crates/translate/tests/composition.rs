//! The compositional differential suite: seeded SELECT statements composed from allowlisted
//! constructs, run through the translator and DuckDB, and compared with Snowflake's answers
//! when a recorded sweep is supplied.
//!
//! Offline, every composition must translate without a panic, translate the same way twice,
//! be admitted by the shipped allowlist, and either return rows DuckDB can encode in the
//! Snowflake types the translator promises or fail with a known runtime error class. Every
//! allowlisted construct must appear under every seed and every session variant.

mod generator;
mod oracle;

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;

use duckdb::Connection;
use serde::{Deserialize, Serialize};
use superheavy_translate::{Allowlist, Candidate, MemoryCatalog, UNANSWERABLE, translate};

use generator::{Query, SEEDS, TABLES, VARIANTS};
use oracle::{ErrorClass, Expected, canonical, encodable, error_class, run_engine};

const PER_SEED: u64 = 3_400;
const FULL_SWEEP_PER_SEED: u64 = 34_000;
const MIN_PER_CONSTRUCT: usize = 30;

fn per_seed() -> u64 {
    if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
        FULL_SWEEP_PER_SEED
    } else {
        PER_SEED
    }
}

fn duckdb(null_order: &str) -> Connection {
    let conn = Connection::open_in_memory().expect("in-memory DuckDB");
    conn.execute_batch(&format!("SET default_null_order = '{null_order}'"))
        .expect("setting");
    conn.execute_batch(&generator::duckdb_ddl())
        .expect("fuzz tables load");
    conn
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Rows { values: bool },
    Error(ErrorClass),
    Rejected(&'static str),
    Unanswerable,
}

/// Whether DuckDB's error is the translation declining the data it read.
fn unanswerable(error: &str) -> bool {
    error
        .lines()
        .next()
        .and_then(|l| l.strip_prefix("Invalid Input Error: "))
        .is_some_and(|l| l.starts_with(UNANSWERABLE))
}

/// Translator defects this suite has found: DuckDB rejects the translation of an admitted
/// statement, so the router's engine-error fallback answers it from Snowflake.
/// Each entry is DuckDB's first error line, the defect, and how many compositions of the
/// default corpus hit it; the suite fails when a count changes.
const KNOWN_REJECTIONS: [(&str, &str, usize); 2] = [
    (
        "Binder Error: ORDER BY non-integer literal has no effect.",
        "a constant string sort key is passed through, which DuckDB rejects",
        95,
    ),
    (
        "Binder Error: ORDER BY window expressions cannot be volatile",
        "a division in a window ORDER BY becomes a CASE with error(), which DuckDB treats as volatile",
        42,
    ),
];

/// Statements the translator refuses, so the router answers them from Snowflake. Each entry is
/// a refusal prefix, why the statement is not served, and how many compositions of the
/// default corpus it refuses first; the suite fails when a count changes.
const KNOWN_REFUSALS: [(&str, &str, usize); 5] = [
    (
        "unsupported:signed number as a position",
        "Snowflake reads ORDER BY -(1) as a position, and -(1) is a compilation error",
        10,
    ),
    (
        "unsupported:FLOAT sort key over a set operation",
        "Snowflake orders -0.0 before 0.0, which DuckDB cannot express over a set operation",
        0,
    ),
    (
        "unsupported:FLOAT key in a window frame ORDER BY",
        "Snowflake keeps -0.0 and 0.0 peers in a window frame and returns -0.0 as 0.0",
        96,
    ),
    (
        "not-allowlisted:group(FLOAT)",
        "Snowflake returns a FLOAT group holding -0.0 and 0.0 with the sign of a row it picks by scan order, and no recorded case proves a FLOAT group without both",
        860,
    ),
    (
        "not-allowlisted:",
        "Snowflake types 10.00 as NUMBER(2,0), and no recorded case yet covers the types that follow",
        710,
    ),
];

/// Allowlisted constructs whose only compositions under a session variant are refused as
/// not allowlisted: ROUND(score, 2) > 10.00 compares FLOAT with NUMBER(2,0), not NUMBER(4,2).
const KNOWN_COVERAGE_GAPS: [(&str, &str); 1] = [(
    "fn:ROUND(NUMBER(*,1),NUMBER(*,0),VARCHAR)",
    "tz-los-angeles",
)];

/// The `KNOWN_REFUSALS` entry a refusal reason falls under.
fn known_refusal(reason: &str) -> Option<&'static str> {
    KNOWN_REFUSALS
        .iter()
        .map(|(prefix, _, _)| *prefix)
        .find(|prefix| reason.starts_with(prefix))
}

enum Admission {
    Served(Candidate),
    /// Refused for the `KNOWN_REFUSALS` entry named, so the router answers from Snowflake.
    Refused(&'static str),
}

/// Translates `query` and admits it through the shipped allowlist.
fn admit(
    query: &Query,
    catalog: &MemoryCatalog,
    allowlist: &Allowlist,
) -> Result<Admission, String> {
    let session = query.variant.session();
    let run = || {
        catch_unwind(AssertUnwindSafe(|| {
            translate(&query.sql, &session, catalog)
        }))
    };
    let first =
        run().map_err(|_| format!("{}: the translator panicked\n  {}", query.id, query.sql))?;
    let second =
        run().map_err(|_| format!("{}: the translator panicked\n  {}", query.id, query.sql))?;
    if let Err(refusals) = allowlist.admit(&first) {
        let reasons: Vec<String> = refusals.iter().map(ToString::to_string).collect();
        if let Some(first) = known_refusal(&reasons[0])
            && reasons.iter().all(|r| known_refusal(r).is_some())
        {
            return Ok(Admission::Refused(first));
        }
        return Err(format!(
            "{}: refused ({}) under {}\n  {}",
            query.id,
            reasons.join(", "),
            query.variant.name,
            query.sql
        ));
    }
    let candidate = first.outcome.expect("admitted");
    let again = second
        .outcome
        .map_err(|_| format!("{}: refused on a second translation", query.id))?;
    if again.unproven_sql() != candidate.unproven_sql()
        || again.constructs() != candidate.constructs()
    {
        return Err(format!(
            "{}: two translations differ\n  {}",
            query.id, query.sql
        ));
    }
    Ok(Admission::Served(candidate))
}

fn sorted(rows: &[Vec<Option<String>>]) -> Vec<Vec<Option<String>>> {
    let mut rows = rows.to_vec();
    rows.sort();
    rows
}

/// Runs the translation under both of DuckDB's NULL orders and classifies what it returns.
fn classify(
    query: &Query,
    candidate: &Candidate,
    nulls_last: &Connection,
    nulls_first: &Connection,
) -> Result<Outcome, String> {
    let sql = candidate.unproven_sql();
    let fail = |why: String| {
        Err(format!(
            "{}: {why}\n  Snowflake: {}\n  DuckDB: {sql}",
            query.id, query.sql
        ))
    };
    let first = run_engine(nulls_last, sql);
    let second = if sql.contains("ORDER BY") {
        run_engine(nulls_first, sql)
    } else {
        first.clone()
    };
    match (first, second) {
        (Ok(a), Ok(b)) => {
            let same = if query.ordered {
                a.rows == b.rows
            } else {
                sorted(&a.rows) == sorted(&b.rows)
            };
            if !same || a.columns != b.columns {
                return fail("the result depends on DuckDB's NULL order setting".into());
            }
            let output = candidate.output();
            if output.len() != a.columns.len() {
                return fail(format!(
                    "{} output columns promised, DuckDB returns {}",
                    output.len(),
                    a.columns.len()
                ));
            }
            for (column, (name, _)) in output.iter().zip(&a.columns) {
                if let Some(promised) = &column.name
                    && promised.0 != *name
                {
                    return fail(format!(
                        "column {name} where the translator promises {}",
                        promised.0
                    ));
                }
            }
            let mut values = false;
            for (column, (name, duck)) in output.iter().zip(&a.columns) {
                let Some(ty) = column.ty else { continue };
                if let Err(e) = encodable(duck, ty) {
                    return fail(format!("column {name}: {e}"));
                }
                for row in &a.rows {
                    let i = a
                        .columns
                        .iter()
                        .position(|(n, _)| n == name)
                        .expect("column");
                    if let Some(v) = &row[i] {
                        values = true;
                        if let Err(e) = canonical(v, duck, ty) {
                            return fail(format!("column {name}: {e}"));
                        }
                    }
                }
            }
            Ok(Outcome::Rows { values })
        }
        (Err(a), Err(b)) if a == b && unanswerable(&a) => Ok(Outcome::Unanswerable),
        (Err(a), Err(b)) => match (error_class(&a), error_class(&b)) {
            (Some(x), Some(y)) if x == y => Ok(Outcome::Error(x)),
            _ => match KNOWN_REJECTIONS
                .iter()
                .find(|(signature, _, _)| a.lines().next() == Some(*signature))
            {
                Some((_, defect, _)) if b == a => Ok(Outcome::Rejected(defect)),
                _ => fail(format!("DuckDB rejects the translation: {a}")),
            },
        },
        (Ok(_), Err(e)) | (Err(e), Ok(_)) => fail(format!(
            "the result depends on DuckDB's NULL order setting: {e}"
        )),
    }
}

#[derive(Default)]
struct Coverage {
    compositions: usize,
    with_values: usize,
    errors: usize,
    seeds: BTreeSet<u64>,
    variants: BTreeSet<&'static str>,
}

struct SeedRun {
    coverage: BTreeMap<String, Coverage>,
    outcomes: BTreeMap<String, usize>,
    failures: Vec<String>,
    compositions: usize,
}

fn run_seed(seed: u64, count: u64) -> SeedRun {
    let catalog = generator::catalog();
    let allowlist = Allowlist::shipped();
    let nulls_last = duckdb("nulls_last");
    let nulls_first = duckdb("nulls_first");
    let mut run = SeedRun {
        coverage: BTreeMap::new(),
        outcomes: BTreeMap::new(),
        failures: Vec::new(),
        compositions: 0,
    };
    for query in generator::corpus(seed, 0, count) {
        let candidate = match admit(&query, &catalog, &allowlist) {
            Ok(Admission::Served(c)) => c,
            Ok(Admission::Refused(reason)) => {
                run.compositions += 1;
                *run.outcomes
                    .entry(format!("refused: {reason}"))
                    .or_default() += 1;
                continue;
            }
            Err(e) => {
                run.failures.push(e);
                continue;
            }
        };
        let outcome = match classify(&query, &candidate, &nulls_last, &nulls_first) {
            Ok(o) => o,
            Err(e) => {
                run.failures.push(e);
                continue;
            }
        };
        run.compositions += 1;
        let label = match outcome {
            Outcome::Rows { values: true } => "rows".to_string(),
            Outcome::Rows { values: false } => "rows, all NULL or empty".to_string(),
            Outcome::Error(class) => format!("error: {class:?}"),
            Outcome::Rejected(defect) => format!("known defect: {defect}"),
            Outcome::Unanswerable => "no DuckDB answer for the data read".to_string(),
        };
        *run.outcomes.entry(label).or_default() += 1;
        for construct in candidate.constructs() {
            let c = run.coverage.entry(construct.0.clone()).or_default();
            c.compositions += 1;
            match outcome {
                Outcome::Rows { values: true } => c.with_values += 1,
                Outcome::Rows { values: false } | Outcome::Rejected(_) | Outcome::Unanswerable => {}
                Outcome::Error(_) => c.errors += 1,
            }
            c.seeds.insert(seed);
            c.variants.insert(query.variant.name);
        }
    }
    run
}

#[test]
fn the_corpus_is_deterministic_and_batches_regenerate_alone() {
    for seed in SEEDS {
        let whole: Vec<String> = generator::corpus(seed, 0, 400)
            .into_iter()
            .map(|q| q.sql)
            .collect();
        let again: Vec<String> = generator::corpus(seed, 0, 400)
            .into_iter()
            .map(|q| q.sql)
            .collect();
        let tail: Vec<String> = generator::corpus(seed, 150, 250)
            .into_iter()
            .map(|q| q.sql)
            .collect();
        assert_eq!(
            whole, again,
            "seed {seed:x} generates the same corpus twice"
        );
        assert_eq!(
            whole[150..],
            tail[..],
            "seed {seed:x}: a batch regenerates on its own"
        );
        let distinct: BTreeSet<&String> = whole.iter().collect();
        assert!(
            distinct.len() > 350,
            "seed {seed:x}: only {} distinct statements in 400",
            distinct.len()
        );
    }
    let first: BTreeSet<String> = generator::corpus(SEEDS[0], 0, 400)
        .into_iter()
        .map(|q| q.sql)
        .collect();
    let second: BTreeSet<String> = generator::corpus(SEEDS[1], 0, 400)
        .into_iter()
        .map(|q| q.sql)
        .collect();
    assert!(
        first.intersection(&second).count() < 100,
        "seeds generate different corpora"
    );
}

#[test]
fn every_composition_translates_admits_and_runs_cleanly() {
    let count = per_seed();
    let runs: Vec<SeedRun> = std::thread::scope(|scope| {
        let handles: Vec<_> = SEEDS
            .iter()
            .map(|&seed| scope.spawn(move || run_seed(seed, count)))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("seed run"))
            .collect()
    });
    let mut failures = Vec::new();
    let mut coverage: BTreeMap<String, Coverage> = BTreeMap::new();
    let mut outcomes: BTreeMap<String, usize> = BTreeMap::new();
    let mut compositions = 0;
    for run in runs {
        failures.extend(run.failures);
        compositions += run.compositions;
        for (label, n) in run.outcomes {
            *outcomes.entry(label).or_default() += n;
        }
        for (construct, c) in run.coverage {
            let total = coverage.entry(construct).or_default();
            total.compositions += c.compositions;
            total.with_values += c.with_values;
            total.errors += c.errors;
            total.seeds.extend(c.seeds);
            total.variants.extend(c.variants);
        }
    }
    eprintln!(
        "{compositions} compositions across {} seeds and {} session variants",
        SEEDS.len(),
        VARIANTS.len()
    );
    for (label, n) in &outcomes {
        eprintln!("  {n:6} {label}");
    }
    let allowlist = Allowlist::shipped();
    let mut gaps = Vec::new();
    for (construct, _) in allowlist.entries() {
        let empty = Coverage::default();
        let c = coverage.get(&construct.0).unwrap_or(&empty);
        eprintln!(
            "  {:6} compositions, {:6} with values, {:5} errors  {}",
            c.compositions, c.with_values, c.errors, construct.0
        );
        if c.compositions < MIN_PER_CONSTRUCT {
            gaps.push(format!("{}: {} compositions", construct.0, c.compositions));
        }
        if c.with_values == 0 {
            gaps.push(format!("{}: no composition returns a value", construct.0));
        }
        if c.seeds.len() != SEEDS.len() {
            gaps.push(format!(
                "{}: {} of {} seeds",
                construct.0,
                c.seeds.len(),
                SEEDS.len()
            ));
        }
        let missing: Vec<&str> = VARIANTS
            .iter()
            .map(|v| v.name)
            .filter(|v| !c.variants.contains(v))
            .filter(|v| {
                count != PER_SEED || !KNOWN_COVERAGE_GAPS.contains(&(construct.0.as_str(), *v))
            })
            .collect();
        if !missing.is_empty() {
            gaps.push(format!(
                "{}: never under {}",
                construct.0,
                missing.join(", ")
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} compositions fail:\n{}",
        failures.len(),
        compositions + failures.len(),
        failures
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(
        gaps.is_empty(),
        "allowlist coverage gaps:\n{}",
        gaps.join("\n")
    );
    if count == PER_SEED {
        for (construct, variant) in KNOWN_COVERAGE_GAPS {
            assert!(
                !coverage
                    .get(construct)
                    .is_some_and(|c| c.variants.contains(variant)),
                "{construct} is now covered under {variant}; remove the known gap"
            );
        }
        let unanswerable = outcomes
            .get("no DuckDB answer for the data read")
            .copied()
            .unwrap_or(0);
        assert_eq!(
            unanswerable, 0,
            "FLOAT groups holding -0.0 and 0.0 now stop {unanswerable} compositions"
        );
        for (refusal, _, expected) in KNOWN_REFUSALS {
            let found = outcomes
                .get(&format!("refused: {refusal}"))
                .copied()
                .unwrap_or(0);
            assert_eq!(
                found, expected,
                "the known refusal now hits {found} compositions, not {expected}: {refusal}"
            );
        }
        for (_, defect, expected) in KNOWN_REJECTIONS {
            let found = outcomes
                .get(&format!("known defect: {defect}"))
                .copied()
                .unwrap_or(0);
            assert_eq!(
                found, expected,
                "the known defect now hits {found} compositions, not {expected}: {defect}"
            );
        }
    }
    assert!(compositions >= 10_000, "{compositions} compositions");
}

#[derive(Serialize)]
struct ExportTable {
    name: &'static str,
    columns: Vec<[&'static str; 2]>,
    rows: Vec<Vec<Option<&'static str>>>,
}

#[derive(Serialize)]
struct ExportQuery {
    id: String,
    seed: u64,
    index: u64,
    variant: &'static str,
    session: BTreeMap<&'static str, &'static str>,
    sql: String,
    constructs: Vec<String>,
}

#[derive(Serialize)]
struct Export {
    tables: Vec<ExportTable>,
    queries: Vec<ExportQuery>,
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .map(|v| {
            v.parse()
                .unwrap_or_else(|_| panic!("{name}={v} is not a number"))
        })
        .unwrap_or(default)
}

/// Writes the schema and a batch of the corpus as JSON for a Snowflake sweep: queries
/// `SUPERHEAVY_COMPOSE_START` to `START + SUPERHEAVY_COMPOSE_COUNT` of every seed, to the
/// file `SUPERHEAVY_COMPOSE_EXPORT` names.
#[test]
#[ignore = "writes a sweep batch; run with SUPERHEAVY_COMPOSE_EXPORT set"]
fn export_batch() {
    let path = PathBuf::from(
        std::env::var("SUPERHEAVY_COMPOSE_EXPORT").expect("SUPERHEAVY_COMPOSE_EXPORT"),
    );
    let start = env_u64("SUPERHEAVY_COMPOSE_START", 0);
    let count = env_u64("SUPERHEAVY_COMPOSE_COUNT", PER_SEED);
    let catalog = generator::catalog();
    let allowlist = Allowlist::shipped();
    let tables = TABLES
        .iter()
        .map(|t| ExportTable {
            name: t.name,
            columns: t.columns.iter().map(|(n, ty)| [*n, *ty]).collect(),
            rows: t
                .rows
                .iter()
                .map(|r| {
                    r.iter()
                        .map(|v| (*v != oracle::NULL).then_some(*v))
                        .collect()
                })
                .collect(),
        })
        .collect();
    let mut queries = Vec::new();
    for seed in SEEDS {
        for query in generator::corpus(seed, start, count) {
            let candidate = match admit(&query, &catalog, &allowlist) {
                Ok(Admission::Served(c)) => c,
                Ok(Admission::Refused(_)) => continue,
                Err(e) => panic!("{e}"),
            };
            queries.push(ExportQuery {
                id: query.id.clone(),
                seed,
                index: query.index,
                variant: query.variant.name,
                session: query.variant.parameters.iter().copied().collect(),
                sql: query.sql,
                constructs: candidate.constructs().iter().map(|c| c.0.clone()).collect(),
            });
        }
    }
    let n = queries.len();
    std::fs::write(
        &path,
        serde_json::to_string(&Export { tables, queries }).expect("JSON"),
    )
    .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    eprintln!("{n} queries written to {}", path.display());
}

/// The statements a sweep batch holds, as `export_batch` writes them.
#[derive(Deserialize)]
struct Batch {
    queries: Vec<BatchQuery>,
}

#[derive(Deserialize)]
struct BatchQuery {
    id: String,
}

/// One statement's answer from Snowflake, as the sweep runner records it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Recorded {
    id: String,
    seed: u64,
    index: u64,
    sql: String,
    #[serde(default)]
    columns: Vec<[String; 2]>,
    #[serde(default)]
    rows: Vec<Vec<Option<String>>>,
    #[serde(default)]
    error: Option<String>,
}

struct Comparison {
    compared: usize,
    refused: usize,
    unanswerable: usize,
    mismatches: Vec<String>,
    per_construct: BTreeMap<String, (usize, Vec<String>)>,
}

/// The part of a column type a served statement must promise exactly: a NUMBER's scale sets how
/// its values render, and the other parameters are compared through the values themselves.
fn type_kind(ty: &str) -> String {
    match ty
        .strip_prefix("NUMBER(")
        .and_then(|rest| rest.split_once(','))
    {
        Some((_, scale)) => format!("NUMBER(*,{}", scale),
        None => ty.split('(').next().unwrap_or(ty).to_string(),
    }
}

/// Compares each recorded Snowflake answer, one JSON object per line, with DuckDB's answer to
/// the same statement's translation.
fn compare_lines(text: &str, batch: &BTreeSet<String>) -> Result<Comparison, String> {
    let catalog = generator::catalog();
    let allowlist = Allowlist::shipped();
    let conn = duckdb("nulls_last");
    let mut comparison = Comparison {
        compared: 0,
        refused: 0,
        unanswerable: 0,
        mismatches: Vec::new(),
        per_construct: BTreeMap::new(),
    };
    let mut answered = BTreeSet::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let recorded: Recorded = serde_json::from_str(line).expect("result line");
        if !batch.contains(&recorded.id) {
            return Err(format!(
                "{}: an answer to a statement outside the batch",
                recorded.id
            ));
        }
        if !answered.insert(recorded.id.clone()) {
            return Err(format!("{}: answered twice", recorded.id));
        }
        let query = generator::query(recorded.seed, recorded.index);
        assert_eq!(
            query.sql, recorded.sql,
            "{}: the generator no longer produces the recorded statement",
            recorded.id
        );
        assert_eq!(query.id, recorded.id);
        let candidate = match admit(&query, &catalog, &allowlist) {
            Ok(Admission::Served(c)) => c,
            Ok(Admission::Refused(_)) => {
                comparison.refused += 1;
                continue;
            }
            Err(e) => panic!("{e}"),
        };
        let expected = Expected {
            columns: recorded.columns,
            rows: recorded.rows,
            error: recorded.error,
        };
        let promised: Vec<String> = candidate
            .output()
            .iter()
            .map(|c| {
                c.ty.map_or_else(|| "untyped".to_string(), |t| t.to_string())
            })
            .collect();
        let recorded_types: Vec<&String> = expected.columns.iter().map(|c| &c[1]).collect();
        if expected.error.is_none()
            && promised
                .iter()
                .map(|t| type_kind(t))
                .ne(recorded_types.iter().map(|t| type_kind(t)))
        {
            comparison.mismatches.push(format!(
                "{} under {}: promises {promised:?}, Snowflake returned {recorded_types:?}\n  Snowflake: {}\n  DuckDB: {}",
                query.id,
                query.variant.name,
                query.sql,
                candidate.unproven_sql()
            ));
        }
        let result = run_engine(&conn, candidate.unproven_sql());
        if result.as_ref().is_err_and(|e| unanswerable(e)) {
            comparison.unanswerable += 1;
            continue;
        }
        let verdict = oracle::compare(&query.id, &expected, query.ordered, result);
        comparison.compared += 1;
        for construct in candidate.constructs() {
            let entry = comparison
                .per_construct
                .entry(construct.0.clone())
                .or_default();
            entry.0 += 1;
            if verdict.is_err() {
                entry.1.push(query.id.clone());
            }
        }
        if let Err(why) = verdict {
            comparison.mismatches.push(format!(
                "{} under {}: {why}\n  Snowflake: {}\n  DuckDB: {}",
                query.id,
                query.variant.name,
                query.sql,
                candidate.unproven_sql()
            ));
        }
    }
    let missing: Vec<&String> = batch.difference(&answered).collect();
    if !missing.is_empty() {
        return Err(format!(
            "{} of {} statements in the batch have no answer, e.g. {:?}",
            missing.len(),
            batch.len(),
            &missing[..missing.len().min(5)]
        ));
    }
    Ok(comparison)
}

/// Compares every answer in the JSON Lines file `SUPERHEAVY_COMPOSE_RESULTS` names with
/// DuckDB's answer to the same statement's translation, and reports mismatches per construct.
#[test]
#[ignore = "compares a recorded sweep; run with SUPERHEAVY_COMPOSE_RESULTS set"]
fn compare_with_snowflake() {
    let path = PathBuf::from(
        std::env::var("SUPERHEAVY_COMPOSE_RESULTS").expect("SUPERHEAVY_COMPOSE_RESULTS"),
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let batch_path =
        PathBuf::from(std::env::var("SUPERHEAVY_COMPOSE_BATCH").expect("SUPERHEAVY_COMPOSE_BATCH"));
    let batch: Batch = serde_json::from_str(
        &std::fs::read_to_string(&batch_path)
            .unwrap_or_else(|e| panic!("{}: {e}", batch_path.display())),
    )
    .expect("batch JSON");
    let ids: BTreeSet<String> = batch.queries.into_iter().map(|q| q.id).collect();
    assert!(!ids.is_empty(), "{}: an empty batch", batch_path.display());
    let Comparison {
        compared,
        refused,
        unanswerable,
        mismatches,
        per_construct,
    } = compare_lines(&text, &ids).unwrap_or_else(|e| panic!("{e}"));
    eprintln!(
        "{compared} statements compared, {} mismatch; answered by Snowflake: {refused} refused, {unanswerable} with no DuckDB answer for the data",
        mismatches.len()
    );
    let mut ranked: Vec<(&String, &(usize, Vec<String>))> = per_construct
        .iter()
        .filter(|(_, (_, m))| !m.is_empty())
        .collect();
    ranked.sort_by(|a, b| {
        let share = |(n, m): &(usize, Vec<String>)| m.len() * 1_000_000 / n;
        share(b.1).cmp(&share(a.1))
    });
    for (construct, (n, ids)) in &ranked {
        eprintln!(
            "  {:6} of {:6} mismatch  {construct}  e.g. {}",
            ids.len(),
            n,
            ids.iter().take(3).cloned().collect::<Vec<_>>().join(", ")
        );
    }
    assert!(
        mismatches.is_empty(),
        "{} of {compared} statements differ from Snowflake:\n{}",
        mismatches.len(),
        mismatches
            .iter()
            .take(30)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// Two answers written by hand from the STORES rows in the generator, in the form the sweep
/// runner records: the first is Snowflake's answer, the second changes one value.
const STORES_ANSWERS: &str = r#"
{"id": "5eed0001-10", "seed": 1592590337, "index": 10, "sql": "SELECT * FROM stores ORDER BY id", "columns": [["ID", "NUMBER(38,0)"], ["REGION", "VARCHAR"], ["NAME", "VARCHAR"], ["OPENED_ON", "DATE"]], "rows": [["1", "US-East", "Boston", "2019-03-01"], ["2", "LATAM", "São Paulo", "2020-02-29"], ["3", "US-West", "Austin", "2018-12-31"], ["4", "EMEA", "Zürich", null], ["5", null, "Mexico City", "2024-01-31"], ["6", "US-East", "New York", "2021-07-04"]]}
{"id": "5eed0001-7", "seed": 1592590337, "index": 7, "sql": "SELECT * FROM stores", "columns": [["ID", "NUMBER(38,0)"], ["REGION", "VARCHAR"], ["NAME", "VARCHAR"], ["OPENED_ON", "DATE"]], "rows": [["6", "US-East", "New York", "2021-07-04"], ["5", null, "Mexico City", "2024-01-31"], ["4", "EMEA", "Zürich", null], ["3", "US-West", "Austin", "2018-12-31"], ["2", "LATAM", "Sao Paulo", "2020-02-29"], ["1", "US-East", "Boston", "2019-03-01"]]}
"#;

#[test]
fn the_sweep_comparison_reports_a_wrong_answer_against_its_constructs() {
    let comparison = compare_lines(STORES_ANSWERS, &stores_batch()).expect("complete answers");
    assert_eq!(comparison.compared, 2);
    assert_eq!(
        comparison.mismatches.len(),
        1,
        "{:?}",
        comparison.mismatches
    );
    assert!(
        comparison.mismatches[0].starts_with("5eed0001-7 under "),
        "{}",
        comparison.mismatches[0]
    );
    assert_eq!(
        comparison.per_construct["clause:*"],
        (2, vec!["5eed0001-7".to_string()])
    );
    assert_eq!(
        comparison.per_construct["sort(NUMBER(*,0))"],
        (1, Vec::new())
    );
}

/// Snowflake's recorded answers to the corpus statements DuckDB once answered differently:
/// FLOAT -0.0 from ROUND, FLOOR and CEIL and in sorts, ranks and groups; NUMBER literals with
/// trailing zeros, which set the scale of a division; GROUP BY ALL over constants on empty
/// input; and ORDER BY -(n), which Snowflake reads as a position.
const REGRESSIONS: &str = include_str!("sweep-regressions.jsonl");

#[test]
fn statements_that_once_differed_from_snowflake_now_match_or_go_to_snowflake() {
    let batch: BTreeSet<String> = REGRESSIONS
        .lines()
        .map(|l| serde_json::from_str::<Recorded>(l).expect("result line").id)
        .collect();
    let comparison = compare_lines(REGRESSIONS, &batch).expect("complete answers");
    assert!(
        comparison.mismatches.is_empty(),
        "{} differ from Snowflake:\n{}",
        comparison.mismatches.len(),
        comparison.mismatches.join("\n")
    );
    assert_eq!(
        (
            comparison.compared,
            comparison.refused,
            comparison.unanswerable
        ),
        (156, 115, 0)
    );
}

#[test]
fn a_decimal_literal_has_the_type_snowflake_records() {
    let catalog = generator::catalog();
    let session = VARIANTS[0].session();
    let t = translate(
        "SELECT 1 AS one, 1.50 AS dec, 10.00 AS ten, 0.05 AS small, 12345678901234567890 AS big",
        &session,
        &catalog,
    );
    let types: Vec<String> = t
        .outcome
        .expect("translates")
        .output()
        .iter()
        .map(|c| c.ty.expect("typed").to_string())
        .collect();
    assert_eq!(
        types,
        [
            "NUMBER(1,0)",
            "NUMBER(2,1)",
            "NUMBER(2,0)",
            "NUMBER(3,2)",
            "NUMBER(20,0)"
        ]
    );
}

#[test]
fn an_integer_sort_key_outside_the_select_list_goes_to_snowflake() {
    let catalog = generator::catalog();
    let session = VARIANTS[0].session();
    for key in [
        "-(9223372036854775808)",
        "9223372036854775808",
        "-(-99999999999999999999999)",
        "+(5)",
        "-(1)",
        "0",
        "(1.0)",
        "-(-1.0)",
        "+(1e0)",
    ] {
        let t = translate(
            &format!("SELECT id FROM stores ORDER BY {key}"),
            &session,
            &catalog,
        );
        assert!(t.outcome.is_err(), "ORDER BY {key} served");
    }
}

fn stores_batch() -> BTreeSet<String> {
    ["5eed0001-7", "5eed0001-10"].map(String::from).into()
}

#[test]
fn the_sweep_comparison_rejects_incomplete_or_repeated_answers() {
    let lines: Vec<&str> = STORES_ANSWERS
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    let empty = compare_lines("", &stores_batch())
        .err()
        .expect("empty answers");
    assert!(
        empty.starts_with("2 of 2 statements in the batch have no answer"),
        "{empty}"
    );
    let missing = compare_lines(lines[0], &stores_batch())
        .err()
        .expect("one answer");
    assert!(missing.starts_with("1 of 2 statements"), "{missing}");
    let twice = format!("{}\n{}\n{}", lines[0], lines[0], lines[1]);
    let repeated = compare_lines(&twice, &stores_batch())
        .err()
        .expect("a repeated answer");
    assert_eq!(repeated, "5eed0001-10: answered twice");
    let outside = compare_lines(STORES_ANSWERS, &["5eed0001-10".to_string()].into())
        .err()
        .expect("an answer outside the batch");
    assert_eq!(
        outside,
        "5eed0001-7: an answer to a statement outside the batch"
    );
}

#[test]
fn a_bind_error_is_never_a_runtime_error_class() {
    let conn = Connection::open_in_memory().expect("in-memory DuckDB");
    let bind = run_engine(&conn, "SELECT 1 AS \"X\" ORDER BY 2")
        .err()
        .expect("a bind error");
    assert!(
        bind.starts_with("Binder Error: ORDER term out of range"),
        "{bind}"
    );
    assert_eq!(error_class(&bind), None);
    let volatile = "Binder Error: ORDER BY window expressions cannot be volatile\n\nLINE 1: ... error('Division by zero') ...";
    assert_eq!(error_class(volatile), None);
    let unimplemented = run_engine(&conn, "SELECT CAST(DATE '2024-02-29' AS INTEGER) AS \"X\"")
        .err()
        .expect("an unsupported cast");
    assert!(
        unimplemented.starts_with("Conversion Error: Unimplemented type for cast"),
        "{unimplemented}"
    );
    assert_eq!(error_class(&unimplemented), None);
    let unparsable = run_engine(&conn, "SELECT CAST('no' AS INTEGER) AS \"X\"")
        .err()
        .expect("a string that is not a number");
    assert_eq!(
        error_class(&unparsable),
        Some(ErrorClass::Conversion),
        "{unparsable}"
    );
    let expected = Expected {
        columns: Vec::new(),
        rows: Vec::new(),
        error: Some("100046 (22003): Numeric value is out of range".into()),
    };
    assert!(oracle::compare("bind", &expected, false, Err(bind)).is_err());
    let overflow = run_engine(&conn, "SELECT CAST(1e40 AS DECIMAL(38,0)) AS \"X\"")
        .err()
        .expect("an overflow");
    assert_eq!(
        error_class(&overflow),
        Some(ErrorClass::Overflow),
        "{overflow}"
    );
    let zero = run_engine(&conn, "SELECT error('Division by zero') AS \"X\"")
        .err()
        .expect("a division by zero");
    assert_eq!(
        error_class(&zero),
        Some(ErrorClass::DivisionByZero),
        "{zero}"
    );
}
