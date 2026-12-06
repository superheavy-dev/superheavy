//! The dialect differential suite against Snowflake results recorded as golden files.
//!
//! Each file under \`golden/\` covers one area. A case is \`live\` when the routing rules say it
//! must never be answered from the mirror, \`pending\` until Snowflake's answer is recorded,
//! and \`recorded\` once it carries Snowflake's rowtype and rows, or its error. Expected values
//! come only from Snowflake; DuckDB's output is compared against them, never the reverse.

mod oracle;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use duckdb::Connection;
use serde::Deserialize;
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    Allowlist, Candidate, ColumnDef, Lookup, MemoryCatalog, NullOrdering, Refusal, Session,
    SqlType, TableDef, TimestampMapping, UNANSWERABLE, translate,
};

use oracle::{EngineResult, Expected, NULL, canonical, run_engine};

const DATABASE: &str = "GOLDEN";
const SCHEMA: &str = "PUBLIC";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Area {
    area: String,
    sources: Vec<String>,
    #[serde(default)]
    table: Vec<TableSpec>,
    case: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TableSpec {
    name: String,
    columns: Vec<ColumnSpec>,
    #[serde(default)]
    rows: Vec<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ColumnSpec {
    name: String,
    #[serde(rename = "type")]
    source_type: String,
    #[serde(default)]
    collation: Option<String>,
    #[serde(default)]
    protected: bool,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "lowercase")]
enum Expect {
    Live,
    Pending,
    Recorded,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    sql: String,
    expect: Expect,
    #[serde(default)]
    documented: Option<String>,
    #[serde(default)]
    session: BTreeMap<String, String>,
    /// The session's wall clock in its TIMEZONE when the statement runs. Snowflake's answer is
    /// recorded with CURRENT_TIMESTAMP() and CURRENT_DATE() replaced by this instant as a
    /// TIMESTAMP_LTZ and its date.
    #[serde(default)]
    now: Option<String>,
    #[serde(default)]
    ordered: bool,
    #[serde(default)]
    mismatch: Option<Mismatch>,
    #[serde(default)]
    snowflake: Option<Recorded>,
}

/// A recorded difference from Snowflake, and the constructs that cause it. Those constructs
/// cannot enter the allowlist while the mismatch is open.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mismatch {
    involves: Vec<String>,
    reason: String,
    differs: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Recorded {
    version: String,
    bundles: BTreeMap<String, String>,
    recorded_at: String,
    #[serde(default)]
    columns: Vec<[String; 2]>,
    #[serde(default)]
    rows: Vec<Vec<String>>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    roles: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Live,
    Refused(String),
    Pending,
    Equal,
    Unanswerable,
    Mismatch(String),
}

struct Outcome {
    id: String,
    verdict: Verdict,
    candidate: Option<Candidate>,
    documented: Option<String>,
    involves: Vec<String>,
    bears_value: bool,
}

fn golden_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("golden")
}

fn load() -> Vec<(String, Area)> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(golden_dir())
        .expect("golden directory")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().is_some_and(|e| e == "toml"))
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|path| {
            let stem = path.file_stem().unwrap().to_string_lossy().into_owned();
            let text = std::fs::read_to_string(&path).unwrap();
            let area: Area =
                toml::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            (stem, area)
        })
        .collect()
}

fn table_ref(name: &str) -> TableRef {
    TableRef {
        source: SourceId("golden".into()),
        path: [DATABASE, SCHEMA, name].map(|p| Ident(p.into())).to_vec(),
    }
}

fn engine_relation(name: &str) -> String {
    format!("golden_{}", name.to_lowercase())
}

fn catalog(area: &Area) -> MemoryCatalog {
    let mut catalog = MemoryCatalog::default();
    for table in &area.table {
        catalog.insert(
            [DATABASE, SCHEMA, &table.name],
            Lookup::Table(TableDef {
                table: table_ref(&table.name),
                engine_relation: engine_relation(&table.name),
                columns: table
                    .columns
                    .iter()
                    .map(|c| ColumnDef {
                        name: Ident(c.name.clone()),
                        source_type: c.source_type.clone(),
                        collation: c.collation.clone(),
                        protected: c.protected,
                    })
                    .collect(),
            }),
        );
    }
    catalog
}

fn session(case: &Case) -> Session {
    let mut session = Session::new(Some(Ident(DATABASE.into())), Some(Ident(SCHEMA.into())));
    for (key, value) in &case.session {
        match (key.as_str(), value.to_ascii_uppercase().as_str()) {
            ("DEFAULT_NULL_ORDERING", "FIRST") => session.null_ordering = NullOrdering::First,
            ("DEFAULT_NULL_ORDERING", "LAST") => session.null_ordering = NullOrdering::Last,
            ("QUOTED_IDENTIFIERS_IGNORE_CASE", v) => {
                session.quoted_identifiers_ignore_case = v == "TRUE"
            }
            ("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_NTZ") => {
                session.timestamp_mapping = TimestampMapping::Ntz
            }
            ("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_LTZ") => {
                session.timestamp_mapping = TimestampMapping::Ltz
            }
            ("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_TZ") => {
                session.timestamp_mapping = TimestampMapping::Tz
            }
            ("WEEK_START", v) => session.week_start = v.parse().expect("WEEK_START is a number"),
            ("TIMEZONE" | "WEEK_OF_YEAR_POLICY", _) => {}
            _ => panic!("{}: unknown session parameter {key}={value}", case.name),
        }
    }
    session.now = case.now.clone();
    session
}

fn sql_text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn duckdb_with(area: &Area, null_order: &str) -> Connection {
    let conn = Connection::open_in_memory().expect("in-memory DuckDB");
    conn.execute_batch(&format!("SET default_null_order = '{null_order}'"))
        .expect("setting");
    for table in &area.table {
        let mirrored: Vec<bool> = table.columns.iter().map(|c| !c.protected).collect();
        let types: Vec<String> = table
            .columns
            .iter()
            .map(|c| {
                SqlType::parse(&c.source_type, TimestampMapping::Ntz)
                    .and_then(SqlType::duckdb)
                    .unwrap_or_else(|| "VARCHAR".into())
            })
            .collect();
        let columns: Vec<String> = table
            .columns
            .iter()
            .zip(&types)
            .filter(|(c, _)| !c.protected)
            .map(|(c, t)| format!("\"{}\" {t}", c.name))
            .collect();
        let mut ddl = format!(
            "CREATE TABLE {} ({});",
            engine_relation(&table.name),
            columns.join(", ")
        );
        for row in &table.rows {
            assert_eq!(row.len(), types.len(), "{}: row width", table.name);
            let values: Vec<String> = row
                .iter()
                .zip(&types)
                .zip(&mirrored)
                .filter(|(_, mirrored)| **mirrored)
                .map(|((v, t), _)| {
                    if v == NULL {
                        "NULL".into()
                    } else {
                        format!("CAST({} AS {t})", sql_text(v))
                    }
                })
                .collect();
            ddl.push_str(&format!(
                "INSERT INTO {} VALUES ({});",
                engine_relation(&table.name),
                values.join(", ")
            ));
        }
        conn.execute_batch(&ddl).expect("golden table loads");
    }
    conn
}

fn compare(case: &Case, recorded: &Recorded, result: Result<EngineResult, String>) -> Verdict {
    let expected = Expected {
        columns: recorded.columns.clone(),
        rows: recorded
            .rows
            .iter()
            .map(|row| row.iter().map(|v| (v != NULL).then(|| v.clone())).collect())
            .collect(),
        error: recorded.error.clone(),
    };
    match oracle::compare(&case.name, &expected, case.ordered, result) {
        Ok(()) => Verdict::Equal,
        Err(why) => Verdict::Mismatch(why),
    }
}

fn evaluate(area_name: &str, area: &Area, case: &Case) -> Result<Outcome, String> {
    let id = format!("{area_name}/{}", case.name);
    match (case.expect, &case.snowflake) {
        (Expect::Recorded, None) => {
            return Err(format!("{id}: recorded without a Snowflake result"));
        }
        (Expect::Recorded, Some(r))
            if r.version.is_empty() || r.recorded_at.is_empty() || r.bundles.is_empty() =>
        {
            return Err(format!(
                "{id}: a recording names the Snowflake version, the time and the behaviour-change bundle status"
            ));
        }
        (Expect::Recorded, Some(r))
            if r.roles.iter().collect::<BTreeSet<_>>().len() < 3
                && area
                    .table
                    .iter()
                    .any(|t| t.columns.iter().any(|c| c.protected)) =>
        {
            return Err(format!(
                "{id}: a statement over a masked table is recorded under at least three roles with different mask outcomes"
            ));
        }
        (Expect::Live | Expect::Pending, Some(_)) => {
            return Err(format!(
                "{id}: a Snowflake result on a case that is not recorded"
            ));
        }
        _ => {}
    }
    let translation = translate(&case.sql, &session(case), &catalog(area));
    if case.expect == Expect::Live {
        let refusals = match &translation.outcome {
            Ok(_) => return Err(format!("{id}: must go live but was translated")),
            Err(refusals) => refusals,
        };
        if !refusals
            .iter()
            .any(|r| matches!(r, Refusal::Unsupported(_) | Refusal::PolicyColumn(_)))
        {
            return Err(format!("{id}: must go live, refused only for {refusals:?}"));
        }
        return Ok(Outcome {
            id,
            verdict: Verdict::Live,
            candidate: None,
            documented: case.documented.clone(),
            involves: Vec::new(),
            bears_value: false,
        });
    }
    let candidate = match translation.outcome {
        Ok(candidate) => candidate,
        Err(refusals) => {
            let reasons: Vec<String> = refusals.iter().map(ToString::to_string).collect();
            return Ok(Outcome {
                id,
                verdict: Verdict::Refused(reasons.join(", ")),
                candidate: None,
                documented: case.documented.clone(),
                involves: Vec::new(),
                bears_value: false,
            });
        }
    };
    let sql = candidate.unproven_sql();
    let first = run_engine(&duckdb_with(area, "nulls_last"), sql);
    let second = run_engine(&duckdb_with(area, "nulls_first"), sql);
    match (&first, &second) {
        (Ok(a), Ok(b)) => {
            let same = if case.ordered {
                a.rows == b.rows
            } else {
                let sorted = |r: &Vec<Vec<Option<String>>>| {
                    let mut r = r.clone();
                    r.sort();
                    r
                };
                sorted(&a.rows) == sorted(&b.rows)
            };
            if !same || a.columns != b.columns {
                return Err(format!(
                    "{id}: the translation depends on DuckDB's NULL order setting"
                ));
            }
        }
        (Err(_), Err(_)) => {}
        _ => {
            return Err(format!(
                "{id}: the translation depends on DuckDB's NULL order setting"
            ));
        }
    }
    let verdict = match (&case.snowflake, &first) {
        (None, _) => Verdict::Pending,
        (Some(recorded), Err(e)) if recorded.error.is_none() && e.contains(UNANSWERABLE) => {
            Verdict::Unanswerable
        }
        (Some(recorded), _) => compare(case, recorded, first),
    };
    match (&verdict, &case.mismatch) {
        (Verdict::Mismatch(why), None) => return Err(format!("{id}: {why}\n  DuckDB: {sql}")),
        (Verdict::Equal, Some(_)) => {
            return Err(format!(
                "{id}: declared a mismatch but now equals Snowflake"
            ));
        }
        (Verdict::Mismatch(why), Some(m)) if *why != m.differs => {
            return Err(format!(
                "{id}: the declared mismatch was {:?}, now {why:?}\n  DuckDB: {sql}",
                m.differs
            ));
        }
        _ => {}
    }
    let mut involves = Vec::new();
    if let Some(m) = &case.mismatch {
        if m.involves.is_empty() {
            return Err(format!(
                "{id}: the mismatch ({}) names no construct",
                m.reason
            ));
        }
        if let Some(k) = m
            .involves
            .iter()
            .find(|k| !candidate.constructs().iter().any(|c| &c.0 == *k))
        {
            return Err(format!(
                "{id}: the mismatch ({}) involves {k}, which the case does not use",
                m.reason
            ));
        }
        involves = m.involves.clone();
    }
    Ok(Outcome {
        id,
        verdict,
        candidate: Some(candidate),
        documented: case.documented.clone(),
        involves,
        bears_value: case
            .snowflake
            .as_ref()
            .is_some_and(|r| r.error.is_none() && r.rows.iter().flatten().any(|v| v != NULL)),
    })
}

/// The parts of the allowlist rule that recorded results can check: every entry cites
/// recorded cases that equal Snowflake and use the construct, at least one of them returns a
/// non-NULL value rather than an error or only NULLs, and no open mismatch involves it.
fn allowlist_violations(allowlist: &Allowlist, outcomes: &[Outcome]) -> Vec<String> {
    let by_id: BTreeMap<&str, &Outcome> = outcomes.iter().map(|o| (o.id.as_str(), o)).collect();
    let mut violations = Vec::new();
    for (construct, cases) in allowlist.entries() {
        if !cases
            .iter()
            .any(|c| by_id.get(c.as_str()).is_some_and(|o| o.bears_value))
        {
            violations.push(format!("{construct}: cites no case that returns a value"));
        }
        for case in cases {
            match by_id.get(case.as_str()) {
                None => violations.push(format!("{construct}: case {case} does not exist")),
                Some(o) if o.verdict != Verdict::Equal => violations.push(format!(
                    "{construct}: case {case} is {:?}, not recorded and equal",
                    o.verdict
                )),
                Some(o)
                    if !o
                        .candidate
                        .as_ref()
                        .is_some_and(|c| c.constructs().contains(construct)) =>
                {
                    violations.push(format!("{construct}: case {case} does not use it"))
                }
                Some(_) => {}
            }
        }
        for o in outcomes {
            if matches!(o.verdict, Verdict::Mismatch(_)) && o.involves.contains(&construct.0) {
                violations.push(format!("{construct}: open mismatch in {}", o.id));
            }
        }
    }
    violations
}

fn evaluate_all() -> (Vec<Outcome>, Vec<String>) {
    let mut outcomes = Vec::new();
    let mut errors = Vec::new();
    let mut names = BTreeSet::new();
    for (name, area) in load() {
        assert!(
            !area.area.is_empty() && !area.sources.is_empty(),
            "{name}: area and sources"
        );
        for case in &area.case {
            assert!(
                names.insert(format!("{name}/{}", case.name)),
                "{name}/{}: duplicate",
                case.name
            );
            match evaluate(&name, &area, case) {
                Ok(outcome) => outcomes.push(outcome),
                Err(e) => errors.push(e),
            }
        }
    }
    (outcomes, errors)
}

#[test]
fn golden_cases_hold_at_this_head() {
    let (outcomes, errors) = evaluate_all();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    let violations = allowlist_violations(&Allowlist::shipped(), &outcomes);
    assert!(violations.is_empty(), "{violations:#?}");
    let count = |v: fn(&Verdict) -> bool| outcomes.iter().filter(|o| v(&o.verdict)).count();
    println!(
        "golden: {} cases; {} live, {} equal to Snowflake, {} declared mismatches, {} refused by the translator, {} left to Snowflake by the data, {} pending a Snowflake recording",
        outcomes.len(),
        count(|v| *v == Verdict::Live),
        count(|v| *v == Verdict::Equal),
        count(|v| matches!(v, Verdict::Mismatch(_))),
        count(|v| matches!(v, Verdict::Refused(_))),
        count(|v| *v == Verdict::Unanswerable),
        count(|v| *v == Verdict::Pending),
    );
    for o in outcomes.iter().filter(|o| o.verdict == Verdict::Pending) {
        println!(
            "  needs recording: {} ({:?}); documented: {}",
            o.id,
            o.verdict,
            o.documented.as_deref().unwrap_or("-")
        );
    }
}

#[test]
fn a_limit_is_served_only_when_it_cuts_between_distinct_sort_keys() {
    let (outcomes, errors) = evaluate_all();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    let verdict = |name: &str| {
        let id = format!("top-n-and-time-range/{name}");
        &outcomes
            .iter()
            .find(|o| o.id == id)
            .unwrap_or_else(|| panic!("{id} exists"))
            .verdict
    };
    for tied in ["top-n-ties-at-the-cut", "sort-key-not-selected-ties"] {
        assert_eq!(*verdict(tied), Verdict::Unanswerable, "{tied}");
    }
    for clean in [
        "top-n-by-measure-clean-cut",
        "top-n-ties-inside-the-cut",
        "explicit-nulls-first-ascending",
        "float-negative-zero-at-the-cut",
        "text-key-beyond-ascii",
        "unique-group-key-tiebreak",
        "top-ascending",
        "fetch-by-timestamp",
        "sort-key-not-selected",
        "drilldown-top-n-in-time-range",
        "category-top-n-in-time-range",
    ] {
        assert_eq!(*verdict(clean), Verdict::Equal, "{clean}");
    }
    assert!(
        matches!(verdict("ntz9-nanosecond-literal"), Verdict::Refused(_)),
        "a literal finer than the mirror's microseconds stays with Snowflake"
    );
}

#[test]
fn the_allowlist_rule_rejects_entries_without_recorded_evidence() {
    let (mut outcomes, _) = evaluate_all();
    let pending = outcomes
        .iter_mut()
        .find(|o| o.candidate.is_some())
        .expect("a case with a candidate");
    pending.verdict = Verdict::Pending;
    let pending = &*pending;
    let construct = pending
        .candidate
        .as_ref()
        .unwrap()
        .constructs()
        .iter()
        .next()
        .unwrap();
    let allowlist = Allowlist::parse(&format!(
        "[[entry]]\nconstruct = {:?}\ncases = [{:?}, \"no-such/case\"]\n",
        construct.0, pending.id
    ))
    .unwrap();
    let violations = allowlist_violations(&allowlist, &outcomes);
    assert!(
        violations
            .iter()
            .any(|v| v.contains("not recorded and equal")),
        "{violations:?}"
    );
    assert!(
        violations.iter().any(|v| v.contains("does not exist")),
        "{violations:?}"
    );
}

#[test]
fn recorded_comparison_follows_snowflake_types() {
    assert_eq!(
        canonical(
            "0.333333",
            "DECIMAL(38,6)",
            SqlType::Number {
                precision: 7,
                scale: 6
            }
        ),
        Ok("0.333333".into())
    );
    assert_eq!(
        canonical(
            "3",
            "INTEGER",
            SqlType::Number {
                precision: 1,
                scale: 0
            }
        ),
        Ok("3".into())
    );
    assert_eq!(
        canonical(
            "2.50",
            "DECIMAL(4,2)",
            SqlType::Number {
                precision: 3,
                scale: 1
            }
        ),
        Ok("2.5".into())
    );
    assert!(
        canonical(
            "0.3333333333333333",
            "DOUBLE",
            SqlType::Number {
                precision: 7,
                scale: 6
            }
        )
        .is_err()
    );
    assert!(
        canonical(
            "0.333",
            "DECIMAL(4,3)",
            SqlType::Number {
                precision: 3,
                scale: 2
            }
        )
        .is_err()
    );
    assert!(canonical("1.5", "FLOAT", SqlType::Float).is_err());
    assert_eq!(
        canonical(
            "-0.00",
            "DECIMAL(3,2)",
            SqlType::Number {
                precision: 3,
                scale: 2
            }
        ),
        Ok("0.00".into())
    );
    assert_eq!(
        canonical(
            "2024-02-29 12:00:00",
            "TIMESTAMP",
            SqlType::TimestampNtz { precision: 9 }
        ),
        Ok("2024-02-29 12:00:00.000000000".into())
    );
}

#[test]
fn an_unrelated_engine_error_does_not_match_a_recorded_error() {
    let input = r#"
name = "synthetic_error_fixture"
sql = "SELECT 1 AS v"
expect = "recorded"
[snowflake]
version = "test fixture"
recorded_at = "test fixture"
bundles = { test = "test fixture" }
error = "Division by zero"
"#;
    let case: Case = toml::from_str(input).unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let result = run_engine(&conn, "SELECT v FROM absent_fixture_table");
    assert!(
        result
            .as_ref()
            .err()
            .unwrap()
            .contains("absent_fixture_table")
    );
    let verdict = compare(&case, case.snowflake.as_ref().unwrap(), result);
    assert!(
        matches!(verdict, Verdict::Mismatch(_)),
        "catalog error matched division by zero: {verdict:?}"
    );
}

#[test]
fn all_null_rows_still_require_the_recorded_output_type() {
    let input = r#"
name = "synthetic_type_fixture"
sql = "SELECT CAST(NULL AS BOOLEAN) AS V"
expect = "recorded"
[snowflake]
version = "test fixture"
recorded_at = "test fixture"
bundles = { test = "test fixture" }
columns = [["V", "BOOLEAN"]]
rows = [['\N']]
"#;
    let case: Case = toml::from_str(input).unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let result = run_engine(&conn, "SELECT CAST(NULL AS VARCHAR) AS \"V\"");
    assert_eq!(result.as_ref().unwrap().columns[0].1, "VARCHAR");
    let verdict = compare(&case, case.snowflake.as_ref().unwrap(), result);
    assert!(
        matches!(verdict, Verdict::Mismatch(_)),
        "all-NULL VARCHAR matched BOOLEAN: {verdict:?}"
    );
}

#[test]
fn an_entry_proven_only_by_errors_or_nulls_is_rejected() {
    let (outcomes, errors) = evaluate_all();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    for cases in [
        "[\"arithmetic-scale/integer-overflow\"]",
        "[\"division/division-by-zero\", \"division/null-by-zero\"]",
    ] {
        let construct = if cases.contains("overflow") {
            "op:*(NUMBER(*,0),NUMBER(*,0))"
        } else {
            "op:-(NUMBER(*,0),NUMBER(*,0))"
        };
        let allowlist = Allowlist::parse(&format!(
            "[[entry]]\nconstruct = {construct:?}\ncases = {cases}\n"
        ))
        .unwrap();
        let violations = allowlist_violations(&allowlist, &outcomes);
        assert!(
            violations
                .iter()
                .any(|v| v.contains("cites no case that returns a value")),
            "{violations:?}"
        );
    }
}

#[test]
fn a_declared_mismatch_does_not_waive_a_different_difference() {
    let (_, mut area) = load()
        .into_iter()
        .find(|(name, _)| name == "strings")
        .unwrap();
    let i = area
        .case
        .iter()
        .position(|c| c.name == "upper-sharp-s")
        .unwrap();
    assert!(evaluate("strings", &area, &area.case[i]).is_ok());
    area.case[i].sql = area.case[i].sql.replace("id = 5", "id = 9999");
    assert!(evaluate("strings", &area, &area.case[i]).is_err());
}

#[test]
fn a_masked_table_needs_three_distinct_roles() {
    let area: Area = toml::from_str(
        r#"
area = "Masked"
sources = ["test fixture"]
[[table]]
name = "T"
columns = [{ name = "ID", type = "NUMBER(38,0)" }, { name = "E", type = "VARCHAR", protected = true }]
rows = [["1", "secret"]]
[[case]]
name = "one-role-three-times"
sql = "SELECT id FROM t"
expect = "recorded"
[case.snowflake]
version = "test fixture"
recorded_at = "test fixture"
bundles = { test = "test fixture" }
roles = ["ANALYST", "ANALYST", "ANALYST"]
columns = [["ID", "NUMBER(38,0)"]]
rows = [["1"]]
"#,
    )
    .unwrap();
    assert!(evaluate("masked", &area, &area.case[0]).is_err());
}

#[test]
fn no_statement_that_reads_a_masked_column_is_translated() {
    let (_, area) = load()
        .into_iter()
        .find(|(name, _)| name == "policy-columns")
        .unwrap();
    let statements = [
        "SELECT * FROM customers",
        "SELECT c.* FROM customers c",
        "SELECT * EXCLUDE (name) FROM customers",
        "SELECT COUNT(email) AS n FROM customers",
        "SELECT COUNT(*) AS n FROM customers WHERE email IS NULL",
        "SELECT id FROM customers WHERE email = 'ava@example.com'",
        "SELECT id FROM customers QUALIFY ROW_NUMBER() OVER (ORDER BY email) = 1",
        "SELECT id FROM customers WHERE id IN (SELECT id FROM customers WHERE email LIKE 'a%')",
        "SELECT id FROM orders o WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer_id AND c.email IS NULL)",
        "SELECT o.id FROM orders o WHERE (SELECT MAX(email) FROM customers) IS NOT NULL",
        "SELECT LENGTH(email) AS l FROM customers",
        "SELECT \"EMAIL\" FROM customers",
        "SELECT customers.email FROM customers",
        "SELECT golden.public.customers.email FROM golden.public.customers",
        "SELECT x FROM (SELECT email AS x FROM customers)",
        "SELECT id FROM (SELECT * FROM customers) WHERE email IS NULL",
        "SELECT id FROM customers UNION ALL SELECT id FROM customers WHERE email IS NULL",
        "SELECT id, email FROM customers ORDER BY 2",
        "SELECT id FROM customers GROUP BY ALL HAVING MAX(email) > ''",
        "SELECT COUNT(DISTINCT email) AS n FROM customers",
        "SELECT id FROM customers WHERE email ILIKE '%EXAMPLE.ORG'",
        "SELECT id, CASE WHEN email IS NULL THEN 0 ELSE 1 END AS f FROM customers",
        "SELECT id FROM customers WHERE \"email\" IS NULL",
        "SELECT id FROM customers c WHERE c.\"EMAIL\" IS NULL",
        "SELECT * FROM customers LIMIT 0",
        "SELECT region FROM customers WHERE id = 1 AND email IS NULL OR id = 4",
        "SELECT COUNT(*) AS n FROM customers c1 JOIN customers c2 ON c1.email = c2.email",
        "SELECT id FROM customers WHERE SPLIT_PART(email, '@', 2) = 'example.com'",
        "SELECT IFF(email IS NULL, 1, 0) AS f FROM customers",
    ];
    let mut leaks = Vec::new();
    for ignore_case in [false, true] {
        let mut session = Session::new(Some(Ident(DATABASE.into())), Some(Ident(SCHEMA.into())));
        session.quoted_identifiers_ignore_case = ignore_case;
        for sql in statements {
            if translate(sql, &session, &catalog(&area)).outcome.is_ok() {
                leaks.push(format!(
                    "{sql} (QUOTED_IDENTIFIERS_IGNORE_CASE={ignore_case})"
                ));
            }
        }
    }
    assert!(leaks.is_empty(), "{leaks:#?}");
}
