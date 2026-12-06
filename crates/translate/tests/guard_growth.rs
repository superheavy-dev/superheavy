mod common;

use common::{add_table, col, retail, session};
use duckdb::Connection;
use superheavy_translate::{MemoryCatalog, text_not_iso, translate};

const UNANSWERABLE: &str = "superheavy: no DuckDB answer";
const TEMPORAL: &str = "superheavy: no DuckDB answer: [superheavy:temporal_text]";
const BOOLEAN: &str = "Boolean value is not recognized";
const UPPER_CHAR: &str = "UPPER of a character DuckDB cases differently";
const LOWER_CHAR: &str = "LOWER of a character DuckDB cases differently";
const YEAR: &str = "TO_CHAR of a year outside 1000 to 9999";
const RANGE: &str = "CONVERT_TIMEZONE outside 1970 to 2037";
const MIXED_ZERO: &str = "a FLOAT group holds -0.0 and 0.0";
const DIVISION: &str = "Division by zero";
const DEPTH_TEN_BOUND: usize = 16384;
const DEPTH_SEVENTEEN_BOUND: usize = 65536;
const CONSTANT_BOUND: usize = 8192;

struct Chain {
    name: &'static str,
    start: &'static str,
    step: &'static str,
}

const CHAINS: [Chain; 9] = [
    Chain {
        name: "date",
        start: "v",
        step: "@::date::varchar",
    },
    Chain {
        name: "boolean",
        start: "v",
        step: "@::boolean::varchar",
    },
    Chain {
        name: "upper",
        start: "v",
        step: "upper(@)",
    },
    Chain {
        name: "lower",
        start: "v",
        step: "lower(@)",
    },
    Chain {
        name: "to_char",
        start: "d",
        step: "to_char(@, 'YYYY-MM-DD')::date",
    },
    Chain {
        name: "convert_timezone",
        start: "t",
        step: "convert_timezone('UTC', 'America/New_York', @)",
    },
    Chain {
        name: "float group",
        start: "v",
        step: "upper(@)",
    },
    Chain {
        name: "mixed text",
        start: "v",
        step: "to_char(upper(lower(@))::date, 'YYYY-MM-DD')",
    },
    Chain {
        name: "mixed boolean",
        start: "v",
        step: "upper(@::boolean::varchar)",
    },
];

fn inputs() -> (Connection, MemoryCatalog) {
    let mut catalog = retail();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "TEXTS"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("V", "VARCHAR(100)"),
            col("D", "DATE"),
            col("T", "TIMESTAMP_NTZ(9)"),
            col("F", "FLOAT"),
        ],
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE sales_public_texts(ID DECIMAL(38,0), V VARCHAR, D DATE, T TIMESTAMP, F DOUBLE);",
    )
    .unwrap();
    (db, catalog)
}

fn nest(chain: &Chain, depth: usize) -> String {
    (0..depth).fold(chain.start.to_owned(), |sql, _| {
        chain.step.replace('@', &sql)
    })
}

fn query(chain: &Chain, depth: usize) -> String {
    let value = nest(chain, depth);
    if chain.name == "float group" {
        format!("select ({value})::float as k, count(*) from texts group by 1")
    } else {
        format!("select {value} from texts")
    }
}

fn duckdb_sql(catalog: &MemoryCatalog, sql: &str) -> String {
    translate(sql, &session(), catalog)
        .outcome
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .unproven_sql()
        .to_owned()
}

#[test]
fn nested_guards_grow_linearly() {
    let (_, catalog) = inputs();
    for chain in &CHAINS {
        let sizes: Vec<usize> = (1..=10)
            .map(|depth| duckdb_sql(&catalog, &query(chain, depth)).len())
            .collect();
        let per_level = sizes[9] - sizes[8];
        for pair in sizes[5..].windows(2) {
            assert_eq!(pair[1] - pair[0], per_level, "{}: {sizes:?}", chain.name);
        }
        assert!(sizes[9] < DEPTH_TEN_BOUND, "{}: {sizes:?}", chain.name);
    }
}

#[test]
fn guards_reached_through_an_alias_or_a_subquery_grow_linearly() {
    let (_, catalog) = inputs();
    let aliases = |depth: usize| {
        let items: Vec<String> = (1..=depth)
            .map(|i| {
                let input = if i == 1 {
                    "v".to_owned()
                } else {
                    format!("a{}", i - 1)
                };
                format!("upper({input}::date::varchar) as a{i}")
            })
            .collect();
        format!("select {} from texts", items.join(", "))
    };
    let subqueries = |depth: usize| {
        let inner = (0..depth).fold("v".to_owned(), |sql, _| {
            format!("upper((select max({sql}) from texts))")
        });
        format!("select {inner} from texts")
    };
    for (name, shape, deepest) in [
        ("alias", &aliases as &dyn Fn(usize) -> String, 10),
        ("subquery", &subqueries, 5),
    ] {
        let sizes: Vec<usize> = (1..=deepest)
            .map(|depth| duckdb_sql(&catalog, &shape(depth)).len())
            .collect();
        let steps: Vec<usize> = sizes.windows(2).map(|p| p[1] - p[0]).collect();
        let bends: Vec<usize> = steps[2..].windows(2).map(|p| p[1] - p[0]).collect();
        let (low, high) = (bends.iter().min().unwrap(), bends.iter().max().unwrap());
        assert!(high - low <= 8, "{name}: {sizes:?}");
    }
}

type Answer = Result<Option<&'static str>, &'static str>;

struct Case {
    chain: &'static str,
    v: Option<&'static str>,
    d: Option<&'static str>,
    t: Option<&'static str>,
    one: Answer,
    ten: Answer,
}

const fn text(chain: &'static str, v: Option<&'static str>, both: Answer) -> Case {
    Case {
        chain,
        v,
        d: None,
        t: None,
        one: both,
        ten: both,
    }
}

fn answer(db: &Connection, sql: &str) -> Result<Option<String>, String> {
    db.query_row(
        &format!("SELECT CAST(c AS VARCHAR) FROM ({sql}) AS q(c)"),
        [],
        |r| r.get::<_, Option<String>>(0),
    )
    .map_err(|e| e.to_string())
}

fn check(got: Result<Option<String>, String>, want: Answer, context: &str) {
    match (got, want) {
        (Ok(value), Ok(want)) => assert_eq!(value.as_deref(), want, "{context}"),
        (Err(message), Err(want)) => {
            assert!(message.contains(want), "{context}: {message}");
            assert_eq!(
                text_not_iso(&message),
                want == TEMPORAL,
                "{context}: {message}"
            );
        }
        (got, want) => panic!("{context}: got {got:?}, want {want:?}"),
    }
}

#[test]
fn deeply_nested_guards_answer_and_fail_as_one_guard_does() {
    let (db, catalog) = inputs();
    let cases = [
        text("date", Some("2025-01-31"), Ok(Some("2025-01-31"))),
        text("date", None, Ok(None)),
        text("date", Some("2025-1-31"), Err(TEMPORAL)),
        text("boolean", Some(" Yes "), Ok(Some("true"))),
        text("boolean", Some("off"), Ok(Some("false"))),
        text("boolean", None, Ok(None)),
        text("boolean", Some("maybe"), Err(BOOLEAN)),
        text("upper", Some("Seattle"), Ok(Some("SEATTLE"))),
        text("upper", None, Ok(None)),
        text("upper", Some("straße"), Err(UPPER_CHAR)),
        text("lower", Some("Seattle"), Ok(Some("seattle"))),
        text("lower", Some("İstanbul"), Err(LOWER_CHAR)),
        Case {
            d: Some("2025-01-31"),
            ..text("to_char", None, Ok(Some("2025-01-31")))
        },
        Case {
            d: None,
            ..text("to_char", None, Ok(None))
        },
        Case {
            d: Some("0999-12-31"),
            ..text("to_char", None, Err(YEAR))
        },
        Case {
            t: Some("2025-01-31 10:00:00"),
            one: Ok(Some("2025-01-31 05:00:00")),
            ten: Ok(Some("2025-01-29 08:00:00")),
            ..text("convert_timezone", None, Ok(None))
        },
        Case {
            t: Some("1969-12-31 23:00:00"),
            ..text("convert_timezone", None, Err(RANGE))
        },
        Case {
            t: Some("1970-01-01 03:00:00"),
            one: Ok(Some("1969-12-31 22:00:00")),
            ten: Err(RANGE),
            ..text("convert_timezone", None, Ok(None))
        },
        text("mixed text", Some("2025-01-31"), Ok(Some("2025-01-31"))),
        text("mixed text", Some("Jan 31"), Err(TEMPORAL)),
        text("mixed text", Some("0999-12-31"), Err(YEAR)),
        text("mixed boolean", Some("yes"), Ok(Some("TRUE"))),
        text("mixed boolean", Some("maybe"), Err(BOOLEAN)),
    ];
    for case in cases {
        let chain = CHAINS.iter().find(|c| c.name == case.chain).unwrap();
        db.execute("DELETE FROM sales_public_texts", []).unwrap();
        db.execute(
            "INSERT INTO sales_public_texts VALUES (1, ?, CAST(? AS DATE), CAST(? AS TIMESTAMP), NULL)",
            [case.v, case.d, case.t],
        )
        .unwrap();
        for (depth, want) in [(1, case.one), (10, case.ten)] {
            let sql = duckdb_sql(&catalog, &query(chain, depth));
            let context = format!(
                "{} {:?} {:?} {:?} depth {depth}",
                chain.name, case.v, case.d, case.t
            );
            check(answer(&db, &sql), want, &context);
        }
    }
}

#[test]
fn a_float_group_key_holding_a_guard_answers_as_a_plain_key_does() {
    let (db, catalog) = inputs();
    let chain = CHAINS.iter().find(|c| c.name == "float group").unwrap();
    let rows: [(&[&str], Answer); 4] = [
        (&["1.5", "1.5"], Ok(Some("1.5"))),
        (&["-0.0", "-0.0"], Ok(Some("-0.0"))),
        (&["0.0", "0.0"], Ok(Some("0.0"))),
        (&["-0.0", "0.0"], Err(MIXED_ZERO)),
    ];
    for (values, want) in rows {
        db.execute("DELETE FROM sales_public_texts", []).unwrap();
        for v in values {
            db.execute("INSERT INTO sales_public_texts (ID, V) VALUES (1, ?)", [v])
                .unwrap();
        }
        for depth in [1, 10] {
            let sql = duckdb_sql(&catalog, &query(chain, depth));
            let got = db
                .query_row(
                    &format!("SELECT CAST(k AS VARCHAR), n FROM ({sql}) AS q(k, n)"),
                    [],
                    |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?)),
                )
                .map_err(|e| e.to_string());
            let context = format!("{values:?} depth {depth}");
            match (got, want) {
                (Ok((key, n)), Ok(want)) => {
                    assert_eq!((key.as_deref(), n), (want, 2), "{context}");
                }
                (Err(message), Err(want)) => {
                    assert!(message.contains(want), "{context}: {message}")
                }
                (got, want) => panic!("{context}: got {got:?}, want {want:?}"),
            }
        }
    }
}

fn date_guard(v: &str) -> String {
    format!(
        "(CASE WHEN {v} IS NULL THEN NULL WHEN regexp_full_match({v}, '(000[1-9]|00[1-9][0-9]|0[1-9][0-9]{{2}}|[1-9][0-9]{{3}})-[0-9]{{2}}-[0-9]{{2}}') THEN coalesce(TRY_CAST({v} AS DATE), error('{TEMPORAL}')) ELSE error('{TEMPORAL}') END)"
    )
}

fn boolean_guard(v: &str) -> String {
    format!(
        "(CASE WHEN {v} IS NULL THEN NULL WHEN lower(trim({v}, ' ')) IN ('true', 't', 'yes', 'y', 'on', '1') THEN TRUE WHEN lower(trim({v}, ' ')) IN ('false', 'f', 'no', 'n', 'off', '0') THEN FALSE ELSE error('{BOOLEAN}') END)"
    )
}

fn upper_guard(v: &str) -> String {
    format!(
        r"(CASE WHEN regexp_matches({v}, '[^\x00-\x{{52F}}]|[ßŉǰʂΐΰ]') THEN error('{UNANSWERABLE}: {UPPER_CHAR}') ELSE upper({v}) END)"
    )
}

fn lower_guard(v: &str) -> String {
    format!(
        r"(CASE WHEN regexp_matches({v}, '[^\x00-\x{{52F}}]|[İΣ]') THEN error('{UNANSWERABLE}: {LOWER_CHAR}') ELSE lower({v}) END)"
    )
}

fn year_guard(v: &str) -> String {
    format!(
        "(CASE WHEN year({v}) NOT BETWEEN 1000 AND 9999 THEN error('{UNANSWERABLE}: {YEAR}') ELSE strftime({v}, '%Y-%m-%d') END)"
    )
}

fn range_guard(v: &str) -> String {
    format!(
        "(CASE WHEN {v} < TIMESTAMP '1970-01-01' OR {v} >= TIMESTAMP '2038-01-01' THEN error('{UNANSWERABLE}: {RANGE}') ELSE timezone('America/New_York', timezone('UTC', {v})) END)"
    )
}

fn double_quotient(l: &str, r: &str) -> String {
    format!(
        "(CASE WHEN CAST({r} AS DOUBLE) = 0 THEN error('{DIVISION}') ELSE CAST({l} AS DOUBLE) / CAST({r} AS DOUBLE) END)"
    )
}

fn remainder(l: &str, r: &str) -> String {
    format!("(CASE WHEN {r} = 0 THEN error('{DIVISION}') ELSE {l} % {r} END)")
}

fn group_guard(k: &str) -> String {
    format!(
        "(CASE WHEN min(signbit({k})) IS NOT DISTINCT FROM max(signbit({k})) THEN {k} ELSE error('{UNANSWERABLE}: {MIXED_ZERO}') END)"
    )
}

#[test]
fn a_guard_over_an_unguarded_input_is_the_inline_case_and_over_a_guarded_one_binds_it_once() {
    let (_, catalog) = inputs();
    let select = |items: &str| format!(r#"SELECT {items} FROM "sales_public_texts" AS r1"#);
    let grouped = |k: &str, alias: &str| {
        format!(
            r#"SELECT {}{alias}, count(*) FROM "sales_public_texts" AS r1 GROUP BY {k}"#,
            group_guard(k)
        )
    };
    let ts = "CAST('2025-01-31 10:00:00' AS TIMESTAMP)";
    let one = "CAST('1e0' AS DOUBLE)";
    let five = "CAST('5' AS DECIMAL(1,0))";
    let f_plus = r#"CAST(r1."F" AS DOUBLE) + CAST(CAST('1000' AS DECIMAL(4,0)) AS DOUBLE)"#;
    let id_plus = r#"r1."ID" + CAST('6' AS DECIMAL(1,0))"#;
    let tz = "convert_timezone('UTC', 'America/New_York',";
    let cases = [
        (
            "select v::date from texts",
            select(&date_guard(r#"r1."V""#)),
        ),
        (
            "select ('2025-01-' || '01')::date from texts",
            select(&date_guard("(('2025-01-' || '01'))")),
        ),
        (
            "select v::boolean from texts",
            select(&boolean_guard(r#"r1."V""#)),
        ),
        (
            "select 'yes'::boolean from texts",
            select(&boolean_guard("'yes'")),
        ),
        (
            "select ('ye' || 's')::boolean from texts",
            select(&boolean_guard("(('ye' || 's'))")),
        ),
        (
            "select upper(v) from texts",
            select(&upper_guard(r#"r1."V""#)),
        ),
        (
            "select upper('abc') from texts",
            select(&upper_guard("'abc'")),
        ),
        (
            "select upper('a' || 'b') from texts",
            select(&upper_guard("('a' || 'b')")),
        ),
        (
            "select lower(v) from texts",
            select(&lower_guard(r#"r1."V""#)),
        ),
        (
            "select lower('ABC') from texts",
            select(&lower_guard("'ABC'")),
        ),
        (
            "select lower('A' || 'B') from texts",
            select(&lower_guard("('A' || 'B')")),
        ),
        (
            "select to_char(d, 'YYYY-MM-DD') from texts",
            select(&year_guard(r#"r1."D""#)),
        ),
        (
            "select to_char('2025-01-31'::date, 'YYYY-MM-DD') from texts",
            select(&year_guard("CAST('2025-01-31' AS DATE)")),
        ),
        (
            "select to_char(coalesce(d, '2025-01-31'::date), 'YYYY-MM-DD') from texts",
            select(&year_guard(
                r#"coalesce(r1."D", CAST('2025-01-31' AS DATE))"#,
            )),
        ),
        (
            &format!("select {tz} t) from texts"),
            select(&range_guard(r#"r1."T""#)),
        ),
        (
            &format!("select {tz} '2025-01-31 10:00:00'::timestamp_ntz) from texts"),
            select(&range_guard(ts)),
        ),
        (
            &format!("select {tz} coalesce(t, '2025-01-31 10:00:00'::timestamp_ntz)) from texts"),
            select(&range_guard(&format!(r#"coalesce(r1."T", {ts})"#))),
        ),
        (
            "select 5 % id from texts",
            select(
                r#"(CASE WHEN r1."ID" = 0 THEN error('Division by zero') ELSE CAST('5' AS DECIMAL(1,0)) % r1."ID" END)"#,
            ),
        ),
        (
            "select 1e0 / f from texts",
            select(
                r#"(CASE WHEN CAST(r1."F" AS DOUBLE) = 0 THEN error('Division by zero') ELSE CAST(CAST('1e0' AS DOUBLE) AS DOUBLE) / CAST(r1."F" AS DOUBLE) END)"#,
            ),
        ),
        (
            "select upper(upper(v)) from texts",
            select(&format!(
                "list_transform([{}], lambda v: {})[1]",
                upper_guard(r#"r1."V""#),
                &upper_guard("v")[1..upper_guard("v").len() - 1]
            )),
        ),
        (
            "select 1e0 / (1e0 / (f + 1000)) from texts",
            select(&double_quotient(
                one,
                &format!("({})", double_quotient(one, &format!("(({f_plus}))"))),
            )),
        ),
        (
            "select 5 % (5 % (id + 6)) from texts",
            select(&remainder(
                five,
                &format!("({})", remainder(five, &format!("(({id_plus}))"))),
            )),
        ),
        (
            "select f, count(*) from texts group by 1",
            grouped(r#"r1."F""#, r#" AS "F""#),
        ),
        (
            "select 1.5::float, count(*) from texts group by 1",
            grouped("CAST(CAST('1.5' AS DECIMAL(2,1)) AS DOUBLE)", ""),
        ),
        (
            "select (f + f), count(*) from texts group by 1",
            grouped(r#"((CAST(r1."F" AS DOUBLE) + CAST(r1."F" AS DOUBLE)))"#, ""),
        ),
    ];
    for (source, expected) in cases {
        assert_eq!(duckdb_sql(&catalog, source), expected, "{source}");
    }
}

#[test]
fn guard_text_inside_a_literal_or_a_quoted_name_is_not_a_nested_guard() {
    let (_, catalog) = inputs();
    let marker = "x IS NULL THEN NULL WHEN regexp_matches(lower(trim(list_transform(";
    let sources = [
        format!("select (case when id = 1 then 'yes' else '{marker}' end)::boolean from texts"),
        format!("select (case when id = 1 then '2025-01-31' else '{marker}' end)::date from texts"),
        format!("select upper('{marker}') from texts"),
        format!("select lower(v || '{marker}') from texts"),
        format!(r#"select upper(s."{marker}") from (select v as "{marker}" from texts) s"#),
        format!(
            r#"select convert_timezone('UTC', 'America/New_York', s."{marker}") from (select t as "{marker}" from texts) s"#
        ),
        format!(
            r#"select to_char(s."{marker}", 'YYYY-MM-DD') from (select d as "{marker}" from texts) s"#
        ),
        format!(
            r#"select s."{marker}", count(*) from (select f as "{marker}" from texts) s group by 1"#
        ),
    ];
    for source in sources {
        let sql = duckdb_sql(&catalog, &source);
        assert!(!sql.contains("list_transform(["), "{source}: {sql}");
        assert!(!sql.contains("lambda v:"), "{source}: {sql}");
    }
}

#[test]
fn a_quotient_repeats_its_operands_so_a_guard_over_it_binds_it_once() {
    let (db, catalog) = inputs();
    db.execute(
        "INSERT INTO sales_public_texts (ID, V) VALUES (2, 'x'), (4, 'y')",
        [],
    )
    .unwrap();
    for (source, want) in [
        (
            "select max(((id / id)::number(1, 0)::varchar)::boolean) from texts",
            "true",
        ),
        (
            "select ((avg(id) - 2)::number(1, 0)::varchar)::boolean from texts",
            "true",
        ),
        (
            "select max(upper((id / 4)::varchar)) from texts",
            "1.000000",
        ),
    ] {
        let sql = duckdb_sql(&catalog, source);
        assert!(sql.contains("lambda v:"), "{source}: {sql}");
        check(answer(&db, &sql), Ok(Some(want)), source);
    }
}

#[test]
fn a_quotient_or_remainder_checks_its_divisor_before_evaluating_a_guarded_dividend() {
    let (db, catalog) = inputs();
    db.execute(
        "INSERT INTO sales_public_texts (ID, V, F) VALUES (1, 'not a date', 0)",
        [],
    )
    .unwrap();
    for (divisor, want) in [
        ("/ f", Err(DIVISION)),
        ("% (id - 1)", Err(DIVISION)),
        ("/ CAST(NULL AS NUMBER(38, 0))", Ok(None)),
        ("% CAST(NULL AS NUMBER(38, 0))", Ok(None)),
    ] {
        let source = format!("select year(upper(v)::date) {divisor} from texts");
        check(answer(&db, &duckdb_sql(&catalog, &source)), want, &source);
    }
}

fn exact_quotient(l: &str, r: &str) -> String {
    let n = format!("(CAST({l} AS HUGEINT) * CAST('1000000' AS HUGEINT))");
    let d = format!("CAST({r} AS HUGEINT)");
    format!(
        "(CASE WHEN {l} IS NULL OR {r} IS NULL THEN NULL WHEN {d} = 0 THEN error('{DIVISION}') ELSE CAST(CAST(sign({n}) * sign({d}) * ((abs({n}) // abs({d})) + CASE WHEN (abs({n}) % abs({d})) >= abs({d}) - (abs({n}) % abs({d})) THEN 1 ELSE 0 END) AS DECIMAL(38,0)) * CAST('0.000001' AS DECIMAL(38,6)) AS DECIMAL(38,6)) END)"
    )
}

fn position(p: &str) -> String {
    format!("(CASE WHEN CAST({p} AS BIGINT) = 0 THEN 1 ELSE CAST({p} AS BIGINT) END)")
}

fn substr_length(n: &str) -> String {
    format!("(CASE WHEN CAST({n} AS BIGINT) < 0 THEN 0 ELSE CAST({n} AS BIGINT) END)")
}

struct Repeating {
    name: &'static str,
    start: &'static str,
    step: &'static str,
    id: i64,
    v: &'static str,
    f: f64,
    one: &'static str,
    ten: &'static str,
}

const REPEATING: [Repeating; 10] = [
    Repeating {
        name: "quotient dividend",
        start: "(id + 1)",
        step: "(@ / 3)",
        id: 8,
        v: "",
        f: 0.0,
        one: "3.000000",
        ten: "0.000152415790",
    },
    Repeating {
        name: "quotient divisor",
        start: "(id + 1)",
        step: "(7 / @)",
        id: 1,
        v: "",
        f: 0.0,
        one: "3.500000",
        ten: "2.000000",
    },
    Repeating {
        name: "remainder divisor",
        start: "id",
        step: "(100 % (@ + 7))",
        id: 1,
        v: "",
        f: 0.0,
        one: "4",
        ten: "1",
    },
    Repeating {
        name: "float quotient divisor",
        start: "f",
        step: "(1e0 / @)",
        id: 1,
        v: "",
        f: 4.0,
        one: "0.25",
        ten: "4.0",
    },
    Repeating {
        name: "substr start",
        start: "v",
        step: "substr(v, length(@))",
        id: 1,
        v: "hello world",
        f: 0.0,
        one: "d",
        ten: "hello world",
    },
    Repeating {
        name: "substr zero or negative start",
        start: "v",
        step: "substr(v, length(@) - 11, 3)",
        id: 1,
        v: "hello world",
        f: 0.0,
        one: "hel",
        ten: "lo ",
    },
    Repeating {
        name: "substr length",
        start: "v",
        step: "substr(v, 2, length(@) - 5)",
        id: 1,
        v: "hello world",
        f: 0.0,
        one: "ello w",
        ten: "",
    },
    Repeating {
        name: "split_part position",
        start: "v",
        step: "split_part(v, ',', length(@) - 1)",
        id: 1,
        v: "a,bc,def",
        f: 0.0,
        one: "",
        ten: "a",
    },
    Repeating {
        name: "nullif value",
        start: "(id / 3)",
        step: "nullif(@, 99)",
        id: 8,
        v: "",
        f: 0.0,
        one: "2.666667",
        ten: "2.666667",
    },
    Repeating {
        name: "upper over a remainder",
        start: "id",
        step: "7 % length(upper((@)::varchar))",
        id: 12345,
        v: "",
        f: 0.0,
        one: "2",
        ten: "0",
    },
];

fn repeating(chain: &Repeating, depth: usize) -> String {
    let value = (0..depth).fold(chain.start.to_owned(), |sql, _| {
        chain.step.replace('@', &sql)
    });
    format!("select {value} from texts")
}

#[test]
fn quotients_remainders_and_string_positions_grow_linearly_and_answer_at_depth() {
    let (db, catalog) = inputs();
    for chain in &REPEATING {
        let sizes: Vec<usize> = (1..=10)
            .map(|depth| duckdb_sql(&catalog, &repeating(chain, depth)).len())
            .collect();
        let per_level = sizes[9] - sizes[8];
        for pair in sizes[3..].windows(2) {
            assert_eq!(pair[1] - pair[0], per_level, "{}: {sizes:?}", chain.name);
        }
        assert!(sizes[9] < 2 * DEPTH_TEN_BOUND, "{}: {sizes:?}", chain.name);
        db.execute("DELETE FROM sales_public_texts", []).unwrap();
        db.execute(
            "INSERT INTO sales_public_texts (ID, V, F) VALUES (?, ?, ?)",
            duckdb::params![chain.id, chain.v, chain.f],
        )
        .unwrap();
        for (depth, want) in [(1, chain.one), (10, chain.ten)] {
            let sql = duckdb_sql(&catalog, &repeating(chain, depth));
            let context = format!("{} depth {depth}", chain.name);
            check(answer(&db, &sql), Ok(Some(want)), &context);
        }
    }
}

#[test]
fn quotients_remainders_and_string_positions_over_flat_inputs_are_the_inline_case() {
    let (_, catalog) = inputs();
    let one = "CAST('1e0' AS DOUBLE)";
    let id = r#"r1."ID""#;
    let v = r#"r1."V""#;
    let inputs = [
        ("id", id.to_owned()),
        ("7", "CAST('7' AS DECIMAL(1,0))".to_owned()),
        ("length(v || 'x')", format!("length(({v} || 'x'))")),
        (
            "(case when v = 'a' then 1 else 2 end)",
            format!(
                "(CASE WHEN ({v} = 'a') THEN CAST('1' AS DECIMAL(1,0)) ELSE CAST('2' AS DECIMAL(1,0)) END)"
            ),
        ),
    ];
    for (source, x) in &inputs {
        for (query, expected) in [
            (format!("id / {source}"), exact_quotient(id, x)),
            (
                format!("100 % {source}"),
                remainder("CAST('100' AS DECIMAL(3,0))", x),
            ),
            (format!("1e0 / {source}"), double_quotient(one, x)),
            (
                format!("substr(v, {source}, {source})"),
                format!("substring({v}, {}, {})", position(x), substr_length(x)),
            ),
            (
                format!("split_part(v, ',', {source})"),
                format!("split_part({v}, ',', {})", position(x)),
            ),
        ] {
            assert_eq!(
                duckdb_sql(&catalog, &format!("select {query} from texts")),
                format!(r#"SELECT {expected} FROM "sales_public_texts" AS r1"#),
                "{query}"
            );
        }
    }
    let inner = format!(
        "length(substring({v}, {}))",
        position(&format!("length({v})"))
    );
    assert_eq!(
        duckdb_sql(
            &catalog,
            "select substr(v, length(substr(v, length(v)))) from texts"
        ),
        format!(
            r#"SELECT substring({v}, {}) FROM "sales_public_texts" AS r1"#,
            position(&inner)
        )
    );
}

#[test]
fn a_bound_divisor_keeps_the_inline_case_null_and_error_order() {
    let (db, catalog) = inputs();
    let deep_zero = "(100 % (100 % (100 % (id + 9))))";
    let deep_bad = "(7 % (7 % (7 % year(upper(v)::date))))";
    let quotients = "(((id / 3) / 3) / 3)";
    let deep_ok = "(1000003 % (1000003 % (1000003 % (id + 1) + 1) + 1))";
    db.execute(
        "INSERT INTO sales_public_texts (ID, V, F) VALUES (1, 'not a date', 0)",
        [],
    )
    .unwrap();
    for (source, want) in [
        (format!("year(upper(v)::date) % {deep_zero}"), Err(DIVISION)),
        (
            "year(upper(v)::date) / (1e0 / (1e0 / (1e0 / f)))".to_owned(),
            Err(DIVISION),
        ),
        (
            format!("{deep_bad} / CAST(NULL AS NUMBER(38, 0))"),
            Ok(None),
        ),
        (
            format!("{deep_bad} % CAST(NULL AS NUMBER(38, 0))"),
            Ok(None),
        ),
        (format!("{deep_bad} / (id - 1)"), Err(TEMPORAL)),
        (format!("{deep_bad} / nullif(id, id)"), Err(TEMPORAL)),
        (
            "((CAST(NULL AS NUMBER) / id) / id) / year(upper(v)::date)".to_owned(),
            Ok(None),
        ),
        (format!("{quotients} / (id - 1)"), Err(DIVISION)),
        (format!("{quotients} / nullif(id, id)"), Ok(None)),
        (format!("{quotients} / {deep_zero}"), Err(DIVISION)),
        (format!("nullif(id, id) / {deep_zero}"), Err(DIVISION)),
        (format!("{deep_bad} % {deep_zero}"), Err(DIVISION)),
        (format!("{deep_ok} % {deep_ok}"), Ok(Some("0"))),
        (format!("1e0 / ({deep_ok} / {deep_ok})"), Ok(Some("1.0"))),
        (format!("CAST(NULL AS NUMBER) / {deep_bad}"), Ok(None)),
        (format!("{quotients} / 2"), Ok(Some("0.018518500000"))),
        (
            "year(upper(v)::date) / (1e0 / (1e0 / null::float))".to_owned(),
            Ok(None),
        ),
        (
            format!("split_part(null::varchar, ',', {deep_zero})"),
            Ok(None),
        ),
        (
            format!("split_part(v, null::varchar, {deep_zero})"),
            Ok(None),
        ),
        (
            "split_part(nullif(v, v), split_part(split_part(v, ',', 1), ',', 1), year(upper(v)::date))"
                .to_owned(),
            Ok(None),
        ),
        (
            format!("split_part({deep_bad}::varchar, ',', null::number)"),
            Ok(None),
        ),
        (
            format!("nullif(nullif(nullif(CAST(NULL AS NUMBER), 1), 1), {deep_zero})"),
            Ok(None),
        ),
        (format!("2 / {quotients}"), Ok(Some("54.000054"))),
    ] {
        let source = format!("select {source} from texts");
        let sql = duckdb_sql(&catalog, &source);
        assert!(sql.contains("list_transform(["), "{source}: {sql}");
        check(answer(&db, &sql), want, &source);
    }
}

#[test]
fn averages_and_float_groups_answer_two_levels_deep_and_are_refused_at_three() {
    let (db, catalog) = inputs();
    db.execute(
        "INSERT INTO sales_public_texts (ID, F) VALUES (1, 0), (3, 0)",
        [],
    )
    .unwrap();
    let average = |depth: usize| {
        (0..depth).fold("id".to_owned(), |sql, _| {
            format!("(select avg({sql}) from texts)")
        })
    };
    let window = |depth: usize| {
        (0..depth).fold("id".to_owned(), |sql, _| {
            format!(
                "(select max(z) from (select avg(id) over (partition by {sql}) as z from texts) t)"
            )
        })
    };
    let group = |depth: usize| {
        (0..depth).fold("f".to_owned(), |sql, _| {
            format!("(select max(k) from (select {sql} as k from texts group by 1) q)")
        })
    };
    for depth in 1..=4 {
        for (inner, want, refusal) in [
            (
                format!("({})::float", average(depth)),
                "2.0",
                "nested division",
            ),
            (group(depth), "0.0", "nested FLOAT group"),
        ] {
            let source = format!("select {inner} from texts limit 1");
            let outcome = translate(&source, &session(), &catalog).outcome;
            if depth <= 2 {
                let sql = duckdb_sql(&catalog, &source);
                assert!(!sql.contains("lambda v:"), "{source}: {sql}");
                check(answer(&db, &sql), Ok(Some(want)), &source);
            } else {
                let refused = format!("{:?}", outcome.err());
                assert!(refused.contains(refusal), "{source}: {refused}");
            }
        }
    }
    for depth in [3, 4] {
        let source = format!("select ({})::float from texts limit 1", window(depth));
        let refused = format!(
            "{:?}",
            translate(&source, &session(), &catalog).outcome.err()
        );
        assert!(refused.contains("nested division"), "{source}: {refused}");
    }
}

#[test]
fn a_long_case_of_guards_under_an_average_a_quotient_a_remainder_or_a_float_group_is_served() {
    let (db, catalog) = inputs();
    db.execute(
        "INSERT INTO sales_public_texts (ID, V, F) VALUES (1, 'S3', 0)",
        [],
    )
    .unwrap();
    let case = |then: &dyn Fn(usize) -> String| {
        let branches: Vec<String> = (0..20)
            .map(|i| format!("when upper(v) = 'S{i}' then {}", then(i)))
            .collect();
        format!("case {} end", branches.join(" "))
    };
    let whole = case(&|i| i.to_string());
    let half = case(&|i| format!("{i}.5"));
    for (source, want) in [
        (format!("select avg({whole}) from texts"), "3.000000"),
        (
            format!("select sum({whole})::float / count(*) from texts"),
            "3.0",
        ),
        (format!("select ({whole}) % 2 from texts"), "1"),
        (
            format!("select ({half})::float as k from texts group by 1"),
            "3.5",
        ),
    ] {
        let sql = duckdb_sql(&catalog, &source);
        assert!(sql.len() > 4096, "{source}: {sql}");
        check(answer(&db, &sql), Ok(Some(want)), &source);
    }
}

#[test]
fn a_table_column_named_like_a_lambda_parameter_does_not_capture_a_bound_operand() {
    let (db, mut catalog) = inputs();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "CAPTURES"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("K", "NUMBER(38,0)"),
            col("S", "VARCHAR(100)"),
            col("F", "FLOAT"),
            col("G", "FLOAT"),
            col("P", "NUMBER(38,0)"),
            col("X", "NUMBER(38,0)"),
            col("V", "NUMBER(38,0)"),
        ],
    );
    db.execute_batch(
        "CREATE TABLE sales_public_captures(ID DECIMAL(38,0), K DECIMAL(38,0), S VARCHAR, F DOUBLE, G DOUBLE, P DECIMAL(38,0), X DECIMAL(38,0), V DECIMAL(38,0));
         INSERT INTO sales_public_captures VALUES (7, 8, 'a,b,c', 1.5, 2.0, 1, 2, 3);",
    )
    .unwrap();
    for (expr, want) in [
        ("id / (k % (k % 5))", "3.500000"),
        ("(k % (k % 5)) % (id % (id % 5))", "0"),
        ("id % (k % (k % 5))", "1"),
        ("f / (f / (f / g))", "0.75"),
        (
            "split_part(split_part(split_part(s, ',', 1), ',', 1), ',', (select max(k) from captures))",
            "",
        ),
        (
            "split_part(s, ',', length(split_part(s, ',', length(split_part(s, ',', k)))))",
            "a",
        ),
        (
            "nullif(nullif(nullif(k, 1), 2), nullif(nullif(id, 1), 2))",
            "8",
        ),
        ("nullif(nullif(nullif(k, 1), 2), 3)", "8"),
    ] {
        let source = format!("select {expr} from captures");
        let sql = duckdb_sql(&catalog, &source);
        assert!(sql.contains("lambda"), "{source}: {sql}");
        check(answer(&db, &sql), Ok(Some(want)), &source);
    }
}

#[test]
fn a_guard_bound_after_another_grows_linearly_and_binds_or_is_refused_at_depth() {
    let (db, catalog) = inputs();
    let chains: [fn(&str) -> String; 4] = [
        |e| format!("({e} / (7 % (7 % 3)))"),
        |e| format!("({e} / (7 % (7 % (7 % 4))))"),
        |e| format!("length(split_part(split_part(split_part(v, ',', 1), ',', 1), ',', {e}))"),
        |e| format!("nullif({e}, nullif(nullif(id, 1), 2))"),
    ];
    for step in chains {
        let mut served = Vec::new();
        for depth in 1..=17 {
            let source = format!(
                "select {} from texts",
                (0..depth).fold("id".to_owned(), |sql, _| step(&sql))
            );
            match translate(&source, &session(), &catalog).outcome {
                Ok(translated) => {
                    assert_eq!(served.len() + 1, depth, "{source}: served after a refusal");
                    served.push((source, translated.unproven_sql().to_owned()));
                }
                Err(refused) => assert!(
                    format!("{refused:?}").contains("nested SPLIT_PART"),
                    "{source}: {refused:?}"
                ),
            }
        }
        assert!(served.len() >= 3, "{served:?}");
        let sizes: Vec<usize> = served.iter().map(|(_, sql)| sql.len()).collect();
        let per_level = sizes[sizes.len() - 1] - sizes[sizes.len() - 2];
        for pair in sizes[1..].windows(2) {
            assert_eq!(pair[1] - pair[0], per_level, "{sizes:?}");
        }
        let (source, sql) = served.last().unwrap();
        assert!(sql.len() < DEPTH_SEVENTEEN_BOUND, "{source}: {sizes:?}");
        let started = std::time::Instant::now();
        db.prepare(sql).unwrap();
        let elapsed = started.elapsed();
        assert!(elapsed.as_secs() < 15, "{source}: {elapsed:?}");
    }
}

struct ConstantChain {
    name: &'static str,
    start: &'static str,
    step: fn(&str) -> String,
    refused: Option<(usize, &'static str)>,
}

const CONSTANT_CHAINS: [ConstantChain; 13] = [
    ConstantChain {
        name: "split_part over a constant string",
        start: "'a,b,c'",
        step: |e| format!("split_part({e}, ',', 1)"),
        refused: Some((5, "nested SPLIT_PART")),
    },
    ConstantChain {
        name: "split_part at a constant position",
        start: "1",
        step: |e| format!("length(split_part('a,b,c', ',', {e}))"),
        refused: Some((5, "nested SPLIT_PART")),
    },
    ConstantChain {
        name: "nullif of a constant by a repeating constant",
        start: "5",
        step: |e| format!("nullif({e}, nullif(nullif(1, 2), 3))"),
        refused: Some((4, "nested NULLIF")),
    },
    ConstantChain {
        name: "remainder by a constant under a repeating dividend",
        start: "3",
        step: |e| format!("((7 % (7 % 3)) % {e})"),
        refused: Some((4, "nested division")),
    },
    ConstantChain {
        name: "float quotient by a constant under a repeating dividend",
        start: "3e0",
        step: |e| format!("((7e0 / (7e0 / 3e0)) / {e})"),
        refused: Some((4, "nested division")),
    },
    ConstantChain {
        name: "split_part, nullif and remainder over one constant",
        start: "'a,b,c'",
        step: |e| format!("cast((7 % length(nullif(split_part({e}, ',', 1), 'z'))) as varchar)"),
        refused: Some((4, "nested SPLIT_PART")),
    },
    ConstantChain {
        name: "nullif of a constant",
        start: "5",
        step: |e| format!("nullif({e}, 2)"),
        refused: None,
    },
    ConstantChain {
        name: "nullif of a repeating constant by a constant",
        start: "5",
        step: |e| format!("nullif(nullif(nullif(1, 2), 3), {e})"),
        refused: None,
    },
    ConstantChain {
        name: "remainder by a constant",
        start: "3",
        step: |e| format!("(7 % {e})"),
        refused: None,
    },
    ConstantChain {
        name: "substr at a constant start",
        start: "1",
        step: |e| format!("length(substr('abcdef', {e}))"),
        refused: None,
    },
    ConstantChain {
        name: "exact quotient by a constant under a repeating dividend",
        start: "3",
        step: |e| format!("((7 % (7 % 3)) / {e})"),
        refused: None,
    },
    ConstantChain {
        name: "exact quotient of a constant by a repeating divisor",
        start: "3",
        step: |e| format!("({e} / nullif(nullif(id, 1), 2))"),
        refused: None,
    },
    ConstantChain {
        name: "exact quotient of a repeating constant by a column",
        start: "id",
        step: |e| format!("((7 % (7 % 3)) / ({e} + 1))"),
        refused: None,
    },
];

#[test]
fn guards_over_constant_operands_grow_linearly_or_are_refused_at_the_third_nested_null_test() {
    let (_, catalog) = inputs();
    for chain in &CONSTANT_CHAINS {
        let mut sizes = Vec::new();
        let mut value = chain.start.to_owned();
        for depth in 1..=14 {
            value = (chain.step)(&value);
            let source = format!("select {value} from texts");
            match (
                translate(&source, &session(), &catalog).outcome,
                chain.refused,
            ) {
                (Ok(translated), Some((at, _))) if depth < at => {
                    sizes.push(translated.unproven_sql().len());
                }
                (Ok(translated), None) => sizes.push(translated.unproven_sql().len()),
                (Err(refused), Some((at, key))) if depth == at => {
                    assert!(
                        format!("{refused:?}").contains(key),
                        "{}: {refused:?}",
                        chain.name
                    );
                    break;
                }
                (outcome, _) => panic!("{} at depth {depth}: {outcome:?}", chain.name),
            }
        }
        match chain.refused {
            Some(_) => assert!(
                sizes.iter().all(|size| *size < CONSTANT_BOUND),
                "{}: {sizes:?}",
                chain.name
            ),
            None => {
                let per_level = sizes[13] - sizes[12];
                for pair in sizes[3..].windows(2) {
                    assert_eq!(pair[1] - pair[0], per_level, "{}: {sizes:?}", chain.name);
                }
                assert!(sizes[13] < 2 * DEPTH_TEN_BOUND, "{}: {sizes:?}", chain.name);
            }
        }
    }
}

#[test]
fn guards_over_a_constant_nested_to_the_parser_limit_are_refused() {
    let (_, catalog) = inputs();
    for (depth, start, step, key) in [
        (40, "'a,b,c'", "split_part(@, ',', 1)", "nested SPLIT_PART"),
        (
            40,
            "5",
            "nullif(@, nullif(nullif(1, 2), 3))",
            "nested NULLIF",
        ),
        (20, "3e0", "((7e0 / (7e0 / 3e0)) / @)", "nested division"),
    ] {
        let value = (0..depth).fold(start.to_owned(), |sql, _| step.replace('@', &sql));
        let refused = translate(&format!("select {value} from texts"), &session(), &catalog)
            .outcome
            .unwrap_err();
        assert!(format!("{refused:?}").contains(key), "{refused:?}");
    }
}
