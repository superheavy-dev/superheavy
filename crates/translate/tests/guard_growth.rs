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
fn nested_guards_grow_linearly_once_their_input_passes_the_inline_limit() {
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
fn a_guard_over_an_unguarded_input_is_the_inline_case() {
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
            select(&upper_guard(&upper_guard(r#"r1."V""#))),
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
fn nested_averages_and_quotients_are_refused_once_they_pass_4_kib() {
    let (db, catalog) = inputs();
    db.execute("INSERT INTO sales_public_texts (ID, V) VALUES (1, '8')", [])
        .unwrap();
    let average = |depth: usize| {
        let inner = (0..depth).fold("id".to_owned(), |sql, _| {
            format!("(select avg({sql}) from texts)")
        });
        format!("select {inner} from texts")
    };
    let quotient = |depth: usize| {
        let inner = (0..depth).fold("v::number(10, 0)".to_owned(), |sql, _| {
            format!("({sql} / 2)")
        });
        format!("select {inner} from texts")
    };
    let sizes: Vec<usize> = (1..=2)
        .map(|depth| duckdb_sql(&catalog, &average(depth)).len())
        .collect();
    assert!(sizes[1] < 4 * sizes[0], "{sizes:?}");
    assert!(
        translate(&average(3), &session(), &catalog)
            .outcome
            .is_err()
    );
    check(
        answer(&db, &duckdb_sql(&catalog, &average(2))),
        Ok(Some("1.000000000000")),
        "average",
    );
    let sizes: Vec<usize> = (1..=10)
        .map_while(|depth| {
            translate(&quotient(depth), &session(), &catalog)
                .outcome
                .ok()
        })
        .map(|c| c.unproven_sql().len())
        .collect();
    assert!((2..10).contains(&sizes.len()), "{sizes:?}");
    check(
        answer(&db, &duckdb_sql(&catalog, &quotient(2))),
        Ok(Some("2.000000000000")),
        "quotient",
    );
}

#[test]
fn a_guarded_input_stays_inline_up_to_512_bytes() {
    let (_, catalog) = inputs();
    let input = |pad: usize| format!("(upper(v) || '{}')", "q".repeat(pad));
    let wrapper = r#"SELECT  FROM "sales_public_texts" AS r1"#.len();
    let length = |pad: usize| {
        duckdb_sql(&catalog, &format!("select {} from texts", input(pad))).len() - wrapper
    };
    let at_limit = (0..1024).find(|&pad| length(pad) == 512).unwrap();
    for (pad, lambda) in [(at_limit, false), (at_limit + 1, true)] {
        assert_eq!(length(pad), 512 + pad - at_limit);
        for outer in ["upper(@)", "lower(@)", "@::boolean", "@::date"] {
            let source = format!("select {} from texts", outer.replace('@', &input(pad)));
            let sql = duckdb_sql(&catalog, &source);
            assert_eq!(sql.contains("lambda v:"), lambda, "{source}: {sql}");
        }
    }
}

#[test]
fn nested_remainders_and_float_quotients_are_refused_once_their_operands_pass_4_kib() {
    let (db, catalog) = inputs();
    db.execute("INSERT INTO sales_public_texts (ID, V) VALUES (1, '3')", [])
        .unwrap();
    for (start, step, third) in [
        ("v::number(10, 0)", "(5 % @)", "0"),
        ("v::float", "(1e0 / @)", "0.3333333333333333"),
    ] {
        let chain = |depth: usize| {
            let inner = (0..depth).fold(start.to_owned(), |sql, _| step.replace('@', &sql));
            format!("select {inner} from texts")
        };
        let sizes: Vec<usize> = (1..=10)
            .map_while(|depth| translate(&chain(depth), &session(), &catalog).outcome.ok())
            .map(|c| c.unproven_sql().len())
            .collect();
        assert!((3..10).contains(&sizes.len()), "{step}: {sizes:?}");
        assert!(sizes.iter().all(|s| *s < 3 * 4096), "{step}: {sizes:?}");
        check(
            answer(&db, &duckdb_sql(&catalog, &chain(3))),
            Ok(Some(third)),
            step,
        );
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

#[test]
fn float_groups_nested_through_scalar_subqueries_are_refused_once_their_key_passes_4_kib() {
    let (db, catalog) = inputs();
    db.execute(
        "INSERT INTO sales_public_texts (ID, F) VALUES (1, 0), (2, 0)",
        [],
    )
    .unwrap();
    let nested = |depth: usize| {
        let inner = (0..depth).fold("f".to_owned(), |sql, _| {
            format!("(select max(k) from (select {sql} as k from texts group by 1) q)")
        });
        format!("select {inner} from texts")
    };
    let sizes: Vec<usize> = (1..=10)
        .map_while(|depth| translate(&nested(depth), &session(), &catalog).outcome.ok())
        .map(|c| c.unproven_sql().len())
        .collect();
    assert!((2..10).contains(&sizes.len()), "{sizes:?}");
    assert!(sizes.iter().all(|s| *s < 5 * 4096), "{sizes:?}");
    for depth in 1..=sizes.len() {
        check(
            answer(&db, &duckdb_sql(&catalog, &nested(depth))),
            Ok(Some("0.0")),
            "group",
        );
    }
}
