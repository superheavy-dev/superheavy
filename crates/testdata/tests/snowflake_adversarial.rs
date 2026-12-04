//! Live adversarial round trip of the Snowflake load and digest SQL.
//!
//! Runs only when SNOWFLAKE_ACCOUNT is set, with the same variables as
//! \`superheavy-testdata snowflake\`. Each value is loaded alone so a rejected value is reported
//! without hiding the others. Set SUPERHEAVY_FULL_SWEEP to run the long sweeps at full size.

use std::collections::BTreeMap;

use superheavy_snowflake::{Client, Connection, KeyPair};
use superheavy_testdata::{
    Column, ColumnType, Date, DateTime, Json, JsonNumber, Table, Time, Value, digest, snowflake,
};

fn client() -> Option<(Client, String)> {
    let account = std::env::var("SNOWFLAKE_ACCOUNT").ok()?;
    let env = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    let key =
        KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH").as_ref()).expect("key");
    let client = Client::new(
        Connection {
            account,
            user: env("SNOWFLAKE_USER"),
            role: env("SNOWFLAKE_ROLE"),
            warehouse: env("SNOWFLAKE_WAREHOUSE"),
            database: env("SNOWFLAKE_DATABASE"),
            schema: None,
        },
        key,
    )
    .expect("client")
    .with_query_tag(std::env::var("SNOWFLAKE_QUERY_TAG").unwrap_or_else(|_| "superheavy".into()));
    Some((client, env("SNOWFLAKE_SCHEMA")))
}

fn full_sweep() -> bool {
    std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some()
}

fn dt(year: i32, month: u8, day: u8, hour: u8, minute: u8, second: u8, nanos: u32) -> DateTime {
    DateTime {
        date: Date { year, month, day },
        time: Time {
            hour,
            minute,
            second,
            nanos,
        },
    }
}

fn num(text: &str) -> Json {
    Json::Number(JsonNumber::new(text).expect("JSON number"))
}

fn s(text: &str) -> Json {
    Json::String(text.into())
}

fn obj(pairs: &[(&str, Json)]) -> Json {
    Json::Object(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect(),
    )
}

fn cases() -> Vec<(ColumnType, Vec<Value>)> {
    let varchar_only = ["\u{7f}"];
    let strings = [
        "\u{0}",
        "a\u{0}b",
        "\u{1f}",
        "\u{80}",
        "\u{2028}",
        "\u{feff}",
        "\u{fffd}",
        "\u{ffff}",
        "\u{10ffff}",
        "\r\n",
        "n",
        "a,b",
        "\\u0000",
        "</script>",
    ];
    let json_numbers = [
        "1.00000000000000001",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551616",
        "99999999999999999999999999999999999999",
        "123456789012345678901234567890.123",
        "0.1",
    ];
    vec![
        (
            ColumnType::Varchar,
            strings
                .iter()
                .chain(&varchar_only)
                .map(|t| Value::Varchar((*t).into()))
                .collect(),
        ),
        (
            ColumnType::Variant,
            strings
                .iter()
                .map(|t| Value::Json(s(t)))
                .chain(json_numbers.iter().map(|t| Value::Json(num(t))))
                .chain([Value::Json(s("null")), Value::Json(Json::Null)])
                .collect(),
        ),
        (
            ColumnType::Object,
            vec![
                Value::Json(obj(&[
                    ("B", num("1")),
                    ("a", num("2")),
                    ("_", num("3")),
                    ("A", num("4")),
                    ("", num("5")),
                ])),
                Value::Json(obj(&[
                    ("é", num("1")),
                    ("z", num("2")),
                    ("\u{ffff}", num("3")),
                    ("😀", num("4")),
                ])),
                Value::Json(obj(&[("k", Json::Null)])),
            ],
        ),
        (
            ColumnType::Array,
            vec![
                Value::Json(Json::Array(vec![Json::Null, Json::Null])),
                Value::Json(Json::Array(vec![num("1"), num("-1")])),
            ],
        ),
        (
            ColumnType::Float,
            [
                0.1 + 0.2,
                1e23,
                f64::from_bits(0xc307_e5f8_2f39_10fa),
                f64::from_bits(0x4310_efb9_4edc_9f35),
                f64::from_bits(0x7ff8_0000_0000_0001),
                f64::from_bits(0xfff8_0000_0000_0000),
                9_007_199_254_740_993.0,
                1e-5,
                123_456_789_012_345_680.0,
            ]
            .into_iter()
            .map(Value::Float)
            .collect(),
        ),
        (
            ColumnType::Date,
            [
                (1, 1, 1),
                (999, 12, 31),
                (1582, 10, 10),
                (1000, 1, 1),
                (1600, 2, 29),
            ]
            .into_iter()
            .map(|(year, month, day)| Value::Date(Date { year, month, day }))
            .collect(),
        ),
        (
            ColumnType::TimestampNtz { precision: 9 },
            vec![
                Value::TimestampNtz(dt(1, 1, 1, 0, 0, 0, 0)),
                Value::TimestampNtz(dt(999, 12, 31, 23, 59, 59, 999_999_999)),
                Value::TimestampNtz(dt(1582, 10, 10, 12, 0, 0, 0)),
            ],
        ),
        (
            ColumnType::TimestampLtz { precision: 9 },
            vec![
                Value::TimestampLtz(dt(1, 1, 1, 0, 0, 0, 0)),
                Value::TimestampLtz(dt(1582, 10, 10, 12, 0, 0, 0)),
                Value::TimestampLtz(dt(1883, 11, 18, 12, 0, 0, 0)),
            ],
        ),
        (
            ColumnType::TimestampTz { precision: 9 },
            vec![
                Value::TimestampTz(dt(2024, 1, 1, 0, 0, 0, 0), -1),
                Value::TimestampTz(dt(2024, 1, 1, 0, 0, 0, 0), 1),
                Value::TimestampTz(dt(2024, 1, 1, 0, 0, 0, 0), -30),
                Value::TimestampTz(dt(2024, 1, 1, 0, 0, 0, 0), 1439),
                Value::TimestampTz(dt(2024, 1, 1, 0, 0, 0, 0), -1439),
                Value::TimestampTz(dt(2024, 1, 1, 0, 0, 0, 0), 900),
                Value::TimestampTz(dt(1, 1, 1, 0, 0, 0, 0), 840),
                Value::TimestampTz(dt(9999, 12, 31, 23, 59, 59, 999_999_999), -840),
                Value::TimestampTz(dt(1582, 10, 10, 12, 0, 0, 0), 0),
            ],
        ),
        (
            ColumnType::Time { precision: 9 },
            vec![Value::Time(Time {
                hour: 23,
                minute: 59,
                second: 59,
                nanos: 999_999_999,
            })],
        ),
    ]
}

#[tokio::test(flavor = "current_thread")]
async fn adversarial_values_round_trip_through_snowflake() {
    let Some((client, schema)) = client() else {
        eprintln!("SNOWFLAKE_ACCOUNT is not set; skipped");
        return;
    };
    client
        .query(&format!("CREATE SCHEMA IF NOT EXISTS {schema}"), &[])
        .await
        .expect("schema");
    let mut failures = Vec::new();
    let mut checked = 0;
    for (i, (ty, values)) in cases().into_iter().enumerate() {
        let table = Table {
            name: format!("ADV_{i}"),
            columns: vec![
                Column {
                    name: "ID".into(),
                    ty: ColumnType::Number {
                        precision: 38,
                        scale: 0,
                    },
                },
                Column {
                    name: "V".into(),
                    ty,
                },
            ],
            rows: values
                .into_iter()
                .enumerate()
                .map(|(j, v)| {
                    vec![
                        Value::Number {
                            unscaled: j as i128,
                            scale: 0,
                        },
                        v,
                    ]
                })
                .collect(),
        };
        client
            .query(&snowflake::create_table_sql(&schema, &table), &[])
            .await
            .expect("create");
        let insert = snowflake::insert_sql(&schema, &table);
        let mut loaded = Table {
            rows: Vec::new(),
            ..table.clone()
        };
        for (row, batch) in table.rows.iter().zip(snowflake::load_batches(&table, 1)) {
            match client.query(&insert, &[&batch]).await {
                Ok(_) => loaded.rows.push(row.clone()),
                Err(e) => failures.push(format!("{} load {batch}: {e}", ty.sql())),
            }
        }
        let rows = client
            .query(&snowflake::canonical_rows_sql(&schema, &table), &[])
            .await
            .expect("canonical rows");
        let got: BTreeMap<String, Option<String>> = rows
            .into_iter()
            .map(|r| (r[0].clone().expect("id"), r[1].clone()))
            .collect();
        for row in &loaded.rows {
            checked += 1;
            let id = row[0].canonical_text().expect("id");
            let want = row[1].canonical_text();
            match got.get(&id) {
                None => failures.push(format!("{} id {id}: row missing", ty.sql())),
                Some(g) if *g != want => failures.push(format!(
                    "{} id {id}: expected {want:?}, Snowflake {g:?}",
                    ty.sql()
                )),
                Some(_) => {}
            }
        }
        let remote = client
            .query(&snowflake::digest_sql(&schema, &loaded), &[])
            .await
            .expect("digest");
        let remote = remote.first().and_then(|r| snowflake::parse_digest(r));
        if remote != Some(digest(&loaded)) {
            failures.push(format!(
                "{} digest: expected {:?}, Snowflake {remote:?}",
                ty.sql(),
                digest(&loaded)
            ));
        }
    }
    println!("checked {checked} values");
    for f in &failures {
        println!("FAIL {f}");
    }
    assert!(failures.is_empty(), "{} failures", failures.len());
}

#[tokio::test(flavor = "current_thread")]
async fn multi_partition_results_return_every_row() {
    let Some((client, _)) = client() else {
        return;
    };
    if !full_sweep() {
        return;
    }
    let n = 400_000;
    let rows = client
        .query(
            &format!(
                "SELECT SEQ8()::VARCHAR, RANDSTR(40, SEQ8()) FROM TABLE(GENERATOR(ROWCOUNT => {n}))"
            ),
            &[],
        )
        .await
        .expect("query");
    let distinct: std::collections::BTreeSet<_> = rows.iter().map(|r| r[0].clone()).collect();
    println!("{} rows, {} distinct", rows.len(), distinct.len());
    assert_eq!((rows.len(), distinct.len()), (n, n));
}

/// Semi-structured text Snowflake does not keep, recorded from Snowflake 10.43.102: the input is
/// parsed with PARSE_JSON and printed with TO_JSON, as the load and digest SQL do. Values like
/// these cannot be in generated data whose digest Snowflake must reproduce, and two different
/// doubles that print the same here cannot be told apart by the digest.
const VARIANT_OUTSIDE_CANONICAL_TEXT: &[(&str, &str)] = &[
    (r#""\u007f""#, r#""\u007f""#),
    ("\"\u{7f}\"", r#""\u007f""#),
    ("12.50", "12.5"),
    ("1e2", "1.000000000000000e+02"),
    ("1E2", "1.000000000000000e+02"),
    ("1.25e1", "1.250000000000000e+01"),
    ("-0", "0"),
    ("0.0", "0"),
    ("-0.0", "0"),
    ("1e400", "Infinity"),
    ("5e-324", "4.940656458412465e-324"),
    ("1.5e300", "1.500000000000000e+300"),
    ("0.3e0", "3.000000000000000e-01"),
    ("0.30000000000000004e0", "3.000000000000000e-01"),
    ("[12.50,1e2]", "[12.5,1.000000000000000e+02]"),
    (r#"{"k":12.50}"#, r#"{"k":12.5}"#),
    ("[1.0,-0]", "[1,0]"),
];

#[tokio::test(flavor = "current_thread")]
async fn snowflake_normalises_semi_structured_numbers_and_del() {
    let Some((client, _)) = client() else {
        return;
    };
    let mut failures = Vec::new();
    for (input, recorded) in VARIANT_OUTSIDE_CANONICAL_TEXT {
        let rows = client
            .query("SELECT TO_JSON(PARSE_JSON(?))", &[input])
            .await
            .expect("query");
        let got = rows.first().and_then(|r| r[0].clone());
        if got.as_deref() != Some(*recorded) {
            failures.push(format!("{input}: recorded {recorded:?}, Snowflake {got:?}"));
        }
    }
    let duplicate = client
        .query(
            "SELECT TO_JSON(PARSE_JSON(?))",
            &[r#"{"a":1,"a\u0000":2,"a\u0001":3}"#],
        )
        .await;
    println!("keys a, a\\u0000, a\\u0001 => {duplicate:?}");
    for f in &failures {
        println!("FAIL {f}");
    }
    assert!(failures.is_empty(), "{} failures", failures.len());
}

fn plain_decimals(n: usize) -> Vec<String> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let digit = |nonzero: bool, next: &mut dyn FnMut(u64) -> u64| {
        char::from(b'0' + u8::try_from(if nonzero { 1 + next(9) } else { next(10) }).unwrap())
    };
    let mut out = Vec::new();
    while out.len() < n {
        let int_len = 1 + usize::try_from(next(38)).unwrap();
        let int: String = if next(3) == 0 {
            "0".into()
        } else {
            (0..int_len).map(|i| digit(i == 0, &mut next)).collect()
        };
        let room = 38 - int.len();
        let frac: String = if room == 0 || next(4) == 0 {
            String::new()
        } else {
            let len = 1 + usize::try_from(next(u64::try_from(room).unwrap())).unwrap();
            let zeros = if next(2) == 0 {
                usize::try_from(next(u64::try_from(len).unwrap())).unwrap()
            } else {
                0
            };
            (0..len)
                .map(|i| digit(i + 1 == len, &mut next))
                .enumerate()
                .map(|(i, c)| if i < zeros && i + 1 < len { '0' } else { c })
                .collect()
        };
        let sign = if next(2) == 0 { "-" } else { "" };
        let text = if frac.is_empty() {
            format!("{sign}{int}")
        } else {
            format!("{sign}{int}.{frac}")
        };
        if JsonNumber::new(&text).is_some() {
            out.push(text);
        }
    }
    out
}

#[tokio::test(flavor = "current_thread")]
async fn accepted_json_numbers_print_back_unchanged() {
    let Some((client, _)) = client() else {
        return;
    };
    let cases = plain_decimals(if full_sweep() { 20_000 } else { 2_000 });
    let mut failures = Vec::new();
    for chunk in cases.chunks(5_000) {
        let rows = client
            .query(
                "SELECT f.value::VARCHAR, TO_JSON(PARSE_JSON(f.value::VARCHAR)), TO_JSON(PARSE_JSON('[' || f.value::VARCHAR || ']')) FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?))) f",
                &[&serde_json::to_string(chunk).unwrap()],
            )
            .await
            .expect("query");
        assert_eq!(rows.len(), chunk.len());
        for r in rows {
            let input = r[0].clone().unwrap();
            if r[1].as_deref() != Some(input.as_str())
                || r[2].as_deref() != Some(format!("[{input}]").as_str())
            {
                failures.push(format!("{input} => {:?} / {:?}", r[1], r[2]));
            }
        }
    }
    println!("checked {} plain decimals", cases.len());
    for f in failures.iter().take(20) {
        println!("FAIL {f}");
    }
    assert!(failures.is_empty(), "{} failures", failures.len());
}
