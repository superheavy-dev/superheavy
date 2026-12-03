use serde_json::Value as SerdeJson;
use superheavy_testdata::{ColumnType, DateTime, Json, SEED, Table, Value, digest, generate};

#[test]
fn digests_match_the_committed_expected_digests() {
    let expected: SerdeJson =
        serde_json::from_str(include_str!("../expected.json")).expect("expected.json parses");
    assert_eq!(expected["seed"], SEED);
    let committed: Vec<(String, u64, String, String)> = expected["tables"]
        .as_array()
        .expect("tables array")
        .iter()
        .map(|t| {
            (
                t["name"].as_str().expect("name").to_owned(),
                t["rows"].as_u64().expect("rows"),
                t["sum_high"].as_str().expect("sum_high").to_owned(),
                t["sum_low"].as_str().expect("sum_low").to_owned(),
            )
        })
        .collect();
    let generated: Vec<(String, u64, String, String)> = generate(SEED)
        .iter()
        .map(|t| {
            let d = digest(t);
            (
                t.name.clone(),
                d.rows,
                d.sum_high.to_string(),
                d.sum_low.to_string(),
            )
        })
        .collect();
    assert_eq!(
        generated, committed,
        "the generator's output changed; if that is intended, regenerate with \
         cargo run -p superheavy-testdata -- expected > crates/testdata/expected.json"
    );
}

#[test]
fn the_seed_drives_the_random_rows() {
    let digests = |seed| generate(seed).iter().map(digest).collect::<Vec<_>>();
    assert_eq!(digests(SEED), digests(SEED));
    assert_ne!(digests(SEED)[0], digests(SEED + 1)[0]);
}

#[test]
fn every_value_fits_its_declared_column_type() {
    for table in generate(SEED) {
        for (r, row) in table.rows.iter().enumerate() {
            assert_eq!(row.len(), table.columns.len(), "{} row {r}", table.name);
            for (column, value) in table.columns.iter().zip(row) {
                assert!(
                    fits(column.ty, value),
                    "{}.{} row {r}: {value:?} does not fit {}",
                    table.name,
                    column.name,
                    column.ty.sql()
                );
            }
        }
    }
}

#[test]
fn the_type_matrix_covers_nulls_and_every_edge() {
    let tables = generate(SEED);
    let matrix: &Table = &tables[0];
    for (c, column) in matrix.columns.iter().enumerate().skip(1) {
        assert!(
            matrix.rows.iter().any(|row| row[c] == Value::Null),
            "{} has no NULL",
            column.name
        );
    }
    let floats: Vec<f64> = matrix
        .rows
        .iter()
        .filter_map(|row| match row[5] {
            Value::Float(f) => Some(f),
            _ => None,
        })
        .collect();
    assert!(floats.iter().any(|f| f.is_nan()));
    assert!(floats.iter().any(|f| *f == 0.0 && f.is_sign_negative()));
    assert!(floats.contains(&f64::INFINITY));
}

#[test]
fn generated_json_numbers_are_plain_decimals() {
    fn check(j: &Json) {
        match j {
            Json::Number(n) => {
                let text = n.as_str();
                let (int, frac) = text
                    .trim_start_matches('-')
                    .split_once('.')
                    .unwrap_or((text.trim_start_matches('-'), "1"));
                let int = int.to_string();
                assert!(
                    !int.is_empty()
                        && int.bytes().all(|b| b.is_ascii_digit())
                        && (int == "0" || !int.starts_with('0'))
                        && !frac.is_empty()
                        && frac.bytes().all(|b| b.is_ascii_digit())
                        && !frac.ends_with('0'),
                    "{text} is not a plain decimal"
                );
            }
            Json::Array(items) => items.iter().for_each(check),
            Json::Object(map) => map.values().for_each(check),
            _ => {}
        }
    }
    for table in generate(SEED) {
        for row in &table.rows {
            for value in row {
                if let Value::Json(j) = value {
                    check(j);
                }
            }
        }
    }
}

fn fits(ty: ColumnType, value: &Value) -> bool {
    let precise =
        |t: &DateTime, p: u8| valid(t) && t.time.nanos.is_multiple_of(10_u32.pow(9 - u32::from(p)));
    match (ty, value) {
        (_, Value::Null) => true,
        (ColumnType::Number { precision, scale }, Value::Number { unscaled, scale: s }) => {
            *s == scale && unscaled.unsigned_abs() < 10_u128.pow(precision.into())
        }
        (ColumnType::Float, Value::Float(_))
        | (ColumnType::Varchar, Value::Varchar(_))
        | (ColumnType::Binary, Value::Binary(_))
        | (ColumnType::Boolean, Value::Boolean(_)) => true,
        (ColumnType::Date, Value::Date(d)) => valid(&DateTime {
            date: *d,
            time: superheavy_testdata::Time {
                hour: 0,
                minute: 0,
                second: 0,
                nanos: 0,
            },
        }),
        (ColumnType::Time { precision }, Value::Time(t)) => {
            t.hour < 24
                && t.minute < 60
                && t.second < 60
                && t.nanos.is_multiple_of(10_u32.pow(9 - u32::from(precision)))
        }
        (ColumnType::TimestampNtz { precision }, Value::TimestampNtz(t))
        | (ColumnType::TimestampLtz { precision }, Value::TimestampLtz(t)) => precise(t, precision),
        (ColumnType::TimestampTz { precision }, Value::TimestampTz(t, offset)) => {
            precise(t, precision) && offset.abs() <= 14 * 60
        }
        (ColumnType::Variant, Value::Json(_)) => true,
        (ColumnType::Object, Value::Json(j)) => matches!(j, Json::Object(_)),
        (ColumnType::Array, Value::Json(j)) => matches!(j, Json::Array(_)),
        _ => false,
    }
}

fn valid(t: &DateTime) -> bool {
    let d = t.date;
    let leap = d.year % 4 == 0 && (d.year % 100 != 0 || d.year % 400 == 0);
    let days = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    (1700..=9999).contains(&d.year)
        && (1..=12).contains(&d.month)
        && d.day >= 1
        && d.day <= days[usize::from(d.month) - 1]
        && t.time.hour < 24
        && t.time.minute < 60
        && t.time.second < 60
        && t.time.nanos < 1_000_000_000
}
