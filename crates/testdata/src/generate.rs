use serde_json::{Value as Json, json};

use crate::{
    Column, ColumnType, Date, DateTime, Json as JsonValue, JsonNumber, Table, Time, Value,
};

/// The seed the committed expected digests were generated with.
pub const SEED: u64 = 1;

const RANDOM_ROWS: usize = 2_000;

/// Builds every test table for `seed`. The same seed always gives the same tables.
pub fn generate(seed: u64) -> Vec<Table> {
    vec![type_matrix(seed), precision_pairs(), semi_structured()]
}

fn type_matrix(seed: u64) -> Table {
    use ColumnType::*;
    let mut columns = vec![
        column(
            "ID",
            Number {
                precision: 38,
                scale: 0,
            },
        ),
        column(
            "N38_0",
            Number {
                precision: 38,
                scale: 0,
            },
        ),
        column(
            "N38_37",
            Number {
                precision: 38,
                scale: 37,
            },
        ),
        column(
            "N10_2",
            Number {
                precision: 10,
                scale: 2,
            },
        ),
        column(
            "N18_6",
            Number {
                precision: 18,
                scale: 6,
            },
        ),
        column("F", Float),
        column("S", Varchar),
        column("BIN", Binary),
        column("BOOL", Boolean),
        column("D", Date),
    ];
    columns.extend((0..=9).map(|p| column(format!("T{p}"), Time { precision: p })));
    for p in [0, 3, 6, 9] {
        columns.extend([
            column(format!("NTZ{p}"), TimestampNtz { precision: p }),
            column(format!("LTZ{p}"), TimestampLtz { precision: p }),
            column(format!("TZ{p}"), TimestampTz { precision: p }),
        ]);
    }
    columns.extend([
        column("V", Variant),
        column("O", Object),
        column("A", Array),
    ]);

    let edges: Vec<Vec<Value>> = columns[1..].iter().map(|c| edges(c.ty)).collect();
    let edge_rows = edges.iter().map(Vec::len).max().unwrap_or(0);
    let mut rng = Rng(seed);
    let mut rows = Vec::with_capacity(1 + edge_rows + RANDOM_ROWS);
    rows.push(
        std::iter::once(id(0))
            .chain(columns[1..].iter().map(|_| Value::Null))
            .collect(),
    );
    for i in 0..edge_rows {
        rows.push(
            std::iter::once(id(rows.len()))
                .chain(edges.iter().map(|e| e[i % e.len()].clone()))
                .collect(),
        );
    }
    for _ in 0..RANDOM_ROWS {
        let row_id = id(rows.len());
        let row = std::iter::once(row_id)
            .chain(columns[1..].iter().map(|c| {
                if rng.below(10) == 0 {
                    Value::Null
                } else {
                    random(c.ty, &mut rng)
                }
            }))
            .collect();
        rows.push(row);
    }
    Table {
        name: "TYPE_MATRIX".into(),
        columns,
        rows,
    }
}

fn precision_pairs() -> Table {
    use ColumnType::*;
    let columns = vec![
        column(
            "ID",
            Number {
                precision: 38,
                scale: 0,
            },
        ),
        column("KIND", Varchar),
        column("A_NTZ", TimestampNtz { precision: 9 }),
        column("B_NTZ", TimestampNtz { precision: 9 }),
        column("A_LTZ", TimestampLtz { precision: 9 }),
        column("B_LTZ", TimestampLtz { precision: 9 }),
        column("A_TZ", TimestampTz { precision: 9 }),
        column("B_TZ", TimestampTz { precision: 9 }),
    ];
    let bases = [
        dt(2024, 2, 29, 12, 0, 0, 0),
        dt(1969, 12, 31, 23, 59, 59, 999_000_000),
        dt(2038, 1, 19, 3, 14, 7, 999_999_000),
        dt(1999, 12, 31, 23, 59, 59, 999_999_999),
    ];
    let deltas = [
        ("equal", 0),
        ("sub_microsecond", 1),
        ("sub_microsecond", 999),
        ("sub_millisecond", 1_000),
        ("sub_millisecond", 999_000),
        ("millisecond", 1_000_000),
    ];
    let mut rows = Vec::new();
    for base in bases {
        for (kind, nanos) in deltas {
            let other = add_nanos(base, nanos);
            rows.push(vec![
                id(rows.len()),
                Value::Varchar(kind.into()),
                Value::TimestampNtz(base),
                Value::TimestampNtz(other),
                Value::TimestampLtz(base),
                Value::TimestampLtz(other),
                Value::TimestampTz(base, -300),
                Value::TimestampTz(other, -300),
            ]);
        }
    }
    Table {
        name: "PRECISION_PAIRS".into(),
        columns,
        rows,
    }
}

fn semi_structured() -> Table {
    let mut deep = json!("leaf");
    for level in 0..32 {
        deep = if level % 2 == 0 {
            json!({ "level": deep })
        } else {
            json!([deep])
        };
    }
    let docs = [
        None,
        Some(json!(null)),
        Some(json!({})),
        Some(json!({ "k": null })),
        Some(json!({ "k": "null" })),
        Some(json!({ "k": "" })),
        Some(json!({ "k": "2024-02-29" })),
        Some(json!({ "k": "20240229" })),
        Some(json!({ "k": 20240229 })),
        Some(json!({ "k": true })),
        Some(json!({ "k": "true" })),
        Some(json!({ "k": [] })),
        Some(json!({ "k": [null] })),
        Some(json!({ "k": {} })),
        Some(json!({ "K": 1, "k": 2 })),
        Some(json!([null, null])),
        Some(json!([1, [2, [3, [4, [5]]]]])),
        Some(json!("2024-02-29T12:00:00Z")),
        Some(json!(9_007_199_254_740_993_i64)),
        Some(json!(i64::MIN)),
        Some(json!(12.5)),
        Some(json!(-0.0001)),
        Some(json!({ "\u{7f}\u{80}\u{2028}": "\u{7f}\u{9f}\u{ad}\u{feff}\u{10ffff}/<&'" })),
        Some(deep),
    ];
    let exact = [
        "99999999999999999999999999999999999999",
        "0.1000000000000000000001",
    ]
    .map(|text| {
        Some(JsonValue::Number(
            JsonNumber::new(text).expect("plain decimal"),
        ))
    });
    let rows = docs
        .into_iter()
        .map(|doc| {
            doc.map(|d| JsonValue::try_from(d).expect("generated JSON numbers are plain decimals"))
        })
        .chain(exact)
        .enumerate()
        .map(|(i, doc)| vec![id(i), doc.map_or(Value::Null, Value::Json)])
        .collect();
    Table {
        name: "SEMI_STRUCTURED".into(),
        columns: vec![
            column(
                "ID",
                ColumnType::Number {
                    precision: 38,
                    scale: 0,
                },
            ),
            column("DOC", ColumnType::Variant),
        ],
        rows,
    }
}

fn edges(ty: ColumnType) -> Vec<Value> {
    match ty {
        ColumnType::Number { precision, scale } => {
            let max = 10_i128.pow(precision.into()) - 1;
            let one = 10_i128.pow(scale.into());
            [0, 1, -1, max, -max, one, -one, 123_456_789 % max]
                .into_iter()
                .map(|unscaled| Value::Number { unscaled, scale })
                .collect()
        }
        ColumnType::Float => [
            0.0,
            -0.0,
            1.5,
            -2.25,
            0.1,
            1.0 / 3.0,
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            5e-324,
            0.0001,
            0.00001,
            1e16,
            1e17,
            2_251_799_813_685_247.0 + 0.25,
            2_251_799_813_685_247.0 + 0.75,
            2_251_799_813_685_246.0 + 0.25,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ]
        .into_iter()
        .map(Value::Float)
        .collect(),
        ColumnType::Varchar => [
            "",
            " ",
            "trailing  ",
            "  leading",
            "Mixed Case",
            "mixed case",
            "naïve café",
            "e\u{301}",
            "\u{e9}",
            "Straße",
            "rocket 🚀",
            "tab\tnew\nline",
            "quote \" backslash \\ slash /",
            "'single'",
            "NULL",
            "null",
        ]
        .into_iter()
        .map(|s| Value::Varchar(s.into()))
        .chain(std::iter::once(Value::Varchar("x".repeat(1_000))))
        .collect(),
        ColumnType::Binary => [
            vec![],
            vec![0x00],
            vec![0xff],
            vec![0x00, 0xff, 0x7f, 0x80],
            (0..=255).collect(),
        ]
        .into_iter()
        .map(Value::Binary)
        .collect(),
        ColumnType::Boolean => vec![Value::Boolean(true), Value::Boolean(false)],
        ColumnType::Date => [
            (1970, 1, 1),
            (1969, 12, 31),
            (1900, 3, 1),
            (2000, 2, 29),
            (2024, 2, 29),
            (2038, 1, 19),
            (2038, 1, 20),
            (1700, 1, 1),
            (9999, 12, 31),
        ]
        .into_iter()
        .map(|(year, month, day)| Value::Date(Date { year, month, day }))
        .collect(),
        ColumnType::Time { precision } => [
            (0, 0, 0, 0),
            (23, 59, 59, 999_999_999),
            (12, 0, 0, 500_000_000),
            (0, 0, 0, 1),
            (1, 2, 3, 456_789_012),
        ]
        .into_iter()
        .map(|(hour, minute, second, nanos)| {
            Value::Time(Time {
                hour,
                minute,
                second,
                nanos: truncate(nanos, precision),
            })
        })
        .collect(),
        ColumnType::TimestampNtz { precision } => {
            edge_instants(precision).map(Value::TimestampNtz).collect()
        }
        ColumnType::TimestampLtz { precision } => {
            edge_instants(precision).map(Value::TimestampLtz).collect()
        }
        ColumnType::TimestampTz { precision } => [
            (dt(2026, 3, 8, 1, 59, 59, 999_999_999), -480),
            (dt(2026, 3, 8, 3, 0, 0, 0), -420),
            (dt(2026, 11, 1, 1, 30, 0, 0), -420),
            (dt(2026, 11, 1, 1, 30, 0, 0), -480),
            (dt(2026, 4, 5, 2, 30, 0, 0), 660),
            (dt(2026, 4, 5, 2, 30, 0, 0), 600),
            (dt(2026, 4, 5, 1, 45, 0, 0), 630),
            (dt(2024, 2, 29, 12, 0, 0, 0), 840),
            (dt(2024, 2, 29, 12, 0, 0, 0), -840),
            (dt(2024, 2, 29, 12, 0, 0, 0), 345),
            (dt(2024, 2, 29, 12, 0, 0, 0), -210),
            (dt(1969, 12, 31, 23, 59, 59, 999_999_999), 0),
            (dt(1700, 1, 1, 0, 0, 0, 0), -840),
            (dt(9999, 12, 31, 23, 59, 59, 999_999_999), 840),
        ]
        .into_iter()
        .map(|(t, offset)| Value::TimestampTz(truncate_dt(t, precision), offset))
        .collect(),
        ColumnType::Variant => [
            json!(null),
            json!(0),
            json!(-1),
            json!(9_007_199_254_740_993_i64),
            json!(12.5),
            json!("string"),
            json!(""),
            json!("2024-02-29"),
            json!(true),
            json!([]),
            json!({}),
            json!([1, "a", null, [2, [3]]]),
            json!({ "z": 1, "a": { "b": { "c": [1, 2, { "d": null }] } } }),
            json!("naïve"),
        ]
        .into_iter()
        .map(json_value)
        .collect(),
        ColumnType::Object => [
            json!({}),
            json!({ "k": "v" }),
            json!({ "a": 1 }),
            json!({ "a": 1, "b": null }),
            json!({ "nested": { "list": [1, 2] } }),
        ]
        .into_iter()
        .map(json_value)
        .collect(),
        ColumnType::Array => [
            json!([]),
            json!([null]),
            json!([1, 2, 3]),
            json!([[]]),
            json!(["a", { "b": 1 }]),
        ]
        .into_iter()
        .map(json_value)
        .collect(),
    }
}

fn edge_instants(precision: u8) -> impl Iterator<Item = DateTime> {
    [
        dt(1970, 1, 1, 0, 0, 0, 0),
        dt(1969, 12, 31, 23, 59, 59, 999_999_999),
        dt(2038, 1, 19, 3, 14, 7, 999_999_999),
        dt(2038, 1, 19, 3, 14, 8, 0),
        dt(2024, 2, 29, 12, 0, 0, 123_456_789),
        dt(2026, 3, 8, 2, 30, 0, 0),
        dt(2026, 11, 1, 1, 30, 0, 0),
        dt(1700, 1, 1, 0, 0, 0, 0),
        dt(9999, 12, 31, 23, 59, 59, 999_999_999),
    ]
    .into_iter()
    .map(move |t| truncate_dt(t, precision))
}

fn random(ty: ColumnType, rng: &mut Rng) -> Value {
    match ty {
        ColumnType::Number { precision, scale } => {
            let digits = rng.below(precision.into()) + 1;
            let magnitude = (0..digits).fold(0_i128, |n, _| n * 10 + i128::from(rng.below(10)));
            let unscaled = if rng.below(2) == 0 {
                magnitude
            } else {
                -magnitude
            };
            Value::Number { unscaled, scale }
        }
        ColumnType::Float => Value::Float(f64::from_bits(rng.next())),
        ColumnType::Varchar => {
            const ALPHABET: &[char] = &[
                'a', 'b', 'c', 'x', 'y', 'z', 'A', 'B', 'Z', '0', '1', '9', ' ', '-', '_', '%',
                '\'', '"', '\\', 'é', 'ß', 'ñ', 'Ω', '中', '🚀', '\u{301}',
            ];
            let len = rng.below(25);
            Value::Varchar(
                (0..len)
                    .map(|_| ALPHABET[index(rng, ALPHABET.len())])
                    .collect(),
            )
        }
        ColumnType::Binary => {
            let len = rng.below(17);
            Value::Binary((0..len).map(|_| rng.next().to_le_bytes()[0]).collect())
        }
        ColumnType::Boolean => Value::Boolean(rng.below(2) == 1),
        ColumnType::Date => Value::Date(random_date(rng)),
        ColumnType::Time { precision } => Value::Time(random_time(rng, precision)),
        ColumnType::TimestampNtz { precision } => {
            Value::TimestampNtz(random_datetime(rng, precision))
        }
        ColumnType::TimestampLtz { precision } => {
            Value::TimestampLtz(random_datetime(rng, precision))
        }
        ColumnType::TimestampTz { precision } => {
            let t = random_datetime(rng, precision);
            let quarter_hours = i16::try_from(rng.below(113)).expect("below 113") - 56;
            Value::TimestampTz(t, quarter_hours * 15)
        }
        ColumnType::Variant => json_value(random_json(rng, 3)),
        ColumnType::Object => json_value(random_object(rng, 2)),
        ColumnType::Array => json_value(random_array(rng, 2)),
    }
}

fn random_json(rng: &mut Rng, depth: u32) -> Json {
    match rng.below(if depth == 0 { 4 } else { 6 }) {
        0 => Json::Null,
        1 => Json::Bool(rng.below(2) == 1),
        2 => json!(rng.next().cast_signed()),
        3 => {
            const WORDS: &[&str] = &["", "a", "Alpha", "naïve", "2024-02-29", "null", "🚀"];
            json!(WORDS[index(rng, WORDS.len())])
        }
        4 => random_array(rng, depth - 1),
        _ => random_object(rng, depth - 1),
    }
}

fn random_array(rng: &mut Rng, depth: u32) -> Json {
    let len = rng.below(4);
    Json::Array((0..len).map(|_| random_json(rng, depth)).collect())
}

fn random_object(rng: &mut Rng, depth: u32) -> Json {
    const KEYS: &[&str] = &["a", "b", "id", "name", "Name", "nested", "ünï"];
    let len = rng.below(4);
    Json::Object(
        (0..len)
            .map(|_| {
                (
                    KEYS[index(rng, KEYS.len())].to_string(),
                    random_json(rng, depth),
                )
            })
            .collect(),
    )
}

fn random_date(rng: &mut Rng) -> Date {
    let year = 1700 + i32::try_from(rng.below(601)).expect("below 601");
    let month = 1 + u8::try_from(rng.below(12)).expect("below 12");
    let day = 1 + u8::try_from(rng.below(days_in_month(year, month).into())).expect("below 32");
    Date { year, month, day }
}

fn random_time(rng: &mut Rng, precision: u8) -> Time {
    let mut part = |n| u8::try_from(rng.below(n)).expect("below 60");
    let (hour, minute, second) = (part(24), part(60), part(60));
    let nanos = u32::try_from(rng.below(1_000_000_000)).expect("below 10^9");
    Time {
        hour,
        minute,
        second,
        nanos: truncate(nanos, precision),
    }
}

fn random_datetime(rng: &mut Rng, precision: u8) -> DateTime {
    DateTime {
        date: random_date(rng),
        time: random_time(rng, precision),
    }
}

fn id(n: usize) -> Value {
    Value::Number {
        unscaled: i128::try_from(n).expect("row count fits i128"),
        scale: 0,
    }
}

fn json_value(v: Json) -> Value {
    Value::Json(
        v.try_into()
            .expect("generated JSON numbers are plain decimals"),
    )
}

fn column(name: impl Into<String>, ty: ColumnType) -> Column {
    Column {
        name: name.into(),
        ty,
    }
}

fn index(rng: &mut Rng, len: usize) -> usize {
    usize::try_from(rng.below(len as u64)).expect("index fits usize")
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

fn truncate(nanos: u32, precision: u8) -> u32 {
    let unit = 10_u32.pow(9 - u32::from(precision));
    nanos - nanos % unit
}

fn truncate_dt(t: DateTime, precision: u8) -> DateTime {
    DateTime {
        time: Time {
            nanos: truncate(t.time.nanos, precision),
            ..t.time
        },
        ..t
    }
}

fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn add_nanos(t: DateTime, nanos: u32) -> DateTime {
    let mut t = t;
    let total = u64::from(t.time.nanos) + u64::from(nanos);
    t.time.nanos = u32::try_from(total % 1_000_000_000).expect("below 10^9");
    if total < 1_000_000_000 {
        return t;
    }
    t.time.second += 1;
    if t.time.second < 60 {
        return t;
    }
    t.time.second = 0;
    t.time.minute += 1;
    if t.time.minute < 60 {
        return t;
    }
    t.time.minute = 0;
    t.time.hour += 1;
    if t.time.hour < 24 {
        return t;
    }
    t.time.hour = 0;
    t.date.day += 1;
    if t.date.day <= days_in_month(t.date.year, t.date.month) {
        return t;
    }
    t.date.day = 1;
    t.date.month += 1;
    if t.date.month <= 12 {
        return t;
    }
    t.date.month = 1;
    t.date.year += 1;
    t
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_nanos_carries_into_the_next_year() {
        assert_eq!(
            add_nanos(dt(1999, 12, 31, 23, 59, 59, 999_999_999), 1),
            dt(2000, 1, 1, 0, 0, 0, 0)
        );
        assert_eq!(
            add_nanos(dt(2024, 2, 28, 23, 59, 59, 999_000_000), 1_000_000),
            dt(2024, 2, 29, 0, 0, 0, 0)
        );
        assert_eq!(
            add_nanos(dt(2023, 2, 28, 23, 59, 59, 999_000_000), 1_000_000),
            dt(2023, 3, 1, 0, 0, 0, 0)
        );
    }

    #[test]
    fn rng_matches_the_reference_splitmix64_outputs_for_seed_0() {
        let mut rng = Rng(0);
        assert_eq!(rng.next(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(rng.next(), 0x6e78_9e6a_a1b9_65f4);
    }
}
