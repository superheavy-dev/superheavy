use std::collections::BTreeMap;

use superheavy_testdata::{
    Column, ColumnType, Json, JsonNumber, SEED, Table, Value, digest, generate,
};

#[test]
fn type_matrix_includes_every_time_precision() {
    let tables = generate(SEED);
    let time_precisions: Vec<_> = tables[0]
        .columns
        .iter()
        .filter_map(|c| match c.ty {
            ColumnType::Time { precision } => Some(precision),
            _ => None,
        })
        .collect();
    assert_eq!(time_precisions, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
}

fn variant_table(doc: Json) -> Table {
    Table {
        name: "T".into(),
        columns: vec![Column {
            name: "DOC".into(),
            ty: ColumnType::Variant,
        }],
        rows: vec![vec![Value::Json(doc)]],
    }
}

fn number(text: &str) -> Json {
    Json::Number(JsonNumber::new(text).unwrap())
}

fn object(key: &str, value: Json) -> Json {
    Json::Object(BTreeMap::from([(key.to_string(), value)]))
}

#[test]
fn digest_detects_exact_variant_decimal_changes() {
    let a = variant_table(object("k", number("1.00000000000000001")));
    let b = variant_table(object("k", number("1.00000000000000002")));
    assert_ne!(digest(&a), digest(&b));
}

#[test]
fn digest_distinguishes_variant_decimal_from_double() {
    let digest_of = |text| digest(&variant_table(number(text)));
    assert_ne!(digest_of("12.5"), digest_of("1.25e1"));
    assert_ne!(digest_of("12.5"), digest_of("12.50"));
}

#[test]
fn digest_keeps_object_shape() {
    let object = variant_table(object(
        "$serde_json::private::Number",
        Json::String("12.5".into()),
    ));
    assert_ne!(digest(&object), digest(&variant_table(number("12.5"))));
}
