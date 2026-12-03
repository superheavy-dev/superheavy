use superheavy_testdata::{Column, ColumnType, SEED, Table, Value, digest, generate};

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

fn variant_table(doc: &str) -> Table {
    Table {
        name: "T".into(),
        columns: vec![Column {
            name: "DOC".into(),
            ty: ColumnType::Variant,
        }],
        rows: vec![vec![Value::Json(serde_json::from_str(doc).unwrap())]],
    }
}

#[test]
fn digest_detects_exact_variant_decimal_changes() {
    let a = variant_table(r#"{"k":1.00000000000000001}"#);
    let b = variant_table(r#"{"k":1.00000000000000002}"#);
    assert_ne!(digest(&a), digest(&b));
}

#[test]
fn digest_distinguishes_variant_decimal_from_double() {
    assert_ne!(
        digest(&variant_table("12.5")),
        digest(&variant_table("1.25e1"))
    );
    assert_ne!(
        digest(&variant_table("12.5")),
        digest(&variant_table("12.50"))
    );
}
