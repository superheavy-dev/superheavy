use superheavy_testdata::Value;

#[test]
fn float_text_matches_printf_17g_golden_values() {
    let golden = include_str!("float_canonical_golden.tsv");
    let mut checked = 0;
    for line in golden.lines() {
        let (bits, expected) = line.split_once('\t').expect("bits<TAB>text");
        let value = f64::from_bits(u64::from_str_radix(bits, 16).expect("hex bits"));
        assert_eq!(
            Value::Float(value).canonical_text().as_deref(),
            Some(expected),
            "bits {bits}"
        );
        checked += 1;
    }
    assert_eq!(checked, 1_580);
}
