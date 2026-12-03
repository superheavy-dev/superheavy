use sha2::{Digest as _, Sha256};

use crate::Table;

/// An order-independent digest of a table's rows.
///
/// Each row hashes to SHA-256 (lowercase hex) of its fields joined with `,`, where a field is
/// `n` for SQL NULL and otherwise the SHA-256 hex of the value's
/// [canonical text](crate::Value::canonical_text). The digest is the row count plus two sums
/// over all rows: of the row hash's first 16 hex digits, and of its next 16 hex digits, each
/// read as an unsigned 64-bit integer. Sums make it independent of row order while still
/// counting duplicate rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Digest {
    pub rows: u64,
    pub sum_high: u128,
    pub sum_low: u128,
}

pub fn digest(table: &Table) -> Digest {
    table.rows.iter().fold(
        Digest {
            rows: 0,
            sum_high: 0,
            sum_low: 0,
        },
        |acc, row| {
            let fields: Vec<String> = row
                .iter()
                .map(|v| {
                    v.canonical_text()
                        .map_or_else(|| "n".into(), |t| sha256_hex(&t))
                })
                .collect();
            let row_hash = sha256_hex(&fields.join(","));
            let lane = |range: std::ops::Range<usize>| {
                u128::from(u64::from_str_radix(&row_hash[range], 16).expect("hex digest"))
            };
            Digest {
                rows: acc.rows + 1,
                sum_high: acc.sum_high + lane(0..16),
                sum_low: acc.sum_low + lane(16..32),
            }
        },
    )
}

fn sha256_hex(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, ColumnType, Value};

    fn table(rows: Vec<Vec<Value>>) -> Table {
        Table {
            name: "T".into(),
            columns: vec![
                Column {
                    name: "A".into(),
                    ty: ColumnType::Varchar,
                },
                Column {
                    name: "B".into(),
                    ty: ColumnType::Varchar,
                },
            ],
            rows,
        }
    }

    #[test]
    fn matches_a_digest_computed_with_shasum() {
        // printf '%s,n' "$(printf '' | shasum -a 256 | cut -c1-64)" | shasum -a 256
        let d = digest(&table(vec![vec![
            Value::Varchar(String::new()),
            Value::Null,
        ]]));
        assert_eq!(
            d,
            Digest {
                rows: 1,
                sum_high: 0xabc6_7fda_994d_d116,
                sum_low: 0x581c_3d94_9c88_f8cd,
            }
        );
    }

    #[test]
    fn ignores_row_order_and_counts_duplicates() {
        let a = vec![Value::Varchar("a".into()), Value::Null];
        let b = vec![Value::Null, Value::Varchar("a".into())];
        let ab = digest(&table(vec![a.clone(), b.clone()]));
        assert_eq!(ab, digest(&table(vec![b.clone(), a.clone()])));
        assert_ne!(ab, digest(&table(vec![a.clone(), a.clone()])));
        assert_ne!(ab, digest(&table(vec![a, b.clone(), b])));
    }

    #[test]
    fn separates_null_from_text() {
        let null = digest(&table(vec![vec![Value::Null, Value::Null]]));
        let n = digest(&table(vec![vec![Value::Varchar("n".into()), Value::Null]]));
        let empty = digest(&table(vec![vec![
            Value::Varchar(String::new()),
            Value::Null,
        ]]));
        assert_ne!(null, n);
        assert_ne!(null, empty);
    }
}
