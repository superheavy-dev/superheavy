use std::path::Path;

use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::statistics::Statistics;
use superheavy_core::{MirrorColumn, MirrorType};

use crate::{ColumnStats, Error};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Bound {
    Int(i128),
    Bytes(Vec<u8>),
}

pub(crate) fn read(
    file: &Path,
    columns: &[MirrorColumn],
) -> Result<(u64, Vec<ColumnStats>), Error> {
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&std::fs::File::open(file)?)?;
    let rows = u64::try_from(metadata.file_metadata().num_rows()).unwrap_or(0);
    let stats = columns
        .iter()
        .enumerate()
        .map(|(i, column)| {
            let mut out = ColumnStats {
                field_id: i32::try_from(i + 1).expect("fewer than 2^31 columns"),
                bytes: 0,
                values: 0,
                nulls: Some(0),
                lower: None,
                upper: None,
            };
            let mut lower: Option<Option<Bound>> = None;
            let mut upper: Option<Option<Bound>> = None;
            for group in metadata.row_groups() {
                let chunk = group.column(i);
                out.bytes += u64::try_from(chunk.compressed_size()).unwrap_or(0);
                let values = u64::try_from(chunk.num_values()).unwrap_or(0);
                out.values += values;
                let stats = chunk.statistics();
                let nulls = stats.and_then(Statistics::null_count_opt);
                out.nulls = out.nulls.zip(nulls).map(|(a, b)| a + b);
                if nulls == Some(values) {
                    continue;
                }
                let (min, max) = stats.map_or((None, None), |s| bounds(&column.mirror_type, s));
                lower = Some(match (lower, min) {
                    (None, min) => min,
                    (Some(Some(a)), Some(b)) => Some(a.min(b)),
                    _ => None,
                });
                upper = Some(match (upper, max) {
                    (None, max) => max,
                    (Some(Some(a)), Some(b)) => Some(a.max(b)),
                    _ => None,
                });
            }
            out.lower = lower.flatten().map(|b| encode(&column.mirror_type, b));
            out.upper = upper.flatten().map(|b| encode(&column.mirror_type, b));
            out
        })
        .collect();
    Ok((rows, stats))
}

fn bounds(ty: &MirrorType, stats: &Statistics) -> (Option<Bound>, Option<Bound>) {
    let ints = |min: Option<i128>, max: Option<i128>| (min.map(Bound::Int), max.map(Bound::Int));
    match (ty, stats) {
        (MirrorType::Double, _) => (None, None),
        (_, Statistics::Boolean(s)) => ints(
            s.min_opt().map(|v| i128::from(*v)),
            s.max_opt().map(|v| i128::from(*v)),
        ),
        (_, Statistics::Int32(s)) => ints(
            s.min_opt().map(|v| i128::from(*v)),
            s.max_opt().map(|v| i128::from(*v)),
        ),
        (_, Statistics::Int64(s)) => ints(
            s.min_opt().map(|v| i128::from(*v)),
            s.max_opt().map(|v| i128::from(*v)),
        ),
        (MirrorType::Decimal { .. }, Statistics::FixedLenByteArray(s)) => ints(
            s.min_bytes_opt().and_then(big_endian),
            s.max_bytes_opt().and_then(big_endian),
        ),
        (MirrorType::String | MirrorType::Json | MirrorType::Binary, Statistics::ByteArray(s)) => (
            s.min_bytes_opt().map(|b| Bound::Bytes(b.to_vec())),
            s.max_bytes_opt()
                .filter(|_| s.max_is_exact())
                .map(|b| Bound::Bytes(b.to_vec())),
        ),
        _ => (None, None),
    }
}

fn big_endian(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if bytes[0] & 0x80 == 0 { 0 } else { 0xff };
    let mut full = [fill; 16];
    full[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(full))
}

fn encode(ty: &MirrorType, bound: Bound) -> Vec<u8> {
    match (ty, bound) {
        (_, Bound::Bytes(bytes)) => bytes,
        (MirrorType::Boolean, Bound::Int(v)) => vec![u8::from(v != 0)],
        (MirrorType::Date | MirrorType::OffsetMinutes { .. }, Bound::Int(v)) => i32::try_from(v)
            .expect("from an INT32 statistic")
            .to_le_bytes()
            .to_vec(),
        (MirrorType::Decimal { .. }, Bound::Int(v)) => {
            let full = v.to_be_bytes();
            let sign = if v < 0 { 0xff } else { 0 };
            let skip = full
                .windows(2)
                .take_while(|w| w[0] == sign && (w[1] & 0x80 == sign & 0x80))
                .count();
            full[skip..].to_vec()
        }
        (_, Bound::Int(v)) => i64::try_from(v)
            .expect("from an INT64 statistic")
            .to_le_bytes()
            .to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_bounds_use_the_fewest_twos_complement_bytes() {
        let dec = MirrorType::Decimal {
            precision: 38,
            scale: 0,
        };
        let e = |v| encode(&dec, Bound::Int(v));
        assert_eq!(e(0), vec![0x00]);
        assert_eq!(e(127), vec![0x7f]);
        assert_eq!(e(128), vec![0x00, 0x80]);
        assert_eq!(e(-1), vec![0xff]);
        assert_eq!(e(-128), vec![0x80]);
        assert_eq!(e(-129), vec![0xff, 0x7f]);
        assert_eq!(e(i128::MAX).len(), 16);
        assert_eq!(big_endian(&[0xff, 0x7f]), Some(-129));
        assert_eq!(big_endian(&[0x00, 0x80]), Some(128));
    }
}
