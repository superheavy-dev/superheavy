use std::collections::BTreeSet;
use std::time::Duration;

use superheavy_core::{SourceInstant, Watermark};

pub(crate) struct Pinned<'a> {
    pub name: String,
    pub watermark: &'a Watermark,
    /// The instants the copy the last commit replaced equals the source at, when it can be read.
    pub retired: Option<&'a BTreeSet<SourceInstant>>,
    /// The stored state holds a write fence newer than the copy's read.
    pub fenced: bool,
    /// The source instant a write to the table that passed through this front door returned.
    pub written: Option<SourceInstant>,
    pub tolerance: Duration,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Common {
    pub instant: SourceInstant,
    pub staleness: Duration,
    /// Per table, in order, whether the statement reads the retired copy at `instant`.
    pub retired: Vec<bool>,
}

pub(crate) fn common_instant(
    tables: &[Pinned<'_>],
    now: SourceInstant,
) -> Result<Option<Common>, String> {
    let mut common: Option<BTreeSet<SourceInstant>> = None;
    for table in tables {
        if table.fenced {
            return Err(format!("write_fence:{}", table.name));
        }
        let Watermark::Copied { equal_at, .. } = table.watermark else {
            return Err(format!("stale:{}", table.name));
        };
        let mut known = equal_at.clone();
        known.extend(table.retired.into_iter().flatten());
        common = Some(match common {
            None => known,
            Some(so_far) => so_far.intersection(&known).copied().collect(),
        });
    }
    let Some(common) = common else {
        return Ok(None);
    };
    if common.is_empty() {
        return Err("no_common_instant".into());
    }
    let written = tables
        .iter()
        .filter_map(|t| t.written.map(|w| (w, t)))
        .max_by_key(|(w, _)| *w);
    let instant = common
        .iter()
        .rev()
        .find(|c| written.is_none_or(|(w, _)| **c > w))
        .copied();
    let Some(instant) = instant else {
        let (_, table) = written.expect("only a write can rule out every instant");
        return Err(format!("write_fence:{}", table.name));
    };
    let behind = u64::try_from(now.0.saturating_sub(instant.0)).unwrap_or(0);
    let staleness = Duration::from_nanos(behind);
    if let Some(table) = tables.iter().find(|t| staleness > t.tolerance) {
        return Err(format!("stale:{}", table.name));
    }
    let retired = tables
        .iter()
        .map(|t| matches!(t.watermark, Watermark::Copied { equal_at, .. } if !equal_at.contains(&instant)))
        .collect();
    Ok(Some(Common {
        instant,
        staleness,
        retired,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000_000;
    const TOLERANCE: Duration = Duration::from_secs(300);

    fn copied(at: &[i64]) -> Watermark {
        Watermark::Copied {
            source_version: None,
            equal_at: at.iter().map(|s| SourceInstant(s * S)).collect(),
        }
    }

    fn instant_of(
        tables: &[Pinned<'_>],
        now: SourceInstant,
    ) -> Result<Option<(SourceInstant, Duration)>, String> {
        common_instant(tables, now).map(|c| c.map(|c| (c.instant, c.staleness)))
    }

    fn pinned<'a>(name: &str, watermark: &'a Watermark) -> Pinned<'a> {
        Pinned {
            name: name.into(),
            watermark,
            retired: None,
            fenced: false,
            written: None,
            tolerance: TOLERANCE,
        }
    }

    #[test]
    fn several_tables_read_at_the_latest_instant_all_of_them_confirm() {
        let a = copied(&[100, 160, 220, 280]);
        let b = copied(&[160, 220, 250]);
        let got = instant_of(&[pinned("A", &a), pinned("B", &b)], SourceInstant(300 * S));
        assert_eq!(
            got,
            Ok(Some((SourceInstant(220 * S), Duration::from_secs(80))))
        );
    }

    #[test]
    fn a_table_with_a_replaced_copy_reads_it_at_an_instant_the_new_copy_lacks() {
        let recopied = copied(&[250]);
        let replaced: BTreeSet<_> = [100, 160].map(|s| SourceInstant(s * S)).into();
        let other = copied(&[100, 160, 220]);
        let mut a = pinned("A", &recopied);
        a.retired = Some(&replaced);
        let got = common_instant(&[a, pinned("B", &other)], SourceInstant(300 * S));
        assert_eq!(
            got,
            Ok(Some(Common {
                instant: SourceInstant(160 * S),
                staleness: Duration::from_secs(140),
                retired: vec![true, false],
            }))
        );

        let unconfirmed = copied(&[]);
        let mut alone = pinned("A", &unconfirmed);
        alone.retired = Some(&replaced);
        assert_eq!(
            instant_of(&[alone], SourceInstant(200 * S)),
            Ok(Some((SourceInstant(160 * S), Duration::from_secs(40))))
        );

        let mut both = pinned("A", &other);
        both.retired = Some(&replaced);
        assert_eq!(
            common_instant(&[both], SourceInstant(230 * S)).map(|c| c.map(|c| c.retired)),
            Ok(Some(vec![false]))
        );
    }

    #[test]
    fn tables_with_no_shared_instant_go_live() {
        let a = copied(&[100, 160]);
        let b = copied(&[130, 190]);
        assert_eq!(
            instant_of(&[pinned("A", &a), pinned("B", &b)], SourceInstant(200 * S)),
            Err("no_common_instant".into())
        );
    }

    #[test]
    fn the_tolerance_applies_to_the_common_instant_not_each_latest_one() {
        let a = copied(&[100, 500]);
        let b = copied(&[100, 490]);
        assert_eq!(
            instant_of(&[pinned("A", &a), pinned("B", &b)], SourceInstant(501 * S)),
            Err("stale:A".into())
        );
        let mut tight = pinned("A", &a);
        tight.tolerance = Duration::from_secs(60);
        assert_eq!(
            instant_of(&[tight], SourceInstant(561 * S)),
            Err("stale:A".into())
        );
        let mut tight = pinned("A", &a);
        tight.tolerance = Duration::from_secs(60);
        assert_eq!(
            instant_of(&[tight], SourceInstant(560 * S)),
            Ok(Some((SourceInstant(500 * S), Duration::from_secs(60))))
        );
    }

    #[test]
    fn an_unknown_watermark_or_a_stored_fence_goes_live() {
        let unknown = Watermark::Unknown {
            since: SourceInstant(0),
        };
        assert_eq!(
            instant_of(&[pinned("A", &unknown)], SourceInstant(0)),
            Err("stale:A".into())
        );
        let a = copied(&[100]);
        let mut fenced = pinned("A", &a);
        fenced.fenced = true;
        assert_eq!(
            instant_of(&[fenced], SourceInstant(100 * S)),
            Err("write_fence:A".into())
        );
    }

    #[test]
    fn a_write_through_the_front_door_needs_an_instant_after_it() {
        let a = copied(&[100, 160, 220]);
        let mut written = pinned("A", &a);
        written.written = Some(SourceInstant(170 * S));
        assert_eq!(
            instant_of(&[written], SourceInstant(230 * S)),
            Ok(Some((SourceInstant(220 * S), Duration::from_secs(10))))
        );
        let mut written = pinned("A", &a);
        written.written = Some(SourceInstant(220 * S));
        assert_eq!(
            instant_of(&[written], SourceInstant(230 * S)),
            Err("write_fence:A".into())
        );
    }

    #[test]
    fn a_statement_that_reads_no_table_has_no_instant() {
        assert_eq!(instant_of(&[], SourceInstant(0)), Ok(None));
    }
}
