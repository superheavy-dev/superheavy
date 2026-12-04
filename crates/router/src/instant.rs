use std::collections::BTreeSet;
use std::time::Duration;

use superheavy_core::{SourceInstant, Watermark};

/// One table a statement reads, as the freshness rule sees it.
pub(crate) struct Pinned<'a> {
    pub name: String,
    pub watermark: &'a Watermark,
    /// The stored state holds a write fence newer than the copy's read.
    pub fenced: bool,
    /// The source instant a write to the table that passed through this front door returned.
    pub written: Option<SourceInstant>,
    pub tolerance: Duration,
}

/// The instant every table in `tables` is known to equal the source at, and the answer's
/// staleness at `now`, or the reason the statement goes to Snowflake.
///
/// The instant is the latest one in the intersection of the tables' confirmed instants that
/// is later than every write that passed through this front door to one of them; the
/// staleness `now` minus that instant must be within every table's tolerance.
pub(crate) fn common_instant(
    tables: &[Pinned<'_>],
    now: SourceInstant,
) -> Result<Option<(SourceInstant, Duration)>, String> {
    let mut common: Option<BTreeSet<SourceInstant>> = None;
    for table in tables {
        if table.fenced {
            return Err(format!("write_fence:{}", table.name));
        }
        let Watermark::Copied { equal_at, .. } = table.watermark else {
            return Err(format!("stale:{}", table.name));
        };
        common = Some(match common {
            None => equal_at.clone(),
            Some(so_far) => so_far.intersection(equal_at).copied().collect(),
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
    Ok(Some((instant, staleness)))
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

    fn pinned<'a>(name: &str, watermark: &'a Watermark) -> Pinned<'a> {
        Pinned {
            name: name.into(),
            watermark,
            fenced: false,
            written: None,
            tolerance: TOLERANCE,
        }
    }

    #[test]
    fn several_tables_read_at_the_latest_instant_all_of_them_confirm() {
        let a = copied(&[100, 160, 220, 280]);
        let b = copied(&[160, 220, 250]);
        let got = common_instant(&[pinned("A", &a), pinned("B", &b)], SourceInstant(300 * S));
        assert_eq!(
            got,
            Ok(Some((SourceInstant(220 * S), Duration::from_secs(80))))
        );
    }

    #[test]
    fn tables_with_no_shared_instant_go_live() {
        let a = copied(&[100, 160]);
        let b = copied(&[130, 190]);
        assert_eq!(
            common_instant(&[pinned("A", &a), pinned("B", &b)], SourceInstant(200 * S)),
            Err("no_common_instant".into())
        );
    }

    #[test]
    fn the_tolerance_applies_to_the_common_instant_not_each_latest_one() {
        let a = copied(&[100, 500]);
        let b = copied(&[100, 490]);
        assert_eq!(
            common_instant(&[pinned("A", &a), pinned("B", &b)], SourceInstant(501 * S)),
            Err("stale:A".into())
        );
        let mut tight = pinned("A", &a);
        tight.tolerance = Duration::from_secs(60);
        assert_eq!(
            common_instant(&[tight], SourceInstant(561 * S)),
            Err("stale:A".into())
        );
        let mut tight = pinned("A", &a);
        tight.tolerance = Duration::from_secs(60);
        assert_eq!(
            common_instant(&[tight], SourceInstant(560 * S)),
            Ok(Some((SourceInstant(500 * S), Duration::from_secs(60))))
        );
    }

    #[test]
    fn an_unknown_watermark_or_a_stored_fence_goes_live() {
        let unknown = Watermark::Unknown {
            since: SourceInstant(0),
        };
        assert_eq!(
            common_instant(&[pinned("A", &unknown)], SourceInstant(0)),
            Err("stale:A".into())
        );
        let a = copied(&[100]);
        let mut fenced = pinned("A", &a);
        fenced.fenced = true;
        assert_eq!(
            common_instant(&[fenced], SourceInstant(100 * S)),
            Err("write_fence:A".into())
        );
    }

    #[test]
    fn a_write_through_the_front_door_needs_an_instant_after_it() {
        let a = copied(&[100, 160, 220]);
        let mut written = pinned("A", &a);
        written.written = Some(SourceInstant(170 * S));
        assert_eq!(
            common_instant(&[written], SourceInstant(230 * S)),
            Ok(Some((SourceInstant(220 * S), Duration::from_secs(10))))
        );
        let mut written = pinned("A", &a);
        written.written = Some(SourceInstant(220 * S));
        assert_eq!(
            common_instant(&[written], SourceInstant(230 * S)),
            Err("write_fence:A".into())
        );
    }

    #[test]
    fn a_statement_that_reads_no_table_has_no_instant() {
        assert_eq!(common_instant(&[], SourceInstant(0)), Ok(None));
    }
}
