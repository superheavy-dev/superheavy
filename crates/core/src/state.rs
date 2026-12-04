use std::collections::BTreeMap;

use crate::{
    MirrorColumn, MirrorTable, ObjectPath, Observed, Poll, SourceId, SourceInstant, SourceVersion,
    StagedCopy, TableRef, Watermark,
};

/// What the mirror holds for one source table, and over which source times it is known to
/// equal the source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableState {
    pub table: TableRef,
    /// When the mirror started tracking the table.
    pub tracked_since: SourceInstant,
    pub copy: Option<CommittedCopy>,
    /// The send time of the first poll, or the copy's closing read, that saw the source differ
    /// from `copy`. Coverage never extends past it.
    pub behind_since: Option<SourceInstant>,
    /// The latest time a write to the table passed through Superheavy and returned. A copy
    /// that read the source before it is never served.
    pub write_fence: Option<SourceInstant>,
}

/// A committed mirror snapshot and the source interval it equals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedCopy {
    pub mirror: MirrorTable,
    /// The snapshot's Iceberg metadata file.
    pub metadata: ObjectPath,
    pub columns: Vec<MirrorColumn>,
    pub rows: u64,
    pub source_version: SourceVersion,
    pub covered_from: SourceInstant,
    /// Coverage proven by the copy itself and by polls recorded in this state. Polls
    /// published later extend it through [`TableState::watermark`].
    pub covered_to: SourceInstant,
}

/// The latest complete poll of one source: every polled table's version, or `None` for a
/// table the poll found missing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PollRecord {
    pub source: SourceId,
    pub requested_at: SourceInstant,
    pub tables: BTreeMap<TableRef, Option<SourceVersion>>,
}

impl PollRecord {
    fn confirms(&self, copy: &CommittedCopy, table: &TableRef) -> bool {
        self.requested_at > copy.covered_to
            && matches!(self.tables.get(table), Some(Some(v)) if *v == copy.source_version)
    }
}

/// What a poll changed in a table's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Observation {
    /// Nothing to persist: the table is unchanged or was already behind.
    Unchanged,
    /// The table fell behind. The new state must be stored before any poll record that saw
    /// the change is published, so no reader extends coverage across the change.
    FellBehind,
    /// The table has no committed copy yet.
    NotCopied,
}

impl TableState {
    pub fn new(table: TableRef, tracked_since: SourceInstant) -> Self {
        Self {
            table,
            tracked_since,
            copy: None,
            behind_since: None,
            write_fence: None,
        }
    }

    /// The interval over which the mirror equals the source, given the latest published poll
    /// record of the table's source.
    pub fn watermark(&self, latest: Option<&PollRecord>) -> Watermark {
        let Some(copy) = &self.copy else {
            return Watermark::Unknown {
                since: self.tracked_since,
            };
        };
        let to = match latest {
            Some(record) if self.behind_since.is_none() && record.confirms(copy, &self.table) => {
                record.requested_at
            }
            _ => copy.covered_to,
        };
        Watermark::Covered {
            source_version: copy.source_version.clone(),
            from: copy.covered_from,
            to,
        }
    }

    /// Whether a write that passed through Superheavy is newer than the copy's read.
    pub fn fenced(&self) -> bool {
        match (&self.copy, self.write_fence) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(copy), Some(fence)) => copy.covered_from < fence,
        }
    }

    /// Applies one poll of this table. `latest` is the source's last published poll record,
    /// which this poll's record will replace.
    pub fn observe(&mut self, poll: &Poll, latest: Option<&PollRecord>) -> Observation {
        debug_assert_eq!(poll.table, self.table);
        let Some(copy) = &mut self.copy else {
            return Observation::NotCopied;
        };
        if self.behind_since.is_some() {
            return Observation::Unchanged;
        }
        if matches!(&poll.observed, Observed::Present { version, .. } if *version == copy.source_version)
        {
            return Observation::Unchanged;
        }
        if let Some(record) = latest.filter(|r| r.confirms(copy, &self.table)) {
            copy.covered_to = record.requested_at;
        }
        self.behind_since = Some(poll.requested_at);
        Observation::FellBehind
    }

    /// Replaces the committed copy with a new snapshot of `staged`.
    ///
    /// When the source's version moved during the copy, the snapshot still equals the source
    /// at its read time, so coverage is that instant alone and the table is behind from the
    /// closing read.
    pub fn commit(&mut self, staged: &StagedCopy, mirror: MirrorTable, metadata: ObjectPath) {
        debug_assert_eq!(mirror.table, self.table);
        let unchanged = staged.before == staged.after;
        self.copy = Some(CommittedCopy {
            mirror,
            metadata,
            columns: staged.columns.clone(),
            rows: staged.rows,
            source_version: staged.before.clone(),
            covered_from: staged.read_at,
            covered_to: if unchanged {
                staged.after_requested_at.max(staged.read_at)
            } else {
                staged.read_at
            },
        });
        self.behind_since = (!unchanged).then_some(staged.after_requested_at);
    }

    /// Records a write to the table that passed through Superheavy and returned at `at`.
    pub fn fence(&mut self, at: SourceInstant) {
        self.write_fence = Some(self.write_fence.map_or(at, |f| f.max(at)));
    }

    /// Whether the table needs a new copy.
    pub fn needs_copy(&self) -> bool {
        self.copy.is_none() || self.behind_since.is_some() || self.fenced()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IcebergLocation, Ident, SnapshotId};

    fn table() -> TableRef {
        TableRef {
            source: SourceId("acct".into()),
            path: vec![Ident("DB".into()), Ident("S".into()), Ident("T".into())],
        }
    }

    fn v(n: u8) -> SourceVersion {
        SourceVersion::new(vec![n])
    }

    fn staged(read_at: i64, before: u8, after: u8, after_at: i64) -> StagedCopy {
        StagedCopy {
            read_at: SourceInstant(read_at),
            before: v(before),
            after: v(after),
            after_requested_at: SourceInstant(after_at),
            columns: Vec::new(),
            rows: 3,
            files: Vec::new(),
        }
    }

    fn committed(read_at: i64, before: u8, after: u8, after_at: i64) -> TableState {
        let mut state = TableState::new(table(), SourceInstant(0));
        state.commit(
            &staged(read_at, before, after, after_at),
            MirrorTable {
                table: table(),
                iceberg: IcebergLocation("s3://b/t".into()),
                snapshot: SnapshotId(1),
            },
            ObjectPath("t/metadata/v1.json".into()),
        );
        state
    }

    fn poll(at: i64, version: Option<u8>) -> Poll {
        Poll {
            table: table(),
            requested_at: SourceInstant(at),
            observed: version.map_or(Observed::Missing, |n| Observed::Present {
                version: v(n),
                rows: 3,
            }),
        }
    }

    fn record(at: i64, version: Option<u8>) -> PollRecord {
        PollRecord {
            source: SourceId("acct".into()),
            requested_at: SourceInstant(at),
            tables: BTreeMap::from([(table(), version.map(v))]),
        }
    }

    fn covered(state: &TableState, latest: Option<&PollRecord>) -> (i64, i64) {
        match state.watermark(latest) {
            Watermark::Covered { from, to, .. } => (from.0, to.0),
            Watermark::Unknown { .. } => panic!("not covered"),
        }
    }

    #[test]
    fn an_uncopied_table_is_unknown() {
        let state = TableState::new(table(), SourceInstant(5));
        assert_eq!(
            state.watermark(None),
            Watermark::Unknown {
                since: SourceInstant(5)
            }
        );
        assert!(state.needs_copy());
    }

    #[test]
    fn an_unchanged_copy_covers_through_its_closing_read() {
        let state = committed(10, 1, 1, 20);
        assert_eq!(covered(&state, None), (10, 20));
        assert!(!state.needs_copy());
    }

    #[test]
    fn a_copy_whose_source_moved_covers_only_its_read_time() {
        let state = committed(10, 1, 2, 20);
        assert_eq!(covered(&state, None), (10, 10));
        assert_eq!(covered(&state, Some(&record(30, Some(1)))), (10, 10));
        assert_eq!(state.behind_since, Some(SourceInstant(20)));
        assert!(state.needs_copy());
    }

    #[test]
    fn a_published_poll_that_saw_the_same_version_extends_coverage() {
        let mut state = committed(10, 1, 1, 20);
        assert_eq!(
            state.observe(&poll(30, Some(1)), None),
            Observation::Unchanged
        );
        assert_eq!(covered(&state, Some(&record(30, Some(1)))), (10, 30));
        assert_eq!(covered(&state, Some(&record(30, Some(2)))), (10, 20));
        assert_eq!(covered(&state, Some(&record(30, None))), (10, 20));
        assert_eq!(covered(&state, Some(&record(15, Some(1)))), (10, 20));
    }

    #[test]
    fn a_change_stops_coverage_at_the_last_confirming_poll() {
        let mut state = committed(10, 1, 1, 20);
        let last_good = record(30, Some(1));
        assert_eq!(
            state.observe(&poll(40, Some(2)), Some(&last_good)),
            Observation::FellBehind
        );
        assert_eq!(state.behind_since, Some(SourceInstant(40)));
        assert_eq!(covered(&state, None), (10, 30));
        assert_eq!(covered(&state, Some(&record(50, Some(1)))), (10, 30));
        assert_eq!(
            state.observe(&poll(50, Some(1)), Some(&record(40, Some(2)))),
            Observation::Unchanged
        );
        assert_eq!(covered(&state, Some(&record(50, Some(1)))), (10, 30));
    }

    #[test]
    fn a_missing_table_falls_behind() {
        let mut state = committed(10, 1, 1, 20);
        assert_eq!(
            state.observe(&poll(30, None), None),
            Observation::FellBehind
        );
        assert_eq!(covered(&state, None), (10, 20));
    }

    #[test]
    fn a_new_copy_clears_behind() {
        let mut state = committed(10, 1, 1, 20);
        state.observe(&poll(30, Some(2)), None);
        state.commit(
            &staged(40, 2, 2, 45),
            state.copy.as_ref().unwrap().mirror.clone(),
            ObjectPath("t/metadata/v2.json".into()),
        );
        assert_eq!(state.behind_since, None);
        assert_eq!(covered(&state, None), (40, 45));
    }

    #[test]
    fn a_write_fence_blocks_copies_that_read_before_it() {
        let mut state = committed(10, 1, 1, 20);
        state.fence(SourceInstant(15));
        state.fence(SourceInstant(12));
        assert_eq!(state.write_fence, Some(SourceInstant(15)));
        assert!(state.fenced());
        assert!(state.needs_copy());
        state.commit(
            &staged(15, 1, 1, 25),
            state.copy.as_ref().unwrap().mirror.clone(),
            ObjectPath("m".into()),
        );
        assert!(!state.fenced());
        let mut uncopied = TableState::new(table(), SourceInstant(0));
        uncopied.fence(SourceInstant(1));
        assert!(uncopied.fenced());
    }
}
