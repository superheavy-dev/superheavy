use std::collections::{BTreeMap, BTreeSet};

use crate::{
    MirrorColumn, MirrorTable, ObjectPath, Observed, Poll, SourceId, SourceInstant, SourceVersion,
    StagedCopy, TableRef, Watermark,
};

/// What the mirror holds for one source table and the source instants it is known to equal.
///
/// Every mutation increases `revision`, so a stored state never returns to bytes it held
/// before and a conditional write against an old version of it always fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableState {
    pub table: TableRef,
    /// When the mirror started tracking the table.
    pub tracked_since: SourceInstant,
    pub revision: u64,
    pub copy: Option<CommittedCopy>,
    /// A copy in progress, and the version the copier expects it to read.
    pub copying: Option<CopyInProgress>,
    /// The send time of the first poll, or the copy's closing read, that saw the source differ
    /// from `copy`.
    pub behind_since: Option<SourceInstant>,
    /// The latest time a write to the table passed through Superheavy and returned. A copy
    /// that read the source before it is never served.
    pub write_fence: Option<SourceInstant>,
}

/// A committed mirror snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedCopy {
    pub mirror: MirrorTable,
    /// The snapshot's Iceberg metadata file.
    pub metadata: ObjectPath,
    pub columns: Vec<MirrorColumn>,
    pub rows: u64,
    /// The version the source reported both before and after the copy read it, or `None`
    /// when the two differed, so the version at the read is unknown and no poll can confirm
    /// the copy.
    pub source_version: Option<SourceVersion>,
    /// The instant the copy read.
    pub read_at: SourceInstant,
    /// The send time of the latest poll recorded in this state that saw `source_version`.
    /// Polls published later are added by [`TableState::watermark`].
    pub confirmed_at: Option<SourceInstant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyInProgress {
    /// The version the latest poll record held for the table when the copy began, or `None`
    /// if it held none.
    pub expected: Option<SourceVersion>,
    /// The send time of the first poll during the copy that saw another version. A disturbed
    /// copy still commits and equals the source at its read, but no poll can confirm it.
    pub disturbed_at: Option<SourceInstant>,
}

/// The latest complete poll of one source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PollRecord {
    pub source: SourceId,
    pub requested_at: SourceInstant,
    /// Every polled table's version, or `None` for a table the poll found missing.
    pub tables: BTreeMap<TableRef, Option<SourceVersion>>,
}

impl PollRecord {
    fn confirms(&self, copy: &CommittedCopy, table: &TableRef) -> bool {
        self.requested_at > copy.read_at
            && copy.source_version.is_some()
            && matches!(self.tables.get(table), Some(Some(v)) if Some(v) == copy.source_version.as_ref())
    }
}

/// What a poll changed in a table's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Observation {
    /// Nothing to store.
    Unchanged,
    /// The state changed and must be stored before the poll's record is published.
    Changed,
}

/// Why a copy could not be committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CommitRefused {
    #[error("no copy was begun on this state")]
    NotBegun,
}

/// A table's state together with its source's latest poll record, loaded record first. Every
/// change a poll up to that record saw is already in the state, so the pair can name instants;
/// a state loaded before the record cannot be paired with it. Only a catalog creates one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reading {
    pub(crate) latest: Option<PollRecord>,
    pub(crate) state: TableState,
}

impl Reading {
    pub fn state(&self) -> &TableState {
        &self.state
    }

    pub fn latest(&self) -> Option<&PollRecord> {
        self.latest.as_ref()
    }

    /// The source instants at which the mirror equals the source.
    pub fn watermark(&self) -> Watermark {
        self.state.watermark(self.latest.as_ref())
    }
}

impl TableState {
    pub fn new(table: TableRef, tracked_since: SourceInstant) -> Self {
        Self {
            table,
            tracked_since,
            revision: 0,
            copy: None,
            copying: None,
            behind_since: None,
            write_fence: None,
        }
    }

    fn watermark(&self, latest: Option<&PollRecord>) -> Watermark {
        let Some(copy) = &self.copy else {
            return Watermark::Unknown {
                since: self.tracked_since,
            };
        };
        let mut equal_at = BTreeSet::from([copy.read_at]);
        equal_at.extend(copy.confirmed_at);
        if let Some(record) = latest.filter(|r| {
            r.confirms(copy, &self.table) && self.behind_since.is_none_or(|b| r.requested_at < b)
        }) {
            equal_at.insert(record.requested_at);
        }
        Watermark::Copied {
            source_version: copy.source_version.clone(),
            equal_at,
        }
    }

    /// Whether a write that passed through Superheavy is newer than the copy's read.
    pub fn fenced(&self) -> bool {
        match (&self.copy, self.write_fence) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(copy), Some(fence)) => copy.read_at < fence,
        }
    }

    /// Applies one poll of this table. `latest` is the source's last published poll record,
    /// which this poll's record will replace.
    pub fn observe(&mut self, poll: &Poll, latest: Option<&PollRecord>) -> Observation {
        debug_assert_eq!(poll.table, self.table);
        let seen = match &poll.observed {
            Observed::Present { version, .. } => Some(version),
            Observed::Missing => None,
        };
        let mut changed = false;
        if let Some(copying) = &mut self.copying
            && copying.disturbed_at.is_none()
            && copying.expected.as_ref() != seen
        {
            copying.disturbed_at = Some(poll.requested_at);
            changed = true;
        }
        if let Some(copy) = &mut self.copy
            && seen != copy.source_version.as_ref()
            && self.behind_since.is_none()
        {
            if let Some(record) = latest.filter(|r| r.confirms(copy, &self.table)) {
                copy.confirmed_at = Some(record.requested_at);
            }
            self.behind_since = Some(poll.requested_at.max(copy.read_at));
            changed = true;
        }
        if !changed {
            return Observation::Unchanged;
        }
        self.revision += 1;
        Observation::Changed
    }

    /// Marks a copy as begun. `expected` is the table's version in the latest published poll
    /// record. The copier stores this state and commits against it. A poll that sees a
    /// different version before the commit marks the copy disturbed, which changes the stored
    /// state, so the copier's conditional write fails and it commits again on the reloaded
    /// state, now as a disturbed copy.
    pub fn begin_copy(&mut self, expected: Option<SourceVersion>) {
        self.copying = Some(CopyInProgress {
            expected,
            disturbed_at: None,
        });
        self.revision += 1;
    }

    /// Replaces the committed copy with a new snapshot of `staged`.
    ///
    /// The snapshot equals the source at its read time. Its version is known only when the
    /// reads before and after it agree, match the version the copy was begun against, and no
    /// poll saw another version during the copy; otherwise no poll can confirm it and the
    /// table stays behind. A change a poll recorded after the read stays recorded.
    pub fn commit(
        &mut self,
        staged: &StagedCopy,
        mirror: MirrorTable,
        metadata: ObjectPath,
    ) -> Result<(), CommitRefused> {
        debug_assert_eq!(mirror.table, self.table);
        let copying = self.copying.take().ok_or(CommitRefused::NotBegun)?;
        let known = staged.before == staged.after
            && copying.disturbed_at.is_none()
            && copying
                .expected
                .as_ref()
                .is_none_or(|expected| *expected == staged.before);
        let behind_after_read = self.behind_since.filter(|b| *b > staged.read_at);
        self.copy = Some(CommittedCopy {
            mirror,
            metadata,
            columns: staged.columns.clone(),
            rows: staged.rows,
            source_version: known.then(|| staged.before.clone()),
            read_at: staged.read_at,
            confirmed_at: None,
        });
        self.behind_since = behind_after_read.or_else(|| {
            (!known).then(|| copying.disturbed_at.unwrap_or(staged.after_requested_at))
        });
        self.revision += 1;
        Ok(())
    }

    /// Records a write to the table that passed through Superheavy and returned at `at`.
    pub fn fence(&mut self, at: SourceInstant) {
        self.write_fence = Some(self.write_fence.map_or(at, |f| f.max(at)));
        self.revision += 1;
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
            bytes: 0,
            files: Vec::new(),
        }
    }

    fn mirror() -> MirrorTable {
        MirrorTable {
            table: table(),
            iceberg: IcebergLocation("s3://b/t".into()),
            snapshot: SnapshotId(1),
        }
    }

    fn committed(read_at: i64, before: u8, after: u8, after_at: i64) -> TableState {
        let mut state = TableState::new(table(), SourceInstant(0));
        state.begin_copy(Some(v(before)));
        state
            .commit(
                &staged(read_at, before, after, after_at),
                mirror(),
                ObjectPath("m".into()),
            )
            .unwrap();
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

    fn equal_at(state: &TableState, latest: Option<&PollRecord>) -> Vec<i64> {
        let reading = Reading {
            latest: latest.cloned(),
            state: state.clone(),
        };
        match reading.watermark() {
            Watermark::Copied { equal_at, .. } => equal_at.iter().map(|t| t.0).collect(),
            Watermark::Unknown { .. } => panic!("not copied"),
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
    fn a_copy_equals_the_source_only_at_its_read() {
        let state = committed(10, 1, 1, 20);
        assert_eq!(equal_at(&state, None), vec![10]);
        assert!(!state.needs_copy());
        let moved = committed(10, 1, 2, 20);
        assert_eq!(equal_at(&moved, Some(&record(30, Some(1)))), vec![10]);
        assert_eq!(equal_at(&moved, Some(&record(30, Some(2)))), vec![10]);
        assert_eq!(moved.behind_since, Some(SourceInstant(20)));
        assert!(moved.needs_copy());
    }

    #[test]
    fn a_published_poll_that_saw_the_same_version_adds_its_instant() {
        let state = committed(10, 1, 1, 20);
        assert_eq!(equal_at(&state, Some(&record(30, Some(1)))), vec![10, 30]);
        assert_eq!(equal_at(&state, Some(&record(30, Some(2)))), vec![10]);
        assert_eq!(equal_at(&state, Some(&record(30, None))), vec![10]);
        assert_eq!(equal_at(&state, Some(&record(10, Some(1)))), vec![10]);
    }

    #[test]
    fn a_change_keeps_the_last_confirming_poll() {
        let mut state = committed(10, 1, 1, 20);
        assert_eq!(
            state.observe(&poll(30, Some(1)), None),
            Observation::Unchanged
        );
        let revision = state.revision;
        assert_eq!(
            state.observe(&poll(40, Some(2)), Some(&record(30, Some(1)))),
            Observation::Changed
        );
        assert!(state.revision > revision);
        assert_eq!(state.behind_since, Some(SourceInstant(40)));
        assert_eq!(equal_at(&state, Some(&record(40, Some(2)))), vec![10, 30]);
        assert_eq!(
            state.observe(&poll(50, Some(2)), Some(&record(40, Some(2)))),
            Observation::Unchanged
        );
    }

    #[test]
    fn a_poll_in_flight_across_the_copy_that_sees_another_version_blocks_confirmation() {
        let mut state = committed(10, 1, 1, 20);
        assert_eq!(
            state.observe(&poll(9, Some(1)), None),
            Observation::Unchanged
        );
        assert_eq!(state.observe(&poll(9, Some(2)), None), Observation::Changed);
        assert_eq!(state.behind_since, Some(SourceInstant(10)));
        assert_eq!(
            state.observe(&poll(30, Some(1)), Some(&record(9, Some(2)))),
            Observation::Unchanged
        );
        assert_eq!(equal_at(&state, Some(&record(30, Some(1)))), vec![10]);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_missing_table_falls_behind() {
        let mut state = committed(10, 1, 1, 20);
        assert_eq!(state.observe(&poll(30, None), None), Observation::Changed);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_poll_after_a_change_never_confirms_the_copy_again() {
        let mut state = committed(10, 1, 1, 12);
        assert_eq!(
            state.observe(&poll(20, Some(1)), None),
            Observation::Unchanged
        );
        let first = record(20, Some(1));
        assert_eq!(
            state.observe(&poll(30, Some(2)), Some(&first)),
            Observation::Changed
        );
        assert_eq!(
            state.observe(&poll(40, Some(1)), Some(&record(30, Some(2)))),
            Observation::Unchanged
        );
        assert_eq!(equal_at(&state, Some(&record(40, Some(1)))), vec![10, 20]);
        assert_eq!(equal_at(&state, Some(&first)), vec![10, 20]);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_disturbed_copy_commits_but_no_poll_can_confirm_it() {
        let mut state = committed(10, 1, 1, 20);
        state.begin_copy(Some(v(1)));
        assert_eq!(
            state.observe(&poll(30, Some(1)), None),
            Observation::Unchanged
        );
        assert_eq!(
            state.observe(&poll(35, Some(2)), None),
            Observation::Changed
        );
        assert_eq!(
            state.observe(&poll(40, Some(1)), None),
            Observation::Unchanged
        );
        state
            .commit(&staged(31, 1, 1, 33), mirror(), ObjectPath("m2".into()))
            .unwrap();
        assert_eq!(state.copy.as_ref().unwrap().source_version, None);
        assert_eq!(equal_at(&state, Some(&record(50, Some(1)))), vec![31]);
        assert!(state.needs_copy());
        let mut fresh = TableState::new(table(), SourceInstant(0));
        assert_eq!(
            fresh.commit(&staged(31, 1, 1, 33), mirror(), ObjectPath("m".into())),
            Err(CommitRefused::NotBegun)
        );
    }

    #[test]
    fn a_copy_that_read_an_unexpected_version_commits_unconfirmable() {
        let mut state = TableState::new(table(), SourceInstant(0));
        state.begin_copy(Some(v(1)));
        state
            .commit(&staged(10, 2, 2, 12), mirror(), ObjectPath("m".into()))
            .unwrap();
        assert_eq!(equal_at(&state, Some(&record(20, Some(2)))), vec![10]);
        assert!(state.needs_copy());
        let mut fresh = TableState::new(table(), SourceInstant(0));
        fresh.begin_copy(None);
        fresh
            .commit(&staged(10, 2, 2, 12), mirror(), ObjectPath("m".into()))
            .unwrap();
        assert_eq!(equal_at(&fresh, Some(&record(20, Some(2)))), vec![10, 20]);
    }

    #[test]
    fn a_copy_never_clears_a_change_seen_after_its_read() {
        let mut state = committed(10, 1, 1, 20);
        state.observe(&poll(40, Some(2)), None);
        state.begin_copy(Some(v(1)));
        state
            .commit(&staged(31, 1, 1, 32), mirror(), ObjectPath("m2".into()))
            .unwrap();
        assert_eq!(state.behind_since, Some(SourceInstant(40)));
        assert!(state.needs_copy());
    }

    #[test]
    fn a_new_copy_clears_behind() {
        let mut state = committed(10, 1, 1, 20);
        state.observe(&poll(30, Some(2)), None);
        state.begin_copy(Some(v(2)));
        state
            .commit(&staged(40, 2, 2, 45), mirror(), ObjectPath("m2".into()))
            .unwrap();
        assert_eq!(state.behind_since, None);
        assert_eq!(equal_at(&state, None), vec![40]);
    }

    #[test]
    fn a_write_fence_blocks_copies_that_read_before_it() {
        let mut state = committed(10, 1, 1, 20);
        state.fence(SourceInstant(15));
        state.fence(SourceInstant(12));
        assert_eq!(state.write_fence, Some(SourceInstant(15)));
        assert!(state.fenced());
        assert!(state.needs_copy());
        state.begin_copy(Some(v(1)));
        state
            .commit(&staged(15, 1, 1, 25), mirror(), ObjectPath("m".into()))
            .unwrap();
        assert!(!state.fenced());
        let mut uncopied = TableState::new(table(), SourceInstant(0));
        uncopied.fence(SourceInstant(1));
        assert!(uncopied.fenced());
    }
}
