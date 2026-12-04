use std::collections::{BTreeMap, BTreeSet};

use crate::{
    MirrorColumn, MirrorTable, ObjectPath, Observed, Poll, SourceId, SourceInstant, SourceVersion,
    StagedCopy, TableRef, Watermark,
};

/// Observations a copy in progress keeps before it gives up on knowing its version.
const MAX_SEEN: usize = 256;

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
    pub copying: Option<CopyInProgress>,
    /// The earliest instant after the copy's opening read at which a read of the source saw
    /// another version than `copy`'s, whatever order the reads arrived in. No instant from it
    /// on is claimed.
    pub changed_at: Option<SourceInstant>,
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
    /// The version the source reported at every read from the copy's opening read to its
    /// closing read, or `None` when any of them differed, so no later read can confirm the
    /// copy.
    pub source_version: Option<SourceVersion>,
    /// The instant of the copy's opening read.
    pub opened_at: SourceInstant,
    /// The instant the copy read.
    pub read_at: SourceInstant,
    /// The latest instant recorded in this state at which a read saw `source_version`. The
    /// latest poll record supplies a newer one (see [`Reading::watermark`]).
    pub confirmed_at: Option<SourceInstant>,
}

/// A read of one table's version: the version, or `None` if the table was missing, and the
/// source instant the reading statement took it at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sighting {
    pub at: SourceInstant,
    pub version: Option<SourceVersion>,
    /// Whether the read may add `at` to the instants a copy with the same version equals the
    /// source. A read that may not still counts when it saw another version.
    pub confirms: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyInProgress {
    /// The copy's opening read, recorded before the copy reads any data.
    pub opened: Option<Sighting>,
    /// Every poll that arrived while the copy was in progress, in arrival order.
    pub seen: Vec<Sighting>,
    /// More than [`MAX_SEEN`] polls arrived; the copy commits with no known version.
    pub overflowed: bool,
}

/// The latest complete poll of one source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PollRecord {
    pub source: SourceId,
    /// When the poll was sent. Only scheduling uses it; claims use each table's sighting.
    pub requested_at: SourceInstant,
    pub tables: BTreeMap<TableRef, Sighting>,
}

impl PollRecord {
    fn confirmation(&self, copy: &CommittedCopy, table: &TableRef) -> Option<SourceInstant> {
        let sighting = self.tables.get(table)?;
        (sighting.confirms
            && sighting.at > copy.read_at
            && copy.source_version.is_some()
            && sighting.version == copy.source_version)
            .then_some(sighting.at)
    }
}

/// What a read changed in a table's state.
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
    #[error("the copy's opening read was not recorded before it committed")]
    NotOpened,
}

/// A table's state together with its source's latest poll record, loaded record first. Every
/// poll applied before that record was published is already in the state, so the pair can name instants; a state
/// loaded before the record cannot be paired with it. Only a catalog creates one.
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
            changed_at: None,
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
        equal_at.extend(
            latest
                .and_then(|r| r.confirmation(copy, &self.table))
                .filter(|t| self.changed_at.is_none_or(|c| *t < c)),
        );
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

    /// Applies one poll of this table, by the instant it read the table rather than the order
    /// polls arrive in. `latest` is the source's last published poll record, which this poll's
    /// record will replace.
    pub fn observe(&mut self, poll: &Poll, latest: Option<&PollRecord>) -> Observation {
        debug_assert_eq!(poll.table, self.table);
        let sighting = Sighting {
            at: poll.observed_at,
            version: match &poll.observed {
                Observed::Present { version, .. } => Some(version.clone()),
                Observed::Missing => None,
            },
            confirms: poll.confirms,
        };
        let mut changed = false;
        if let Some(copying) = &mut self.copying {
            if copying.seen.len() < MAX_SEEN {
                copying.seen.push(sighting.clone());
            } else {
                copying.overflowed = true;
            }
            changed = true;
        }
        changed |= self.apply(&sighting, latest);
        if !changed {
            return Observation::Unchanged;
        }
        self.revision += 1;
        Observation::Changed
    }

    /// Records a read that saw another version than the committed copy's. The record about to
    /// be replaced keeps its confirmation in the state if it predates the change.
    fn apply(&mut self, sighting: &Sighting, replaced: Option<&PollRecord>) -> bool {
        let Some(copy) = &mut self.copy else {
            return false;
        };
        if sighting.at <= copy.opened_at
            || (copy.source_version.is_some() && sighting.version == copy.source_version)
            || self.changed_at.is_some_and(|c| c <= sighting.at)
        {
            return false;
        }
        copy.confirmed_at = copy
            .confirmed_at
            .into_iter()
            .chain(replaced.and_then(|r| r.confirmation(copy, &self.table)))
            .filter(|t| *t < sighting.at)
            .max();
        self.changed_at = Some(sighting.at);
        true
    }

    /// Marks a copy as begun. The copier stores this state, takes its opening read, records it
    /// with [`TableState::open_copy`] and commits against the stored state; every poll that
    /// arrives meanwhile changes the stored state, so the copier's conditional writes fail and
    /// it retries them on the reloaded state.
    pub fn begin_copy(&mut self) {
        self.copying = Some(CopyInProgress {
            opened: None,
            seen: Vec::new(),
            overflowed: false,
        });
        self.revision += 1;
    }

    /// Records the copy's opening read. It also counts as a read of the committed copy, so an
    /// opening read that saw a change stops every later confirmation of the old copy.
    pub fn open_copy(&mut self, opened: Sighting) -> Result<(), CommitRefused> {
        let copying = self.copying.as_mut().ok_or(CommitRefused::NotBegun)?;
        copying.opened = Some(opened.clone());
        self.apply(&opened, None);
        self.revision += 1;
        Ok(())
    }

    /// Replaces the committed copy with a new snapshot of `staged`.
    ///
    /// The snapshot equals the source at its read. Its version is known only when the opening
    /// and closing reads agree and every poll read between them saw the same version;
    /// otherwise no later read can confirm it and the table stays changed. Polls that arrived
    /// during the copy are applied to the new snapshot by the instants they read at.
    pub fn commit(
        &mut self,
        staged: &StagedCopy,
        mirror: MirrorTable,
        metadata: ObjectPath,
    ) -> Result<(), CommitRefused> {
        debug_assert_eq!(mirror.table, self.table);
        let copying = self.copying.as_ref().ok_or(CommitRefused::NotBegun)?;
        let Some(opened) = copying
            .opened
            .clone()
            .filter(|o| o.at == staged.before_at && o.version.as_ref() == Some(&staged.before))
        else {
            return Err(CommitRefused::NotOpened);
        };
        let copying = self.copying.take().expect("checked above");
        let known = staged.before == staged.after
            && !copying.overflowed
            && copying.seen.iter().all(|s| {
                s.at < staged.before_at || s.at > staged.after_at || s.version == opened.version
            });
        let version = known.then(|| staged.before.clone());
        let changed = copying
            .seen
            .iter()
            .filter(|s| s.at > staged.before_at && (version.is_none() || s.version != version))
            .map(|s| s.at)
            .chain((!known).then_some(staged.after_at))
            .chain(self.changed_at.filter(|c| *c > staged.before_at))
            .min();
        let confirmed = copying
            .seen
            .iter()
            .filter(|s| {
                s.confirms
                    && version.is_some()
                    && s.version == version
                    && s.at > staged.read_at
                    && changed.is_none_or(|c| s.at < c)
            })
            .map(|s| s.at)
            .max();
        self.copy = Some(CommittedCopy {
            mirror,
            metadata,
            columns: staged.columns.clone(),
            rows: staged.rows,
            source_version: version,
            opened_at: staged.before_at,
            read_at: staged.read_at,
            confirmed_at: confirmed,
        });
        self.changed_at = changed;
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
        self.copy.is_none() || self.changed_at.is_some() || self.fenced()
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

    fn seen(at: i64, version: u8) -> Sighting {
        Sighting {
            at: SourceInstant(at),
            version: Some(v(version)),
            confirms: false,
        }
    }

    fn staged(before: (i64, u8), read_at: i64, after: (i64, u8)) -> StagedCopy {
        StagedCopy {
            read_at: SourceInstant(read_at),
            before: v(before.1),
            before_at: SourceInstant(before.0),
            after: v(after.1),
            after_at: SourceInstant(after.0),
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

    fn copy(state: &mut TableState, staged: &StagedCopy) {
        state.begin_copy();
        state
            .open_copy(seen(staged.before_at.0, staged.before.as_bytes()[0]))
            .unwrap();
        state
            .commit(staged, mirror(), ObjectPath("m".into()))
            .unwrap();
    }

    fn committed(read_at: i64, before: u8, after: u8, after_at: i64) -> TableState {
        let mut state = TableState::new(table(), SourceInstant(0));
        copy(
            &mut state,
            &staged((read_at - 1, before), read_at, (after_at, after)),
        );
        state
    }

    fn poll(at: i64, version: Option<u8>) -> Poll {
        Poll {
            table: table(),
            requested_at: SourceInstant(at - 5),
            observed_at: SourceInstant(at),
            confirms: true,
            observed: version.map_or(Observed::Missing, |n| Observed::Present {
                version: v(n),
                rows: 3,
            }),
        }
    }

    fn record(at: i64, version: Option<u8>) -> PollRecord {
        PollRecord {
            source: SourceId("acct".into()),
            requested_at: SourceInstant(at - 5),
            tables: BTreeMap::from([(
                table(),
                Sighting {
                    at: SourceInstant(at),
                    version: version.map(v),
                    confirms: true,
                },
            )]),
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
        assert_eq!(moved.changed_at, Some(SourceInstant(20)));
        assert!(moved.needs_copy());
    }

    #[test]
    fn a_published_poll_that_saw_the_same_version_adds_the_instant_it_read() {
        let state = committed(10, 1, 1, 20);
        assert_eq!(equal_at(&state, Some(&record(30, Some(1)))), vec![10, 30]);
        assert_eq!(equal_at(&state, Some(&record(30, Some(2)))), vec![10]);
        assert_eq!(equal_at(&state, Some(&record(30, None))), vec![10]);
        assert_eq!(equal_at(&state, Some(&record(10, Some(1)))), vec![10]);
        assert_eq!(equal_at(&state, Some(&record(9, Some(1)))), vec![10]);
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
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        assert_eq!(equal_at(&state, Some(&record(40, Some(2)))), vec![10, 30]);
        assert_eq!(
            state.observe(&poll(50, Some(2)), Some(&record(40, Some(2)))),
            Observation::Unchanged
        );
    }

    #[test]
    fn polls_apply_by_the_instant_they_read_not_the_order_they_arrive() {
        let mut state = committed(10, 1, 1, 20);
        let later = record(30, Some(1));
        assert_eq!(
            state.observe(&poll(25, Some(2)), Some(&later)),
            Observation::Changed
        );
        assert_eq!(state.changed_at, Some(SourceInstant(25)));
        assert_eq!(state.copy.as_ref().unwrap().confirmed_at, None);
        assert_eq!(equal_at(&state, Some(&record(25, Some(2)))), vec![10]);
        assert_eq!(equal_at(&state, Some(&later)), vec![10]);
        assert_eq!(
            state.observe(&poll(22, Some(1)), Some(&record(25, Some(2)))),
            Observation::Unchanged
        );
        assert_eq!(equal_at(&state, Some(&record(22, Some(1)))), vec![10, 22]);
        assert_eq!(
            state.observe(&poll(15, None), Some(&record(22, Some(1)))),
            Observation::Changed
        );
        assert_eq!(state.changed_at, Some(SourceInstant(15)));
        assert_eq!(equal_at(&state, Some(&record(22, Some(1)))), vec![10]);
    }

    #[test]
    fn a_poll_that_read_before_the_copy_changes_nothing() {
        let mut state = committed(10, 1, 1, 20);
        assert_eq!(
            state.observe(&poll(8, Some(2)), None),
            Observation::Unchanged
        );
        assert_eq!(state.observe(&poll(9, None), None), Observation::Unchanged);
        assert_eq!(state.changed_at, None);
        assert_eq!(equal_at(&state, Some(&record(30, Some(1)))), vec![10, 30]);
    }

    #[test]
    fn a_late_poll_between_the_opening_read_and_the_read_that_saw_another_version_stops_confirmation()
     {
        let mut state = TableState::new(table(), SourceInstant(0));
        copy(&mut state, &staged((10, 1), 14, (16, 1)));
        assert_eq!(equal_at(&state, Some(&record(30, Some(1)))), vec![14, 30]);
        assert_eq!(
            state.observe(&poll(10, Some(2)), None),
            Observation::Unchanged
        );
        assert_eq!(
            state.observe(&poll(12, Some(2)), None),
            Observation::Changed
        );
        assert_eq!(equal_at(&state, Some(&record(30, Some(1)))), vec![14]);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_read_that_may_not_confirm_adds_no_instant_but_still_sees_a_change() {
        let mut state = committed(10, 1, 1, 20);
        let mut record = record(30, Some(1));
        record.tables.values_mut().for_each(|s| s.confirms = false);
        assert_eq!(equal_at(&state, Some(&record)), vec![10]);
        let mut unconfirmed = poll(40, Some(2));
        unconfirmed.confirms = false;
        assert_eq!(state.observe(&unconfirmed, None), Observation::Changed);
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        let mut copying = committed(10, 1, 1, 20);
        copying.begin_copy();
        copying.open_copy(seen(30, 1)).unwrap();
        let mut inside = poll(35, Some(1));
        inside.confirms = false;
        copying.observe(&inside, None);
        copying
            .commit(
                &staged((30, 1), 31, (41, 1)),
                mirror(),
                ObjectPath("m2".into()),
            )
            .unwrap();
        assert_eq!(equal_at(&copying, None), vec![31]);
    }

    #[test]
    fn a_missing_table_is_a_change() {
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
    fn a_copy_s_opening_read_of_another_version_is_a_change() {
        let mut state = committed(10, 1, 1, 20);
        state.begin_copy();
        state.open_copy(seen(30, 2)).unwrap();
        assert_eq!(state.changed_at, Some(SourceInstant(30)));
        assert_eq!(equal_at(&state, Some(&record(40, Some(1)))), vec![10]);
        assert_eq!(equal_at(&state, Some(&record(25, Some(1)))), vec![10, 25]);
        state
            .commit(
                &staged((30, 2), 31, (32, 2)),
                mirror(),
                ObjectPath("m2".into()),
            )
            .unwrap();
        assert_eq!(state.changed_at, None);
        assert_eq!(equal_at(&state, Some(&record(40, Some(2)))), vec![31, 40]);
    }

    #[test]
    fn a_copy_commits_only_after_its_opening_read_is_recorded() {
        let s = staged((30, 1), 31, (32, 1));
        let mut fresh = TableState::new(table(), SourceInstant(0));
        assert_eq!(
            fresh.commit(&s, mirror(), ObjectPath("m".into())),
            Err(CommitRefused::NotBegun)
        );
        assert_eq!(fresh.open_copy(seen(30, 1)), Err(CommitRefused::NotBegun));
        fresh.begin_copy();
        assert_eq!(
            fresh.commit(&s, mirror(), ObjectPath("m".into())),
            Err(CommitRefused::NotOpened)
        );
        fresh.open_copy(seen(29, 1)).unwrap();
        assert_eq!(
            fresh.commit(&s, mirror(), ObjectPath("m".into())),
            Err(CommitRefused::NotOpened)
        );
        fresh.open_copy(seen(30, 1)).unwrap();
        fresh.commit(&s, mirror(), ObjectPath("m".into())).unwrap();
        assert!(fresh.copying.is_none());
    }

    #[test]
    fn a_disturbed_copy_commits_but_no_poll_can_confirm_it() {
        let mut state = committed(10, 1, 1, 20);
        state.begin_copy();
        state.open_copy(seen(30, 1)).unwrap();
        for (at, version) in [(32, 1), (35, 2), (38, 1)] {
            assert_eq!(
                state.observe(&poll(at, Some(version)), None),
                Observation::Changed
            );
        }
        state
            .commit(
                &staged((30, 1), 31, (41, 1)),
                mirror(),
                ObjectPath("m2".into()),
            )
            .unwrap();
        assert_eq!(state.copy.as_ref().unwrap().source_version, None);
        assert_eq!(equal_at(&state, Some(&record(50, Some(1)))), vec![31]);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_poll_inside_the_copy_that_arrives_after_commit_still_counts() {
        let mut state = committed(10, 1, 1, 20);
        state.begin_copy();
        state.open_copy(seen(30, 1)).unwrap();
        state.observe(&poll(33, Some(1)), None);
        state
            .commit(
                &staged((30, 1), 31, (41, 1)),
                mirror(),
                ObjectPath("m2".into()),
            )
            .unwrap();
        assert_eq!(equal_at(&state, None), vec![31, 33]);
        assert_eq!(
            state.observe(&poll(35, Some(2)), None),
            Observation::Changed
        );
        assert_eq!(equal_at(&state, Some(&record(50, Some(1)))), vec![31, 33]);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_copy_that_sees_too_many_polls_cannot_be_confirmed() {
        let mut state = TableState::new(table(), SourceInstant(0));
        state.begin_copy();
        state.open_copy(seen(1, 1)).unwrap();
        for at in 0..=MAX_SEEN as i64 {
            state.observe(&poll(1000 + at, Some(1)), None);
        }
        state
            .commit(&staged((1, 1), 2, (3, 1)), mirror(), ObjectPath("m".into()))
            .unwrap();
        assert_eq!(state.copy.as_ref().unwrap().source_version, None);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_copy_never_clears_a_change_seen_after_its_read() {
        let mut state = committed(10, 1, 1, 20);
        state.observe(&poll(40, Some(2)), None);
        copy(&mut state, &staged((30, 1), 31, (32, 1)));
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        assert_eq!(equal_at(&state, Some(&record(45, Some(1)))), vec![31]);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_new_copy_clears_the_change() {
        let mut state = committed(10, 1, 1, 20);
        state.observe(&poll(30, Some(2)), None);
        copy(&mut state, &staged((39, 2), 40, (45, 2)));
        assert_eq!(state.changed_at, None);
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
        copy(&mut state, &staged((14, 1), 15, (25, 1)));
        assert!(!state.fenced());
        let mut uncopied = TableState::new(table(), SourceInstant(0));
        uncopied.fence(SourceInstant(1));
        assert!(uncopied.fenced());
    }
}
