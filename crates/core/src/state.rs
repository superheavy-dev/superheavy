use std::collections::{BTreeMap, BTreeSet};

use crate::{
    MirrorColumn, MirrorTable, ObjectPath, Observed, Poll, SourceId, SourceInstant, SourceVersion,
    StagedCopy, TableRef, Watermark,
};

const MAX_SEEN: usize = 256;

const MAX_PENDING: usize = 64;

/// Every mutation increases `revision`, so a stored state never returns to bytes it held
/// before and a conditional write against an old version of it always fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableState {
    pub table: TableRef,
    pub tracked_since: SourceInstant,
    pub revision: u64,
    pub copy: Option<CommittedCopy>,
    pub copying: Option<CopyInProgress>,
    /// The earliest instant after the copy's opening read at which a read of the source saw
    /// another version than `copy`'s, or a poll went unanswered, whatever order the reads
    /// arrived in. No instant from it on is claimed.
    pub changed_at: Option<SourceInstant>,
    /// The latest time a write to the table passed through Superheavy and returned. A copy
    /// that read the source before it is never served.
    pub write_fence: Option<SourceInstant>,
    /// Set while `changed_at` comes only from polls given up on with
    /// [`TableState::lose_bounded`]:
    /// no read saw another version than `copy`'s and no other loss was found since the copy.
    pub unanswered: Option<Unanswered>,
    /// The instants from a cleared [`Unanswered`] change's `since` up to, not including, the
    /// read that cleared it. No confirmation inside is claimed.
    pub unclaimed: Option<(SourceInstant, SourceInstant)>,
    /// The copy the last commit replaced, when it is a snapshot of the same Iceberg table with
    /// the same columns. It stays servable at the instants it was claimed for, so a statement
    /// has an instant to read at before the new copy is confirmed.
    pub retired: Option<RetiredCopy>,
}

/// A committed copy that a later commit replaced. See [`TableState::retired`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetiredCopy {
    pub copy: CommittedCopy,
    /// No instant from here on is claimed for the copy.
    pub until: SourceInstant,
    /// As [`TableState::unclaimed`] was for the copy when it was replaced.
    pub unclaimed: Option<(SourceInstant, SourceInstant)>,
}

/// Polls given up on that are the only reason a table counts as changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unanswered {
    /// The table counts as changed from here; no read of those polls fell before it.
    pub since: SourceInstant,
    /// A source instant by which the source had ended every statement of those polls, known
    /// once a poll sent after they were given up on answered (see
    /// [`TableState::end_unanswered`]).
    pub ended_by: Option<SourceInstant>,
    /// The poller that gave up on polls last. Only its own later poll bounds them: another
    /// poller's poll may have been sent before those polls.
    pub poller: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedCopy {
    pub mirror: MirrorTable,
    pub metadata: ObjectPath,
    pub columns: Vec<MirrorColumn>,
    pub rows: u64,
    /// The version the source reported at every read from the copy's opening read to its
    /// closing read, or `None` when any of them differed, so no later read can confirm the
    /// copy.
    pub source_version: Option<SourceVersion>,
    pub opened_at: SourceInstant,
    pub read_at: SourceInstant,
    /// Whether the mirror equals the source at `read_at`, as [`StagedCopy::equal_at_read`].
    pub equal_at_read: bool,
    /// A confirmation a replaced poll record held before a change was seen. The latest poll
    /// record supplies newer ones (see [`Reading::watermark`]).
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
    /// A source instant taken before the copy's opening read. While the copy is in progress
    /// its reads may still be unrecorded, so nothing at or after it is claimed.
    pub begun_at: SourceInstant,
    /// The copy's opening read, recorded before the copy reads any data.
    pub opened: Option<Sighting>,
    /// Every poll that arrived while the copy was in progress, in arrival order.
    pub seen: Vec<Sighting>,
    /// More than [`MAX_SEEN`] polls arrived; the copy commits with no known version.
    pub overflowed: bool,
    /// The send instant of the earliest poll that went unanswered while the copy was in
    /// progress. Its read may have fallen anywhere after it.
    pub lost_since: Option<SourceInstant>,
    /// The attempt that began the copy, absent for a copy begun before attempts were stored.
    /// Only this attempt may open or commit the copy.
    pub owner: Option<CopyOwner>,
}

/// One copy attempt and the poller it ran under.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyOwner {
    /// Unique to the attempt.
    pub attempt: String,
    /// The poller that held the epoch when the attempt began.
    pub publisher: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PollRecord {
    pub source: SourceId,
    /// When the poll was sent. Only scheduling uses it; claims use each table's sighting.
    pub requested_at: SourceInstant,
    pub tables: BTreeMap<TableRef, Sighting>,
    /// The send instant of the oldest poll of the source that was neither applied nor given up
    /// on when this record was published, or the start of a poller that took over while an
    /// earlier poller's polls may still be unanswered; a poller that takes over keeps the
    /// earlier record's mark until those polls have timed out. No confirmation at or after it
    /// is claimed, because an unanswered poll may have read another version before it.
    pub in_flight_since: Option<SourceInstant>,
    pub(crate) confirmed: BTreeMap<TableRef, Vec<Sighting>>,
}

impl PollRecord {
    /// The record of a poll that read `tables`, replacing `previous`.
    pub fn new(
        source: SourceId,
        requested_at: SourceInstant,
        in_flight_since: Option<SourceInstant>,
        tables: BTreeMap<TableRef, Sighting>,
        previous: Option<&PollRecord>,
    ) -> Self {
        let mut confirmed = BTreeMap::new();
        for (table, sighting) in &tables {
            let mut reads: Vec<Sighting> = previous
                .and_then(|p| p.confirmed.get(table))
                .cloned()
                .unwrap_or_default();
            if sighting.confirms {
                reads.push(sighting.clone());
            }
            reads.sort_by_key(|s| s.at);
            reads.dedup();
            let pending = reads
                .iter()
                .position(|s| in_flight_since.is_some_and(|c| s.at >= c))
                .unwrap_or(reads.len());
            let mut kept: Vec<Sighting> = reads[..pending].last().cloned().into_iter().collect();
            kept.extend(reads[pending..].iter().take(MAX_PENDING).cloned());
            if !kept.is_empty() {
                confirmed.insert(table.clone(), kept);
            }
        }
        Self {
            source,
            requested_at,
            tables,
            in_flight_since,
            confirmed,
        }
    }

    /// The instant of the table's latest confirming read that this record can claim.
    pub fn confirmed(&self, table: &TableRef) -> Option<SourceInstant> {
        self.confirmed
            .get(table)?
            .iter()
            .rev()
            .map(|s| s.at)
            .find(|t| self.in_flight_since.is_none_or(|c| *t < c))
    }

    fn confirmation(
        &self,
        copy: &CommittedCopy,
        table: &TableRef,
        before: Option<SourceInstant>,
        unclaimed: Option<(SourceInstant, SourceInstant)>,
    ) -> Option<SourceInstant> {
        let version = copy.source_version.as_ref()?;
        self.confirmed
            .get(table)?
            .iter()
            .rev()
            .find(|s| {
                s.at > copy.read_at
                    && s.version.as_ref() == Some(version)
                    && self.in_flight_since.is_none_or(|c| s.at < c)
                    && before.is_none_or(|b| s.at < b)
                    && claimable(unclaimed, s.at)
            })
            .map(|s| s.at)
    }
}

fn claimable(unclaimed: Option<(SourceInstant, SourceInstant)>, at: SourceInstant) -> bool {
    unclaimed.is_none_or(|(from, to)| at < from || at >= to)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Observation {
    /// Nothing to store.
    Unchanged,
    /// The state changed and must be stored before the poll's record is published.
    Changed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CommitRefused {
    #[error("no copy was begun on this state")]
    NotBegun,
    #[error("the copy's opening read was not recorded before it committed")]
    NotOpened,
}

/// A table's state together with its source's latest poll record, loaded record first. Every
/// poll applied before that record was published is already in the state, so the pair can name
/// instants; a state loaded before the record cannot be paired with it.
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

    /// The replaced copy and the source instants at which it equals the source, when it can
    /// still be served: no write that passed through Superheavy is newer than its read.
    pub fn retired(&self) -> Option<(&CommittedCopy, BTreeSet<SourceInstant>)> {
        let state = &self.state;
        let retired = state.retired.as_ref()?;
        let copy = &retired.copy;
        if state.write_fence.is_some_and(|fence| copy.read_at < fence) {
            return None;
        }
        let equal_at: BTreeSet<_> = copy
            .equal_at_read
            .then_some(copy.read_at)
            .into_iter()
            .chain(copy.confirmed_at)
            .chain(self.latest.as_ref().and_then(|r| {
                r.confirmation(copy, &state.table, Some(retired.until), retired.unclaimed)
            }))
            .filter(|t| *t < retired.until && claimable(retired.unclaimed, *t))
            .collect();
        Some((copy, equal_at))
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
            unanswered: None,
            unclaimed: None,
            retired: None,
        }
    }

    fn watermark(&self, latest: Option<&PollRecord>) -> Watermark {
        let Some(copy) = &self.copy else {
            return Watermark::Unknown {
                since: self.tracked_since,
            };
        };
        let until = self
            .changed_at
            .into_iter()
            .chain(self.copying.as_ref().map(|c| c.begun_at))
            .min();
        let mut equal_at: BTreeSet<_> = copy
            .equal_at_read
            .then_some(copy.read_at)
            .into_iter()
            .collect();
        equal_at.extend(
            copy.confirmed_at
                .into_iter()
                .chain(latest.and_then(|r| r.confirmation(copy, &self.table, None, self.unclaimed)))
                .filter(|t| until.is_none_or(|u| *t < u) && claimable(self.unclaimed, *t)),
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
    /// polls arrive in, and gives up on the table from the poll's `lost_since` as
    /// [`TableState::lose`] does, except that no later read clears that loss. `latest` is the
    /// source's last published poll record, which this poll's record will replace.
    ///
    /// A read that may confirm, sees the copy's version and was taken after the
    /// [`Unanswered::ended_by`] of a change that only unanswered polls raised clears that change:
    /// every read of those polls came before it, so a version they saw in between is a round trip
    /// to another version and back that no read saw, as [`crate::Watermark`] allows. The
    /// instants from the change up to that read stay unclaimed.
    pub fn observe(&mut self, poll: &Poll, latest: Option<&PollRecord>) -> Observation {
        debug_assert_eq!(poll.table, self.table);
        let lost = poll
            .lost_since
            .is_some_and(|since| self.lose_from(since, latest, None));
        let sighting = Sighting {
            at: poll.observed_at,
            version: match &poll.observed {
                Observed::Present { version, .. } => Some(version.clone()),
                Observed::Missing => None,
            },
            confirms: poll.confirms,
        };
        let mut changed = lost;
        if let Some(copying) = &mut self.copying {
            if copying.seen.len() < MAX_SEEN {
                copying.seen.push(sighting.clone());
            } else {
                copying.overflowed = true;
            }
            changed = true;
        }
        changed |= self.keep(latest);
        changed |= self.see(&sighting, latest);
        changed |= self.clear_unanswered(&sighting);
        self.changed(changed)
    }

    /// Records that the source had ended every statement of the polls given up on so far by
    /// `by`, a source instant: a later read of the copy's version can then clear the change
    /// they raised (see [`TableState::observe`]). Call it with the [`Poll::requested_at`] of a
    /// poll sent after the last [`TableState::lose_bounded`] plus the longest the source runs a
    /// poll statement ([`crate::SourceAdapter::poll_statement_limit`]), where `poller` is the
    /// poller that sent both, or with `None` when `poller` gave up on no poll since its last
    /// bound. Polls another poller gave up on and left unbounded have no bound `poller` can know,
    /// so they become a change to copy.
    pub fn end_unanswered(&mut self, by: Option<SourceInstant>, poller: &str) -> Observation {
        let changed = match &mut self.unanswered {
            Some(unanswered) if unanswered.ended_by.is_none() => {
                if unanswered.poller != poller {
                    self.unanswered = None;
                    true
                } else if let Some(by) = by {
                    unanswered.ended_by = Some(by);
                    true
                } else {
                    false
                }
            }
            _ => false,
        };
        self.changed(changed)
    }

    fn see(&mut self, sighting: &Sighting, replaced: Option<&PollRecord>) -> bool {
        let mut changed = self.apply(sighting, replaced);
        let retired_other = self.retired.as_ref().is_some_and(|r| {
            sighting.at > r.copy.opened_at
                && (r.copy.source_version.is_none() || sighting.version != r.copy.source_version)
        });
        if retired_other {
            changed |= self.retire_from(sighting.at);
        }
        let other = self.copy.as_ref().is_some_and(|copy| {
            sighting.at > copy.opened_at
                && (copy.source_version.is_none() || sighting.version != copy.source_version)
        });
        if other && self.unanswered.take().is_some() {
            changed = true;
        }
        changed
    }

    fn clear_unanswered(&mut self, sighting: &Sighting) -> bool {
        let (
            Some(Unanswered {
                since,
                ended_by: Some(ended_by),
                ..
            }),
            Some(copy),
        ) = (self.unanswered.clone(), &self.copy)
        else {
            return false;
        };
        if !sighting.confirms
            || sighting.at <= ended_by
            || sighting.at <= copy.read_at
            || copy.source_version.is_none()
            || sighting.version != copy.source_version
        {
            return false;
        }
        self.unclaimed = Some(match self.unclaimed {
            Some((from, _)) => (from.min(since), sighting.at),
            None => (since, sighting.at),
        });
        self.changed_at = None;
        self.unanswered = None;
        true
    }

    fn retire_from(&mut self, at: SourceInstant) -> bool {
        match &mut self.retired {
            Some(retired) if at < retired.until => {
                retired.until = at;
                true
            }
            _ => false,
        }
    }

    fn keep(&mut self, replaced: Option<&PollRecord>) -> bool {
        let until = self
            .changed_at
            .into_iter()
            .chain(self.copying.as_ref().map(|c| c.begun_at))
            .min();
        let (Some(until), Some(copy)) = (until, &mut self.copy) else {
            return false;
        };
        let kept = copy
            .confirmed_at
            .into_iter()
            .chain(
                replaced
                    .and_then(|r| r.confirmation(copy, &self.table, Some(until), self.unclaimed)),
            )
            .max();
        let changed = kept != copy.confirmed_at;
        copy.confirmed_at = kept;
        changed
    }

    /// Gives up on a poll sent at `sent` that never answered. Its read may have seen
    /// another version at any instant after `sent`, so the table counts as changed from
    /// there. `latest` is as for [`TableState::observe`].
    pub fn lose(&mut self, sent: SourceInstant, latest: Option<&PollRecord>) -> Observation {
        let changed = self.lose_from(sent, latest, None);
        self.changed(changed)
    }

    /// Gives up on a poll `poller` sent, as [`TableState::lose`] does, for a source that ends
    /// every statement of a poll within a known limit. The table is not copied again while only such polls
    /// changed it: once [`TableState::end_unanswered`] bounds their reads, a later read of the
    /// copy's version clears the change (see [`TableState::observe`]), and a read of another
    /// version makes it a change to copy. Polls two pollers gave up on have no bound either
    /// poller can know, so they also make it a change to copy.
    pub fn lose_bounded(
        &mut self,
        sent: SourceInstant,
        latest: Option<&PollRecord>,
        poller: &str,
    ) -> Observation {
        let changed = self.lose_from(sent, latest, Some(poller));
        self.changed(changed)
    }

    fn lose_from(
        &mut self,
        sent: SourceInstant,
        latest: Option<&PollRecord>,
        unanswered: Option<&str>,
    ) -> bool {
        let mut changed = false;
        if let Some(copying) = &mut self.copying {
            copying.lost_since = Some(copying.lost_since.map_or(sent, |l| l.min(sent)));
            changed = true;
        }
        let before = self.changed_at;
        changed |= self.lose_copy(sent, latest);
        let ours = |poller: &str| match (before, &self.unanswered) {
            (None, _) => true,
            (Some(_), Some(marker)) => marker.poller == poller,
            (Some(_), None) => false,
        };
        let marked = match (self.changed_at, unanswered) {
            (Some(since), Some(poller)) if ours(poller) => Some(Unanswered {
                since,
                ended_by: None,
                poller: poller.to_string(),
            }),
            _ => None,
        };
        changed |= marked != self.unanswered;
        self.unanswered = marked;
        changed
    }

    /// Gives up on the committed copy from `since`, as [`TableState::lose`] does, but not on
    /// the copy in progress: for a loss the source found before that copy opened, which the copy
    /// carries in [`StagedCopy::lost_since`].
    pub fn lose_committed(
        &mut self,
        since: SourceInstant,
        latest: Option<&PollRecord>,
    ) -> Observation {
        let mut changed = self.lose_copy(since, latest);
        if self.changed_at.is_some() && self.unanswered.take().is_some() {
            changed = true;
        }
        self.changed(changed)
    }

    fn lose_copy(&mut self, sent: SourceInstant, latest: Option<&PollRecord>) -> bool {
        let mut changed = self.keep(latest) | self.retire_from(sent);
        if let Some(copy) = &self.copy {
            let unknown = Sighting {
                at: sent.max(SourceInstant(copy.opened_at.0 + 1)),
                version: None,
                confirms: false,
            };
            changed |= self.apply(&unknown, latest);
        }
        changed
    }

    fn changed(&mut self, changed: bool) -> Observation {
        if !changed {
            return Observation::Unchanged;
        }
        self.revision += 1;
        Observation::Changed
    }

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
        copy.confirmed_at =
            copy.confirmed_at
                .into_iter()
                .chain(replaced.and_then(|r| {
                    r.confirmation(copy, &self.table, Some(sighting.at), self.unclaimed)
                }))
                .filter(|t| *t < sighting.at)
                .max();
        self.changed_at = Some(sighting.at);
        true
    }

    /// Marks a copy as begun at `at`, a source instant taken before its opening read. The
    /// copier stores this state, takes its opening read, records it with
    /// [`TableState::open_copy`] and commits against the stored state; every poll that arrives
    /// meanwhile changes the stored state, so the copier's conditional writes fail and it retries
    /// them on the reloaded state. A copy begun over an abandoned one keeps the earlier
    /// instant, since the abandoned copy's reads were never all recorded. The copy has no
    /// [`CopyInProgress::owner`] until the copier sets one.
    pub fn begin_copy(&mut self, at: SourceInstant) {
        self.copying = Some(CopyInProgress {
            begun_at: self.copying.as_ref().map_or(at, |c| c.begun_at.min(at)),
            opened: None,
            seen: Vec::new(),
            overflowed: false,
            lost_since: None,
            owner: None,
        });
        self.revision += 1;
    }

    /// Records the copy's opening read. It also counts as a read of the committed copy, so an
    /// opening read that saw a change stops every later confirmation of the old copy.
    pub fn open_copy(&mut self, opened: Sighting) -> Result<(), CommitRefused> {
        let copying = self.copying.as_mut().ok_or(CommitRefused::NotBegun)?;
        copying.opened = Some(opened.clone());
        self.see(&opened, None);
        self.revision += 1;
        Ok(())
    }

    /// Replaces the committed copy with a new snapshot of `staged`.
    ///
    /// The snapshot equals the source at its read. Its version is known only when the opening
    /// and closing reads agree, every poll read between them saw the same version and no poll
    /// went unanswered before the closing read; otherwise no later read can confirm it and the
    /// table stays changed. Polls that arrived during the copy are applied to the new snapshot
    /// by the instants they read at; its confirmations come from later poll records.
    pub fn commit(
        &mut self,
        staged: &StagedCopy,
        mirror: MirrorTable,
        metadata: ObjectPath,
    ) -> Result<(), CommitRefused> {
        debug_assert_eq!(mirror.table, self.table);
        let copying = self.copying.as_ref().ok_or(CommitRefused::NotBegun)?;
        let Some(opened) = copying.opened.clone().filter(|o| {
            o.at == staged.before_at
                && o.at >= copying.begun_at
                && o.version.as_ref() == Some(&staged.before)
        }) else {
            return Err(CommitRefused::NotOpened);
        };
        let copying = self.copying.take().expect("checked above");
        let known = staged.before == staged.after
            && !copying.overflowed
            && copying.lost_since.is_none_or(|l| l > staged.after_at)
            && copying.seen.iter().all(|s| {
                s.at < staged.before_at || s.at > staged.after_at || s.version == opened.version
            });
        let version = known.then(|| staged.before.clone());
        let changed = copying
            .seen
            .iter()
            .filter(|s| s.at > staged.before_at && (version.is_none() || s.version != version))
            .map(|s| s.at)
            .chain(
                copying
                    .lost_since
                    .map(|l| l.max(SourceInstant(staged.before_at.0 + 1))),
            )
            .chain((!known).then_some(staged.after_at))
            .chain(self.changed_at.filter(|c| *c > staged.before_at))
            .min();
        let until = [Some(copying.begun_at), self.changed_at, copying.lost_since]
            .into_iter()
            .flatten()
            .min()
            .expect("a copy in progress has a begun_at");
        self.retired = self
            .copy
            .take()
            .filter(|old| old.mirror.iceberg == mirror.iceberg && old.columns == staged.columns)
            .map(|copy| RetiredCopy {
                copy,
                until,
                unclaimed: self.unclaimed,
            });
        self.copy = Some(CommittedCopy {
            mirror,
            metadata,
            columns: staged.columns.clone(),
            rows: staged.rows,
            source_version: version,
            opened_at: staged.before_at,
            read_at: staged.read_at,
            equal_at_read: staged.equal_at_read,
            confirmed_at: None,
        });
        self.changed_at = changed;
        self.unanswered = None;
        self.unclaimed = None;
        self.revision += 1;
        Ok(())
    }

    /// Stops serving the table from the mirror: drops the committed copy, the copy it replaced
    /// and any copy in progress.
    pub fn withdraw(&mut self) {
        self.copy = None;
        self.retired = None;
        self.copying = None;
        self.revision += 1;
    }

    /// Records a write to the table that passed through Superheavy and returned at `at`.
    pub fn fence(&mut self, at: SourceInstant) {
        self.write_fence = Some(self.write_fence.map_or(at, |f| f.max(at)));
        self.revision += 1;
    }

    /// Whether the table needs a new copy: it has none, it changed for a reason other than
    /// unanswered polls alone, or a write passed through Superheavy after the copy's read.
    pub fn needs_copy(&self) -> bool {
        self.copy.is_none()
            || (self.changed_at.is_some() && self.unanswered.is_none())
            || self.fenced()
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
            equal_at_read: true,
            withheld: Default::default(),
            lost_since: None,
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
        state.begin_copy(staged.before_at);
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
            lost_since: None,
            table: table(),
            requested_at: SourceInstant(at - 5),
            observed_at: SourceInstant(at),
            confirms: true,
            observed: version.map_or(Observed::Missing, |n| Observed::Present {
                version: v(n),
                rows: Some(3),
            }),
        }
    }

    fn record(at: i64, version: Option<u8>) -> PollRecord {
        PollRecord::new(
            SourceId("acct".into()),
            SourceInstant(at - 5),
            None,
            BTreeMap::from([(
                table(),
                Sighting {
                    at: SourceInstant(at),
                    version: version.map(v),
                    confirms: true,
                },
            )]),
            None,
        )
    }

    fn retired_at(state: &TableState, latest: Option<&PollRecord>) -> Option<Vec<i64>> {
        let reading = Reading {
            latest: latest.cloned(),
            state: state.clone(),
        };
        reading
            .retired()
            .map(|(_, equal_at)| equal_at.iter().map(|t| t.0).collect())
    }

    fn untracked(before: (i64, u8), read_at: i64, after: (i64, u8)) -> StagedCopy {
        StagedCopy {
            equal_at_read: false,
            ..staged(before, read_at, after)
        }
    }

    fn recopied_after_a_loss() -> (TableState, PollRecord) {
        let mut state = committed(10, 1, 1, 12);
        let at_20 = record(20, Some(1));
        state.observe(&poll(20, Some(1)), None);
        assert_eq!(equal_at(&state, Some(&at_20)), [10, 20]);
        state.lose(SourceInstant(30), Some(&at_20));
        copy(&mut state, &untracked((40, 1), 41, (42, 1)));
        (state, at_20)
    }

    #[test]
    fn a_recopy_keeps_the_replaced_copy_at_its_claims_until_the_new_one_has_its_own() {
        let (mut state, at_20) = recopied_after_a_loss();
        assert_eq!(equal_at(&state, Some(&at_20)), Vec::<i64>::new());
        assert_eq!(retired_at(&state, Some(&at_20)), Some(vec![10, 20]));

        let at_50 = record(50, Some(1));
        state.observe(&poll(50, Some(1)), Some(&at_20));
        assert_eq!(equal_at(&state, Some(&at_50)), [50]);
        assert_eq!(retired_at(&state, Some(&at_50)), Some(vec![10, 20]));
    }

    #[test]
    fn a_loss_or_another_version_found_later_cuts_the_replaced_copys_claims() {
        let (mut state, at_20) = recopied_after_a_loss();
        state.lose(SourceInstant(15), Some(&at_20));
        assert_eq!(retired_at(&state, Some(&at_20)), Some(vec![10]));

        let (mut state, at_20) = recopied_after_a_loss();
        state.observe(&poll(14, Some(2)), Some(&at_20));
        assert_eq!(retired_at(&state, Some(&at_20)), Some(vec![10]));
    }

    #[test]
    fn a_withdrawal_a_write_or_other_columns_leave_no_replaced_copy_to_serve() {
        let (mut state, at_20) = recopied_after_a_loss();
        state.withdraw();
        assert_eq!(retired_at(&state, Some(&at_20)), None);

        let (mut state, at_20) = recopied_after_a_loss();
        state.fence(SourceInstant(11));
        assert_eq!(retired_at(&state, Some(&at_20)), None);

        let mut state = committed(10, 1, 1, 12);
        let mut wider = untracked((40, 1), 41, (42, 1));
        wider.columns.push(MirrorColumn {
            name: Ident("EXTRA".into()),
            mirror_type: crate::MirrorType::Boolean,
            source: None,
        });
        copy(&mut state, &wider);
        assert_eq!(retired_at(&state, None), None);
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
    fn an_unproven_read_is_claimed_only_through_a_later_confirming_read() {
        let mut state = TableState::new(table(), SourceInstant(0));
        copy(
            &mut state,
            &StagedCopy {
                equal_at_read: false,
                ..staged((9, 1), 10, (20, 1))
            },
        );
        assert_eq!(equal_at(&state, None), Vec::<i64>::new());
        assert_eq!(
            equal_at(&state, Some(&record(10, Some(1)))),
            Vec::<i64>::new()
        );
        assert_eq!(
            equal_at(&state, Some(&record(30, Some(2)))),
            Vec::<i64>::new()
        );
        assert_eq!(equal_at(&state, Some(&record(30, Some(1)))), vec![30]);
        assert!(!state.needs_copy());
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
        let mut tables = record(30, Some(1)).tables;
        tables.values_mut().for_each(|s| s.confirms = false);
        let record = PollRecord::new(
            SourceId("acct".into()),
            SourceInstant(25),
            None,
            tables,
            None,
        );
        assert_eq!(equal_at(&state, Some(&record)), vec![10]);
        let mut unconfirmed = poll(40, Some(2));
        unconfirmed.confirms = false;
        assert_eq!(state.observe(&unconfirmed, None), Observation::Changed);
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        let mut copying = committed(10, 1, 1, 20);
        copying.begin_copy(SourceInstant(30));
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
    fn a_confirmation_survives_reads_that_may_not_confirm_and_late_older_answers() {
        let state = committed(10, 1, 1, 20);
        let at80 = record(80, Some(1));
        let mut unconfirmed = BTreeMap::new();
        unconfirmed.insert(
            table(),
            Sighting {
                at: SourceInstant(100),
                version: Some(v(1)),
                confirms: false,
            },
        );
        let at100 = PollRecord::new(
            SourceId("acct".into()),
            SourceInstant(95),
            None,
            unconfirmed,
            Some(&at80),
        );
        assert_eq!(equal_at(&state, Some(&at100)), vec![10, 80]);
        let late = PollRecord::new(
            SourceId("acct".into()),
            SourceInstant(45),
            None,
            record(50, Some(1)).tables,
            Some(&at100),
        );
        assert_eq!(equal_at(&state, Some(&late)), vec![10, 80]);
        let dropped = PollRecord::new(
            SourceId("acct".into()),
            SourceInstant(105),
            None,
            BTreeMap::new(),
            Some(&late),
        );
        assert_eq!(dropped.confirmed(&table()), None);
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
        state.begin_copy(SourceInstant(30));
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
        fresh.begin_copy(SourceInstant(0));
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
        state.begin_copy(SourceInstant(30));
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
        state.begin_copy(SourceInstant(30));
        state.open_copy(seen(30, 1)).unwrap();
        state.observe(&poll(33, Some(1)), None);
        state
            .commit(
                &staged((30, 1), 31, (41, 1)),
                mirror(),
                ObjectPath("m2".into()),
            )
            .unwrap();
        let at33 = record(33, Some(1));
        assert_eq!(equal_at(&state, None), vec![31]);
        assert_eq!(equal_at(&state, Some(&at33)), vec![31, 33]);
        assert_eq!(
            state.observe(&poll(35, Some(2)), Some(&at33)),
            Observation::Changed
        );
        assert_eq!(equal_at(&state, Some(&record(50, Some(1)))), vec![31, 33]);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_copy_that_sees_too_many_polls_cannot_be_confirmed() {
        let mut state = TableState::new(table(), SourceInstant(0));
        state.begin_copy(SourceInstant(1));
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

    fn lost_at_40_bounded_at_100() -> TableState {
        let mut state = committed(10, 1, 1, 20);
        let at30 = record(30, Some(1));
        state.observe(&poll(30, Some(1)), None);
        assert_eq!(
            state.lose_bounded(SourceInstant(40), Some(&at30), "p"),
            Observation::Changed
        );
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        assert_eq!(
            state.end_unanswered(Some(SourceInstant(100)), "p"),
            Observation::Changed
        );
        assert_eq!(
            state.end_unanswered(Some(SourceInstant(200)), "p"),
            Observation::Unchanged
        );
        state
    }

    #[test]
    fn a_lost_poll_alone_is_not_copied_and_a_read_of_the_version_after_its_bound_clears_it() {
        let mut state = committed(10, 1, 1, 20);
        let at30 = record(30, Some(1));
        state.observe(&poll(30, Some(1)), None);
        state.lose_bounded(SourceInstant(40), Some(&at30), "p");
        assert!(!state.needs_copy());
        assert_eq!(equal_at(&state, Some(&record(50, Some(1)))), vec![10, 30]);
        assert_eq!(
            state.observe(&poll(50, Some(1)), Some(&at30)),
            Observation::Unchanged
        );
        assert_eq!(state.changed_at, Some(SourceInstant(40)));

        let mut state = lost_at_40_bounded_at_100();
        let revision = state.revision;
        assert_eq!(
            state.observe(&poll(110, Some(1)), Some(&record(90, Some(1)))),
            Observation::Changed
        );
        assert!(state.revision > revision);
        assert_eq!(state.changed_at, None);
        assert_eq!(state.unanswered, None);
        assert!(!state.needs_copy());
        assert_eq!(
            equal_at(&state, Some(&record(110, Some(1)))),
            vec![10, 30, 110]
        );
        assert_eq!(equal_at(&state, Some(&record(90, Some(1)))), vec![10, 30]);
        assert_eq!(equal_at(&state, Some(&record(40, Some(1)))), vec![10, 30]);
        assert_eq!(
            equal_at(&state, Some(&record(39, Some(1)))),
            vec![10, 30, 39]
        );
    }

    #[test]
    fn no_read_at_or_before_the_bound_of_a_lost_poll_clears_it() {
        for at in [45, 90, 100] {
            let mut state = lost_at_40_bounded_at_100();
            assert_eq!(
                state.observe(&poll(at, Some(1)), None),
                Observation::Unchanged,
                "{at}"
            );
            assert_eq!(state.changed_at, Some(SourceInstant(40)), "{at}");
            assert_eq!(
                equal_at(&state, Some(&record(at, Some(1)))),
                vec![10, 30],
                "{at}"
            );
        }
        let mut unbounded = committed(10, 1, 1, 20);
        unbounded.lose_bounded(SourceInstant(40), None, "p");
        unbounded.observe(&poll(1000, Some(1)), None);
        assert_eq!(unbounded.changed_at, Some(SourceInstant(40)));
    }

    #[test]
    fn a_read_after_the_bound_that_may_not_confirm_does_not_clear_a_lost_poll() {
        let mut state = lost_at_40_bounded_at_100();
        let mut unconfirmed = poll(110, Some(1));
        unconfirmed.confirms = false;
        assert_eq!(state.observe(&unconfirmed, None), Observation::Unchanged);
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
    }

    #[test]
    fn another_version_after_a_lost_poll_is_a_change_to_copy() {
        for (at, version) in [(110, Some(2)), (60, Some(2)), (120, None), (35, Some(2))] {
            let mut state = lost_at_40_bounded_at_100();
            assert_eq!(
                state.observe(&poll(at, version), None),
                Observation::Changed,
                "{at}"
            );
            assert_eq!(state.unanswered, None, "{at}");
            assert!(state.needs_copy(), "{at}");
            state.observe(&poll(130, Some(1)), None);
            assert!(state.changed_at.is_some(), "{at}");
            assert!(state.needs_copy(), "{at}");
        }
    }

    #[test]
    fn a_change_seen_before_a_lost_poll_is_still_copied() {
        let mut state = committed(10, 1, 1, 20);
        state.observe(&poll(50, Some(2)), None);
        state.lose_bounded(SourceInstant(40), None, "p");
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        assert_eq!(state.unanswered, None);
        state.end_unanswered(Some(SourceInstant(100)), "p");
        state.observe(&poll(110, Some(1)), None);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_poll_lost_after_the_bound_was_set_needs_a_new_bound() {
        let mut state = lost_at_40_bounded_at_100();
        assert_eq!(
            state.lose_bounded(SourceInstant(105), None, "p"),
            Observation::Changed
        );
        assert_eq!(
            state.unanswered,
            Some(Unanswered {
                since: SourceInstant(40),
                ended_by: None,
                poller: "p".into(),
            })
        );
        state.observe(&poll(110, Some(1)), None);
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        state.end_unanswered(Some(SourceInstant(200)), "p");
        state.observe(&poll(210, Some(1)), None);
        assert_eq!(state.changed_at, None);
        assert_eq!(
            state.unclaimed,
            Some((SourceInstant(40), SourceInstant(210)))
        );
    }

    #[test]
    fn only_the_poller_that_gave_up_last_bounds_the_polls() {
        let mut state = committed(10, 1, 1, 20);
        state.lose_bounded(SourceInstant(40), None, "new");
        state.lose_bounded(SourceInstant(60), None, "new");
        assert_eq!(state.end_unanswered(None, "new"), Observation::Unchanged);
        assert_eq!(
            state.end_unanswered(Some(SourceInstant(200)), "new"),
            Observation::Changed
        );
        assert_eq!(
            state.end_unanswered(Some(SourceInstant(100)), "old"),
            Observation::Unchanged
        );
        state.observe(&poll(110, Some(1)), None);
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        state.observe(&poll(150, Some(1)), None);
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
        state.observe(&poll(210, Some(1)), None);
        assert_eq!(state.changed_at, None);
    }

    #[test]
    fn polls_a_gone_poller_left_unbounded_are_copied_again() {
        let mut state = committed(10, 1, 1, 20);
        state.lose_bounded(SourceInstant(40), None, "old");
        assert_eq!(state.end_unanswered(None, "new"), Observation::Changed);
        assert_eq!(state.unanswered, None);
        state.observe(&poll(110, Some(1)), None);
        assert!(state.needs_copy());
        assert_eq!(state.changed_at, Some(SourceInstant(40)));
    }

    #[test]
    fn polls_another_poller_gave_up_on_last_are_copied_again() {
        let mut state = committed(10, 1, 1, 20);
        state.lose_bounded(SourceInstant(40), None, "new");
        state.end_unanswered(Some(SourceInstant(100)), "new");
        state.lose_bounded(SourceInstant(30), None, "old");
        assert_eq!(state.unanswered, None);
        assert_eq!(
            state.end_unanswered(Some(SourceInstant(200)), "new"),
            Observation::Unchanged
        );
        state.observe(&poll(110, Some(1)), None);
        assert!(state.needs_copy());
        assert_eq!(state.changed_at, Some(SourceInstant(30)));
    }

    #[test]
    fn a_loss_the_source_found_is_never_cleared_by_a_read() {
        let mut state = committed(10, 1, 1, 20);
        let mut found = poll(30, Some(1));
        found.lost_since = Some(SourceInstant(25));
        state.observe(&found, None);
        assert_eq!(state.unanswered, None);
        assert_eq!(
            state.end_unanswered(Some(SourceInstant(40)), "p"),
            Observation::Unchanged
        );
        state.observe(&poll(50, Some(1)), None);
        assert!(state.needs_copy());

        let mut state = lost_at_40_bounded_at_100();
        state.lose_committed(SourceInstant(60), None);
        assert_eq!(state.unanswered, None);
        state.observe(&poll(110, Some(1)), None);
        assert!(state.needs_copy());

        let mut state = lost_at_40_bounded_at_100();
        let mut found = poll(105, Some(1));
        found.lost_since = Some(SourceInstant(60));
        state.observe(&found, None);
        state.observe(&poll(110, Some(1)), None);
        assert!(state.needs_copy());
    }

    #[test]
    fn a_new_copy_ends_what_a_lost_poll_left() {
        let mut state = lost_at_40_bounded_at_100();
        state.observe(&poll(110, Some(1)), None);
        assert!(state.unclaimed.is_some());
        copy(&mut state, &staged((119, 1), 120, (125, 1)));
        assert_eq!(state.unclaimed, None);
        assert_eq!(state.unanswered, None);
        assert_eq!(
            equal_at(&state, Some(&record(130, Some(1)))),
            vec![120, 130]
        );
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
