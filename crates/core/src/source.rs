use std::collections::BTreeSet;
use std::future::Future;

use crate::{Ident, MirrorColumn, ObjectPath, SourceInstant, SourceVersion, TableRef};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Poll {
    pub table: TableRef,
    /// A source instant the source took after the poll was sent and before any of its reads.
    /// Scheduling uses it, and so does bounding the reads of polls given up on before it (see
    /// [`SourceAdapter::poll_statement_limit`]).
    pub requested_at: SourceInstant,
    /// The source instant taken inside the statement that read the version: the instant
    /// `observed` describes.
    pub observed_at: SourceInstant,
    /// Whether the read may confirm a copy with the same version (see [`crate::Sighting`]).
    pub confirms: bool,
    pub observed: Observed,
    /// An instant after which the table may have become other data without its version
    /// changing, as when another table holding the same version appears. The table counts as
    /// changed from there, as for a poll sent then that never answered, but no read of the
    /// version clears it: only a copy does. An adapter reports it
    /// on every poll until a copy of the table that began after the adapter found the loss
    /// commits, except while such a copy runs, so
    /// a poll that is never applied does not drop it; applying it again is idempotent.
    pub lost_since: Option<SourceInstant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Observed {
    Present {
        version: SourceVersion,
        /// The row count the source keeps in its metadata, read without scanning the table, or
        /// `None` when the source could not read it while the table held `version`.
        rows: Option<u64>,
    },
    /// The source has no table at this path, or the poll's role cannot see it.
    Missing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedCopy {
    /// The fixed source instant the copy reads.
    pub read_at: SourceInstant,
    /// Whether the source proved it held the staged rows at `read_at`. Otherwise `read_at` only
    /// orders the copy against later reads, which alone can confirm it.
    pub equal_at_read: bool,
    /// The table's version read before the copy started.
    pub before: SourceVersion,
    /// The source instant taken inside the statement that read `before`.
    pub before_at: SourceInstant,
    /// The table's version read after the copy finished.
    pub after: SourceVersion,
    /// The source instant taken inside the statement that read `after`.
    pub after_at: SourceInstant,
    /// The columns of every staged file, in file order, with how each is staged.
    pub columns: Vec<MirrorColumn>,
    /// The number of rows the source reports writing across all files.
    pub rows: u64,
    /// The number of bytes the source reports writing across all files.
    pub bytes: u64,
    pub files: Vec<ObjectPath>,
    /// An instant since which the table may have been other data without its version changing,
    /// found before the copy's opening read. The copy holds the data after that read, but a
    /// committed copy before it may not; whoever stores the opened copy gives up on that one
    /// from here with [`crate::TableState::lose_committed`].
    pub lost_since: Option<SourceInstant>,
    /// The table's columns a policy keeps out of this copy, as the source read the policies
    /// that shaped it.
    pub withheld: BTreeSet<Ident>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ineligible {
    /// A column holds values the mirror's types cannot hold exactly.
    Precision { column: Ident, detail: String },
    /// A column compares text under rules other than binary comparison.
    Collation { column: Ident, collation: String },
    /// A column's type has no exact mirror type.
    UnsupportedType { column: Ident, source_type: String },
    /// The table is a kind of object the mirror does not copy.
    UnsupportedObject { kind: String },
    /// Columns whose names differ only in letter case, which the mirror cannot tell apart.
    CaseCollision { columns: Vec<Ident> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CopyOutcome {
    Staged(StagedCopy),
    /// The table cannot be mirrored while it is at `version`. The source read the table's
    /// version before and after judging it and saw `version` both times; when the two reads
    /// differ, `full_copy` returns an error instead.
    /// Like a copy's version, this assumes the table does not leave `version` and return to it
    /// between the two reads.
    Ineligible {
        version: SourceVersion,
        reasons: Vec<Ineligible>,
    },
}

pub trait SourceAdapter {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Returns one [`Poll`] per requested table, in request order, or an error. A failed,
    /// partial, paginated or unexpected response is an error, so a poll never renews coverage
    /// for a table it did not fully read.
    fn poll(
        &self,
        tables: &[TableRef],
    ) -> impl Future<Output = Result<Vec<Poll>, Self::Error>> + Send;

    /// Copies `table` at one fixed source instant into files under `staging`, or reports why
    /// the table cannot be mirrored.
    fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> impl Future<Output = Result<CopyOutcome, Self::Error>> + Send;

    /// The longest the source runs any statement [`SourceAdapter::poll`] sends, counting all
    /// the time the statement takes on the source from when it receives it, or `None` when the
    /// source sets no such limit. With a limit, every read of a poll given up on has ended by the
    /// [`Poll::requested_at`] of any poll sent afterwards plus the limit, provided each statement
    /// of the poll given up on reached the source before that later poll's first one.
    fn poll_statement_limit(&self) -> Option<std::time::Duration> {
        None
    }

    /// Reports that the attempt that called [`SourceAdapter::full_copy`] for `table` ended,
    /// and whether its copy committed. A copy is running until then.
    fn copy_ended(&self, _table: &TableRef, _committed: bool) {}

    /// Reports that a copy round made its last [`SourceAdapter::full_copy`] call: the round
    /// reads nothing more from the source before it writes and commits what it staged. An adapter
    /// may leave moving a staged copy's files into the store until here, so a staged copy's
    /// [`StagedCopy::files`] are readable only once this returns.
    fn round_staged(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }

    /// Called after every copy round, including rounds that copy nothing and rounds of a
    /// controller that does not hold the epoch, so an adapter can remove what earlier rounds
    /// or earlier runs left behind on the source.
    fn tidy(&self) -> impl Future<Output = ()> + Send {
        std::future::ready(())
    }
}

impl<T: SourceAdapter + Sync> SourceAdapter for &T {
    type Error = T::Error;

    fn poll(
        &self,
        tables: &[TableRef],
    ) -> impl Future<Output = Result<Vec<Poll>, Self::Error>> + Send {
        (**self).poll(tables)
    }

    fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> impl Future<Output = Result<CopyOutcome, Self::Error>> + Send {
        (**self).full_copy(table, staging)
    }

    fn poll_statement_limit(&self) -> Option<std::time::Duration> {
        (**self).poll_statement_limit()
    }

    fn copy_ended(&self, table: &TableRef, committed: bool) {
        (**self).copy_ended(table, committed);
    }

    fn round_staged(&self) -> impl Future<Output = ()> + Send {
        (**self).round_staged()
    }

    fn tidy(&self) -> impl Future<Output = ()> + Send {
        (**self).tidy()
    }
}
